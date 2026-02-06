package storage

import (
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/models"
)

type StorageService struct {
	nodeID     string
	storageDir string
	memtable   *RedBlackTree
	wal        *WAL
	sstables   []*SSTable
	mu         sync.RWMutex
	currentSCN int64
}

func NewStorageService(nodeID, storageDir string) (*StorageService, error) {
	walPath := filepath.Join(storageDir, nodeID, "wal.log")
	err := os.MkdirAll(filepath.Dir(walPath), 0755)
	if err != nil {
		return nil, err
	}

	wal, err := NewWAL(walPath)
	if err != nil {
		return nil, err
	}

	s := &StorageService{
		nodeID:     nodeID,
		storageDir: storageDir,
		memtable:   NewRedBlackTree(),
		wal:        wal,
	}

	err = s.recover()
	return s, err
}

func (s *StorageService) recover() error {
	records, err := s.wal.Recover()
	if err != nil {
		return err
	}

	for _, rec := range records {
		s.memtable.Put(rec)
		if rec.SCN > s.currentSCN {
			s.currentSCN = rec.SCN
		}
	}

	// Load existing SSTables
	nodeDir := filepath.Join(s.storageDir, s.nodeID)
	entries, err := os.ReadDir(nodeDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	for _, entry := range entries {
		if !entry.IsDir() && filepath.Ext(entry.Name()) == ".bin" {
			ss, err := LoadSSTable(filepath.Join(nodeDir, entry.Name()))
			if err == nil {
				s.sstables = append(s.sstables, ss)
				for _, rec := range ss.Records {
					if rec.SCN > s.currentSCN {
						s.currentSCN = rec.SCN
					}
				}
			}
		}
	}

	return nil
}

func (s *StorageService) Put(key, value string, version int, scn int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec := models.Record{
		Key:     key,
		Value:   value,
		Version: version,
		SCN:     scn,
	}

	if err := s.wal.Log(rec); err != nil {
		return err
	}

	s.memtable.Put(rec)
	if scn > s.currentSCN {
		s.currentSCN = scn
	}

	return nil
}

func (s *StorageService) Get(key string) (models.Record, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Check memtable
	if rec, ok := s.memtable.Get(key); ok {
		return rec, true
	}

	// Check SSTables (latest first)
	for i := len(s.sstables) - 1; i >= 0; i-- {
		// Use B-Tree index for O(log N) lookup
		if idx, ok := s.sstables[i].Index.Search(key); ok {
			return s.sstables[i].Records[idx], true
		}
	}

	return models.Record{}, false
}

func (s *StorageService) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.memtable.Size == 0 {
		return nil
	}

	records := s.memtable.ToSortedList()
	ss, err := NewSSTable(records, s.storageDir, s.nodeID)
	if err != nil {
		return err
	}

	s.sstables = append(s.sstables, ss)
	s.memtable = NewRedBlackTree()
	err = s.wal.Clear()
	if err != nil {
		return err
	}

	// Trigger compaction if we have many SSTables
	if len(s.sstables) > 5 {
		go s.Compact()
	}

	return nil
}

func (s *StorageService) Compact() error {
	s.mu.Lock()
	if len(s.sstables) <= 1 {
		s.mu.Unlock()
		return nil
	}

	// Get all records from all SSTables
	allSSTables := make([]*SSTable, len(s.sstables))
	copy(allSSTables, s.sstables)
	s.mu.Unlock()

	// Merge logic - keep latest SCN for each key
	merged := make(map[string]models.Record)
	for _, ss := range allSSTables {
		for _, rec := range ss.Records {
			if existing, ok := merged[rec.Key]; !ok || rec.SCN > existing.SCN {
				merged[rec.Key] = rec
			}
		}
	}

	// Convert to sorted list
	var records []models.Record
	for _, rec := range merged {
		records = append(records, rec)
	}
	sort.Slice(records, func(i, j int) bool {
		return records[i].Key < records[j].Key
	})

	// Create new SSTable
	newSS, err := NewSSTable(records, s.storageDir, s.nodeID)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Replace old SSTables with the new one
	// Note: In a real system, we'd need to be more careful about concurrent reads
	// but for this implementation we just swap the slice.
	s.sstables = []*SSTable{newSS}

	// Delete old files
	for _, ss := range allSSTables {
		os.Remove(ss.Path)
		os.Remove(ss.Path[:len(ss.Path)-4] + ".idx")
	}

	return nil
}

func (s *StorageService) GetCurrentSCN() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.currentSCN
}

func (s *StorageService) GetRecordsAfter(scn int64) []models.Record {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var result []models.Record

	// From SSTables
	for _, ss := range s.sstables {
		for _, rec := range ss.Records {
			if rec.SCN > scn {
				result = append(result, rec)
			}
		}
	}

	// From Memtable
	memRecords := s.memtable.ToSortedList()
	for _, rec := range memRecords {
		if rec.SCN > scn {
			result = append(result, rec)
		}
	}

	// Sort by SCN to ensure correct application order
	sort.Slice(result, func(i, j int) bool {
		return result[i].SCN < result[j].SCN
	})

	return result
}

func (s *StorageService) GetStorageMeta() map[string]interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var sstables []string
	for _, ss := range s.sstables {
		sstables = append(sstables, filepath.Base(ss.Path))
	}

	return map[string]interface{}{
		"wal_path":    s.wal.path,
		"sstables":    sstables,
		"scn":         s.currentSCN,
		"node_id":     s.nodeID,
		"storage_dir": s.storageDir,
	}
}
