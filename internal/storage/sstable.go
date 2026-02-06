package storage

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/models"
)

type SSTable struct {
	Records []models.Record
	Path    string
	Index   *BTree
}

func NewSSTable(records []models.Record, storageDir string, nodeID string) (*SSTable, error) {
	timestamp := time.Now().UnixNano()
	basePath := filepath.Join(storageDir, nodeID, fmt.Sprintf("sstable_%d", timestamp))
	filename := basePath + ".bin"

	err := os.MkdirAll(filepath.Dir(filename), 0755)
	if err != nil {
		return nil, err
	}

	ss := &SSTable{Records: records, Path: filename}
	ss.buildIndex()

	err = ss.Save()
	return ss, err
}

func (ss *SSTable) buildIndex() {
	// Use degree 3 for didactic purposes (small nodes)
	ss.Index = NewBTree(3)
	for i, rec := range ss.Records {
		ss.Index.Insert(rec.Key, i)
	}
}

func (ss *SSTable) Save() error {
	f, err := os.Create(ss.Path)
	if err != nil {
		return err
	}
	defer f.Close()

	for _, rec := range ss.Records {
		if err := EncodeRecord(f, rec); err != nil {
			return err
		}
	}

	// Save Index
	idxPath := ss.Path[:len(ss.Path)-4] + ".idx"
	idxFile, err := os.Create(idxPath)
	if err != nil {
		return err
	}
	defer idxFile.Close()

	return ss.Index.Save(idxFile)
}

func LoadSSTable(path string) (*SSTable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var records []models.Record
	for {
		rec, err := DecodeRecord(f)
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
		records = append(records, rec)
	}

	ss := &SSTable{Records: records, Path: path}

	// Load Index
	idxPath := path[:len(path)-4] + ".idx"
	idxFile, err := os.Open(idxPath)
	if err == nil {
		defer idxFile.Close()
		bt, err := LoadBTree(idxFile)
		if err == nil {
			ss.Index = bt
		}
	}

	if ss.Index == nil {
		ss.buildIndex()
	}

	return ss, nil
}
