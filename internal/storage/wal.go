package storage

import (
	"io"
	"os"
	"sync"

	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/models"
)

type WAL struct {
	file *os.File
	mu   sync.Mutex
	path string
}

func NewWAL(path string) (*WAL, error) {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, err
	}
	return &WAL{file: file, path: path}, nil
}

func (w *WAL) Log(record models.Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	return EncodeRecord(w.file, record)
}

func (w *WAL) Close() error {
	return w.file.Close()
}

func (w *WAL) Recover() ([]models.Record, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	f, err := os.Open(w.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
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
	return records, nil
}

func splitLines(data []byte) [][]byte {
	var lines [][]byte
	start := 0
	for i, b := range data {
		if b == '\n' {
			lines = append(lines, data[start:i])
			start = i + 1
		}
	}
	if start < len(data) {
		lines = append(lines, data[start:])
	}
	return lines
}

func (w *WAL) Clear() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.file.Close()
	err := os.Truncate(w.path, 0)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(w.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	w.file = file
	return nil
}
