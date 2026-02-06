package storage

import (
	"encoding/binary"
	"io"

	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/models"
)

// Binary format:
// SCN (8 bytes)
// Version (4 bytes)
// KeyLen (4 bytes)
// Key (KeyLen bytes)
// ValueLen (4 bytes)
// Value (ValueLen bytes)

func EncodeRecord(w io.Writer, rec models.Record) error {
	if err := binary.Write(w, binary.LittleEndian, rec.SCN); err != nil {
		return err
	}
	if err := binary.Write(w, binary.LittleEndian, int32(rec.Version)); err != nil {
		return err
	}

	keyBytes := []byte(rec.Key)
	if err := binary.Write(w, binary.LittleEndian, int32(len(keyBytes))); err != nil {
		return err
	}
	if _, err := w.Write(keyBytes); err != nil {
		return err
	}

	valueBytes := []byte(rec.Value)
	if err := binary.Write(w, binary.LittleEndian, int32(len(valueBytes))); err != nil {
		return err
	}
	if _, err := w.Write(valueBytes); err != nil {
		return err
	}

	return nil
}

func DecodeRecord(r io.Reader) (models.Record, error) {
	var rec models.Record

	if err := binary.Read(r, binary.LittleEndian, &rec.SCN); err != nil {
		return rec, err
	}

	var version int32
	if err := binary.Read(r, binary.LittleEndian, &version); err != nil {
		return rec, err
	}
	rec.Version = int(version)

	var keyLen int32
	if err := binary.Read(r, binary.LittleEndian, &keyLen); err != nil {
		return rec, err
	}
	keyBytes := make([]byte, keyLen)
	if _, err := io.ReadFull(r, keyBytes); err != nil {
		return rec, err
	}
	rec.Key = string(keyBytes)

	var valueLen int32
	if err := binary.Read(r, binary.LittleEndian, &valueLen); err != nil {
		return rec, err
	}
	valueBytes := make([]byte, valueLen)
	if _, err := io.ReadFull(r, valueBytes); err != nil {
		return rec, err
	}
	rec.Value = string(valueBytes)

	return rec, nil
}
