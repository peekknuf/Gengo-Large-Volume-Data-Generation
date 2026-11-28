package dataset

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

const (
	SchemaVersion   = 1
	ManifestVersion = 1
)

type Identity struct {
	SchemaVersion int              `json:"schema_version"`
	Algorithm     string           `json:"algorithm"`
	Model         string           `json:"model"`
	Seed          uint64           `json:"seed"`
	AsOf          string           `json:"as_of"`
	RowsPerFile   int              `json:"rows_per_file"`
	Counts        map[string]int64 `json:"counts"`
}

// ID preserves the version-1 identity encoding, including field order and nil counts.
func (i Identity) ID() (string, error) {
	encoded, err := json.Marshal(i)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(encoded)
	return hex.EncodeToString(hash[:]), nil
}

type OutputFile struct {
	Name     string `json:"name"`
	Table    string `json:"table"`
	Rows     int64  `json:"rows"`
	Bytes    int64  `json:"bytes"`
	FirstKey int64  `json:"first_key"`
	LastKey  int64  `json:"last_key"`
}

type Manifest struct {
	Version          int          `json:"manifest_version"`
	DatasetID        string       `json:"dataset_id"`
	Identity         Identity     `json:"identity"`
	Format           string       `json:"format"`
	Complete         bool         `json:"complete"`
	Files            []OutputFile `json:"files"`
	Workers          int          `json:"workers"`
	GenerationMillis int64        `json:"generation_ms"`
	ValidationMillis int64        `json:"validation_ms"`
}
