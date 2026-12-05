//go:build !windows

package securefile

import (
	"os"
	"path/filepath"
)

// CreatePrivateTemp creates a new temporary file with owner-only permissions.
func CreatePrivateTemp(dir, prefix string) (*os.File, error) {
	if prefix == "" || filepath.Base(prefix) != prefix {
		return nil, ErrInvalidFile
	}
	file, err := os.CreateTemp(dir, prefix+"*")
	if err != nil {
		return nil, err
	}
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		_ = os.Remove(file.Name())
		return nil, err
	}
	return file, nil
}
