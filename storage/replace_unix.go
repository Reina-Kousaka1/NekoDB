//go:build aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package storage

import (
	"os"
	"path/filepath"
)

func publishReplace(tempPath, destination string) error {
	if err := os.Rename(tempPath, destination); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(destination))
	if err != nil {
		return ErrOutcomeUnknown
	}
	err = dir.Sync()
	closeErr := dir.Close()
	if err != nil || closeErr != nil {
		return ErrOutcomeUnknown
	}
	return nil
}
