//go:build aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package storage

import (
	"errors"
	"os"
	"path/filepath"
)

func publishNoReplace(tempPath, destination string) error {
	if err := os.Link(tempPath, destination); err != nil {
		if errors.Is(err, os.ErrExist) {
			return os.ErrExist
		}
		return err
	}
	dir, err := os.Open(filepath.Dir(destination))
	if err != nil {
		return ErrBackupPublicationUnknown
	}
	err = dir.Sync()
	closeErr := dir.Close()
	if err != nil || closeErr != nil {
		return ErrBackupPublicationUnknown
	}
	_ = os.Remove(tempPath)
	return nil
}
