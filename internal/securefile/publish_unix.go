//go:build aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package securefile

import (
	"errors"
	"os"
	"path/filepath"
)

var errPrivatePublicationUnknown = errors.New("private file publication durability is unknown")

func publishPrivateNoReplace(tempPath, destination string) error {
	if err := os.Link(tempPath, destination); err != nil {
		return err
	}
	directory, err := os.Open(filepath.Dir(destination))
	if err != nil {
		return errPrivatePublicationUnknown
	}
	err = directory.Sync()
	closeErr := directory.Close()
	if err != nil || closeErr != nil {
		return errPrivatePublicationUnknown
	}
	return nil
}
