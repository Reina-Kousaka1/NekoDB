//go:build windows

package securefile

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

var errPrivatePublicationUnknown = errors.New("private file publication durability is unknown")

func publishPrivateNoReplace(tempPath, destination string) error {
	from, err := windows.UTF16PtrFromString(tempPath)
	if err != nil {
		return err
	}
	to, err := windows.UTF16PtrFromString(destination)
	if err != nil {
		return err
	}
	err = windows.MoveFileEx(from, to, windows.MOVEFILE_WRITE_THROUGH)
	if errors.Is(err, windows.ERROR_ALREADY_EXISTS) || errors.Is(err, windows.ERROR_FILE_EXISTS) {
		return os.ErrExist
	}
	if err != nil {
		return errPrivatePublicationUnknown
	}
	return nil
}
