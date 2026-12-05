//go:build windows

package securefile

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"unsafe"

	"golang.org/x/sys/windows"
)

const privateTempAttempts = 16

// CreatePrivateTemp creates a new file with a protected DACL granting access
// only to the current Windows user. The ACL is applied atomically at creation,
// before the returned handle can be used to write sensitive bytes.
func CreatePrivateTemp(dir, prefix string) (*os.File, error) {
	if prefix == "" || filepath.Base(prefix) != prefix {
		return nil, ErrInvalidFile
	}
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil || user == nil || user.User.Sid == nil {
		return nil, errors.New("current Windows user SID is unavailable")
	}
	descriptor, err := windows.SecurityDescriptorFromString("D:P(A;;FA;;;" + user.User.Sid.String() + ")")
	if err != nil {
		return nil, errors.New("create protected private-file DACL")
	}
	attributes := &windows.SecurityAttributes{
		Length:             uint32(unsafe.Sizeof(windows.SecurityAttributes{})),
		SecurityDescriptor: descriptor,
	}

	var lastErr error
	for attempt := 0; attempt < privateTempAttempts; attempt++ {
		var suffix [16]byte
		if _, err := rand.Read(suffix[:]); err != nil {
			return nil, errors.New("generate private temporary-file name")
		}
		path := filepath.Join(dir, prefix+hex.EncodeToString(suffix[:]))
		name, err := windows.UTF16PtrFromString(path)
		if err != nil {
			return nil, ErrInvalidFile
		}
		handle, err := windows.CreateFile(name,
			windows.GENERIC_READ|windows.GENERIC_WRITE|windows.READ_CONTROL,
			windows.FILE_SHARE_READ, attributes, windows.CREATE_NEW, windows.FILE_ATTRIBUTE_NORMAL, 0)
		if err != nil {
			lastErr = err
			if errors.Is(err, windows.ERROR_FILE_EXISTS) || errors.Is(err, windows.ERROR_ALREADY_EXISTS) {
				continue
			}
			return nil, err
		}
		file := os.NewFile(uintptr(handle), path)
		if file == nil {
			_ = windows.CloseHandle(handle)
			_ = os.Remove(path)
			return nil, errors.New("create private temporary-file handle")
		}
		if err := checkPrivateFilePermissions(file); err != nil {
			_ = file.Close()
			_ = os.Remove(path)
			return nil, errors.New("verify private temporary-file DACL")
		}
		return file, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, errors.New("could not reserve a unique private temporary-file name")
}
