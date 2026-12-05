//go:build windows

package storage

import (
	"errors"
	"fmt"
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

func openExistingStoreFile(path string) (*os.File, error) {
	handle, err := openStoreHandle(path, windows.GENERIC_READ|windows.GENERIC_WRITE)
	if errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		if repairErr := repairStoreACLAtPath(path); repairErr != nil {
			return nil, fmt.Errorf("open store without following reparse points: %w", err)
		}
		handle, err = openStoreHandle(path, windows.GENERIC_READ|windows.GENERIC_WRITE)
	}
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(handle), path)
	if file == nil {
		_ = windows.CloseHandle(handle)
		return nil, fmt.Errorf("open store returned an invalid file handle")
	}
	return file, nil
}

func openStoreHandle(path string, access uint32) (windows.Handle, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, fmt.Errorf("encode store path: %w", err)
	}
	handle, err := windows.CreateFile(name, access,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE,
		nil, windows.OPEN_EXISTING, windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		if err == windows.ERROR_FILE_NOT_FOUND || err == windows.ERROR_PATH_NOT_FOUND {
			return 0, os.ErrNotExist
		}
		return 0, err
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &info); err != nil {
		_ = windows.CloseHandle(handle)
		return 0, fmt.Errorf("inspect opened store: %w", err)
	}
	if info.FileAttributes&(windows.FILE_ATTRIBUTE_REPARSE_POINT|windows.FILE_ATTRIBUTE_DIRECTORY) != 0 {
		_ = windows.CloseHandle(handle)
		return 0, fmt.Errorf("store path must be a regular non-reparse-point file")
	}
	return handle, nil
}

func repairStoreACLAtPath(path string) error {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return fmt.Errorf("encode store path for ACL repair: %w", err)
	}
	handle, err := windows.CreateFile(name, windows.READ_CONTROL|windows.WRITE_DAC,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return fmt.Errorf("open store ACL for repair: %w", err)
	}
	defer windows.CloseHandle(handle)
	if err := verifyRegularStoreHandle(handle); err != nil {
		return err
	}
	return setPrivateStoreACL(handle)
}

func openReadOnlyRegularFile(path string) (*os.File, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, fmt.Errorf("encode file path: %w", err)
	}
	handle, err := windows.CreateFile(name, windows.GENERIC_READ,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE,
		nil, windows.OPEN_EXISTING, windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return nil, fmt.Errorf("open file without following reparse points: %w", err)
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &info); err != nil {
		_ = windows.CloseHandle(handle)
		return nil, fmt.Errorf("inspect opened file: %w", err)
	}
	if info.FileAttributes&(windows.FILE_ATTRIBUTE_REPARSE_POINT|windows.FILE_ATTRIBUTE_DIRECTORY) != 0 {
		_ = windows.CloseHandle(handle)
		return nil, fmt.Errorf("path must be a regular non-reparse-point file")
	}
	file := os.NewFile(uintptr(handle), path)
	if file == nil {
		_ = windows.CloseHandle(handle)
		return nil, fmt.Errorf("open returned an invalid file handle")
	}
	return file, nil
}

// secureStoreFile replaces inherited grants with a protected ACL for the
// account running NekoDB. Writable opens secure both newly created and
// existing store files; read-only opens do not change permissions.
func secureStoreFile(file *os.File) error {
	if file == nil {
		return fmt.Errorf("store file handle is unavailable")
	}
	name, err := windows.UTF16PtrFromString(file.Name())
	if err != nil {
		return fmt.Errorf("encode store path for ACL update: %w", err)
	}
	handle, err := windows.CreateFile(name, windows.READ_CONTROL|windows.WRITE_DAC,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return fmt.Errorf("open store security descriptor: %w", err)
	}
	defer windows.CloseHandle(handle)
	if err := verifyRegularStoreHandle(handle); err != nil {
		return err
	}
	return setPrivateStoreACL(handle)
}

func verifyRegularStoreHandle(handle windows.Handle) error {
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &info); err != nil ||
		info.FileAttributes&(windows.FILE_ATTRIBUTE_REPARSE_POINT|windows.FILE_ATTRIBUTE_DIRECTORY) != 0 {
		return fmt.Errorf("store path is not a regular file")
	}
	return nil
}

func setPrivateStoreACL(handle windows.Handle) error {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil || user == nil || user.User.Sid == nil {
		return fmt.Errorf("current Windows user SID is unavailable")
	}
	if err := verifyStoreACL(handle, user.User.Sid); err == nil {
		return nil
	}
	descriptor, err := windows.SecurityDescriptorFromString("D:P(A;;FA;;;" + user.User.Sid.String() + ")")
	if err != nil {
		return fmt.Errorf("create private store DACL: %w", err)
	}
	dacl, _, err := descriptor.DACL()
	if err != nil {
		return fmt.Errorf("read private store DACL: %w", err)
	}
	if dacl == nil {
		return fmt.Errorf("private store DACL is empty")
	}
	if err := windows.SetSecurityInfo(handle, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION,
		nil, nil, dacl, nil); err != nil {
		return fmt.Errorf("apply private store DACL: %w", err)
	}
	if err := verifyStoreACL(handle, user.User.Sid); err != nil {
		return err
	}
	return nil
}

func verifyStoreACL(handle windows.Handle, userSID *windows.SID) error {
	descriptor, err := windows.GetSecurityInfo(handle, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION)
	if err != nil || descriptor == nil {
		return fmt.Errorf("private store DACL is unavailable")
	}
	control, _, err := descriptor.Control()
	if err != nil || control&windows.SE_DACL_PROTECTED == 0 {
		return fmt.Errorf("private store DACL is not protected")
	}
	dacl, _, err := descriptor.DACL()
	if err != nil || dacl == nil || dacl.AceCount != 1 {
		return fmt.Errorf("private store DACL has unexpected access grants")
	}
	var ace *windows.ACCESS_ALLOWED_ACE
	if err := windows.GetAce(dacl, 0, &ace); err != nil || ace == nil ||
		ace.Header.AceType != windows.ACCESS_ALLOWED_ACE_TYPE {
		return fmt.Errorf("private store DACL does not contain one allow grant")
	}
	if ace.Mask != windows.ACCESS_MASK(0x001F01FF) { // SDDL FILE_ALL_ACCESS (FA).
		return fmt.Errorf("private store DACL has unexpected access rights")
	}
	aceSID := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
	if !windows.EqualSid(aceSID, userSID) {
		return fmt.Errorf("private store DACL grants another identity")
	}
	return nil
}
