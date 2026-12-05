//go:build windows

package securefile

import (
	"path/filepath"
	"testing"
	"unsafe"

	"golang.org/x/sys/windows"
)

func TestWritePrivateNewRestrictsFileACLToCurrentUser(t *testing.T) {
	path := filepath.Join(t.TempDir(), "private.key")
	if err := WritePrivateNew(path, []byte("synthetic test key")); err != nil {
		t.Fatal("write private file:", err)
	}
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil || user == nil || user.User.Sid == nil {
		t.Fatalf("read current Windows user SID: %v", err)
	}
	descriptor, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil || descriptor == nil {
		t.Fatalf("read private file DACL: %v", err)
	}
	if sddl := descriptor.String(); len(sddl) < 3 || sddl[:3] != "D:P" {
		t.Fatalf("private file DACL is not protected: %s", sddl)
	}
	dacl, _, err := descriptor.DACL()
	if err != nil || dacl == nil || dacl.AceCount != 1 {
		t.Fatalf("private file must contain only one explicit access grant: %v", err)
	}
	var ace *windows.ACCESS_ALLOWED_ACE
	if err := windows.GetAce(dacl, 0, &ace); err != nil || ace == nil {
		t.Fatalf("read private file ACE: %v", err)
	}
	if ace.Header.AceType != windows.ACCESS_ALLOWED_ACE_TYPE {
		t.Fatalf("private file ACE type=%d, want allow", ace.Header.AceType)
	}
	if ace.Mask != windows.ACCESS_MASK(0x001F01FF) {
		t.Fatalf("private file ACL rights=%#x, want FILE_ALL_ACCESS", ace.Mask)
	}
	aceSID := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
	if !windows.EqualSid(aceSID, user.User.Sid) {
		t.Fatalf("private file ACL grants a different identity: %s", descriptor.String())
	}
}

func TestWindowsFileCreationCanApplyProtectedDACL(t *testing.T) {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil || user == nil || user.User.Sid == nil {
		t.Fatalf("read current Windows user SID: %v", err)
	}
	descriptor, err := windows.SecurityDescriptorFromString("D:P(A;;FA;;;" + user.User.Sid.String() + ")")
	if err != nil {
		t.Fatal("create synthetic private DACL:", err)
	}
	name, err := windows.UTF16PtrFromString(filepath.Join(t.TempDir(), "created-private.key"))
	if err != nil {
		t.Fatal("encode synthetic key path:", err)
	}
	attributes := &windows.SecurityAttributes{Length: uint32(unsafe.Sizeof(windows.SecurityAttributes{})),
		SecurityDescriptor: descriptor}
	handle, err := windows.CreateFile(name, windows.GENERIC_READ|windows.GENERIC_WRITE|windows.READ_CONTROL,
		windows.FILE_SHARE_READ, attributes, windows.CREATE_NEW, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal("create synthetic key with protected DACL:", err)
	}
	defer windows.CloseHandle(handle)
	actual, err := windows.GetSecurityInfo(handle, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil || actual == nil {
		t.Fatalf("read created file DACL: %v", err)
	}
	control, _, err := actual.Control()
	if err != nil || control&windows.SE_DACL_PROTECTED == 0 {
		t.Fatalf("creation-time protected DACL missing: %s (%v)", actual.String(), err)
	}
}
