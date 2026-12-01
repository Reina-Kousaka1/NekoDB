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
	aceSID := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
	if !windows.EqualSid(aceSID, user.User.Sid) {
		t.Fatalf("private file ACL grants a different identity: %s", descriptor.String())
	}
}
