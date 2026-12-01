//go:build windows

package storage

import (
	"path/filepath"
	"testing"
	"unsafe"

	"golang.org/x/sys/windows"
)

func TestWritableOpenRestrictsStoreACLToCurrentUser(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.wal")
	key := testKey()
	store, err := Open(path, key)
	if err != nil {
		t.Fatal("create store:", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal("close store:", err)
	}

	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil || user == nil || user.User.Sid == nil {
		t.Fatalf("read current Windows user SID: %v", err)
	}
	publicDescriptor, err := windows.SecurityDescriptorFromString("D:(A;;FA;;;" + user.User.Sid.String() + ")(A;;FA;;;WD)")
	if err != nil {
		t.Fatal("create inherited-style test DACL:", err)
	}
	publicDACL, _, err := publicDescriptor.DACL()
	if err != nil || publicDACL == nil {
		t.Fatalf("read test DACL: %v", err)
	}
	if err := windows.SetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION,
		nil, nil, publicDACL, nil); err != nil {
		t.Fatal("install broad synthetic test DACL:", err)
	}
	readOnly, err := OpenReadOnly(path, key)
	if err != nil {
		t.Fatal("read-only open with broad inherited ACL:", err)
	}
	if err := readOnly.Close(); err != nil {
		t.Fatal("close read-only store:", err)
	}
	unchanged, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil || unchanged == nil {
		t.Fatalf("read store DACL after read-only open: %v", err)
	}
	unchangedDACL, _, err := unchanged.DACL()
	if err != nil || unchangedDACL == nil || unchangedDACL.AceCount != 2 {
		t.Fatalf("read-only open changed store ACL: %v", err)
	}

	store, err = Open(path, key)
	if err != nil {
		t.Fatal("reopen store with broad inherited ACL:", err)
	}
	defer store.Close()

	descriptor, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	if err != nil || descriptor == nil {
		t.Fatalf("read secured store DACL: %v", err)
	}
	control, _, err := descriptor.Control()
	if err != nil || control&windows.SE_DACL_PROTECTED == 0 {
		t.Fatalf("store DACL is not protected: %v", err)
	}
	dacl, _, err := descriptor.DACL()
	if err != nil || dacl == nil || dacl.AceCount != 1 {
		t.Fatalf("store DACL has unexpected grants: %v", err)
	}
	var ace *windows.ACCESS_ALLOWED_ACE
	if err := windows.GetAce(dacl, 0, &ace); err != nil || ace == nil || ace.Header.AceType != windows.ACCESS_ALLOWED_ACE_TYPE {
		t.Fatalf("store DACL does not contain one allow grant: %v", err)
	}
	aceSID := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
	if !windows.EqualSid(aceSID, user.User.Sid) {
		t.Fatalf("store DACL grants another identity: %s", descriptor.String())
	}
}
