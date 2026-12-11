package main

import "testing"

func TestLinuxFilesystemClassification(t *testing.T) {
	for name, fixture := range map[string]struct {
		magic uint32
		want  mountClass
	}{
		"ext":     {0xef53, mountLocal},
		"nfs":     {0x6969, mountNetwork},
		"cifs":    {0xff534d42, mountNetwork},
		"smb2":    {0xfe534d42, mountNetwork},
		"overlay": {0x794c7630, mountUnknown},
		"fuse":    {0x65735546, mountUnknown},
		"tmpfs":   {0x01021994, mountUnknown},
	} {
		t.Run(name, func(t *testing.T) {
			if got := classifyLinuxFilesystem(fixture.magic); got != fixture.want {
				t.Fatalf("class=%v, want %v", got, fixture.want)
			}
		})
	}
}
