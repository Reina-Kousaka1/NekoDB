//go:build windows

package storage

import "golang.org/x/sys/windows"

func filesystemAvailableBytes(directory string) (uint64, bool) {
	path, err := windows.UTF16PtrFromString(directory)
	if err != nil {
		return 0, false
	}
	var available, total, free uint64
	if err := windows.GetDiskFreeSpaceEx(path, &available, &total, &free); err != nil {
		return 0, false
	}
	return available, true
}
