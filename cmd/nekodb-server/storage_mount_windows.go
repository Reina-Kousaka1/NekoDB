package main

import (
	"strings"

	"golang.org/x/sys/windows"
)

func detectMount(path string) (mountClass, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return mountUnknown, err
	}
	volume := make([]uint16, 32768)
	if err := windows.GetVolumePathName(name, &volume[0], uint32(len(volume))); err != nil {
		return mountUnknown, err
	}
	switch windows.GetDriveType(&volume[0]) {
	case windows.DRIVE_REMOTE:
		return mountNetwork, nil
	case windows.DRIVE_FIXED:
		var fileSystem [32]uint16
		if err := windows.GetVolumeInformation(&volume[0], nil, 0, nil, nil, nil, &fileSystem[0], uint32(len(fileSystem))); err != nil {
			return mountUnknown, err
		}
		switch strings.ToUpper(windows.UTF16ToString(fileSystem[:])) {
		case "NTFS", "REFS":
			return mountLocal, nil
		}
	}
	return mountUnknown, nil
}
