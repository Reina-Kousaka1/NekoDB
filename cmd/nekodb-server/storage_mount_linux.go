package main

import "golang.org/x/sys/unix"

func detectMount(path string) (mountClass, error) {
	var stats unix.Statfs_t
	if err := unix.Statfs(path, &stats); err != nil {
		return mountUnknown, err
	}
	return classifyLinuxFilesystem(uint32(stats.Type)), nil
}

func classifyLinuxFilesystem(kind uint32) mountClass {
	switch kind {
	case 0x6969, 0x517b, 0xff534d42, 0xfe534d42: // NFS, SMB, CIFS, SMB2
		return mountNetwork
	case 0xef53, 0x58465342, 0x9123683e, 0x2fc12fc1, 0xf2f52010: // ext*, XFS, Btrfs, ZFS, F2FS
		return mountLocal
	default: // Including FUSE, overlayfs and tmpfs.
		return mountUnknown
	}
}
