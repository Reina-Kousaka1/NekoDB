//go:build linux

package storage

import (
	"math"

	"golang.org/x/sys/unix"
)

func filesystemAvailableBytes(directory string) (uint64, bool) {
	var stat unix.Statfs_t
	if err := unix.Statfs(directory, &stat); err != nil || stat.Bsize <= 0 {
		return 0, false
	}
	blockSize := uint64(stat.Bsize)
	if stat.Bavail > math.MaxUint64/blockSize {
		return 0, false
	}
	return stat.Bavail * blockSize, true
}
