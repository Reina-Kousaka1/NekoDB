//go:build !linux && !windows

package storage

func filesystemAvailableBytes(string) (uint64, bool) { return 0, false }
