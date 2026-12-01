package storage

// FilesystemAvailableBytes reports the free space available to the current
// account for a directory. The boolean is false when the platform or
// filesystem cannot provide a reliable value. It is an informational reading;
// callers must still handle a later write failing because space changed.
func FilesystemAvailableBytes(directory string) (uint64, bool) {
	if directory == "" {
		return 0, false
	}
	return filesystemAvailableBytes(directory)
}
