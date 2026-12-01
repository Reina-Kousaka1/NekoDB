//go:build aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package securefile

import "os"

func checkPrivateFilePermissions(file *os.File) error {
	info, err := file.Stat()
	if err != nil || info.Mode().Perm()&0o077 != 0 {
		return ErrInvalidFile
	}
	return nil
}
