//go:build !windows && !(aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris)

package securefile

import (
	"errors"
	"os"
)

func checkPrivateFilePermissions(*os.File) error {
	return errors.New("private file permission verification is unsupported on this platform")
}
