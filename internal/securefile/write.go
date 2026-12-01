package securefile

import (
	"errors"
	"io"
	"os"
	"path/filepath"
)

const maxPrivateWriteBytes = 1 << 20

// WritePrivateNew durably publishes data in a newly created file with
// restrictive permissions. On Windows it applies a protected ACL for the
// current user before writing any data. It never replaces an existing
// destination. Parent-directory ownership and access remain the caller's
// responsibility.
func WritePrivateNew(path string, data []byte) error {
	if path == "" || len(data) == 0 || len(data) > maxPrivateWriteBytes {
		return ErrInvalidFile
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return ErrInvalidFile
	}
	dir := filepath.Dir(abs)
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return ErrInvalidFile
	}
	temp, err := os.CreateTemp(dir, ".nekodb-private-*")
	if err != nil {
		return ErrInvalidFile
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		return ErrInvalidFile
	}
	if err := restrictPrivateFileACL(tempPath); err != nil {
		_ = temp.Close()
		return ErrInvalidFile
	}
	if err := writeAll(temp, data); err != nil {
		_ = temp.Close()
		return ErrInvalidFile
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return ErrInvalidFile
	}
	if err := temp.Close(); err != nil {
		return ErrInvalidFile
	}
	if err := publishPrivateNoReplace(tempPath, abs); err != nil {
		if errors.Is(err, os.ErrExist) {
			return ErrDestinationExists
		}
		if errors.Is(err, errPrivatePublicationUnknown) {
			return ErrPublicationUnknown
		}
		return ErrInvalidFile
	}
	return nil
}

func writeAll(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := writer.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
