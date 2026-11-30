// Package securefile reads small, bounded configuration files without following
// a final-component symlink or Windows reparse point.
package securefile

import (
	"errors"
	"io"
)

// ErrInvalidFile indicates that a path is not a readable regular file within
// the caller's configured size limit.
var ErrInvalidFile = errors.New("file is not a bounded regular file")

// ErrDestinationExists indicates that a private file already occupies the
// requested destination. Existing files are never replaced.
var ErrDestinationExists = errors.New("destination already exists")

// ErrPublicationUnknown indicates that a private file may have been published
// but its directory durability could not be confirmed.
var ErrPublicationUnknown = errors.New("private file publication durability is unknown")

// ReadBounded reads at most maxBytes from a regular file. It rejects symbolic
// links, non-regular files, and content that exceeds the caller's limit.
func ReadBounded(path string, maxBytes int64) ([]byte, error) {
	if path == "" || maxBytes < 1 || maxBytes == int64(^uint64(0)>>1) {
		return nil, ErrInvalidFile
	}
	file, err := openRegularNoFollow(path)
	if err != nil {
		return nil, ErrInvalidFile
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxBytes {
		return nil, ErrInvalidFile
	}
	data, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil || int64(len(data)) > maxBytes {
		clear(data)
		return nil, ErrInvalidFile
	}
	return data, nil
}
