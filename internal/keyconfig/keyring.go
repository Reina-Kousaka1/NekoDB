// Package keyconfig loads a bounded NekoDB keyring from protected key files.
package keyconfig

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const maxEntries = 64

// Load reads files named <key-id>.key from an existing, non-symlink directory.
// It never returns key material; storage.Keyring owns private copies.
func Load(directory, activeID, legacyID string) (*storage.Keyring, error) {
	if !filepath.IsAbs(directory) || strings.TrimSpace(activeID) != activeID || activeID == "" ||
		strings.TrimSpace(legacyID) != legacyID {
		return nil, errors.New("invalid keyring configuration")
	}
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("keyring path must be an existing non-symlink directory")
	}
	entries, err := os.ReadDir(directory)
	if err != nil || len(entries) == 0 || len(entries) > maxEntries {
		return nil, errors.New("keyring directory is unreadable or exceeds its entry limit")
	}
	keys := make(map[string][]byte, len(entries))
	defer func() {
		for _, key := range keys {
			clear(key)
		}
	}()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".key") {
			continue
		}
		id := strings.TrimSuffix(name, ".key")
		if id == "" {
			return nil, errors.New("keyring contains an invalid key filename")
		}
		if _, duplicate := keys[id]; duplicate {
			return nil, errors.New("keyring contains a duplicate key ID")
		}
		key, readErr := securefile.ReadPrivate(filepath.Join(directory, name), 32)
		if readErr != nil || len(key) != 32 {
			clear(key)
			return nil, errors.New("keyring contains a missing or invalid key file")
		}
		keys[id] = key
	}
	ring, err := storage.NewKeyring(activeID, keys, legacyID)
	if err != nil {
		return nil, errors.New("keyring IDs or key material are invalid")
	}
	return ring, nil
}
