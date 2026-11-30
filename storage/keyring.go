package storage

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

var ErrUnknownKeyID = errors.New("NekoDB key ID is not present in the configured keyring")

const maxKeyringEntries = 64

// Keyring is an immutable in-memory set of 32-byte master keys. Key material
// is copied on construction and is never formatted or logged by this package.
// The legacy key ID is required only to open stores that predate key IDs.
type Keyring struct {
	activeID string
	legacyID string
	keys     map[string][32]byte
}

// NewKeyring validates and copies keys. IDs are limited to ASCII letters,
// digits, dot, underscore and hyphen so the authenticated on-disk field has a
// canonical representation.
func NewKeyring(activeID string, keys map[string][]byte, legacyID string) (*Keyring, error) {
	if !validKeyID(activeID) || (legacyID != "" && !validKeyID(legacyID)) || len(keys) == 0 || len(keys) > maxKeyringEntries {
		return nil, ErrInvalidKey
	}
	copyKeys := make(map[string][32]byte, len(keys))
	for id, key := range keys {
		if !validKeyID(id) || len(key) != 32 {
			return nil, ErrInvalidKey
		}
		var fixed [32]byte
		copy(fixed[:], key)
		copyKeys[id] = fixed
	}
	if _, ok := copyKeys[activeID]; !ok {
		return nil, ErrUnknownKeyID
	}
	if legacyID != "" {
		if _, ok := copyKeys[legacyID]; !ok {
			return nil, ErrUnknownKeyID
		}
	}
	return &Keyring{activeID: activeID, legacyID: legacyID, keys: copyKeys}, nil
}

// ActiveKeyID reports the ID used when a new store is created.
func (k *Keyring) ActiveKeyID() string {
	if k == nil {
		return ""
	}
	return k.activeID
}

// KeyForID returns a caller-owned copy of a configured key. The caller should
// clear the returned bytes after the operation that needs them completes.
func (k *Keyring) KeyForID(id string) ([]byte, error) {
	if k == nil || !validKeyID(id) {
		return nil, ErrUnknownKeyID
	}
	key, ok := k.keys[id]
	if !ok {
		return nil, ErrUnknownKeyID
	}
	result := make([]byte, len(key))
	copy(result, key[:])
	return result, nil
}

func (k *Keyring) keyForStore(file *os.File) ([]byte, error) {
	if k == nil || file == nil {
		return nil, ErrInvalidKey
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek NekoDB header: %w", err)
	}
	var fixed [10]byte
	if _, err := io.ReadFull(file, fixed[:]); err != nil || string(fixed[:8]) != string(fileMagic[:]) {
		return nil, ErrCorrupt
	}
	version := binary.BigEndian.Uint16(fixed[8:])
	var id string
	if version == keyIDFormatVersion || version == keyIDCheckpointVersion {
		core := make([]byte, keyIDHeaderCoreSize)
		copy(core, fixed[:])
		if _, err := io.ReadFull(file, core[len(fixed):]); err != nil {
			return nil, ErrCorrupt
		}
		parsed, err := parseKeyIDHeader(core)
		if err != nil {
			return nil, err
		}
		id = parsed
	} else if version == formatVersion || version == legacyCheckpointVersion || version == checkpointVersion {
		id = k.legacyID
		if id == "" {
			return nil, ErrUnknownKeyID
		}
	} else {
		return nil, ErrCorrupt
	}
	key, ok := k.keys[id]
	if !ok {
		return nil, ErrUnknownKeyID
	}
	result := make([]byte, len(key))
	copy(result, key[:])
	return result, nil
}

func validKeyID(id string) bool {
	if len(id) == 0 || len(id) > maxKeyIDBytes || strings.TrimSpace(id) != id {
		return false
	}
	for _, ch := range []byte(id) {
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
			(ch >= '0' && ch <= '9') || ch == '.' || ch == '_' || ch == '-' {
			continue
		}
		return false
	}
	return true
}

func parseKeyIDHeader(core []byte) (string, error) {
	if len(core) != keyIDHeaderCoreSize {
		return "", ErrCorrupt
	}
	length := int(core[headerCoreSize])
	if length == 0 || length > maxKeyIDBytes {
		return "", ErrCorrupt
	}
	idBytes := core[headerCoreSize+1 : headerCoreSize+1+length]
	for _, b := range core[headerCoreSize+1+length:] {
		if b != 0 {
			return "", ErrCorrupt
		}
	}
	id := string(idBytes)
	if !validKeyID(id) {
		return "", ErrCorrupt
	}
	return id, nil
}

func makeStoreHeaderWithKeyID(masterKey []byte, dbID [16]byte, version uint16, keyID string) ([]byte, error) {
	if len(masterKey) != 32 || !validKeyID(keyID) || (version != keyIDFormatVersion && version != keyIDCheckpointVersion) {
		return nil, ErrInvalidKey
	}
	core := make([]byte, keyIDHeaderCoreSize)
	copy(core[:8], fileMagic[:])
	binary.BigEndian.PutUint16(core[8:10], version)
	copy(core[10:headerCoreSize], dbID[:])
	core[headerCoreSize] = byte(len(keyID))
	copy(core[headerCoreSize+1:], keyID)
	key, err := deriveKey(masterKey, dbID[:], formatKeyInfo(version, "header-auth"), sha256.Size)
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(core)
	return append(core, mac.Sum(nil)...), nil
}
