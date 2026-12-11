package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
)

type mountClass uint8

const (
	mountUnknown mountClass = iota
	mountLocal
	mountNetwork
)

const allowUnknownStorageEnv = "NEKODB_ALLOW_UNKNOWN_STORAGE"

func checkStorageMount(dataPath string, logger *slog.Logger) error {
	allow := os.Getenv(allowUnknownStorageEnv)
	if allow != "" && allow != "true" && allow != "false" {
		return fmt.Errorf("%s must be true or false", allowUnknownStorageEnv)
	}
	overridden, err := validateStorageMount(dataPath, allow == "true", detectMount)
	if err != nil {
		return err
	}
	if overridden {
		logger.Warn("Unclassified NekoDB storage explicitly allowed; local locking and durability are operator responsibilities")
	}
	return nil
}

// Validate both the directory (temporary generations are published there) and
// existing storage files (which may be on distinct bind mounts). No write is
// performed. This is a startup guard, not a defense against concurrent remounts.
func validateStorageMount(dataPath string, allowUnknown bool, detect func(string) (mountClass, error)) (bool, error) {
	abs, err := filepath.Abs(dataPath)
	if err != nil {
		return false, errors.New("unable to resolve NekoDB storage path")
	}
	dir := filepath.Dir(abs)
	sidecar := filepath.Join(dir, "pawprints.db")
	seen := map[string]bool{}
	unknown := false
	for _, path := range []string{dir, abs, abs + ".lock", sidecar, sidecar + "-wal", sidecar + "-shm"} {
		existing, err := existingStorageAncestor(path)
		if err != nil {
			return false, errors.New("unable to inspect NekoDB storage path")
		}
		if seen[existing] {
			continue
		}
		seen[existing] = true
		class, err := detect(existing)
		if err != nil {
			return false, errors.New("unable to determine NekoDB storage filesystem")
		}
		switch class {
		case mountLocal:
		case mountNetwork:
			return false, errors.New("NekoDB cannot start on detected network storage; use a local filesystem")
		default:
			unknown = true
		}
	}
	if unknown && !allowUnknown {
		return false, fmt.Errorf("NekoDB storage is not a recognized local filesystem; use local storage or set %s=true only after verifying the mount", allowUnknownStorageEnv)
	}
	return unknown, nil
}

func existingStorageAncestor(path string) (string, error) {
	for {
		_, err := os.Lstat(path)
		if err == nil {
			// Don't treat a broken symlink as a missing path and walk past it.
			return filepath.EvalSymlinks(path)
		}
		parent := filepath.Dir(path)
		if !errors.Is(err, os.ErrNotExist) || parent == path {
			return "", err
		}
		path = parent
	}
}
