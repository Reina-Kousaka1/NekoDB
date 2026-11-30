package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	defaultBackupInterval = 24 * time.Hour
	defaultBackupRetain   = 2
	minBackupInterval     = time.Hour
	maxBackupInterval     = 365 * 24 * time.Hour
)

type backupScheduleConfig struct {
	directory string
	keyFile   string
	interval  time.Duration
	retain    int
}

func loadBackupSchedule(dataPath, keyFile string) (backupScheduleConfig, error) {
	var cfg backupScheduleConfig
	directory := strings.TrimSpace(os.Getenv("NEKODB_BACKUP_DIRECTORY"))
	intervalText := strings.TrimSpace(os.Getenv("NEKODB_BACKUP_INTERVAL"))
	retainText := strings.TrimSpace(os.Getenv("NEKODB_BACKUP_RETAIN"))
	if directory == "" {
		if intervalText != "" || retainText != "" {
			return cfg, errors.New("backup interval and retention require a configured backup directory")
		}
		return cfg, nil
	}
	if !filepath.IsAbs(directory) || !filepath.IsAbs(dataPath) || !filepath.IsAbs(keyFile) {
		return cfg, errors.New("scheduled backup paths must be absolute")
	}
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return cfg, errors.New("scheduled backup directory must already exist and must not be a symlink")
	}
	interval := defaultBackupInterval
	if intervalText != "" {
		interval, err = time.ParseDuration(intervalText)
		if err != nil || interval < minBackupInterval || interval > maxBackupInterval {
			return cfg, errors.New("scheduled backup interval must be between one hour and 365 days")
		}
	}
	retain := defaultBackupRetain
	if retainText != "" {
		retain, err = strconv.Atoi(retainText)
		if err != nil || retain < 2 || retain > 32 {
			return cfg, errors.New("scheduled backup retention must be between 2 and 32 generations")
		}
	}
	return backupScheduleConfig{directory: directory, keyFile: keyFile, interval: interval, retain: retain}, nil
}

func runBackupSchedule(ctx context.Context, interval time.Duration, logger *slog.Logger, create func() error) {
	if ctx == nil || interval <= 0 || create == nil {
		return
	}
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(os.Stdout, nil))
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if ctx.Err() != nil {
				return
			}
			if err := create(); err != nil {
				logger.Error("scheduled compact backup failed", "error_type", fmt.Sprintf("%T", err))
			}
			timer.Reset(interval)
		}
	}
}

func createScheduledBackup(store *storage.Store, cfg backupScheduleConfig, logger *slog.Logger) func() error {
	return func() error {
		masterKey, err := securefile.ReadBounded(cfg.keyFile, 32)
		if err != nil || len(masterKey) != 32 {
			clear(masterKey)
			return errors.New("configured backup key is unavailable")
		}
		defer clear(masterKey)
		result, err := store.CreateBackupGeneration(cfg.directory, masterKey, cfg.retain)
		if err != nil {
			return err
		}
		if logger != nil {
			logger.Info("scheduled compact backup published", "backup_id", result.Created.BackupID,
				"sequence", result.Created.Sequence, "generations", result.GenerationCount,
				"removed_generations", result.Removed, "retained_bytes", result.TotalBytes)
		}
		return nil
	}
}
