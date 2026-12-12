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
	minCompactThreshold   = 1 << 20
	maxCompactThreshold   = 256 << 20
)

type backupScheduleConfig struct {
	directory        string
	keyFile          string
	masterKey        []byte
	keyring          *storage.Keyring
	legacyKeyID      string
	interval         time.Duration
	retain           int
	compactThreshold int64
}

func loadBackupSchedule(dataPath, keyFile string) (backupScheduleConfig, error) {
	var cfg backupScheduleConfig
	directory := strings.TrimSpace(os.Getenv("NEKODB_BACKUP_DIRECTORY"))
	intervalText := strings.TrimSpace(os.Getenv("NEKODB_BACKUP_INTERVAL"))
	retainText := strings.TrimSpace(os.Getenv("NEKODB_BACKUP_RETAIN"))
	compactText := strings.TrimSpace(os.Getenv("NEKODB_WAL_COMPACT_THRESHOLD_BYTES"))
	if directory == "" {
		if intervalText != "" || retainText != "" || compactText != "" {
			return cfg, errors.New("backup interval, retention, and WAL compaction require a configured backup directory")
		}
		return cfg, nil
	}
	if !filepath.IsAbs(directory) || !filepath.IsAbs(dataPath) || (keyFile != "" && !filepath.IsAbs(keyFile)) {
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
	var compactThreshold int64
	if compactText != "" {
		compactThreshold, err = strconv.ParseInt(compactText, 10, 64)
		if err != nil || compactThreshold < minCompactThreshold || compactThreshold > maxCompactThreshold {
			return cfg, errors.New("WAL compaction threshold must be between 1 MiB and 256 MiB")
		}
	}
	return backupScheduleConfig{directory: directory, keyFile: keyFile, interval: interval, retain: retain,
		compactThreshold: compactThreshold}, nil
}

func runBackupSchedule(ctx context.Context, interval time.Duration, logger *slog.Logger, create func() error) {
	runBackupScheduleWithRetryDelays(ctx, interval, []time.Duration{time.Minute, 5 * time.Minute}, logger, create)
}

func runBackupScheduleWithRetryDelays(ctx context.Context, interval time.Duration, retryDelays []time.Duration,
	logger *slog.Logger, create func() error) {
	if ctx == nil || interval <= 0 || create == nil {
		return
	}
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(os.Stdout, nil))
	}
	for {
		if ctx.Err() != nil {
			return
		}
		for attempt := 1; ; attempt++ {
			if err := create(); err != nil {
				if attempt > len(retryDelays) {
					logger.Error("scheduled compact backup failed after bounded retries",
						"attempts", attempt, "error_type", fmt.Sprintf("%T", err))
					break
				}
				logger.Error("scheduled compact backup failed; retry scheduled",
					"attempt", attempt, "error_type", fmt.Sprintf("%T", err))
				timer := time.NewTimer(retryDelays[attempt-1])
				select {
				case <-ctx.Done():
					if !timer.Stop() {
						<-timer.C
					}
					return
				case <-timer.C:
				}
				continue
			}
			break
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return
		case <-timer.C:
		}
	}
}

func validateCompactThreshold(threshold int64, stats storage.Stats) error {
	if threshold > 0 && (stats.MaxWALBytes <= 0 || threshold >= stats.MaxWALBytes) {
		return errors.New("WAL compaction threshold must be below the active store's WAL capacity")
	}
	return nil
}

func createScheduledBackup(store *storage.Store, cfg backupScheduleConfig, logger *slog.Logger) func() error {
	return func() error {
		masterKey := append([]byte(nil), cfg.masterKey...)
		if len(masterKey) == 0 {
			var err error
			masterKey, err = securefile.ReadPrivate(cfg.keyFile, 32)
			if err != nil || len(masterKey) != 32 {
				clear(masterKey)
				return errors.New("configured backup key is unavailable")
			}
		} else if len(masterKey) != 32 {
			clear(masterKey)
			return errors.New("configured backup key is unavailable")
		}
		defer clear(masterKey)
		var result storage.BackupSetInfo
		var err error
		if cfg.keyring != nil {
			result, err = store.CreateBackupGenerationWithKeyring(
				cfg.directory, masterKey, cfg.keyring, cfg.legacyKeyID, cfg.retain)
		} else {
			result, err = store.CreateBackupGeneration(cfg.directory, masterKey, cfg.retain)
		}
		if err != nil {
			return err
		}
		if logger != nil {
			logger.Info("scheduled compact backup published", "backup_id", result.Created.BackupID,
				"sequence", result.Created.Sequence, "generations", result.GenerationCount,
				"removed_generations", result.Removed, "retained_bytes", result.TotalBytes)
		}
		stats, err := store.Stats()
		if err != nil {
			if logger != nil {
				logger.Error("backup published but active WAL statistics are unavailable", "backup_id", result.Created.BackupID,
					"error_type", fmt.Sprintf("%T", err))
			}
			return nil
		}
		threshold := cfg.compactThreshold
		if threshold == 0 {
			threshold = stats.MaxWALBytes / 2
		}
		if threshold > 0 && stats.WALBytes >= threshold {
			checkpoint, compactErr := store.Compact(masterKey)
			if compactErr != nil {
				if logger != nil {
					logger.Error("scheduled active WAL compaction failed", "error_type", fmt.Sprintf("%T", compactErr),
						"backup_id", result.Created.BackupID)
				}
				return nil
			}
			compactedStats, statsErr := store.Stats()
			if logger != nil {
				logScheduledCompaction(logger, result.Created.BackupID, checkpoint, stats.WALBytes, compactedStats, statsErr)
			}
		}
		return nil
	}
}

func logScheduledCompaction(logger *slog.Logger, backupID string, checkpoint storage.CheckpointInfo,
	walBytesBefore int64, observed storage.Stats, statsErr error) {
	// Compact has already verified and reopened the replacement. Stats is
	// sampled after Compact releases the store lock: new commits can advance
	// the sequence and append WAL bytes before this observation.
	if statsErr != nil || observed.Sequence < checkpoint.Sequence ||
		(observed.Sequence == checkpoint.Sequence && observed.WALBytes != 0) {
		logger.Error("scheduled active WAL compaction verification failed", "backup_id", backupID,
			"sequence", checkpoint.Sequence, "observed_sequence", observed.Sequence)
		return
	}
	logger.Info("active WAL compacted after verified backup", "backup_id", backupID,
		"sequence", checkpoint.Sequence, "observed_sequence", observed.Sequence,
		"wal_bytes_before", walBytesBefore, "wal_bytes_after", observed.WALBytes)
}
