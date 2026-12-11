package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/internal/keyconfig"
	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
	"github.com/Reina-Kousaka1/NekoDB/pawprints"
	"github.com/Reina-Kousaka1/NekoDB/server"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	maxPolicyFile            = 64 << 10
	maxRevocationFile        = 1 << 20
	maxConfiguredRevocations = 10000
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("NekoDB server stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	reloadSignals, stopReloadSignals := tlsReloadSignals()
	defer stopReloadSignals()
	return runContextWithTLSReload(logger, ctx, reloadSignals)
}

func runContext(logger *slog.Logger, ctx context.Context) error {
	return runContextWithTLSReload(logger, ctx, nil)
}

func runContextWithTLSReload(logger *slog.Logger, ctx context.Context, reloadSignals <-chan os.Signal) error {
	if logger == nil || ctx == nil {
		return errors.New("NekoDB logger and process context are required")
	}
	cfg, dataPath, keyMaterial, err := loadConfig()
	if err != nil {
		return err
	}
	principalPolicyPath := os.Getenv("NEKODB_PRINCIPALS_FILE")
	defer clear(keyMaterial.masterKey)
	backupConfig, err := loadBackupSchedule(dataPath, keyMaterial.keyFile)
	if err != nil {
		return err
	}
	if err := checkStorageMount(dataPath, logger); err != nil {
		return err
	}
	store, err := keyMaterial.open(dataPath)
	if err != nil {
		return errors.New("unable to open NekoDB storage")
	}
	if backupConfig.directory != "" && keyMaterial.keyring != nil {
		backupKey, keyErr := keyMaterial.keyForStore(store)
		if keyErr != nil {
			_ = store.Close()
			return errors.New("unable to select the authenticated store key for scheduled backups")
		}
		backupConfig.masterKey = backupKey
		backupConfig.keyring = keyMaterial.keyring
		backupConfig.legacyKeyID = keyMaterial.legacyID
		defer clear(backupConfig.masterKey)
	}
	if backupConfig.compactThreshold > 0 {
		stats, statsErr := store.Stats()
		if statsErr != nil || validateCompactThreshold(backupConfig.compactThreshold, stats) != nil {
			_ = store.Close()
			return errors.New("configured WAL compaction threshold is invalid for the active store")
		}
	}
	defer store.Close()
	logs := pawprints.NewWriter(filepath.Join(filepath.Dir(dataPath), "pawprints.db"), pawprints.DefaultConfig())
	defer logs.Close()
	if !logs.Available() {
		logger.Warn("Pawprints sidecar unavailable; primary database continues without error persistence")
	}
	backupContext, stopBackups := context.WithCancel(ctx)
	backupDone := make(chan struct{})
	if backupConfig.directory == "" {
		close(backupDone)
	} else {
		go func() {
			defer close(backupDone)
			runBackupSchedule(backupContext, backupConfig.interval, logger,
				createScheduledBackup(store, backupConfig, logger))
		}()
	}
	defer func() {
		stopBackups()
		<-backupDone
	}()

	service, err := server.New(cfg, store)
	if err != nil {
		return err
	}
	service.SetErrorReporter(func(code string) {
		event, eventErr := pawprints.NewEvent(pawprints.SeverityError, code, "database", "protocol")
		if eventErr == nil {
			logs.TryReport(event)
		}
	})
	listener, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		return errors.New("unable to bind NekoDB listener")
	}
	serveResult := make(chan error, 1)
	go func() { serveResult <- service.Serve(listener) }()
	logger.Info("NekoDB protocol v1 listening", "address", listener.Addr().String(), "tls", "1.3")

	for {
		select {
		case err := <-serveResult:
			return err
		case <-ctx.Done():
			goto shutdown
		case _, ok := <-reloadSignals:
			if !ok {
				reloadSignals = nil
				continue
			}
			principals, policyErr := loadPrincipals(principalPolicyPath)
			if policyErr == nil {
				policyErr = service.ReloadPrincipals(principals)
			}
			if policyErr != nil {
				logger.Error("NekoDB principal policy reload rejected", "error", policyErr.Error())
				continue
			}
			logger.Info("NekoDB principal policy reloaded")
			revokedSerials, err := loadRevokedClientSerials()
			if err == nil {
				err = service.ReloadTLS(cfg.ServerCertFile, cfg.ServerKeyFile, cfg.ClientCAFile, revokedSerials)
			}
			if err != nil {
				logger.Error("NekoDB TLS reload rejected", "error", err.Error())
				continue
			}
			logger.Info("NekoDB TLS identity, trust policy, and principal policy reloaded")
		}
	}

shutdown:
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	shutdownErr := service.Shutdown(shutdownCtx)
	serveErr := <-serveResult
	if shutdownErr != nil || serveErr != nil {
		return errors.Join(shutdownErr, serveErr)
	}
	return nil
}

type storageKeyMaterial struct {
	masterKey []byte
	keyring   *storage.Keyring
	keyFile   string
	legacyID  string
}

func (m storageKeyMaterial) open(path string) (*storage.Store, error) {
	if m.keyring != nil {
		return storage.OpenWithKeyring(path, m.keyring)
	}
	return storage.Open(path, m.masterKey)
}

func (m storageKeyMaterial) keyForStore(store *storage.Store) ([]byte, error) {
	if m.keyring == nil || store == nil {
		return nil, storage.ErrInvalidKey
	}
	id := store.KeyID()
	if id == "" {
		id = m.legacyID
	}
	return m.keyring.KeyForID(id)
}

func loadConfig() (server.Config, string, storageKeyMaterial, error) {
	cfg := server.DefaultConfig()
	if value := os.Getenv("NEKODB_LISTEN_ADDRESS"); value != "" {
		cfg.Address = value
	}
	allowRemote := os.Getenv("NEKODB_ALLOW_NON_LOOPBACK")
	if allowRemote != "" && allowRemote != "true" && allowRemote != "false" {
		return cfg, "", storageKeyMaterial{}, errors.New("invalid non-loopback binding configuration")
	}
	cfg.AllowNonLoopback = allowRemote == "true"
	cfg.ServerCertFile = os.Getenv("NEKODB_SERVER_CERT_FILE")
	cfg.ServerKeyFile = os.Getenv("NEKODB_SERVER_KEY_FILE")
	cfg.ClientCAFile = os.Getenv("NEKODB_CLIENT_CA_FILE")
	for _, path := range []string{cfg.ServerCertFile, cfg.ServerKeyFile, cfg.ClientCAFile} {
		if !filepath.IsAbs(path) {
			return cfg, "", storageKeyMaterial{}, errors.New("TLS certificate paths must be absolute")
		}
	}
	if value := os.Getenv("NEKODB_MAX_CONNECTIONS"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return cfg, "", storageKeyMaterial{}, errors.New("invalid connection limit")
		}
		cfg.MaxConnections = parsed
	}
	if value := os.Getenv("NEKODB_REQUESTS_PER_MINUTE"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return cfg, "", storageKeyMaterial{}, errors.New("invalid request rate limit")
		}
		cfg.RequestsPerMinute = parsed
	}
	if value := os.Getenv("NEKODB_DAILY_REWARD"); value != "" {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil || parsed <= 0 {
			return cfg, "", storageKeyMaterial{}, errors.New("invalid daily reward configuration")
		}
		cfg.DailyReward = parsed
	}
	if value := os.Getenv("NEKODB_DAILY_COOLDOWN"); value != "" {
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed < time.Millisecond || parsed > 365*24*time.Hour {
			return cfg, "", storageKeyMaterial{}, errors.New("invalid daily cooldown configuration")
		}
		cfg.DailyCooldown = parsed
	}
	revokedSerials, err := loadRevokedClientSerials()
	if err != nil {
		return cfg, "", storageKeyMaterial{}, err
	}
	cfg.RevokedClientSerials = revokedSerials
	policyPath := os.Getenv("NEKODB_PRINCIPALS_FILE")
	if !filepath.IsAbs(policyPath) {
		return cfg, "", storageKeyMaterial{}, errors.New("principal policy path must be absolute")
	}
	principals, err := loadPrincipals(policyPath)
	if err != nil {
		return cfg, "", storageKeyMaterial{}, err
	}
	cfg.Principals = principals
	dataPath := os.Getenv("NEKODB_DATA_FILE")
	if !filepath.IsAbs(dataPath) {
		return cfg, "", storageKeyMaterial{}, errors.New("database data path must be absolute")
	}
	keyPath := os.Getenv("NEKODB_MASTER_KEY_FILE")
	keyringDirectory := os.Getenv("NEKODB_KEYRING_DIRECTORY")
	activeKeyID := os.Getenv("NEKODB_ACTIVE_KEY_ID")
	legacyKeyID := os.Getenv("NEKODB_LEGACY_KEY_ID")
	if keyringDirectory != "" {
		if keyPath != "" || !filepath.IsAbs(keyringDirectory) || activeKeyID == "" ||
			strings.TrimSpace(activeKeyID) != activeKeyID || strings.TrimSpace(legacyKeyID) != legacyKeyID {
			return cfg, "", storageKeyMaterial{}, errors.New("keyring mode requires an absolute keyring directory, an active key ID, and no single-key file")
		}
		keyring, keyErr := keyconfig.Load(keyringDirectory, activeKeyID, legacyKeyID)
		if keyErr != nil {
			return cfg, "", storageKeyMaterial{}, errors.New("NekoDB keyring is missing or invalid")
		}
		return cfg, dataPath, storageKeyMaterial{keyring: keyring, legacyID: legacyKeyID}, nil
	}
	if activeKeyID != "" || legacyKeyID != "" {
		return cfg, "", storageKeyMaterial{}, errors.New("key IDs require NEKODB_KEYRING_DIRECTORY")
	}
	if !filepath.IsAbs(keyPath) {
		return cfg, "", storageKeyMaterial{}, errors.New("master key file path must be absolute")
	}
	masterKey, err := securefile.ReadPrivate(keyPath, 32)
	if err != nil || len(masterKey) != 32 {
		clear(masterKey)
		return cfg, "", storageKeyMaterial{}, errors.New("master key file is missing or invalid")
	}
	return cfg, dataPath, storageKeyMaterial{masterKey: masterKey, keyFile: keyPath}, nil
}

func loadRevokedClientSerials() ([]string, error) {
	configured := os.Getenv("NEKODB_REVOKED_CLIENT_SERIALS")
	path := os.Getenv("NEKODB_REVOKED_CLIENT_SERIALS_FILE")
	if configured != "" && path != "" {
		return nil, errors.New("configure revoked client serials using either a value or a file")
	}
	var raw []byte
	if path != "" {
		if !filepath.IsAbs(path) {
			return nil, errors.New("revoked client serial file path must be absolute")
		}
		data, err := securefile.ReadBounded(path, maxRevocationFile)
		if err != nil {
			return nil, errors.New("revoked client serial file is unreadable or exceeds its size limit")
		}
		raw = data
		defer clear(raw)
	} else {
		if len(configured) > maxRevocationFile {
			return nil, errors.New("revoked client serial list exceeds its size limit")
		}
		raw = []byte(configured)
	}
	if len(raw) == 0 {
		return nil, nil
	}
	separator := ","
	if path != "" {
		separator = "\n"
	}
	parts := strings.Split(string(raw), separator)
	serials := make([]string, 0, len(parts))
	for _, part := range parts {
		serial := strings.TrimSpace(part)
		if serial == "" {
			if path == "" {
				return nil, errors.New("invalid revoked certificate serial list")
			}
			continue
		}
		serials = append(serials, serial)
		if len(serials) > maxConfiguredRevocations {
			return nil, errors.New("revoked client serial list exceeds its item limit")
		}
	}
	return serials, nil
}

func loadPrincipals(path string) (map[string]server.Principal, error) {
	data, err := securefile.ReadBounded(path, maxPolicyFile)
	if err != nil {
		return nil, errors.New("principal policy is unreadable or exceeds its size limit")
	}
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	var principals map[string]server.Principal
	if decoder.Decode(&principals) != nil || principals == nil || decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("principal policy is invalid")
	}
	return principals, nil
}
