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

	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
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
	cfg, dataPath, masterKey, err := loadConfig()
	if err != nil {
		return err
	}
	backupConfig, err := loadBackupSchedule(dataPath, os.Getenv("NEKODB_MASTER_KEY_FILE"))
	if err != nil {
		clear(masterKey)
		return err
	}
	store, err := storage.Open(dataPath, masterKey)
	clear(masterKey)
	if err != nil {
		return errors.New("unable to open NekoDB storage")
	}
	if backupConfig.compactThreshold > 0 {
		stats, statsErr := store.Stats()
		if statsErr != nil || validateCompactThreshold(backupConfig.compactThreshold, stats) != nil {
			_ = store.Close()
			return errors.New("configured WAL compaction threshold is invalid for the active store")
		}
	}
	defer store.Close()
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
			revokedSerials, err := loadRevokedClientSerials()
			if err == nil {
				err = service.ReloadTLS(cfg.ServerCertFile, cfg.ServerKeyFile, cfg.ClientCAFile, revokedSerials)
			}
			if err != nil {
				logger.Error("NekoDB TLS reload rejected", "error", err.Error())
				continue
			}
			logger.Info("NekoDB TLS identity and trust policy reloaded")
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

func loadConfig() (server.Config, string, []byte, error) {
	cfg := server.DefaultConfig()
	if value := os.Getenv("NEKODB_LISTEN_ADDRESS"); value != "" {
		cfg.Address = value
	}
	allowRemote := os.Getenv("NEKODB_ALLOW_NON_LOOPBACK")
	if allowRemote != "" && allowRemote != "true" && allowRemote != "false" {
		return cfg, "", nil, errors.New("invalid non-loopback binding configuration")
	}
	cfg.AllowNonLoopback = allowRemote == "true"
	cfg.ServerCertFile = os.Getenv("NEKODB_SERVER_CERT_FILE")
	cfg.ServerKeyFile = os.Getenv("NEKODB_SERVER_KEY_FILE")
	cfg.ClientCAFile = os.Getenv("NEKODB_CLIENT_CA_FILE")
	for _, path := range []string{cfg.ServerCertFile, cfg.ServerKeyFile, cfg.ClientCAFile} {
		if !filepath.IsAbs(path) {
			return cfg, "", nil, errors.New("TLS certificate paths must be absolute")
		}
	}
	if value := os.Getenv("NEKODB_MAX_CONNECTIONS"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return cfg, "", nil, errors.New("invalid connection limit")
		}
		cfg.MaxConnections = parsed
	}
	if value := os.Getenv("NEKODB_REQUESTS_PER_MINUTE"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return cfg, "", nil, errors.New("invalid request rate limit")
		}
		cfg.RequestsPerMinute = parsed
	}
	if value := os.Getenv("NEKODB_DAILY_REWARD"); value != "" {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil || parsed <= 0 {
			return cfg, "", nil, errors.New("invalid daily reward configuration")
		}
		cfg.DailyReward = parsed
	}
	if value := os.Getenv("NEKODB_DAILY_COOLDOWN"); value != "" {
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed < time.Millisecond || parsed > 365*24*time.Hour {
			return cfg, "", nil, errors.New("invalid daily cooldown configuration")
		}
		cfg.DailyCooldown = parsed
	}
	revokedSerials, err := loadRevokedClientSerials()
	if err != nil {
		return cfg, "", nil, err
	}
	cfg.RevokedClientSerials = revokedSerials
	policyPath := os.Getenv("NEKODB_PRINCIPALS_FILE")
	if !filepath.IsAbs(policyPath) {
		return cfg, "", nil, errors.New("principal policy path must be absolute")
	}
	principals, err := loadPrincipals(policyPath)
	if err != nil {
		return cfg, "", nil, err
	}
	cfg.Principals = principals
	dataPath := os.Getenv("NEKODB_DATA_FILE")
	if !filepath.IsAbs(dataPath) {
		return cfg, "", nil, errors.New("database data path must be absolute")
	}
	keyPath := os.Getenv("NEKODB_MASTER_KEY_FILE")
	if !filepath.IsAbs(keyPath) {
		return cfg, "", nil, errors.New("master key file path must be absolute")
	}
	masterKey, err := securefile.ReadBounded(keyPath, 32)
	if err != nil || len(masterKey) != 32 {
		clear(masterKey)
		return cfg, "", nil, errors.New("master key file is missing or invalid")
	}
	return cfg, dataPath, masterKey, nil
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
