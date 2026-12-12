package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/client"
	"github.com/Reina-Kousaka1/NekoDB/internal/keyconfig"
	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
	protocol "github.com/Reina-Kousaka1/NekoDB/protocol/v1"
	"github.com/Reina-Kousaka1/NekoDB/server"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestConfiguredDaemonLifecycleUsesAuthenticatedProtocol(t *testing.T) {
	t.Setenv(allowUnknownStorageEnv, "true") // The test runner may use tmpfs or overlayfs.
	dir := t.TempDir()
	caCert, caKey, caPath := writeTestCA(t, dir)
	serverCert, serverKey := writeTestLeaf(t, dir, "server", caCert, caKey, func(cert *x509.Certificate) {
		cert.DNSNames = []string{"nekodb.test"}
		cert.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	})
	clientCert, clientKey := writeTestLeaf(t, dir, "client", caCert, caKey, func(cert *x509.Certificate) {
		identity, err := server.URIForApplication("daemon-test")
		if err != nil {
			t.Fatal(err)
		}
		cert.URIs = []*url.URL{identity}
		cert.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	})
	keyringDirectory := filepath.Join(dir, "keyring")
	if err := os.Mkdir(keyringDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	masterKey := make([]byte, 32)
	if err := securefile.WritePrivateNew(filepath.Join(keyringDirectory, "runtime-1.key"), masterKey); err != nil {
		t.Fatal(err)
	}
	policyPath := filepath.Join(dir, "principals.json")
	policy := `{"daemon-test":{"role":"application","namespaces":["test"],"operations":["health","readiness","economy-daily","economy-balance"]}}`
	if err := os.WriteFile(policyPath, []byte(policy), 0o600); err != nil {
		t.Fatal(err)
	}
	reservation, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reservation.Addr().String()
	if err := reservation.Close(); err != nil {
		t.Fatal(err)
	}
	dataPath := filepath.Join(dir, "data", "nekodb.wal")
	revocationPath := filepath.Join(dir, "revoked-serials.txt")
	if err := os.WriteFile(revocationPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{
		"NEKODB_LISTEN_ADDRESS": address, "NEKODB_ALLOW_NON_LOOPBACK": "false",
		"NEKODB_DATA_FILE": dataPath, "NEKODB_MASTER_KEY_FILE": "",
		"NEKODB_KEYRING_DIRECTORY": keyringDirectory, "NEKODB_ACTIVE_KEY_ID": "runtime-1",
		"NEKODB_LEGACY_KEY_ID":    "",
		"NEKODB_SERVER_CERT_FILE": serverCert, "NEKODB_SERVER_KEY_FILE": serverKey,
		"NEKODB_CLIENT_CA_FILE": caPath, "NEKODB_PRINCIPALS_FILE": policyPath,
		"NEKODB_MAX_CONNECTIONS": "8", "NEKODB_REQUESTS_PER_MINUTE": "60",
		"NEKODB_DAILY_REWARD": "100", "NEKODB_DAILY_COOLDOWN": "24h",
		"NEKODB_REVOKED_CLIENT_SERIALS": "", "NEKODB_REVOKED_CLIENT_SERIALS_FILE": revocationPath,
	} {
		t.Setenv(name, value)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	reloadSignals := make(chan os.Signal, 1)
	go func() {
		result <- runContextWithTLSReload(slog.New(slog.NewJSONHandler(io.Discard, nil)), ctx, reloadSignals)
	}()
	stopped := false
	defer func() {
		if !stopped {
			cancel()
			select {
			case <-result:
			case <-time.After(5 * time.Second):
				t.Error("daemon did not stop after cancellation")
			}
		}
	}()

	database, err := client.New(client.Config{Address: address, ServerName: "nekodb.test", CAFile: caPath,
		ClientCert: clientCert, ClientKey: clientKey, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		ctxRequest, stop := context.WithTimeout(context.Background(), time.Second)
		response, requestErr := database.Do(ctxRequest, protocolHealthRequest())
		stop()
		if requestErr == nil && response.OK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("daemon did not accept authenticated health request: %v", requestErr)
		}
		time.Sleep(25 * time.Millisecond)
	}
	claim, duplicate, err := database.ClaimDaily(context.Background(), "test", "guild-1", "user-1", "discord-interaction-1")
	if err != nil || duplicate || claim.Reward != 100 || claim.Balance != 100 {
		t.Fatalf("daemon daily claim=%+v duplicate=%v err=%v", claim, duplicate, err)
	}
	replayed, duplicate, err := database.ClaimDaily(context.Background(), "test", "guild-1", "user-1", "discord-interaction-1")
	if err != nil || !duplicate || replayed.Balance != 100 || !replayed.ClaimedAt.Equal(claim.ClaimedAt) {
		t.Fatalf("daemon repeated claim=%+v duplicate=%v err=%v", replayed, duplicate, err)
	}
	balance, err := database.Balance(context.Background(), "test", "guild-1", "user-1", "balance-request")
	if err != nil || balance != 100 {
		t.Fatalf("daemon balance=%d err=%v", balance, err)
	}
	requestBalance := func(requestID string) (protocol.Response, error) {
		return database.Do(context.Background(), protocol.Request{Version: protocol.Version, RequestID: requestID,
			Operation: "economy-balance", Namespace: "test", GuildID: "guild-1", UserID: "user-1"})
	}
	if err := os.WriteFile(policyPath, []byte(`{"daemon-test":{"role":"application","namespaces":["test"],"operations":["health","readiness"]}}`), 0o600); err != nil {
		t.Fatal("stage restricted principal policy:", err)
	}
	reloadSignals <- os.Interrupt
	deadline = time.Now().Add(5 * time.Second)
	for {
		response, requestErr := requestBalance("daemon-after-policy-restriction")
		if requestErr == nil && !response.OK && response.Code == "FORBIDDEN" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("active TLS connection did not apply restricted principal policy: response=%+v err=%v", response, requestErr)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err := os.WriteFile(policyPath, []byte(`{"daemon-test":{"role":"application","namespaces":["test"],"operations":["health","readiness","economy-daily","economy-balance"]}}`), 0o600); err != nil {
		t.Fatal("restore principal policy:", err)
	}
	reloadSignals <- os.Interrupt
	deadline = time.Now().Add(5 * time.Second)
	for {
		response, requestErr := requestBalance("daemon-after-policy-restore")
		if requestErr == nil && response.OK && response.Balance != nil && *response.Balance == 100 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("active TLS connection did not apply restored principal policy: response=%+v err=%v", response, requestErr)
		}
		time.Sleep(25 * time.Millisecond)
	}

	rotatedDir := filepath.Join(dir, "rotated")
	if err := os.Mkdir(rotatedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	rotatedCA, rotatedCAKey, rotatedCAPath := writeTestCA(t, rotatedDir)
	rotatedCert, rotatedKey := writeTestLeaf(t, rotatedDir, "rotated-server", rotatedCA, rotatedCAKey, func(cert *x509.Certificate) {
		cert.DNSNames = []string{"nekodb.test"}
		cert.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	})
	rotatedCertPEM, err := os.ReadFile(rotatedCert)
	if err != nil {
		t.Fatal(err)
	}
	rotatedKeyPEM, err := os.ReadFile(rotatedKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(serverCert, rotatedCertPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(serverKey); err != nil {
		t.Fatal(err)
	}
	if err := securefile.WritePrivateNew(serverKey, rotatedKeyPEM); err != nil {
		t.Fatal(err)
	}
	clear(rotatedKeyPEM)
	reloadSignals <- os.Interrupt
	if err := database.ReloadTLS(rotatedCAPath, clientCert, clientKey); err != nil {
		t.Fatalf("client trusts replacement server CA: %v", err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for {
		ctxRequest, stop := context.WithTimeout(context.Background(), time.Second)
		response, requestErr := database.Do(ctxRequest, protocol.Request{Version: protocol.Version,
			RequestID: "daemon-after-server-rotation", Operation: "health"})
		stop()
		if requestErr == nil && response.OK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("daemon did not reload replacement server identity: %v", requestErr)
		}
		time.Sleep(25 * time.Millisecond)
	}

	clientCertificatePEM, err := os.ReadFile(clientCert)
	if err != nil {
		t.Fatal(err)
	}
	clientCertificateBlock, _ := pem.Decode(clientCertificatePEM)
	if clientCertificateBlock == nil {
		t.Fatal("test client certificate PEM is invalid")
	}
	clientCertificate, err := x509.ParseCertificate(clientCertificateBlock.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(revocationPath, []byte(clientCertificate.SerialNumber.Text(16)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	reloadSignals <- os.Interrupt
	deadline = time.Now().Add(5 * time.Second)
	for {
		if err := database.ReloadTLS(rotatedCAPath, clientCert, clientKey); err != nil {
			t.Fatalf("refresh client connection after revocation: %v", err)
		}
		ctxRequest, stop := context.WithTimeout(context.Background(), time.Second)
		_, requestErr := database.Do(ctxRequest, protocol.Request{Version: protocol.Version,
			RequestID: "daemon-after-client-revocation", Operation: "health"})
		stop()
		if requestErr != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("daemon did not apply the rotated client revocation policy")
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("close pooled daemon client: %v", err)
	}
	cancel()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	stopped = true
	keyring, err := keyconfig.Load(keyringDirectory, "runtime-1", "")
	if err != nil {
		t.Fatal("load runtime keyring after daemon shutdown:", err)
	}
	store, err := storage.OpenWithKeyring(dataPath, keyring)
	if err != nil {
		t.Fatalf("daemon did not leave a reopenable store: %v", err)
	}
	defer store.Close()
	if store.KeyID() != "runtime-1" {
		t.Fatalf("daemon-created store key ID = %q", store.KeyID())
	}
	stats, err := store.Stats()
	if err != nil || !stats.Ready {
		t.Fatalf("reopened daemon store stats=%+v err=%v", stats, err)
	}
}

func TestStorageKeyMaterialSelectsAuthenticatedKeyForBackup(t *testing.T) {
	directory := t.TempDir()
	oldKey := make([]byte, 32)
	oldKey[0] = 7
	newKey := make([]byte, 32)
	newKey[0] = 9
	for name, key := range map[string][]byte{"old.key": oldKey, "new.key": newKey} {
		if err := securefile.WritePrivateNew(filepath.Join(directory, name), key); err != nil {
			t.Fatal(err)
		}
	}
	legacyRing, err := storage.NewKeyring("old", map[string][]byte{"old": oldKey}, "")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "store.wal")
	created, err := storage.OpenWithKeyring(path, legacyRing)
	if err != nil {
		t.Fatal("create source store:", err)
	}
	if err := created.Close(); err != nil {
		t.Fatal("close source store:", err)
	}
	materialRing, err := keyconfig.Load(directory, "new", "")
	if err != nil {
		t.Fatal("load rotated keyring:", err)
	}
	opened, err := storage.OpenWithKeyring(path, materialRing)
	if err != nil {
		t.Fatal("open store with retained old key:", err)
	}
	defer opened.Close()
	selected, err := (storageKeyMaterial{keyring: materialRing}).keyForStore(opened)
	if err != nil {
		t.Fatal("select backup key:", err)
	}
	defer clear(selected)
	if !equalKey(selected, oldKey) {
		t.Fatal("backup key did not match the authenticated store key ID")
	}
}

func equalKey(left, right []byte) bool {
	if len(left) != len(right) {
		return false
	}
	var difference byte
	for index := range left {
		difference |= left[index] ^ right[index]
	}
	return difference == 0
}

func protocolHealthRequest() protocol.Request {
	return protocol.Request{Version: protocol.Version, RequestID: "daemon-health", Operation: "health"}
}

func writeTestCA(t *testing.T, dir string) (*x509.Certificate, *ecdsa.PrivateKey, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "ca.pem")
	writePEM(t, path, "CERTIFICATE", der)
	return certificate, key, path
}

func writeTestLeaf(t *testing.T, dir, name string, ca *x509.Certificate, caKey *ecdsa.PrivateKey, configure func(*x509.Certificate)) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, BasicConstraintsValid: true}
	configure(template)
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	privateDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(dir, name+".pem")
	keyPath := filepath.Join(dir, name+"-key.pem")
	writePEM(t, certPath, "CERTIFICATE", der)
	writePEM(t, keyPath, "PRIVATE KEY", privateDER)
	return certPath, keyPath
}

func writePEM(t *testing.T, path, kind string, der []byte) {
	t.Helper()
	data := pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der})
	var err error
	if kind == "PRIVATE KEY" {
		err = securefile.WritePrivateNew(path, data)
	} else {
		err = os.WriteFile(path, data, 0o600)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestLoadPrincipalsStrictAndBounded(t *testing.T) {
	t.Run("valid policy", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "principals.json")
		policy := `{"nekotori":{"role":"application","namespaces":["dev"],"operations":["health","get"]}}`
		if err := os.WriteFile(path, []byte(policy), 0o600); err != nil {
			t.Fatal(err)
		}
		principals, err := loadPrincipals(path)
		if err != nil || principals["nekotori"].Role != "application" {
			t.Fatalf("principals=%v err=%v", principals, err)
		}
	})
	t.Run("unknown field", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "principals.json")
		if err := os.WriteFile(path, []byte(`{"app":{"role":"application","namespaces":[],"operations":["health"],"admin":true}}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadPrincipals(path); err == nil {
			t.Fatal("unknown policy field was accepted")
		}
	})
	t.Run("oversized file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "principals.json")
		if err := os.WriteFile(path, make([]byte, maxPolicyFile+1), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadPrincipals(path); err == nil {
			t.Fatal("oversized policy file was accepted")
		}
	})
}

func TestLoadBackupScheduleIsOptInAndBounded(t *testing.T) {
	root := t.TempDir()
	backupDirectory := filepath.Join(root, "independent-backups")
	if err := os.Mkdir(backupDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	dataPath := filepath.Join(root, "data", "store.wal")
	keyPath := filepath.Join(root, "master.key")
	t.Setenv("NEKODB_BACKUP_DIRECTORY", "")
	t.Setenv("NEKODB_BACKUP_INTERVAL", "")
	t.Setenv("NEKODB_BACKUP_RETAIN", "")
	t.Setenv("NEKODB_WAL_COMPACT_THRESHOLD_BYTES", "")
	if cfg, err := loadBackupSchedule(dataPath, keyPath); err != nil || cfg.directory != "" {
		t.Fatalf("disabled schedule=%+v err=%v", cfg, err)
	}
	t.Setenv("NEKODB_BACKUP_INTERVAL", "24h")
	if _, err := loadBackupSchedule(dataPath, keyPath); err == nil {
		t.Fatal("orphan backup interval was accepted")
	}
	t.Setenv("NEKODB_BACKUP_DIRECTORY", backupDirectory)
	t.Setenv("NEKODB_BACKUP_INTERVAL", "")
	t.Setenv("NEKODB_BACKUP_RETAIN", "")
	cfg, err := loadBackupSchedule(dataPath, keyPath)
	if err != nil || cfg.interval != 24*time.Hour || cfg.retain != 2 || cfg.directory != backupDirectory {
		t.Fatalf("default schedule=%+v err=%v", cfg, err)
	}
	t.Setenv("NEKODB_BACKUP_INTERVAL", "2h")
	t.Setenv("NEKODB_BACKUP_RETAIN", "4")
	t.Setenv("NEKODB_WAL_COMPACT_THRESHOLD_BYTES", "8388608")
	cfg, err = loadBackupSchedule(dataPath, keyPath)
	if err != nil || cfg.interval != 2*time.Hour || cfg.retain != 4 || cfg.compactThreshold != 8<<20 {
		t.Fatalf("configured schedule=%+v err=%v", cfg, err)
	}
	if err := validateCompactThreshold(cfg.compactThreshold, storage.Stats{MaxWALBytes: 16 << 20}); err != nil {
		t.Fatalf("valid store-relative compaction threshold rejected: %v", err)
	}
	if err := validateCompactThreshold(16<<20, storage.Stats{MaxWALBytes: 16 << 20}); err == nil {
		t.Fatal("threshold equal to the WAL capacity was accepted")
	}
	t.Setenv("NEKODB_BACKUP_INTERVAL", "30m")
	if _, err := loadBackupSchedule(dataPath, keyPath); err == nil {
		t.Fatal("too-frequent backup schedule was accepted")
	}
	t.Setenv("NEKODB_BACKUP_INTERVAL", "2h")
	t.Setenv("NEKODB_BACKUP_RETAIN", "1")
	if _, err := loadBackupSchedule(dataPath, keyPath); err == nil {
		t.Fatal("retention below the two-generation minimum was accepted")
	}
	t.Setenv("NEKODB_BACKUP_RETAIN", "2")
	t.Setenv("NEKODB_WAL_COMPACT_THRESHOLD_BYTES", "1")
	if _, err := loadBackupSchedule(dataPath, keyPath); err == nil {
		t.Fatal("WAL compaction threshold below 1 MiB was accepted")
	}
}

func TestScheduledCompactionAllowsWritesBeforeStatsObservation(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef")
	store, err := storage.Open(filepath.Join(t.TempDir(), "active.wal"), key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if _, err := store.Commit("first", []storage.Mutation{{Key: "value", Value: []byte("before")}}); err != nil {
		t.Fatal(err)
	}
	checkpoint, err := store.Compact(key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("second", []storage.Mutation{{Key: "value", Value: []byte("after")}}); err != nil {
		t.Fatal(err)
	}
	observed, err := store.Stats()
	if err != nil || observed.Sequence != checkpoint.Sequence+1 || observed.WALBytes == 0 {
		t.Fatalf("expected new WAL data after compaction: stats=%+v err=%v", observed, err)
	}

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	logScheduledCompaction(logger, "test-backup", checkpoint, 123, observed, nil)
	if !strings.Contains(logs.String(), `"level":"INFO"`) ||
		!strings.Contains(logs.String(), `"sequence":1,"observed_sequence":2`) {
		t.Fatalf("new write should not cause a false verification failure: %s", logs.String())
	}

	logs.Reset()
	logScheduledCompaction(logger, "test-backup", checkpoint, 123, storage.Stats{
		Sequence: checkpoint.Sequence, WALBytes: 1,
	}, nil)
	if !strings.Contains(logs.String(), `"level":"ERROR"`) {
		t.Fatalf("unexpected WAL bytes at the checkpoint sequence should be reported: %s", logs.String())
	}
}

func TestScheduledBackupCreatesIndependentRestorableCompactGeneration(t *testing.T) {
	root := t.TempDir()
	dataPath := filepath.Join(root, "active", "store.wal")
	backupDirectory := filepath.Join(root, "backup")
	if err := os.Mkdir(backupDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "master.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(dataPath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	if _, err := store.Commit("scheduled-backup-claim", []storage.Mutation{{Key: "guild/1/user/1/wallet", Value: []byte("125")}}); err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	create := createScheduledBackup(store, backupScheduleConfig{directory: backupDirectory, keyFile: keyPath, retain: 2,
		compactThreshold: 1}, logger)
	if err := create(); err != nil {
		t.Fatalf("scheduled backup creation: %v", err)
	}
	artifacts, err := filepath.Glob(filepath.Join(backupDirectory, "nekodb-gen-*.nekobak"))
	if err != nil || len(artifacts) != 1 {
		t.Fatalf("backup artifacts=%v err=%v", artifacts, err)
	}
	info, err := storage.VerifyBackup(artifacts[0], key)
	if err != nil || info.Sequence != 1 {
		t.Fatalf("backup verification=%+v err=%v", info, err)
	}
	restoreDirectory := filepath.Join(root, "restored")
	if err := os.Mkdir(restoreDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	restoredPath := filepath.Join(restoreDirectory, "store.wal")
	if _, err := storage.RestoreBackup(artifacts[0], restoredPath, key); err != nil {
		t.Fatalf("standalone backup restore: %v", err)
	}
	restored, err := storage.Open(restoredPath, key)
	if err != nil {
		t.Fatalf("reopen restored generation: %v", err)
	}
	value, found, err := restored.Get("guild/1/user/1/wallet")
	if err != nil || !found || string(value) != "125" {
		t.Fatalf("restored wallet=%q found=%v err=%v", value, found, err)
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
	stats, err := store.Stats()
	if err != nil || stats.WALBytes != 0 || stats.Sequence != info.Sequence {
		t.Fatalf("active store was not compacted after backup: stats=%+v err=%v", stats, err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close compacted active store: %v", err)
	}
	store, err = storage.Open(dataPath, key)
	if err != nil {
		t.Fatalf("reopen compacted active store: %v", err)
	}
	reopenedStats, err := store.Stats()
	if err != nil || reopenedStats.WALBytes != 0 || reopenedStats.Sequence != info.Sequence {
		t.Fatalf("reopened compacted store stats=%+v err=%v", reopenedStats, err)
	}
	activeValue, activeFound, err := store.Get("guild/1/user/1/wallet")
	if err != nil || !activeFound || string(activeValue) != "125" {
		t.Fatalf("reopened active wallet=%q found=%v err=%v", activeValue, activeFound, err)
	}
	replayed, err := store.Commit("scheduled-backup-claim", []storage.Mutation{{Key: "guild/1/user/1/wallet", Value: []byte("125")}})
	if err != nil || !replayed.Duplicate {
		t.Fatalf("active compaction or reopen lost the idempotency receipt: replay=%+v err=%v", replayed, err)
	}
}

func TestScheduledBackupCanPublishInitialEmptyStoreGeneration(t *testing.T) {
	root := t.TempDir()
	dataPath := filepath.Join(root, "active", "store.wal")
	backupDirectory := filepath.Join(root, "backup")
	if err := os.MkdirAll(filepath.Dir(dataPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(backupDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	key := []byte("abcdefghijklmnopqrstuvwxyz123456")
	keyPath := filepath.Join(root, "master.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(dataPath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	create := createScheduledBackup(store, backupScheduleConfig{directory: backupDirectory, keyFile: keyPath, retain: 2},
		slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err := create(); err != nil {
		t.Fatalf("initial empty-store backup: %v", err)
	}
	artifacts, err := filepath.Glob(filepath.Join(backupDirectory, "nekodb-gen-*.nekobak"))
	if err != nil || len(artifacts) != 1 {
		t.Fatalf("backup artifacts=%v err=%v", artifacts, err)
	}
	info, err := storage.VerifyBackup(artifacts[0], key)
	if err != nil || info.Sequence != 0 {
		t.Fatalf("empty-store backup=%+v err=%v", info, err)
	}
}

func TestScheduledBackupRetainsGenerationsAcrossKeyRotation(t *testing.T) {
	root := t.TempDir()
	dataPath := filepath.Join(root, "active", "store.wal")
	backupDirectory := filepath.Join(root, "backup")
	if err := os.MkdirAll(filepath.Dir(dataPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(backupDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	oldKey := []byte("0123456789abcdef0123456789abcdef")
	newKey := []byte("abcdef0123456789abcdef0123456789")
	oldRing, err := storage.NewKeyring("old-key", map[string][]byte{"old-key": oldKey}, "")
	if err != nil {
		t.Fatal(err)
	}
	store, err := storage.OpenWithKeyring(dataPath, oldRing)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	if _, err := store.Commit("scheduled-before-rotation", []storage.Mutation{{Key: "wallet/1", Value: []byte("100")}}); err != nil {
		t.Fatal(err)
	}
	createOld := createScheduledBackup(store, backupScheduleConfig{
		directory: backupDirectory, masterKey: oldKey, keyring: oldRing, retain: 2,
		compactThreshold: 256 << 20,
	}, logger)
	if err := createOld(); err != nil {
		t.Fatalf("scheduled backup before rotation: %v", err)
	}

	rollbackPath := filepath.Join(root, "rotation-rollback.nekobak")
	if _, err := store.RotateKey(oldKey, newKey, "new-key", rollbackPath); err != nil {
		t.Fatalf("rotate active store: %v", err)
	}
	rotatedRing, err := storage.NewKeyring("new-key", map[string][]byte{
		"old-key": oldKey,
		"new-key": newKey,
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	createNew := createScheduledBackup(store, backupScheduleConfig{
		directory: backupDirectory, masterKey: newKey, keyring: rotatedRing, retain: 2,
		compactThreshold: 256 << 20,
	}, logger)
	if _, err := store.Commit("scheduled-after-rotation", []storage.Mutation{{Key: "wallet/2", Value: []byte("250")}}); err != nil {
		t.Fatal(err)
	}
	if err := createNew(); err != nil {
		t.Fatalf("scheduled backup after rotation with retained old generation: %v", err)
	}
	if _, err := store.Commit("scheduled-after-rotation-again", []storage.Mutation{{Key: "wallet/3", Value: []byte("400")}}); err != nil {
		t.Fatal(err)
	}
	if err := createNew(); err != nil {
		t.Fatalf("scheduled backup after rotation retention pass: %v", err)
	}

	status, err := storage.InspectBackupSetWithKeyring(backupDirectory, rotatedRing, "")
	if err != nil {
		t.Fatalf("inspect scheduled backup set across rotation: %v", err)
	}
	if status.GenerationCount != 2 || status.OldestSequence != 2 || status.NewestSequence != 3 {
		t.Fatalf("unexpected retained backup generations: %+v", status)
	}
}

func TestBackupScheduleNeverRunsOverlappingGenerationsAndStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	var calls, active, maximum atomic.Int32
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	done := make(chan struct{})
	create := func() error {
		call := calls.Add(1)
		inFlight := active.Add(1)
		for current := maximum.Load(); inFlight > current && !maximum.CompareAndSwap(current, inFlight); current = maximum.Load() {
		}
		if call == 1 {
			close(firstStarted)
			<-releaseFirst
		}
		active.Add(-1)
		return nil
	}
	go func() {
		defer close(done)
		runBackupSchedule(ctx, 10*time.Millisecond, logger, create)
	}()
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("scheduled backup did not start")
	}
	time.Sleep(35 * time.Millisecond)
	if calls.Load() != 1 {
		t.Fatalf("overlapping backup calls started while first was blocked: %d", calls.Load())
	}
	close(releaseFirst)
	deadline := time.Now().Add(time.Second)
	for calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("backup scheduler did not stop after cancellation")
	}
	if maximum.Load() != 1 {
		t.Fatalf("maximum concurrent scheduled backups=%d, want 1", maximum.Load())
	}
}

func TestBackupScheduleRunsImmediatelyAndRetriesWithBoundedBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	var calls atomic.Int32
	thirdAttempt := make(chan struct{})
	done := make(chan struct{})
	create := func() error {
		call := calls.Add(1)
		if call == 3 {
			close(thirdAttempt)
			return nil
		}
		return errors.New("synthetic backup failure")
	}
	go func() {
		defer close(done)
		runBackupScheduleWithRetryDelays(ctx, time.Hour, []time.Duration{5 * time.Millisecond, 10 * time.Millisecond}, logger, create)
	}()
	select {
	case <-thirdAttempt:
	case <-time.After(time.Second):
		t.Fatal("initial backup and bounded retries did not complete promptly")
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("backup attempts=%d, want one initial attempt and two retries", got)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("backup scheduler did not stop after cancellation")
	}
}

func TestBackupScheduleStopsRetryingAfterConfiguredAttempts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	var calls atomic.Int32
	exhausted := make(chan struct{})
	done := make(chan struct{})
	create := func() error {
		if calls.Add(1) == 3 {
			close(exhausted)
		}
		return errors.New("synthetic persistent backup failure")
	}
	go func() {
		defer close(done)
		runBackupScheduleWithRetryDelays(ctx, time.Hour, []time.Duration{5 * time.Millisecond, 10 * time.Millisecond}, logger, create)
	}()
	select {
	case <-exhausted:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("backup retry budget was not exhausted")
	}
	time.Sleep(25 * time.Millisecond)
	if got := calls.Load(); got != 3 {
		cancel()
		t.Fatalf("failed scheduler retried without waiting for the next interval: attempts=%d", got)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("backup scheduler did not stop after cancellation")
	}
}
