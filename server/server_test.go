package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/client"
	"github.com/Reina-Kousaka1/NekoDB/command"
	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
	v1 "github.com/Reina-Kousaka1/NekoDB/protocol/v1"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestValidCounterRequestConditionalWrites(t *testing.T) {
	expected, exists, next := int64(0), false, int64(1)
	base := v1.Request{Operation: "counter-write", Namespace: "nekotori", GuildID: "guild-123", Key: "count",
		IdempotencyKey: "message-1"}
	tests := []struct {
		name string
		edit func(*v1.Request)
		want bool
	}{
		{name: "legacy increment remains valid", want: true},
		{name: "compare-and-swap", edit: func(req *v1.Request) {
			req.ExpectedCounter, req.ExpectedCounterExists, req.CounterValue = &expected, &exists, &next
		}, want: true},
		{name: "partial CAS is rejected", edit: func(req *v1.Request) { req.CounterValue = &next }},
		{name: "CAS cannot mix with increment delta", edit: func(req *v1.Request) {
			req.ExpectedCounter, req.ExpectedCounterExists, req.CounterValue = &expected, &exists, &next
			req.Amount = 1
		}},
		{name: "absent expected state must be zero", edit: func(req *v1.Request) {
			invalidExpected := int64(1)
			req.ExpectedCounter, req.ExpectedCounterExists, req.CounterValue = &invalidExpected, &exists, &next
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := base
			if test.edit != nil {
				test.edit(&request)
			}
			if got := validCounterRequest(request); got != test.want {
				t.Fatalf("validCounterRequest()=%t, want %t", got, test.want)
			}
		})
	}
	read := v1.Request{Operation: "counter-read", Namespace: "nekotori", GuildID: "guild-123", Key: "count",
		ExpectedCounter: &expected, ExpectedCounterExists: &exists, CounterValue: &next}
	if validCounterRequest(read) {
		t.Fatal("counter read accepted conditional write fields")
	}
}

type testCertificates struct {
	caFile, serverCert, serverKey string
	clientCert, clientKey         string
	caCertificate                 *x509.Certificate
	caKey                         *ecdsa.PrivateKey
	dir                           string
	now                           time.Time
}

var clientCertificateFixtureID atomic.Uint64

func TestCommandRegistrationPreservesCatalogRotationFields(t *testing.T) {
	rotation := commandRotation(&v1.CatalogRotation{IntervalMS: 86_400_000, Count: 4})
	if rotation == nil || rotation.IntervalMS != 86_400_000 || rotation.Count != 4 {
		t.Fatalf("rotation translation=%+v", rotation)
	}
	products := commandProducts([]v1.CatalogProduct{{ID: "moon-bow", Name: "Moon Bow", Price: 25, RotationWeight: 7}})
	if len(products) != 1 || products[0].RotationWeight != 7 {
		t.Fatalf("weighted product translation=%+v", products)
	}
}

type countingListener struct {
	net.Listener
	accepted atomic.Int64
}

type signalingListener struct {
	net.Listener
	accepted chan struct{}
}

func (l *signalingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		select {
		case l.accepted <- struct{}{}:
		default:
		}
	}
	return conn, err
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.accepted.Add(1)
	}
	return conn, err
}

func makeCertificates(t *testing.T, appID string) testCertificates {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	caTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkixName("NekoDB test CA"),
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(dir, "test-ca.pem")
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	serverCert, serverKey := issueLeaf(t, dir, "server", caTemplate, caKey, now, func(c *x509.Certificate) {
		c.DNSNames = []string{"nekodb.test"}
		c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	})
	clientCert, clientKey := issueLeaf(t, dir, "client", caTemplate, caKey, now, func(c *x509.Certificate) {
		identity, err := URIForApplication(appID)
		if err != nil {
			t.Fatal(err)
		}
		c.URIs = []*url.URL{identity}
		c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	})
	parsedCA, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	return testCertificates{caFile: caFile, serverCert: serverCert, serverKey: serverKey, clientCert: clientCert,
		clientKey: clientKey, caCertificate: parsedCA, caKey: caKey, dir: dir, now: now}
}

func TestShutdownDeadlineClosesStalledTLSHandshake(t *testing.T) {
	certs := makeCertificates(t, "shutdown-test")
	store, err := storage.Open(filepath.Join(t.TempDir(), "shutdown.wal"), make([]byte, 32))
	if err != nil {
		t.Fatal("open synthetic store:", err)
	}
	defer store.Close()
	cfg := DefaultConfig()
	cfg.Address = "127.0.0.1:0"
	cfg.ServerCertFile, cfg.ServerKeyFile, cfg.ClientCAFile = certs.serverCert, certs.serverKey, certs.caFile
	cfg.ReadTimeout = 5 * time.Second
	cfg.Principals["shutdown-test"] = Principal{Role: RoleApplication, Operations: []string{"health"}}
	server, err := New(cfg, store)
	if err != nil {
		t.Fatal("create synthetic NekoDB server:", err)
	}
	baseListener, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		t.Fatal("listen on loopback:", err)
	}
	listener := &signalingListener{Listener: baseListener, accepted: make(chan struct{}, 1)}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	defer listener.Close()

	clientConn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal("connect stalled synthetic client:", err)
	}
	defer clientConn.Close()
	select {
	case <-listener.accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("server did not accept synthetic connection")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		server.lifeMu.Lock()
		active := len(server.active)
		server.lifeMu.Unlock()
		if active == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("server did not register stalled connection; active=%d", active)
		}
		time.Sleep(time.Millisecond)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown error=%v, want context deadline exceeded after forced close", err)
	}
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("Serve after forced shutdown: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not finish after Shutdown closed the stalled handshake")
	}
	server.lifeMu.Lock()
	active, slots := len(server.active), len(server.semaphore)
	server.lifeMu.Unlock()
	if active != 0 || slots != 0 {
		t.Fatalf("forced shutdown leaked active connections or slots: active=%d slots=%d", active, slots)
	}
}

func makeClientCertificate(t *testing.T, certs testCertificates, appID string) (string, string) {
	t.Helper()
	name := "client-" + appID + "-" + strconv.FormatUint(clientCertificateFixtureID.Add(1), 10)
	return issueLeaf(t, certs.dir, name, certs.caCertificate, certs.caKey, certs.now, func(c *x509.Certificate) {
		identity, err := URIForApplication(appID)
		if err != nil {
			t.Fatal(err)
		}
		c.URIs = []*url.URL{identity}
		c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	})
}

func issueLeaf(t *testing.T, dir, name string, ca *x509.Certificate, caKey *ecdsa.PrivateKey, now time.Time, configure func(*x509.Certificate)) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: serial, Subject: pkixName(name), NotBefore: now.Add(-time.Minute),
		NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature}
	configure(template)
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	certPath, keyPath := filepath.Join(dir, name+".pem"), filepath.Join(dir, name+"-key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := securefile.WritePrivateNew(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath
}

func pkixName(commonName string) pkix.Name { return pkix.Name{CommonName: commonName} }

func TestControllerCapabilitiesAreExplicitAndReadOnly(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "capabilities.wal"), make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cfg := DefaultConfig()
	cfg.RequestsPerMinute = 100
	s := &Server{store: store, config: cfg, buckets: make(map[string]bucket)}
	principal := Principal{Role: RoleController, Namespaces: []string{"private-controller-namespace"}, Operations: []string{
		"capabilities", "health", "stats", "get", "put", "economy-balance", "economy-daily",
	}}
	response := s.handle("jc-monitor", principal, v1.Request{Version: v1.Version, RequestID: "jc-capabilities", Operation: "capabilities"})
	if !response.OK || len(response.Value) == 0 {
		t.Fatalf("capabilities response=%+v", response)
	}
	var capabilities v1.Capabilities
	if err := json.Unmarshal(response.Value, &capabilities); err != nil {
		t.Fatal("decode capabilities:", err)
	}
	if capabilities.ProtocolVersion != v1.Version {
		t.Fatalf("protocol version=%d, want %d", capabilities.ProtocolVersion, v1.Version)
	}
	want := []string{"capabilities", "economy-balance", "get", "health", "stats"}
	if len(capabilities.Operations) != len(want) {
		t.Fatalf("capabilities=%v, want %v", capabilities.Operations, want)
	}
	for i, operation := range want {
		if capabilities.Operations[i] != operation {
			t.Fatalf("capabilities=%v, want %v", capabilities.Operations, want)
		}
	}
	if strings.Contains(string(response.Value), "private-controller-namespace") {
		t.Fatal("capabilities disclosed a configured namespace")
	}
	denied := s.handle("jc-monitor", Principal{Role: RoleController, Operations: []string{"health"}},
		v1.Request{Version: v1.Version, RequestID: "jc-capabilities-ungranted", Operation: "capabilities"})
	if denied.OK || denied.Code != "FORBIDDEN" {
		t.Fatalf("ungranted capabilities response=%+v", denied)
	}
	malformed := s.handle("jc-monitor", principal, v1.Request{Version: v1.Version, RequestID: "jc-capabilities-payload",
		Operation: "capabilities", Command: "unexpected"})
	if malformed.OK || malformed.Code != "INVALID_REQUEST" {
		t.Fatalf("capabilities accepted request payload: %+v", malformed)
	}
}

func TestValidCommandExecutionAcceptsPurgeIntent(t *testing.T) {
	req := v1.Request{Version: v1.Version, RequestID: "purge-debug-1", Operation: "command-execute",
		Command: "moderation-case", Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678",
		TargetID: "323456789012345678", ModerationAction: "purge", ModerationPhase: "begin",
		Reason: "routine cleanup", PurgeLimit: 37, IdempotencyKey: "purge-case-debug"}
	if err := v1.ValidateRequest(req); err != nil {
		t.Fatalf("protocol validation rejected purge request: %v", err)
	}
	if !validCommandExecution(req) {
		t.Fatalf("server rejected purge request: %+v", req)
	}
	review := v1.Request{Version: v1.Version, RequestID: "case-review-1", Operation: "command-execute",
		Command: "moderation-case", Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678",
		ModerationPhase: "reconcile", ModerationOutcome: "succeeded", ModerationCaseNumber: 12,
		Reason: "Verified audit entry", IdempotencyKey: "case-review-key"}
	if err := v1.ValidateRequest(review); err != nil || !validCommandExecution(review) {
		t.Fatalf("valid case review rejected: validation=%v request=%+v", err, review)
	}
	for _, invalid := range []v1.Request{
		{Version: v1.Version, RequestID: "missing-number", Operation: "command-execute", Command: "moderation-case",
			Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678", ModerationPhase: "reconcile",
			ModerationOutcome: "succeeded", Reason: "Verified audit entry", IdempotencyKey: "case-review-key"},
		{Version: v1.Version, RequestID: "invalid-outcome", Operation: "command-execute", Command: "moderation-case",
			Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678", ModerationPhase: "reconcile",
			ModerationOutcome: "unknown", ModerationCaseNumber: 12, Reason: "Verified audit entry", IdempotencyKey: "case-review-key"},
		{Version: v1.Version, RequestID: "action-payload", Operation: "command-execute", Command: "moderation-case",
			Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678", ModerationPhase: "reconcile",
			ModerationOutcome: "succeeded", ModerationCaseNumber: 12, ModerationAction: "kick", TargetID: "323456789012345678",
			Reason: "Verified audit entry", IdempotencyKey: "case-review-key"},
	} {
		if err := v1.ValidateRequest(invalid); err != nil {
			continue
		}
		if validCommandExecution(invalid) {
			t.Errorf("malformed case review accepted: %+v", invalid)
		}
	}
}

func TestMarketplaceFieldsAreRejectedOutsideCommandExecution(t *testing.T) {
	s := &Server{config: Config{RequestsPerMinute: 100}, buckets: make(map[string]bucket)}
	response := s.handle("nekotori", Principal{Role: RoleApplication, Operations: []string{"health"}},
		v1.Request{Version: v1.Version, RequestID: "health-market-fields", Operation: "health", MarketplaceAction: "browse"})
	if response.OK || response.Code != "INVALID_REQUEST" {
		t.Fatalf("health accepted marketplace payload: %+v", response)
	}
	response = s.handle("nekotori", Principal{Role: RoleApplication, Operations: []string{"health"}},
		v1.Request{Version: v1.Version, RequestID: "health-stock-fields", Operation: "health", StockAction: "quote"})
	if response.OK || response.Code != "INVALID_REQUEST" {
		t.Fatalf("health accepted stock-market payload: %+v", response)
	}
}

func TestAutoModProtocolIsGuildScopedOptInAndAudited(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "automod-protocol.wal"), make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cfg := DefaultConfig()
	cfg.RequestsPerMinute = 1000
	principal := Principal{Role: RoleApplication, Namespaces: []string{"nekotori"}, Operations: []string{"moderation-automod"}}
	s := &Server{store: store, config: cfg, principals: map[string]Principal{"nekotori": principal}, buckets: make(map[string]bucket)}
	call := func(request v1.Request) v1.Response {
		request.Version = v1.Version
		request.Operation = "moderation-automod"
		request.Namespace = "nekotori"
		return s.handle("nekotori", principal, request)
	}

	config := &v1.AutoModConfig{GuildID: "123456789012345678", Enabled: true,
		Rules: []v1.AutoModRule{{ID: "mention-burst", Enabled: true, Threshold: 5}}}
	created := call(v1.Request{RequestID: "automod-config-create", GuildID: config.GuildID, AutoModAction: "set-config", AutoModConfig: config,
		IdempotencyKey: "automod-config-1"})
	if !created.OK || created.AutoModConfig == nil || created.AutoModConfig.Version != 1 {
		t.Fatalf("create config response=%+v", created)
	}
	if _, err := store.Compact(make([]byte, 32)); err != nil {
		t.Fatalf("upgrade event store format: %v", err)
	}
	event := &v1.AutoModEvent{GuildID: config.GuildID, MessageID: "223456789012345678", ChannelID: "323456789012345678",
		UserID: "423456789012345678", RuleID: "mention-burst", ObservedAt: time.Now().UTC()}
	recorded := call(v1.Request{RequestID: "automod-record-1", GuildID: config.GuildID, AutoModAction: "record-detection", AutoModEvent: event})
	if !recorded.OK || len(recorded.AutoModEvents) != 1 || recorded.AutoModEvents[0].Ordinal != 1 || recorded.Duplicate {
		t.Fatalf("record detection response=%+v", recorded)
	}
	replayed := call(v1.Request{RequestID: "automod-record-retry", GuildID: config.GuildID, AutoModAction: "record-detection", AutoModEvent: event})
	if !replayed.OK || len(replayed.AutoModEvents) != 1 || !replayed.Duplicate || replayed.AutoModEvents[0].Ordinal != 1 {
		t.Fatalf("detection replay response=%+v", replayed)
	}
	history := call(v1.Request{RequestID: "automod-history-1", AutoModAction: "history", GuildID: config.GuildID, Limit: 10})
	if !history.OK || len(history.AutoModEvents) != 1 || history.AutoModEvents[0].MessageID != event.MessageID {
		t.Fatalf("detection history response=%+v", history)
	}
	otherGuild := call(v1.Request{RequestID: "automod-history-other", AutoModAction: "history", GuildID: "523456789012345678", Limit: 10})
	if !otherGuild.OK || len(otherGuild.AutoModEvents) != 0 {
		t.Fatalf("other guild history response=%+v", otherGuild)
	}
	readOnly := Principal{Role: RoleReadOnly, Namespaces: []string{"nekotori"}, Operations: []string{"moderation-automod"}}
	if response := s.handle("nekotori", readOnly, v1.Request{Version: v1.Version, RequestID: "automod-readonly",
		Operation: "moderation-automod", Namespace: "nekotori", GuildID: config.GuildID, AutoModAction: "get-config"}); response.Code != "FORBIDDEN" {
		t.Fatalf("read-only AutoMod access response=%+v", response)
	}
	if response := s.handle("nekotori", Principal{Role: RoleApplication, Namespaces: []string{"nekotori"}},
		v1.Request{Version: v1.Version, RequestID: "automod-ungranted", Operation: "moderation-automod",
			Namespace: "nekotori", GuildID: config.GuildID, AutoModAction: "get-config"}); response.Code != "FORBIDDEN" {
		t.Fatalf("ungranted AutoMod access response=%+v", response)
	}
}

func TestMutualTLSAuthorizationNamespaceIsolationAndIdempotency(t *testing.T) {
	certs := makeCertificates(t, "nekotori")
	root := t.TempDir()
	key := make([]byte, 32)
	initial, err := storage.Open(filepath.Join(root, "initial.wal"), key)
	if err != nil {
		t.Fatal(err)
	}
	checkpointPath := filepath.Join(root, "store.wal")
	if _, err := initial.CreateCheckpoint(checkpointPath, key); err != nil {
		_ = initial.Close()
		t.Fatal("create checkpoint-v3 test store:", err)
	}
	if err := initial.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(checkpointPath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cfg := DefaultConfig()
	cfg.Address = "127.0.0.1:0"
	cfg.RequestsPerMinute = 1000
	cfg.ServerCertFile, cfg.ServerKeyFile, cfg.ClientCAFile = certs.serverCert, certs.serverKey, certs.caFile
	cfg.Principals["nekotori"] = Principal{Role: RoleApplication, Namespaces: []string{"test", "other"},
		Operations: []string{"capabilities", "health", "readiness", "stats", "get", "put", "economy-daily", "economy-balance", "economy-history", "economy-reconcile", "economy-transfer", "economy-adjust", "moderation-history", "command-execute", "command-register", "sorted-set-read", "sorted-set-write", "counter-read", "counter-write", "hash-read", "hash-write", "set-read", "set-write", "list-read", "list-write", "vector-collection-create", "vector-upsert", "vector-get", "vector-delete", "vector-search"}}
	cfg.Principals["otherapp"] = Principal{Role: RoleApplication, Namespaces: []string{"test"}, Operations: []string{"get", "economy-balance", "command-execute", "sorted-set-read", "sorted-set-write", "counter-read", "counter-write", "hash-read", "hash-write", "set-read", "set-write", "list-read", "list-write"}}
	cfg.Principals["ungranted"] = Principal{Role: RoleApplication, Namespaces: []string{"test"}, Operations: []string{"sorted-set-read", "counter-read"}}
	cfg.Principals["nekoadmin"] = Principal{Role: RoleAdmin, Namespaces: []string{"test"},
		Operations: []string{"command-register", "economy-adjust", "economy-history"}, CommandTargets: []string{"nekotori"}}
	cfg.Principals["observer"] = Principal{Role: RoleReadOnly, Namespaces: []string{"test"},
		Operations: []string{"metrics", "get", "put", "economy-balance", "economy-history", "economy-reconcile", "economy-daily", "moderation-history", "command-execute", "command-register", "sorted-set-read", "sorted-set-write", "counter-read", "counter-write", "hash-read", "hash-write", "set-read", "set-write", "list-read", "list-write"}}
	cfg.Principals["jc-monitor"] = Principal{Role: RoleController, Namespaces: []string{"controller-test"},
		Operations: []string{"capabilities", "health", "stats", "get", "put", "economy-balance", "economy-daily", "vector-get", "vector-search", "vector-upsert"}}
	server, err := New(cfg, store)
	if err != nil {
		t.Fatal(err)
	}
	baseListener, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		t.Fatal(err)
	}
	listener := &countingListener{Listener: baseListener}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			t.Errorf("graceful shutdown: %v", err)
		}
		if err := <-serveDone; err != nil {
			t.Errorf("serve: %v", err)
		}
	})

	clientConfig := client.Config{Address: listener.Addr().String(), ServerName: "nekodb.test", CAFile: certs.caFile,
		ClientCert: certs.clientCert, ClientKey: certs.clientKey, Timeout: 2 * time.Second}
	db, err := client.New(clientConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	adminCertificate, adminKey := makeClientCertificate(t, certs, "nekoadmin")
	adminDB, err := client.New(client.Config{Address: listener.Addr().String(), ServerName: "nekodb.test", CAFile: certs.caFile,
		ClientCert: adminCertificate, ClientKey: adminKey, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal("initialize synthetic administrator client")
	}
	t.Cleanup(func() { _ = adminDB.Close() })
	controllerCertificate, controllerKey := makeClientCertificate(t, certs, "jc-monitor")
	controllerDB, err := client.New(client.Config{Address: listener.Addr().String(), ServerName: "nekodb.test", CAFile: certs.caFile,
		ClientCert: controllerCertificate, ClientKey: controllerKey, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal("initialize synthetic controller client:", err)
	}
	t.Cleanup(func() { _ = controllerDB.Close() })
	if _, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "pool-health-1", Operation: "health"}); err != nil {
		t.Fatalf("first pooled health request: %v", err)
	}
	if _, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "pool-health-2", Operation: "health"}); err != nil {
		t.Fatalf("second pooled health request: %v", err)
	}
	if accepted := listener.accepted.Load(); accepted != 1 {
		t.Fatalf("two serial mTLS requests opened %d connections, want 1", accepted)
	}
	capabilities, err := db.Capabilities(ctx, "nekotori-capabilities")
	if err != nil || capabilities.ProtocolVersion != v1.Version || len(capabilities.Operations) == 0 {
		t.Fatalf("authenticated capability discovery=%+v err=%v", capabilities, err)
	}
	if !contains(capabilities.Operations, "economy-daily") || !contains(capabilities.Operations, "command-execute") {
		t.Fatalf("capability discovery omitted granted operations: %v", capabilities.Operations)
	}
	controllerCapabilities, err := controllerDB.Capabilities(ctx, "jc-controller-capabilities")
	if err != nil || controllerCapabilities.ProtocolVersion != v1.Version ||
		!contains(controllerCapabilities.Operations, "get") || !contains(controllerCapabilities.Operations, "economy-balance") ||
		contains(controllerCapabilities.Operations, "put") || contains(controllerCapabilities.Operations, "economy-daily") ||
		!contains(controllerCapabilities.Operations, "vector-get") || !contains(controllerCapabilities.Operations, "vector-search") ||
		contains(controllerCapabilities.Operations, "vector-upsert") {
		t.Fatalf("controller capabilities=%+v err=%v", controllerCapabilities, err)
	}
	vectorWriteResponse, err := controllerDB.Do(ctx, v1.Request{Version: v1.Version, RequestID: "jc-vector-write-denied", Operation: "vector-upsert",
		Namespace: "controller-test", GuildID: "123456789012345678", VectorCollection: "items", VectorID: "blocked", Vector: []float32{1, 0}, IdempotencyKey: "jc-vector-write"})
	if err != nil || vectorWriteResponse.OK || vectorWriteResponse.Code != "FORBIDDEN" {
		t.Fatalf("controller vector mutation response=%+v err=%v", vectorWriteResponse, err)
	}
	writeResponse, err := controllerDB.Do(ctx, v1.Request{Version: v1.Version, RequestID: "jc-controller-write-denied", Operation: "put",
		Namespace: "controller-test", Key: "must-not-write", Value: []byte("synthetic"), IdempotencyKey: "controller-write"})
	if err != nil || writeResponse.OK || writeResponse.Code != "FORBIDDEN" {
		t.Fatalf("controller mutation response=%+v err=%v", writeResponse, err)
	}
	_, _, err = db.AdjustWallet(ctx, "test", "guild-1", "user-1", "operator-1", 50, "test grant", "adjust-app-denied", "adjust-app-request")
	if err == nil || !strings.Contains(err.Error(), "FORBIDDEN") {
		t.Fatalf("application client adjustment error=%v, want role denial despite an explicit operation grant", err)
	}
	adjustment, duplicate, err := adminDB.AdjustWallet(ctx, "test", "guild-1", "user-1", "operator-1", 50,
		"verified test grant", "adjust-admin-1", "adjust-admin-request-1")
	if err != nil || duplicate || adjustment.Balance != 50 || adjustment.ActorID != "operator-1" {
		t.Fatalf("administrator adjustment=%+v duplicate=%v err=%v", adjustment, duplicate, err)
	}
	adjustment, duplicate, err = adminDB.AdjustWallet(ctx, "test", "guild-1", "user-1", "operator-1", 50,
		"verified test grant", "adjust-admin-1", "adjust-admin-request-2")
	if err != nil || !duplicate || adjustment.Balance != 50 {
		t.Fatalf("administrator adjustment replay=%+v duplicate=%v err=%v", adjustment, duplicate, err)
	}
	page, err := adminDB.EconomyHistory(ctx, "test", "guild-1", "user-1", "", "adjust-history-1", 10)
	if err != nil || len(page.Entries) != 1 || page.Entries[0].Kind != "adjustment" || page.Entries[0].ActorID != "operator-1" ||
		page.Entries[0].Reason != "verified test grant" {
		t.Fatalf("administrator adjustment history=%+v err=%v", page, err)
	}
	storageStats, err := db.StorageStats(ctx, "storage-stats-1")
	if err != nil || !storageStats.Ready || storageStats.MaxWALBytes < storageStats.WALBytes ||
		storageStats.MaxLiveKeys < storageStats.LiveKeys || storageStats.MaxReceipts < storageStats.Receipts {
		t.Fatalf("authenticated storage stats=%+v err=%v", storageStats, err)
	}
	if _, err := db.RecentModerationCases(ctx, "test", "guild-1", 21, "history-limit"); !errors.Is(err, v1.ErrInvalidFrame) {
		t.Fatalf("oversized history request error=%v", err)
	}
	dailyDefinition := v1.CommandDefinition{Name: "daily", Version: 1, Kind: "economy.daily.v1", Enabled: true,
		DailyReward: 150, CooldownMS: int64(24 * time.Hour / time.Millisecond)}
	if _, err := db.RegisterCommand(ctx, "nekotori", "test", dailyDefinition); err == nil || !strings.Contains(err.Error(), "FORBIDDEN") {
		t.Fatalf("application principal registered command definition: %v", err)
	}
	adminCert, adminKey := makeClientCertificate(t, certs, "nekoadmin")
	admin, err := client.New(client.Config{Address: listener.Addr().String(), ServerName: "nekodb.test", CAFile: certs.caFile,
		ClientCert: adminCert, ClientKey: adminKey, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	if _, err := admin.RegisterCommand(ctx, "nekotori", "test", dailyDefinition); err != nil {
		t.Fatalf("admin command registration: %v", err)
	}
	if _, err := admin.RegisterCommand(ctx, "otherapp", "test", dailyDefinition); err == nil || !strings.Contains(err.Error(), "FORBIDDEN") {
		t.Fatalf("admin registered an unlisted command target: %v", err)
	}
	reminderDefinition := v1.CommandDefinition{Name: "reminder", Version: 1, Kind: "utility.reminder.v1", Enabled: true}
	if _, err := admin.RegisterCommand(ctx, "nekotori", "test", reminderDefinition); err != nil {
		t.Fatalf("admin reminder command registration: %v", err)
	}
	reminderDue := time.Now().UTC().Add(2 * time.Minute)
	reminderCreate := v1.Request{Version: v1.Version, RequestID: "reminder-create-request", Operation: "command-execute",
		Command: "reminder", Namespace: "test", GuildID: "guild-reminder", UserID: "member-reminder",
		ReminderAction: "create", ReminderID: "reminder-create-id", ReminderText: "drink water", ReminderDueAt: &reminderDue}
	createdReminder, err := db.Do(ctx, reminderCreate)
	if err != nil || !createdReminder.OK || createdReminder.CommandResult == nil || createdReminder.CommandResult.Kind != "utility.reminder.v1" || createdReminder.CommandResult.Duplicate {
		t.Fatalf("create reminder response=%+v err=%v", createdReminder, err)
	}
	reminderCreate.RequestID = "reminder-create-replay"
	replayedReminder, err := db.Do(ctx, reminderCreate)
	if err != nil || !replayedReminder.OK || replayedReminder.CommandResult == nil || !replayedReminder.CommandResult.Duplicate {
		t.Fatalf("replay reminder response=%+v err=%v", replayedReminder, err)
	}
	listedReminder, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "reminder-list-request", Operation: "command-execute",
		Command: "reminder", Namespace: "test", GuildID: "guild-reminder", UserID: "member-reminder", ReminderAction: "list", ReminderLimit: 20})
	if err != nil || !listedReminder.OK || listedReminder.CommandResult == nil || len(listedReminder.CommandResult.Reminders) != 1 {
		t.Fatalf("list reminder response=%+v err=%v", listedReminder, err)
	}
	balanceDefinition := v1.CommandDefinition{Name: "balance", Version: 1, Kind: "economy.balance.v1", Enabled: true}
	profileDefinition := v1.CommandDefinition{Name: "profile", Version: 1, Kind: "economy.profile.v1", Enabled: true}
	transferDefinition := v1.CommandDefinition{Name: "pay", Version: 1, Kind: "economy.transfer.v1", Enabled: true}
	weeklyDefinition := v1.CommandDefinition{Name: "weekly", Version: 1, Kind: "economy.weekly.v1", Enabled: true,
		RewardAmount: 500, CooldownMS: int64(7 * 24 * time.Hour / time.Millisecond)}
	robDefinition := v1.CommandDefinition{Name: "rob", Version: 1, Kind: "economy.rob.v1", Enabled: true,
		CooldownMS: int64(time.Hour / time.Millisecond), RobSuccessBPS: 10_000, RobMaxAmount: 25}
	loanDefinition := v1.CommandDefinition{Name: "loan", Version: 1, Kind: "economy.loan.v1", Enabled: true,
		LoanLimit: 1_000, LoanInterestBPS: 500}
	stockDefinition := v1.CommandDefinition{Name: "stocks", Version: 1, Kind: "economy.stockmarket.v1", Enabled: true,
		StockAssets: []v1.StockDefinition{{ID: "moon", Name: "Moonlight Co.", InitialPrice: 100,
			MinimumPrice: 50, MaximumPrice: 200, MaxDailyMoveBPS: 0, DividendBPS: 1_000}}}
	cryptoDefinition := v1.CommandDefinition{Name: "crypto", Version: 1, Kind: "economy.crypto.v1", Enabled: true,
		CryptoAssets: []v1.CryptoDefinition{{ID: "moonstone", Name: "Moonstone", PriceNekoCoins: 25}}}
	workDefinition := v1.CommandDefinition{Name: "work", Version: 1, Kind: "economy.work.v1", Enabled: true,
		RewardAmount: 25, CooldownMS: int64(time.Hour / time.Millisecond)}
	upgradeDefinition := v1.CommandDefinition{Name: "upgrade", Version: 1, Kind: "economy.upgrade.v1", Enabled: true,
		UpgradeBaseCost: 100, UpgradeCostStep: 50, UpgradeMaxLevel: 2, UpgradeBonusBPS: 1_000}
	companyDefinition := v1.CommandDefinition{Name: "firma", Version: 1, Kind: "economy.company.v1", Enabled: true,
		CompanyFoundingCost: 25, CompanyDailyRevenue: 10, CompanyUpgradeBaseCost: 10,
		CompanyUpgradeCostStep: 5, CompanyRevenuePerLevel: 2, CompanyMaxLevel: 3}
	propertyDefinition := v1.CommandDefinition{Name: "immobilie", Version: 1, Kind: "economy.property.v1", Enabled: true,
		PropertyPurchaseCost: 20, PropertyDailyIncome: 5}
	slotsDefinition := v1.CommandDefinition{Name: "slots", Version: 1, Kind: "economy.slots.v1", Enabled: true,
		CooldownMS: 1_000, MaxBet: 50, SlotSymbols: []v1.SlotSymbol{{ID: "moon", Name: "Moon", Weight: 1, PayoutMultiplier: 20_000},
			{ID: "star", Name: "Star", Weight: 1, PayoutMultiplier: 10_000}, {ID: "bell", Name: "Bell", Weight: 1}}}
	coinflipDefinition := v1.CommandDefinition{Name: "coinflip", Version: 1, Kind: "economy.coinflip.v1", Enabled: true,
		CooldownMS: 1_000, MaxBet: 50}
	rpsDefinition := v1.CommandDefinition{Name: "rockpaperscissors", Version: 1, Kind: "economy.rockpaperscissors.v1", Enabled: true,
		CooldownMS: 1_000, MaxBet: 50}
	experienceDefinition := v1.CommandDefinition{Name: "experience", Version: 1, Kind: "economy.experience.v1", Enabled: true,
		RewardAmount: 10, CooldownMS: int64(time.Minute / time.Millisecond)}
	purchaseDefinition := v1.CommandDefinition{Name: "buy", Version: 1, Kind: "economy.purchase.v1", Enabled: true,
		CalendarCommand: "collection",
		Products: []v1.CatalogProduct{{ID: "dynamic-cup", Name: "Dynamic Tea Cup", Price: 10, StockLimit: 5,
			Pricing: &v1.PriceRule{Step: 2, Floor: 5, Ceiling: 20}},
			{ID: "tea-cup", Name: "Royal Tea Cup", Price: 30},
			{ID: "storybook", Name: "Storybook", Price: 45},
			{ID: "zz-nails", Name: "Ribbon Nails", Price: 40, CollectionID: "always", Category: "nails",
				NailDesign: &v1.NailDesign{Colors: []string{"#B7D6F2"}, Shape: "almond", Length: "short",
					Design: "Ribbon shimmer", Finish: "pearl", Rarity: "rare", Season: "winter"}}}}
	inventoryDefinition := v1.CommandDefinition{Name: "inventory", Version: 1, Kind: "economy.inventory.v1", Enabled: true}
	wardrobeDefinition := v1.CommandDefinition{Name: "wardrobe", Version: 1, Kind: "boutique.wardrobe.v1", Enabled: true,
		Products: []v1.CatalogProduct{{ID: "tea-cup", Name: "Royal Tea Cup", Slot: "accessory"}}}
	transformationDefinition := v1.CommandDefinition{Name: "transform", Version: 1, Kind: "persona.transformation.v1", Enabled: true,
		Transformations: []v1.TransformationVariant{{ID: "mooncat", Name: "Moonlit Neko", Ears: "silver", Tail: "ribbon", Outfit: "starlight"}}}
	personaDefinition := v1.CommandDefinition{Name: "persona-mention", Version: 1, Kind: "persona.response.v1", Enabled: true,
		ResponseVariants: []v1.PersonaResponseVariant{{ID: "boutique", Context: "mention", Text: "I was just passing by the Neko Boutique. ♡", Weight: 3},
			{ID: "bells", Context: "mention", Text: "A little bell rang, and here I am.", Weight: 1},
			{ID: "german", Context: "mention", Locale: "de", Text: "Ich war nur in der Neko Boutique unterwegs. ♡", Weight: 1},
			{ID: "swiss-german", Context: "mention", Locale: "de-CH", Text: "Ich war nur kurz in der Neko-Boutique. ♡", Weight: 1}}}
	calendarDefinition := v1.CommandDefinition{Name: "collection", Version: 1, Kind: "boutique.calendar.v1", Enabled: true,
		Calendar: &v1.FashionCalendar{TimeZone: "Europe/Berlin", Region: "de", DefaultCollection: "everyday",
			Guilds:  []v1.GuildCalendarSettings{{GuildID: "guild-rotated", TimeZone: "Europe/Berlin", DefaultCollection: "autumn"}},
			Seasons: []v1.SeasonRange{{Name: "winter", StartDate: "10-01", EndDate: "03-31"}},
			Segments: []v1.DaySegment{{Name: "day", StartTime: "06:00", EndTime: "18:00"},
				{Name: "evening", StartTime: "18:00", EndTime: "22:00"}, {Name: "night", StartTime: "22:00", EndTime: "06:00"}},
			Events: []v1.CalendarEvent{{ID: "halloween", Name: "Halloween", Date: "2026-10-31", Region: "de"}},
			Rules: []v1.CollectionRule{{CollectionID: "always", Name: "Royal Season", Priority: 100},
				{GuildID: "guild-rotated", CollectionID: "autumn", Name: "Autumn Capsule", Priority: 200}}}}
	moderationDefinition := v1.CommandDefinition{Name: "moderation-case", Version: 1, Kind: "moderation.case.v1", Enabled: true}
	modmailDefinition := v1.CommandDefinition{Name: "modmail", Version: 1, Kind: "modmail.session.v1", Enabled: true}
	transcriptDefinition := v1.CommandDefinition{Name: "modmail-transcript", Version: 1, Kind: "modmail.transcript.v1", Enabled: true,
		TranscriptRetentionMS: int64(48 * time.Hour / time.Millisecond)}
	socialDefinition := v1.CommandDefinition{Name: "social", Version: 1, Kind: "social.interaction.v1", Enabled: true,
		SocialCooldownMS: int64(10 * time.Second / time.Millisecond)}
	for _, definition := range []v1.CommandDefinition{balanceDefinition, profileDefinition, purchaseDefinition, inventoryDefinition,
		wardrobeDefinition, transformationDefinition, personaDefinition, calendarDefinition, moderationDefinition, modmailDefinition, transcriptDefinition, socialDefinition} {
		if _, err := admin.RegisterCommand(ctx, "nekotori", "test", definition); err != nil {
			t.Fatalf("register %s: %v", definition.Name, err)
		}
	}
	careerDefinition := v1.CommandDefinition{Name: "career", Version: 1, Kind: "economy.career.v1", Enabled: true,
		CareerSwitchCooldownMS: int64(24 * time.Hour / time.Millisecond), Careers: []v1.CareerTrack{
			{Code: "ballet", Name: "Ballet", Actions: []v1.CareerAction{
				{Code: "class", Name: "Ballet class", Experience: 100, Reward: 20, CooldownMS: 60_000},
				{Code: "showcase", Name: "Royal showcase", Experience: 10, Reward: 5, CooldownMS: 60_000, RequiredLevel: 2,
					Prerequisites: []v1.CareerPrerequisite{{CareerCode: "ballet", ActionCode: "class"}}},
			}},
			{Code: "volleyball", Name: "Volleyball", Actions: []v1.CareerAction{{Code: "court-practice", Name: "Court practice", Experience: 12, Reward: 15, CooldownMS: 60_000}}},
			{Code: "cheer", Name: "Cheer", Actions: []v1.CareerAction{{Code: "squad-practice", Name: "Squad practice", Experience: 8, Reward: 10, CooldownMS: 60_000}}},
		}}
	if _, err := admin.RegisterCommand(ctx, "nekotori", "test", careerDefinition); err != nil {
		t.Fatalf("register career command over mTLS: %v", err)
	}
	careerCall := func(request v1.Request) v1.Response {
		request.Version, request.Operation, request.Command, request.Namespace = v1.Version, "command-execute", "career", "test"
		if request.GuildID == "" {
			request.GuildID = "guild-career"
		}
		if request.UserID == "" {
			request.UserID = "user-career"
		}
		response, callErr := db.Do(ctx, request)
		if callErr != nil {
			t.Fatalf("career protocol request failed: %v", callErr)
		}
		return response
	}
	careerProfile := careerCall(v1.Request{RequestID: "career-profile", CareerAction: "profile"})
	if !careerProfile.OK || careerProfile.CommandResult == nil || careerProfile.CommandResult.CareerProfile == nil ||
		len(careerProfile.CommandResult.CareerProfile.Careers) != 3 {
		t.Fatalf("career profile over mTLS=%+v", careerProfile)
	}
	lockedShowcaseProfile := careerProfile.CommandResult.CareerProfile.Careers[0].Actions[1]
	if lockedShowcaseProfile.PrerequisitesMet || len(lockedShowcaseProfile.MissingPrerequisites) != 1 ||
		lockedShowcaseProfile.MissingPrerequisites[0] != (v1.CareerPrerequisite{CareerCode: "ballet", ActionCode: "class"}) {
		t.Fatalf("missing prerequisite not exposed in protocol profile: %+v", lockedShowcaseProfile)
	}
	careerSelected := careerCall(v1.Request{RequestID: "career-select", CareerAction: "select", CareerCode: "ballet", IdempotencyKey: "career-select"})
	if !careerSelected.OK || careerSelected.CommandResult == nil || careerSelected.CommandResult.Career == nil ||
		careerSelected.CommandResult.Career.CareerCode != "ballet" {
		t.Fatalf("career selection over mTLS=%+v", careerSelected)
	}
	lockedShowcase := careerCall(v1.Request{RequestID: "career-showcase-locked", CareerAction: "practice", CareerActivity: "showcase",
		IdempotencyKey: "career-showcase-locked"})
	if lockedShowcase.OK || lockedShowcase.Code != "CAREER_ACTION_LOCKED" {
		t.Fatalf("locked career action response=%+v", lockedShowcase)
	}
	careerPracticeRequest := v1.Request{RequestID: "career-practice", CareerAction: "practice", CareerActivity: "class", IdempotencyKey: "career-practice"}
	careerPractice := careerCall(careerPracticeRequest)
	if !careerPractice.OK || careerPractice.CommandResult == nil || careerPractice.CommandResult.Career == nil ||
		careerPractice.CommandResult.Career.Balance != 20 || careerPractice.CommandResult.Career.ExperienceTotal != 100 {
		t.Fatalf("career practice over mTLS=%+v", careerPractice)
	}
	careerPracticeReplay := careerCall(careerPracticeRequest)
	if !careerPracticeReplay.OK || careerPracticeReplay.CommandResult == nil || !careerPracticeReplay.CommandResult.Duplicate ||
		careerPracticeReplay.CommandResult.Career == nil || careerPracticeReplay.CommandResult.Career.Balance != 20 {
		t.Fatalf("career practice replay over mTLS=%+v", careerPracticeReplay)
	}
	careerUnlockedProfile := careerCall(v1.Request{RequestID: "career-profile-unlocked", CareerAction: "profile"})
	if !careerUnlockedProfile.OK || careerUnlockedProfile.CommandResult.CareerProfile.Careers[0].Level != 2 ||
		careerUnlockedProfile.CommandResult.CareerProfile.Careers[0].Actions[1].RequiredLevel != 2 ||
		!careerUnlockedProfile.CommandResult.CareerProfile.Careers[0].Actions[1].PrerequisitesMet ||
		!careerUnlockedProfile.CommandResult.CareerProfile.Careers[0].Actions[1].Available {
		t.Fatalf("career unlock profile=%+v", careerUnlockedProfile)
	}
	careerShowcase := careerCall(v1.Request{RequestID: "career-showcase-unlocked", CareerAction: "practice", CareerActivity: "showcase",
		IdempotencyKey: "career-showcase-unlocked"})
	if !careerShowcase.OK || careerShowcase.CommandResult.Career == nil || careerShowcase.CommandResult.Career.ActionCode != "showcase" {
		t.Fatalf("unlocked career action=%+v", careerShowcase)
	}
	otherGuildCareer := careerCall(v1.Request{RequestID: "career-other-guild", GuildID: "guild-other", CareerAction: "profile"})
	if !otherGuildCareer.OK || otherGuildCareer.CommandResult == nil || otherGuildCareer.CommandResult.CareerProfile == nil ||
		otherGuildCareer.CommandResult.CareerProfile.SelectedCode != "" {
		t.Fatalf("career state leaked across guilds: %+v", otherGuildCareer)
	}
	personaRequest := v1.Request{Version: v1.Version, RequestID: "persona-message-100", Operation: "command-execute",
		Command: "persona-mention", Namespace: "test", GuildID: "guild-command", UserID: "user-command", ResponseContext: "mention", ResponseLocale: "de-CH"}
	personaResponse, err := db.Do(ctx, personaRequest)
	if err != nil || !personaResponse.OK || personaResponse.CommandResult == nil ||
		personaResponse.CommandResult.PersonaResponse != "Ich war nur kurz in der Neko-Boutique. ♡" {
		t.Fatalf("dynamic persona response=%+v err=%v", personaResponse, err)
	}
	personaReplay, err := db.Do(ctx, personaRequest)
	if err != nil || !personaReplay.OK || personaReplay.CommandResult == nil ||
		personaReplay.CommandResult.PersonaResponse != personaResponse.CommandResult.PersonaResponse {
		t.Fatalf("persona request replay=%+v original=%+v err=%v", personaReplay, personaResponse, err)
	}
	personaRequest.RequestID, personaRequest.ResponseLocale = "persona-message-102", "de-AT"
	languageFallback, err := db.Do(ctx, personaRequest)
	if err != nil || !languageFallback.OK || languageFallback.CommandResult == nil ||
		languageFallback.CommandResult.PersonaResponse != "Ich war nur in der Neko Boutique unterwegs. ♡" {
		t.Fatalf("persona language fallback=%+v err=%v", languageFallback, err)
	}
	updatedPersona := personaDefinition
	updatedPersona.Version = 2
	updatedPersona.ResponseVariants = []v1.PersonaResponseVariant{{ID: "fresh", Context: "mention", Text: "The updated response pool is live.", Weight: 1}}
	if _, err := admin.RegisterCommand(ctx, "nekotori", "test", updatedPersona); err != nil {
		t.Fatalf("update response pool: %v", err)
	}
	personaRequest.RequestID, personaRequest.ResponseLocale = "persona-message-101", "ja-JP"
	updatedResponse, err := db.Do(ctx, personaRequest)
	if err != nil || !updatedResponse.OK || updatedResponse.CommandResult == nil ||
		updatedResponse.CommandResult.PersonaResponse != "The updated response pool is live." {
		t.Fatalf("updated persona response=%+v err=%v", updatedResponse, err)
	}
	for i := 0; i < 3; i++ {
		_, _, err := db.RecordModerationCase(ctx, "test", "guild-1", "mod-1", "user-1", "warn", "synthetic reason", 0,
			"history-request-"+strconv.Itoa(i), "history-idempotency-"+strconv.Itoa(i))
		if err != nil {
			t.Fatalf("record synthetic moderation case: %v", err)
		}
	}
	history, err := db.RecentModerationCases(ctx, "test", "guild-1", 2, "history-list-1")
	if err != nil || len(history) != 2 || history[0].Number != 3 || history[1].Number != 2 {
		t.Fatalf("recent moderation history=%+v err=%v", history, err)
	}
	singleCase, err := db.ModerationCase(ctx, "test", "guild-1", 1, "history-case-1")
	if err != nil || singleCase.Number != 1 || singleCase.TargetID != "user-1" || singleCase.Reason != "synthetic reason" {
		t.Fatalf("single moderation case=%+v err=%v", singleCase, err)
	}
	otherGuildHistory, err := db.RecentModerationCases(ctx, "test", "guild-2", 5, "history-list-2")
	if err != nil || len(otherGuildHistory) != 0 {
		t.Fatalf("guild-isolated history=%+v err=%v", otherGuildHistory, err)
	}
	if _, err := db.ModerationCase(ctx, "test", "guild-2", 1, "history-case-isolated"); err == nil {
		t.Fatal("single moderation case crossed guild boundaries")
	}
	if _, err := admin.RegisterCommand(ctx, "nekotori", "test", transferDefinition); err != nil {
		t.Fatal(err)
	}
	for _, definition := range []v1.CommandDefinition{weeklyDefinition, workDefinition, experienceDefinition, slotsDefinition, coinflipDefinition, rpsDefinition, robDefinition, stockDefinition, cryptoDefinition, loanDefinition, upgradeDefinition, companyDefinition, propertyDefinition} {
		if _, err := admin.RegisterCommand(ctx, "nekotori", "test", definition); err != nil {
			t.Fatalf("register %s: %v", definition.Name, err)
		}
	}
	if _, err := db.ExecuteCommand(ctx, "test", "daily", "upgrade-guild", "upgrade-user", "", 0,
		"upgrade-fund", "upgrade-fund"); err != nil {
		t.Fatalf("fund upgrade integration user: %v", err)
	}
	upgradeBuyRequest := v1.Request{Version: v1.Version, RequestID: "upgrade-buy-1", Operation: "command-execute",
		Command: "upgrade", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user",
		UpgradeAction: "buy", IdempotencyKey: "upgrade-purchase-1"}
	upgradeBuy, err := db.Do(ctx, upgradeBuyRequest)
	if err != nil || !upgradeBuy.OK || upgradeBuy.CommandResult == nil || upgradeBuy.CommandResult.Upgrade == nil ||
		upgradeBuy.CommandResult.Upgrade.Level != 1 || upgradeBuy.CommandResult.Upgrade.Balance != 50 {
		t.Fatalf("work upgrade mTLS request=%+v err=%v", upgradeBuy, err)
	}
	upgradeBuyRequest.RequestID = "upgrade-buy-retry"
	upgradeReplay, err := db.Do(ctx, upgradeBuyRequest)
	if err != nil || !upgradeReplay.OK || upgradeReplay.CommandResult == nil || !upgradeReplay.CommandResult.Duplicate ||
		upgradeReplay.CommandResult.Upgrade == nil || upgradeReplay.CommandResult.Upgrade.Balance != 50 {
		t.Fatalf("work upgrade replay over mTLS response=%+v err=%v", upgradeReplay, err)
	}
	upgradeStatus, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "upgrade-status", Operation: "command-execute",
		Command: "upgrade", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user", UpgradeAction: "status"})
	if err != nil || !upgradeStatus.OK || upgradeStatus.CommandResult == nil || upgradeStatus.CommandResult.Upgrade == nil ||
		upgradeStatus.CommandResult.Upgrade.Level != 1 || upgradeStatus.CommandResult.Upgrade.NextCost != 150 {
		t.Fatalf("work upgrade status over mTLS response=%+v err=%v", upgradeStatus, err)
	}
	upgradedWork, err := db.ExecuteCommand(ctx, "test", "work", "upgrade-guild", "upgrade-user", "", 0,
		"upgrade-work-claim", "upgrade-work-claim")
	if err != nil || upgradedWork.Reward == nil || upgradedWork.Reward.Amount != 27 || upgradedWork.Reward.BaseAmount != 25 ||
		upgradedWork.Reward.UpgradeLevel != 1 {
		t.Fatalf("upgraded work reward over mTLS=%+v err=%v", upgradedWork.Reward, err)
	}
	companyFound, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "company-found-1", Operation: "command-execute",
		Command: "firma", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user",
		CompanyAction: "found", CompanyName: "Moonlight Tea", IdempotencyKey: "company-found-key"})
	if err != nil || !companyFound.OK || companyFound.CommandResult == nil || companyFound.CommandResult.Company == nil ||
		companyFound.CommandResult.Company.FoundingCost != 25 || companyFound.CommandResult.Company.Balance != 52 {
		t.Fatalf("company founding over mTLS response=%+v err=%v", companyFound, err)
	}
	companyCollect, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "company-collect-1", Operation: "command-execute",
		Command: "firma", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user",
		CompanyAction: "collect", IdempotencyKey: "company-collect-key"})
	if err != nil || !companyCollect.OK || companyCollect.CommandResult == nil || companyCollect.CommandResult.Company == nil ||
		companyCollect.CommandResult.Company.Revenue != 10 || companyCollect.CommandResult.Company.Balance != 62 {
		t.Fatalf("company collection over mTLS response=%+v err=%v", companyCollect, err)
	}
	companyReplay, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "company-collect-retry", Operation: "command-execute",
		Command: "firma", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user",
		CompanyAction: "collect", IdempotencyKey: "company-collect-key"})
	if err != nil || !companyReplay.OK || companyReplay.CommandResult == nil || !companyReplay.CommandResult.Duplicate ||
		companyReplay.CommandResult.Company == nil || companyReplay.CommandResult.Company.Balance != 62 {
		t.Fatalf("company collection replay over mTLS response=%+v err=%v", companyReplay, err)
	}
	companyUpgrade, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "company-upgrade-1", Operation: "command-execute",
		Command: "firma", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user",
		CompanyAction: "upgrade", IdempotencyKey: "company-upgrade-key"})
	if err != nil || !companyUpgrade.OK || companyUpgrade.CommandResult == nil || companyUpgrade.CommandResult.Company == nil ||
		companyUpgrade.CommandResult.Company.Level != 1 || companyUpgrade.CommandResult.Company.DailyRevenue != 12 ||
		companyUpgrade.CommandResult.Company.UpgradeCost != 10 || companyUpgrade.CommandResult.Company.Balance != 52 {
		t.Fatalf("company upgrade over mTLS response=%+v err=%v", companyUpgrade, err)
	}
	companyUpgradeReplay, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "company-upgrade-retry", Operation: "command-execute",
		Command: "firma", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user",
		CompanyAction: "upgrade", IdempotencyKey: "company-upgrade-key"})
	if err != nil || !companyUpgradeReplay.OK || companyUpgradeReplay.CommandResult == nil || !companyUpgradeReplay.CommandResult.Duplicate ||
		companyUpgradeReplay.CommandResult.Company == nil || companyUpgradeReplay.CommandResult.Company.Balance != 52 {
		t.Fatalf("company upgrade replay over mTLS response=%+v err=%v", companyUpgradeReplay, err)
	}
	companyRename, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "company-rename-1", Operation: "command-execute",
		Command: "firma", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user",
		CompanyAction: "rename", CompanyName: "Midnight Tea Room", IdempotencyKey: "company-rename-key"})
	if err != nil || !companyRename.OK || companyRename.CommandResult == nil || companyRename.CommandResult.Company == nil ||
		companyRename.CommandResult.Company.Name != "Midnight Tea Room" || companyRename.CommandResult.Company.Balance != 52 {
		t.Fatalf("company rename over mTLS response=%+v err=%v", companyRename, err)
	}
	companyRenameReplay, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "company-rename-retry", Operation: "command-execute",
		Command: "firma", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user",
		CompanyAction: "rename", CompanyName: "Midnight Tea Room", IdempotencyKey: "company-rename-key"})
	if err != nil || !companyRenameReplay.OK || companyRenameReplay.CommandResult == nil || !companyRenameReplay.CommandResult.Duplicate ||
		companyRenameReplay.CommandResult.Company == nil || companyRenameReplay.CommandResult.Company.Name != "Midnight Tea Room" {
		t.Fatalf("company rename replay over mTLS response=%+v err=%v", companyRenameReplay, err)
	}
	propertyBuy, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "property-buy-1", Operation: "command-execute",
		Command: "immobilie", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user",
		PropertyAction: "buy", IdempotencyKey: "property-buy-key"})
	if err != nil || !propertyBuy.OK || propertyBuy.CommandResult == nil || propertyBuy.CommandResult.Property == nil ||
		propertyBuy.CommandResult.Property.PurchaseCost != 20 || propertyBuy.CommandResult.Property.Balance != 32 {
		t.Fatalf("property purchase over mTLS response=%+v err=%v", propertyBuy, err)
	}
	propertyIncome, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "property-income-1", Operation: "command-execute",
		Command: "immobilie", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user",
		PropertyAction: "collect", IdempotencyKey: "property-income-key"})
	if err != nil || !propertyIncome.OK || propertyIncome.CommandResult == nil || propertyIncome.CommandResult.Property == nil ||
		propertyIncome.CommandResult.Property.Income != 5 || propertyIncome.CommandResult.Property.Balance != 37 {
		t.Fatalf("property income over mTLS response=%+v err=%v", propertyIncome, err)
	}
	propertyPortfolioDefinition := v1.CommandDefinition{Name: "immobilie", Version: 2, Kind: "economy.property.v1", Enabled: true,
		PropertyAssets: []v1.PropertyAssetDefinition{
			{ID: "cottage", Name: "Moon Cottage", PurchaseCost: 10, DailyIncome: 3},
			{ID: "manor", Name: "Rose Manor", PurchaseCost: 20, DailyIncome: 6},
		}}
	if _, err := admin.RegisterCommand(ctx, "nekotori", "test", propertyPortfolioDefinition); err != nil {
		t.Fatalf("register property portfolio: %v", err)
	}
	propertyPortfolioStatus, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "property-portfolio-status-1", Operation: "command-execute",
		Command: "immobilie", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user", PropertyAction: "status"})
	if err != nil || !propertyPortfolioStatus.OK || propertyPortfolioStatus.CommandResult == nil || propertyPortfolioStatus.CommandResult.PropertyPortfolio == nil ||
		len(propertyPortfolioStatus.CommandResult.PropertyPortfolio.Assets) != 2 {
		t.Fatalf("property portfolio status over mTLS response=%+v err=%v", propertyPortfolioStatus, err)
	}
	propertyPortfolioBuy, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "property-portfolio-buy-1", Operation: "command-execute",
		Command: "immobilie", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user",
		PropertyAction: "buy", PropertyID: "cottage", IdempotencyKey: "property-portfolio-cottage-buy"})
	if err != nil || !propertyPortfolioBuy.OK || propertyPortfolioBuy.CommandResult == nil || propertyPortfolioBuy.CommandResult.PropertyPortfolio == nil ||
		propertyPortfolioBuy.CommandResult.PropertyPortfolio.Balance != 27 || len(propertyPortfolioBuy.CommandResult.PropertyPortfolio.Assets) != 1 ||
		!propertyPortfolioBuy.CommandResult.PropertyPortfolio.Assets[0].Owned {
		t.Fatalf("property portfolio buy over mTLS response=%+v err=%v", propertyPortfolioBuy, err)
	}
	propertyPortfolioCollect, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "property-portfolio-collect-1", Operation: "command-execute",
		Command: "immobilie", Namespace: "test", GuildID: "upgrade-guild", UserID: "upgrade-user",
		PropertyAction: "collect", PropertyID: "cottage", IdempotencyKey: "property-portfolio-cottage-collect"})
	if err != nil || !propertyPortfolioCollect.OK || propertyPortfolioCollect.CommandResult == nil || propertyPortfolioCollect.CommandResult.PropertyPortfolio == nil ||
		propertyPortfolioCollect.CommandResult.PropertyPortfolio.Income != 3 || propertyPortfolioCollect.CommandResult.PropertyPortfolio.Balance != 30 {
		t.Fatalf("property portfolio collect over mTLS response=%+v err=%v", propertyPortfolioCollect, err)
	}
	if _, err := db.ExecuteCommand(ctx, "test", "daily", "guild-command", "stock-user", "", 0,
		"stock-user-fund", "stock-user-fund"); err != nil {
		t.Fatalf("fund stock integration user: %v", err)
	}
	commandDaily, err := db.ExecuteCommand(ctx, "test", "daily", "guild-command", "user-command", "", 0,
		"command-daily-1", "command-daily-1")
	if err != nil || commandDaily.DefinitionVersion != 1 || commandDaily.Daily == nil ||
		commandDaily.Daily.Reward != 150 || commandDaily.Daily.DefinitionVersion != 1 || commandDaily.Duplicate {
		t.Fatalf("command daily=%+v err=%v", commandDaily, err)
	}
	if _, err := db.ExecuteCommand(ctx, "test", "daily", "loan-guild", "loan-user", "", 0,
		"loan-user-fund", "loan-user-fund"); err != nil {
		t.Fatalf("fund loan integration user: %v", err)
	}
	loanBorrowRequest := v1.Request{Version: v1.Version, RequestID: "loan-borrow-1", Operation: "command-execute",
		Command: "loan", Namespace: "test", GuildID: "loan-guild", UserID: "loan-user", LoanAction: "borrow",
		Amount: 100, IdempotencyKey: "loan-borrow-1"}
	loanBorrow, err := db.Do(ctx, loanBorrowRequest)
	if err != nil || !loanBorrow.OK || loanBorrow.CommandResult == nil || loanBorrow.CommandResult.Loan == nil ||
		loanBorrow.CommandResult.Loan.DebtBalance != 105 || loanBorrow.CommandResult.Loan.WalletBalance != 250 {
		t.Fatalf("loan borrow over mTLS response=%+v err=%v", loanBorrow, err)
	}
	loanBorrowRetry := loanBorrowRequest
	loanBorrowRetry.RequestID = "loan-borrow-retry"
	loanBorrowRetry.IdempotencyKey = loanBorrowRequest.IdempotencyKey
	loanBorrowReplay, err := db.Do(ctx, loanBorrowRetry)
	if err != nil || !loanBorrowReplay.OK || loanBorrowReplay.CommandResult == nil || !loanBorrowReplay.CommandResult.Duplicate ||
		loanBorrowReplay.CommandResult.Loan == nil || loanBorrowReplay.CommandResult.Loan.DebtBalance != 105 {
		t.Fatalf("loan replay over mTLS response=%+v err=%v", loanBorrowReplay, err)
	}
	loanStatus, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "loan-status-1", Operation: "command-execute",
		Command: "loan", Namespace: "test", GuildID: "loan-guild", UserID: "loan-user", LoanAction: "status", IdempotencyKey: "loan-status-1"})
	if err != nil || !loanStatus.OK || loanStatus.CommandResult == nil || loanStatus.CommandResult.Loan == nil ||
		loanStatus.CommandResult.Loan.DebtBalance != 105 || loanStatus.CommandResult.Loan.WalletBalance != 250 {
		t.Fatalf("loan status over mTLS response=%+v err=%v", loanStatus, err)
	}
	loanRepay, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "loan-repay-1", Operation: "command-execute",
		Command: "loan", Namespace: "test", GuildID: "loan-guild", UserID: "loan-user", LoanAction: "repay",
		Amount: 105, IdempotencyKey: "loan-repay-1"})
	if err != nil || !loanRepay.OK || loanRepay.CommandResult == nil || loanRepay.CommandResult.Loan == nil ||
		loanRepay.CommandResult.Loan.DebtBalance != 0 || loanRepay.CommandResult.Loan.WalletBalance != 145 {
		t.Fatalf("loan repayment over mTLS response=%+v err=%v", loanRepay, err)
	}
	loanOtherGuild, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "loan-status-other-guild", Operation: "command-execute",
		Command: "loan", Namespace: "test", GuildID: "other-guild", UserID: "loan-user", LoanAction: "status", IdempotencyKey: "loan-status-other-guild"})
	if err != nil || !loanOtherGuild.OK || loanOtherGuild.CommandResult == nil || loanOtherGuild.CommandResult.Loan == nil ||
		loanOtherGuild.CommandResult.Loan.DebtBalance != 0 || loanOtherGuild.CommandResult.Loan.WalletBalance != 0 {
		t.Fatalf("loan crossed guild boundary response=%+v err=%v", loanOtherGuild, err)
	}
	marketQuote, err := db.ExecuteStockMarket(ctx, "test", "guild-command", "stock-user", "quote", "", 0,
		"market-quote", "market-quote")
	if err != nil || marketQuote.StockMarket == nil || len(marketQuote.StockMarket.Quotes) != 1 ||
		marketQuote.StockMarket.Quotes[0].Price != 100 || marketQuote.StockMarket.Quotes[0].GuildID != "guild-command" {
		t.Fatalf("stock quote over mTLS=%+v err=%v", marketQuote, err)
	}
	marketBuy, err := db.ExecuteStockMarket(ctx, "test", "guild-command", "stock-user", "buy", "moon", 1,
		"market-buy", "market-buy")
	if err != nil || marketBuy.StockMarket == nil || marketBuy.StockMarket.Balance != 50 ||
		marketBuy.StockMarket.Position != 1 || marketBuy.StockMarket.UnitPrice != 100 {
		t.Fatalf("stock purchase over mTLS=%+v err=%v", marketBuy, err)
	}
	marketReplay, err := db.ExecuteStockMarket(ctx, "test", "guild-command", "stock-user", "buy", "moon", 1,
		"market-buy-replay", "market-buy")
	if err != nil || !marketReplay.Duplicate || marketReplay.StockMarket == nil || marketReplay.StockMarket.Balance != 50 {
		t.Fatalf("stock purchase replay over mTLS=%+v err=%v", marketReplay, err)
	}
	marketDividend, err := db.ExecuteStockMarket(ctx, "test", "guild-command", "stock-user", "dividend", "", 0,
		"market-dividend", "market-dividend")
	if err != nil || marketDividend.StockMarket == nil || marketDividend.StockMarket.Dividend != 10 ||
		marketDividend.StockMarket.Balance != 60 || marketDividend.StockMarket.DividendDay == "" {
		t.Fatalf("stock dividend over mTLS=%+v err=%v", marketDividend, err)
	}
	if repeatedDividend, err := db.ExecuteStockMarket(ctx, "test", "guild-command", "stock-user", "dividend", "", 0,
		"market-dividend-again", "market-dividend-again"); err == nil || repeatedDividend.StockMarket != nil {
		t.Fatalf("second same-day dividend succeeded: %+v err=%v", repeatedDividend, err)
	}
	marketSell, err := db.ExecuteStockMarket(ctx, "test", "guild-command", "stock-user", "sell", "moon", 1,
		"market-sell", "market-sell")
	if err != nil || marketSell.StockMarket == nil || marketSell.StockMarket.Balance != 160 || marketSell.StockMarket.Position != 0 {
		t.Fatalf("stock sale over mTLS=%+v err=%v", marketSell, err)
	}
	marketOtherGuild, err := db.ExecuteStockMarket(ctx, "test", "other-guild", "stock-user", "portfolio", "", 0,
		"market-portfolio-other-guild", "market-portfolio-other-guild")
	if err != nil || marketOtherGuild.StockMarket == nil || len(marketOtherGuild.StockMarket.Portfolio) != 0 {
		t.Fatalf("stock portfolio crossed guild boundary: %+v err=%v", marketOtherGuild, err)
	}
	if _, err := db.ExecuteCommand(ctx, "test", "daily", "guild-crypto", "crypto-user", "", 0,
		"crypto-user-fund", "crypto-user-fund"); err != nil {
		t.Fatalf("fund virtual crypto integration user: %v", err)
	}
	cryptoBuyRequest := v1.Request{Version: v1.Version, RequestID: "crypto-buy-1", Operation: "command-execute",
		Command: "crypto", Namespace: "test", GuildID: "guild-crypto", UserID: "crypto-user", CryptoAction: "buy",
		ItemID: "moonstone", Quantity: 2, IdempotencyKey: "crypto-buy-key"}
	cryptoBuy, err := db.Do(ctx, cryptoBuyRequest)
	if err != nil || !cryptoBuy.OK || cryptoBuy.CommandResult == nil || cryptoBuy.CommandResult.CryptoMarket == nil ||
		cryptoBuy.CommandResult.CryptoMarket.NekoCoinBalance != 100 || cryptoBuy.CommandResult.CryptoMarket.Holding != 2 {
		t.Fatalf("virtual crypto purchase over mTLS response=%+v err=%v", cryptoBuy, err)
	}
	cryptoReplayRequest := cryptoBuyRequest
	cryptoReplayRequest.RequestID = "crypto-buy-replay"
	cryptoReplay, err := db.Do(ctx, cryptoReplayRequest)
	if err != nil || !cryptoReplay.OK || cryptoReplay.CommandResult == nil || !cryptoReplay.CommandResult.Duplicate ||
		cryptoReplay.CommandResult.CryptoMarket == nil || cryptoReplay.CommandResult.CryptoMarket.NekoCoinBalance != 100 {
		t.Fatalf("virtual crypto replay over mTLS response=%+v err=%v", cryptoReplay, err)
	}
	cryptoWallet, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "crypto-wallet-1", Operation: "command-execute",
		Command: "crypto", Namespace: "test", GuildID: "guild-crypto", UserID: "crypto-user", CryptoAction: "wallet"})
	if err != nil || !cryptoWallet.OK || cryptoWallet.CommandResult == nil || cryptoWallet.CommandResult.CryptoMarket == nil ||
		len(cryptoWallet.CommandResult.CryptoMarket.Holdings) != 1 || cryptoWallet.CommandResult.CryptoMarket.Holdings[0].Units != 2 {
		t.Fatalf("virtual crypto wallet over mTLS response=%+v err=%v", cryptoWallet, err)
	}
	cryptoSell, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "crypto-sell-1", Operation: "command-execute",
		Command: "crypto", Namespace: "test", GuildID: "guild-crypto", UserID: "crypto-user", CryptoAction: "sell",
		ItemID: "moonstone", Quantity: 1, IdempotencyKey: "crypto-sell-key"})
	if err != nil || !cryptoSell.OK || cryptoSell.CommandResult == nil || cryptoSell.CommandResult.CryptoMarket == nil ||
		cryptoSell.CommandResult.CryptoMarket.NekoCoinBalance != 125 || cryptoSell.CommandResult.CryptoMarket.Holding != 1 {
		t.Fatalf("virtual crypto sale over mTLS response=%+v err=%v", cryptoSell, err)
	}
	for _, userID := range []string{"rob-actor", "rob-target"} {
		if _, err := db.ExecuteCommand(ctx, "test", "daily", "guild-rob", userID, "", 0,
			"rob-fund-"+userID, "rob-fund-"+userID); err != nil {
			t.Fatalf("fund robbery integration user %s: %v", userID, err)
		}
	}
	robResult, err := db.ExecuteCommand(ctx, "test", "rob", "guild-rob", "rob-actor", "rob-target", 0,
		"rob-protocol-1", "rob-protocol-1")
	if err != nil || robResult.Rob == nil || !robResult.Rob.Succeeded || robResult.Rob.Amount != 25 ||
		robResult.Rob.ActorBalance != 175 || robResult.Rob.TargetBalance != 125 {
		t.Fatalf("rob command definition and result over mTLS=%+v err=%v", robResult, err)
	}
	updatedDaily := dailyDefinition
	updatedDaily.Version, updatedDaily.DailyReward = 2, 200
	if _, err := admin.RegisterCommand(ctx, "nekotori", "test", updatedDaily); err != nil {
		t.Fatal(err)
	}
	replayedDaily, err := db.ExecuteCommand(ctx, "test", "daily", "guild-command", "user-command", "", 0,
		"command-daily-replay", "command-daily-1")
	if err != nil || !replayedDaily.Duplicate || replayedDaily.DefinitionVersion != 1 || replayedDaily.Daily == nil || replayedDaily.Daily.Reward != 150 {
		t.Fatalf("command replay after rule update=%+v err=%v", replayedDaily, err)
	}
	newRuleDaily, err := db.ExecuteCommand(ctx, "test", "daily", "guild-command", "new-user", "", 0,
		"command-daily-2", "command-daily-2")
	if err != nil || newRuleDaily.DefinitionVersion != 2 || newRuleDaily.Daily == nil || newRuleDaily.Daily.Reward != 200 {
		t.Fatalf("updated command daily=%+v err=%v", newRuleDaily, err)
	}
	commandTransfer, err := db.ExecuteCommand(ctx, "test", "pay", "guild-command", "user-command", "recipient-command", 40,
		"command-transfer-1", "command-transfer-1")
	if err != nil || commandTransfer.Transfer == nil || commandTransfer.Transfer.SenderBalance != 110 ||
		commandTransfer.Transfer.RecipientBalance != 40 || commandTransfer.DefinitionVersion != 1 {
		t.Fatalf("command transfer=%+v err=%v", commandTransfer, err)
	}
	replayedCommandTransfer, err := db.ExecuteCommand(ctx, "test", "pay", "guild-command", "user-command", "recipient-command", 40,
		"command-transfer-replay", "command-transfer-1")
	if err != nil || !replayedCommandTransfer.Duplicate || replayedCommandTransfer.Transfer == nil ||
		replayedCommandTransfer.Transfer.SenderBalance != 110 {
		t.Fatalf("replayed command transfer=%+v err=%v", replayedCommandTransfer, err)
	}
	commandLedger, err := db.EconomyHistory(ctx, "test", "guild-command", "user-command", "", "wallet-history-1", 1)
	if err != nil || !commandLedger.More || len(commandLedger.Entries) != 1 || commandLedger.Entries[0].Kind != "transfer" ||
		commandLedger.Entries[0].WalletDelta != -40 || commandLedger.Entries[0].CounterpartyID != "recipient-command" ||
		commandLedger.NextCursor == "" {
		t.Fatalf("authenticated economy history=%+v err=%v", commandLedger, err)
	}
	if _, err := db.EconomyHistory(ctx, "test", "guild-other", "user-command", commandLedger.NextCursor, "wallet-history-isolation", 10); err == nil {
		t.Fatal("economy history accepted a cursor from a different guild wallet")
	}
	olderLedger, err := db.EconomyHistory(ctx, "test", "guild-command", "user-command", commandLedger.NextCursor, "wallet-history-page-2", 1)
	if err != nil || olderLedger.More || len(olderLedger.Entries) != 1 || olderLedger.Entries[0].Kind != "daily" || olderLedger.Entries[0].WalletDelta != 150 {
		t.Fatalf("second economy history page=%+v err=%v", olderLedger, err)
	}
	experience, err := db.ExecuteCommand(ctx, "test", "experience", "guild-command", "user-command", "", 0,
		"experience-1", "experience-1")
	if err != nil || experience.Experience == nil || experience.Experience.Total != 10 || experience.Experience.Level != 1 {
		t.Fatalf("experience command=%+v err=%v", experience, err)
	}
	replayedExperience, err := db.ExecuteCommand(ctx, "test", "experience", "guild-command", "user-command", "", 0,
		"experience-replay", "experience-1")
	if err != nil || !replayedExperience.Duplicate || replayedExperience.Experience == nil || replayedExperience.Experience.Total != 10 {
		t.Fatalf("experience replay=%+v err=%v", replayedExperience, err)
	}
	commandBalance, err := db.ExecuteCommand(ctx, "test", "balance", "guild-command", "recipient-command", "", 0,
		"command-balance-1", "")
	if err != nil || commandBalance.Balance == nil || *commandBalance.Balance != 40 {
		t.Fatalf("command balance=%+v err=%v", commandBalance, err)
	}
	commandProfile, err := db.ExecuteCommand(ctx, "test", "profile", "guild-command", "recipient-command", "", 0,
		"command-profile-1", "")
	if err != nil || commandProfile.Profile == nil || commandProfile.Profile.GuildID != "guild-command" ||
		commandProfile.Profile.UserID != "recipient-command" || commandProfile.Profile.Balance != 40 {
		t.Fatalf("command profile=%+v err=%v", commandProfile, err)
	}
	weekly, err := db.ExecuteCommand(ctx, "test", "weekly", "guild-command", "weekly-user", "", 0,
		"weekly-command-1", "weekly-command-1")
	if err != nil || weekly.Reward == nil || weekly.Reward.Amount != 500 || weekly.Reward.Balance != 500 || weekly.DefinitionVersion != 1 {
		t.Fatalf("weekly command=%+v err=%v", weekly, err)
	}
	work, err := db.ExecuteCommand(ctx, "test", "work", "guild-command", "weekly-user", "", 0,
		"work-command-1", "work-command-1")
	if err != nil || work.Reward == nil || work.Reward.Amount != 25 || work.Reward.Balance != 525 {
		t.Fatalf("independent work command=%+v err=%v", work, err)
	}
	if _, err := db.ExecuteCommand(ctx, "test", "daily", "guild-command", "slots-user", "", 0,
		"slots-user-fund", "slots-user-fund"); err != nil {
		t.Fatalf("fund slots test wallet: %v", err)
	}
	slotsWalletBeforeResult, err := db.ExecuteCommand(ctx, "test", "balance", "guild-command", "slots-user", "", 0,
		"slots-wallet-before", "")
	if err != nil || slotsWalletBeforeResult.Balance == nil {
		t.Fatalf("read slots test wallet: result=%+v err=%v", slotsWalletBeforeResult, err)
	}
	slotsWalletBefore := *slotsWalletBeforeResult.Balance
	slots, err := db.ExecuteCommand(ctx, "test", "slots", "guild-command", "slots-user", "", 25,
		"slots-command-1", "slots-command-1")
	if err != nil || slots.Slots == nil || slots.Slots.Bet != 25 || slots.Slots.Payout < 0 || slots.Slots.Payout > 250 ||
		slots.Slots.Balance != slotsWalletBefore-25+slots.Slots.Payout || slots.Slots.Net != slots.Slots.Payout-25 ||
		slots.Slots.GuildID != "guild-command" || slots.Slots.UserID != "slots-user" || slots.DefinitionVersion != 1 {
		var spin any
		if slots.Slots != nil {
			spin = *slots.Slots
		}
		t.Fatalf("slots command=%+v spin=%+v err=%v", slots, spin, err)
	}
	slotsReplay, err := db.ExecuteCommand(ctx, "test", "slots", "guild-command", "slots-user", "", 25,
		"slots-command-replay", "slots-command-1")
	if err != nil || !slotsReplay.Duplicate || slotsReplay.Slots == nil || slotsReplay.Slots.Balance != slots.Slots.Balance ||
		slotsReplay.Slots.Symbols != slots.Slots.Symbols {
		t.Fatalf("slots replay=%+v err=%v", slotsReplay, err)
	}
	coinflipRequest := v1.Request{Version: v1.Version, RequestID: "coinflip-command-1", Operation: "command-execute",
		Command: "coinflip", Namespace: "test", GuildID: "guild-command", UserID: "slots-user", ItemID: "heads", Amount: 10,
		IdempotencyKey: "coinflip-command-1"}
	coinflipResult, err := db.Do(ctx, coinflipRequest)
	if err != nil || !coinflipResult.OK || coinflipResult.CommandResult == nil || coinflipResult.CommandResult.Coinflip == nil ||
		coinflipResult.CommandResult.Coinflip.Bet != 10 || coinflipResult.CommandResult.Coinflip.Choice != "heads" {
		t.Fatalf("coinflip command over protocol=%+v err=%v", coinflipResult, err)
	}
	coinflipReplay, err := db.Do(ctx, coinflipRequest)
	if err != nil || !coinflipReplay.OK || coinflipReplay.CommandResult == nil || !coinflipReplay.CommandResult.Duplicate ||
		coinflipReplay.CommandResult.Coinflip == nil || coinflipReplay.CommandResult.Coinflip.Balance != coinflipResult.CommandResult.Coinflip.Balance {
		t.Fatalf("coinflip replay over protocol=%+v err=%v", coinflipReplay, err)
	}
	rpsRequest := v1.Request{Version: v1.Version, RequestID: "rps-command-1", Operation: "command-execute",
		Command: "rockpaperscissors", Namespace: "test", GuildID: "guild-command", UserID: "slots-user", ItemID: "rock", Amount: 10,
		IdempotencyKey: "rps-command-1"}
	rpsResult, err := db.Do(ctx, rpsRequest)
	if err != nil || !rpsResult.OK || rpsResult.CommandResult == nil || rpsResult.CommandResult.RockPaperScissors == nil ||
		rpsResult.CommandResult.RockPaperScissors.Bet != 10 || rpsResult.CommandResult.RockPaperScissors.Choice != "rock" {
		t.Fatalf("rock-paper-scissors command over protocol=%+v err=%v", rpsResult, err)
	}
	rpsReplay, err := db.Do(ctx, rpsRequest)
	if err != nil || !rpsReplay.OK || rpsReplay.CommandResult == nil || !rpsReplay.CommandResult.Duplicate ||
		rpsReplay.CommandResult.RockPaperScissors == nil || rpsReplay.CommandResult.RockPaperScissors.Balance != rpsResult.CommandResult.RockPaperScissors.Balance {
		t.Fatalf("rock-paper-scissors replay over protocol=%+v err=%v", rpsReplay, err)
	}
	catalog, err := db.ExecuteCatalog(ctx, "test", "buy", "guild-command", "user-command", "catalog-read-1")
	if err != nil || len(catalog) != 4 || catalog[0].ID != "dynamic-cup" || catalog[0].Price != 10 ||
		catalog[1].ID != "storybook" || catalog[2].ID != "tea-cup" ||
		catalog[3].Category != "nails" || catalog[3].CollectionID != "always" || catalog[3].NailDesign == nil || catalog[3].NailDesign.Finish != "pearl" {
		t.Fatalf("catalog=%+v err=%v", catalog, err)
	}
	rotatedCatalog, err := db.ExecuteCatalog(ctx, "test", "buy", "guild-rotated", "user-command", "catalog-read-rotated")
	if err != nil || len(rotatedCatalog) != 3 {
		t.Fatalf("guild collection catalog=%+v err=%v", rotatedCatalog, err)
	}
	if _, err := db.ExecuteCommand(ctx, "test", "daily", "guild-rotated", "user-command", "", 0,
		"fund-rotated-guild", "fund-rotated-guild"); err != nil {
		t.Fatalf("fund rotated guild purchase check: %v", err)
	}
	if _, err := db.ExecuteCommandWithItem(ctx, "test", "buy", "guild-rotated", "user-command", "zz-nails",
		"inactive-nail-purchase", "inactive-nail-purchase"); err == nil || !strings.Contains(err.Error(), "ITEM_NOT_FOUND") {
		t.Fatalf("inactive collection purchase error=%v", err)
	}
	collection, err := db.ExecuteCommand(ctx, "test", "collection", "guild-command", "user-command", "", 0,
		"collection-request-1", "")
	if err != nil || collection.ActiveCollection == nil || collection.ActiveCollection.CollectionID != "always" ||
		collection.ActiveCollection.TimeZone != "Europe/Berlin" || collection.ActiveCollection.LocalDate == "" {
		t.Fatalf("fashion calendar over mTLS=%+v err=%v", collection, err)
	}
	purchase, err := db.ExecuteCommandWithItem(ctx, "test", "buy", "guild-command", "user-command", "tea-cup",
		"buy-interaction-1", "buy-interaction-1")
	if err != nil || purchase.Purchase == nil || purchase.Purchase.Price != 30 || purchase.Purchase.Balance != 80 || purchase.Purchase.Quantity != 1 {
		t.Fatalf("purchase command=%+v err=%v", purchase, err)
	}
	purchaseReplay, err := db.ExecuteCommandWithItem(ctx, "test", "buy", "guild-command", "user-command", "tea-cup",
		"buy-interaction-retry", "buy-interaction-1")
	if err != nil || !purchaseReplay.Duplicate || purchaseReplay.Purchase == nil || purchaseReplay.Purchase.Balance != 80 {
		t.Fatalf("purchase replay=%+v err=%v", purchaseReplay, err)
	}
	dynamicPurchase, err := db.ExecuteCommandWithItem(ctx, "test", "buy", "guild-command", "user-command", "dynamic-cup",
		"dynamic-buy-1", "dynamic-buy-1")
	if err != nil || dynamicPurchase.Purchase == nil || dynamicPurchase.Purchase.Price != 10 {
		t.Fatalf("dynamic purchase=%+v err=%v", dynamicPurchase, err)
	}
	updatedCatalog, err := db.ExecuteCatalog(ctx, "test", "buy", "guild-command", "user-command", "catalog-read-after-dynamic-buy")
	if err != nil || updatedCatalog[0].Price != 12 {
		t.Fatalf("catalog after dynamic purchase=%+v err=%v", updatedCatalog, err)
	}
	dynamicReplay, err := db.ExecuteCommandWithItem(ctx, "test", "buy", "guild-command", "user-command", "dynamic-cup",
		"dynamic-buy-retry", "dynamic-buy-1")
	if err != nil || !dynamicReplay.Duplicate || dynamicReplay.Purchase == nil || dynamicReplay.Purchase.Price != 10 {
		t.Fatalf("dynamic purchase replay=%+v err=%v", dynamicReplay, err)
	}
	inventory, err := db.ExecuteCommand(ctx, "test", "inventory", "guild-command", "user-command", "", 0,
		"inventory-interaction-1", "")
	if err != nil || len(inventory.Inventory) != 2 || inventory.Inventory[0] != (v1.InventoryItem{ItemID: "dynamic-cup", Quantity: 1}) ||
		inventory.Inventory[1] != (v1.InventoryItem{ItemID: "tea-cup", Quantity: 1}) {
		t.Fatalf("inventory command=%+v err=%v", inventory, err)
	}
	wardrobeChange, duplicate, err := db.SetWardrobeSlot(ctx, "test", "guild-command", "user-command", "accessory", "tea-cup",
		"wardrobe-equip-1", "wardrobe-equip-1")
	if err != nil || duplicate || wardrobeChange.ItemID != "tea-cup" {
		t.Fatalf("wardrobe command=%+v duplicate=%v err=%v", wardrobeChange, duplicate, err)
	}
	wardrobeChange, duplicate, err = db.SetWardrobeSlot(ctx, "test", "guild-command", "user-command", "accessory", "tea-cup",
		"wardrobe-equip-replay", "wardrobe-equip-1")
	if err != nil || !duplicate || wardrobeChange.ItemID != "tea-cup" {
		t.Fatalf("wardrobe replay=%+v duplicate=%v err=%v", wardrobeChange, duplicate, err)
	}
	wardrobeItems, err := db.Wardrobe(ctx, "test", "guild-command", "user-command", "wardrobe-view-1")
	if err != nil || len(wardrobeItems) != 1 || wardrobeItems[0].Slot != "accessory" {
		t.Fatalf("wardrobe view=%+v err=%v", wardrobeItems, err)
	}
	savedPreset, duplicate, err := db.SaveWardrobePreset(ctx, "test", "guild-command", "user-command", "tea-time",
		"preset-save-1", "preset-save-1")
	if err != nil || duplicate || savedPreset.Name != "tea-time" || len(savedPreset.Items) != 1 {
		t.Fatalf("saved wardrobe preset=%+v duplicate=%v err=%v", savedPreset, duplicate, err)
	}
	presets, err := db.WardrobePresets(ctx, "test", "guild-command", "user-command", "preset-list-1")
	if err != nil || len(presets) != 1 || presets[0].Name != "tea-time" || len(presets[0].Items) != 1 {
		t.Fatalf("wardrobe presets=%+v err=%v", presets, err)
	}
	if _, _, err := db.SetWardrobeSlot(ctx, "test", "guild-command", "user-command", "accessory", "",
		"wardrobe-clear-for-preset", "wardrobe-clear-for-preset"); err != nil {
		t.Fatal(err)
	}
	appliedPreset, duplicate, err := db.ApplyWardrobePreset(ctx, "test", "guild-command", "user-command", "tea-time",
		"preset-apply-1", "preset-apply-1")
	if err != nil || duplicate || appliedPreset.Name != "tea-time" || len(appliedPreset.Items) != 1 || appliedPreset.Items[0].ItemID != "tea-cup" {
		t.Fatalf("applied wardrobe preset=%+v duplicate=%v err=%v", appliedPreset, duplicate, err)
	}
	_, duplicate, err = db.ApplyWardrobePreset(ctx, "test", "guild-command", "user-command", "tea-time",
		"preset-apply-replay", "preset-apply-1")
	if err != nil || !duplicate {
		t.Fatalf("wardrobe preset replay duplicate=%v err=%v", duplicate, err)
	}
	if _, err := db.WardrobePresets(ctx, "test", "guild-other", "user-command", "preset-other-guild"); err != nil {
		t.Fatal(err)
	}
	emptyWardrobe, err := db.Wardrobe(ctx, "test", "guild-command", "user-without-outfit", "wardrobe-view-empty")
	if err != nil || len(emptyWardrobe) != 0 {
		t.Fatalf("empty wardrobe=%+v err=%v", emptyWardrobe, err)
	}
	wardrobeResponse, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "wardrobe-other-guild", Operation: "command-execute",
		Command: "wardrobe", Namespace: "test", GuildID: "guild-other", UserID: "user-command", Slot: "accessory",
		ItemID: "tea-cup", IdempotencyKey: "wardrobe-other-guild"})
	if err != nil || wardrobeResponse.OK || wardrobeResponse.Code != "ITEM_NOT_OWNED" {
		t.Fatalf("cross-guild wardrobe equip=%+v err=%v", wardrobeResponse, err)
	}
	transformResponse, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "transform-request", Operation: "command-execute",
		Command: "transform", Namespace: "test", GuildID: "guild-command", UserID: "member-transform", TransformationAction: "set",
		PresetName: "mooncat", IdempotencyKey: "transform-interaction"})
	if err != nil || !transformResponse.OK || transformResponse.CommandResult == nil || transformResponse.CommandResult.Transformation == nil ||
		!transformResponse.CommandResult.TransformationActive || transformResponse.CommandResult.Transformation.Tail != "ribbon" {
		t.Fatalf("transformation command=%+v err=%v", transformResponse, err)
	}
	transformReplay, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "transform-retry", Operation: "command-execute",
		Command: "transform", Namespace: "test", GuildID: "guild-command", UserID: "member-transform", TransformationAction: "set",
		PresetName: "mooncat", IdempotencyKey: "transform-interaction"})
	if err != nil || !transformReplay.OK || transformReplay.CommandResult == nil || !transformReplay.CommandResult.Duplicate {
		t.Fatalf("transformation replay=%+v err=%v", transformReplay, err)
	}
	for _, user := range []string{"social-actor", "social-recipient"} {
		consent, duplicate, err := db.SetSocialConsent(ctx, "test", "guild-social", user, true,
			"social-opt-in-"+user, "social-consent-"+user)
		if err != nil || duplicate || !consent.Enabled || consent.UserID != user {
			t.Fatalf("social opt-in user=%s result=%+v duplicate=%v err=%v", user, consent, duplicate, err)
		}
	}
	socialResult, duplicate, err := db.ApplySocialAction(ctx, "test", "guild-social", "social-actor", "social-recipient", "hug",
		"social-action-request", "social-action-idempotency")
	if err != nil || duplicate || socialResult.Action != "hug" || socialResult.RecipientID != "social-recipient" {
		t.Fatalf("social command result=%+v duplicate=%v err=%v", socialResult, duplicate, err)
	}
	socialReplay, duplicate, err := db.ApplySocialAction(ctx, "test", "guild-social", "social-actor", "social-recipient", "hug",
		"social-action-replay", "social-action-idempotency")
	if err != nil || !duplicate || socialReplay.OccurredAt != socialResult.OccurredAt {
		t.Fatalf("social replay=%+v duplicate=%v err=%v", socialReplay, duplicate, err)
	}
	if _, _, err := db.ApplySocialAction(ctx, "test", "guild-social", "social-actor", "social-recipient", "boop",
		"social-action-cooldown", "social-action-cooldown"); err == nil || !strings.Contains(err.Error(), "COOLDOWN") {
		t.Fatalf("social cooldown response error=%v", err)
	}
	if _, _, err := db.ApplySocialAction(ctx, "test", "guild-other", "social-actor", "social-recipient", "hug",
		"social-action-other-guild", "social-action-other-guild"); err == nil || !strings.Contains(err.Error(), "CONSENT_REQUIRED") {
		t.Fatalf("social guild isolation error=%v", err)
	}
	openedModmail, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "modmail-open-1", Operation: "command-execute",
		Command: "modmail", Namespace: "test", GuildID: "9001", UserID: "9002", RecipientID: "9002",
		ModmailAction: "receive", IdempotencyKey: "1001"})
	if err != nil || !openedModmail.OK || openedModmail.CommandResult == nil || openedModmail.CommandResult.ModmailSession == nil ||
		openedModmail.CommandResult.ModmailSession.Generation != 1 {
		t.Fatalf("open Modmail session=%+v err=%v", openedModmail, err)
	}
	duplicateTranscript, err := db.AppendModmailTranscript(ctx, "test", "9001", "9002", 1, "1002", "9002", "member",
		"private synthetic message", "modmail-transcript-append", "1002")
	if err != nil || duplicateTranscript {
		t.Fatalf("append Modmail transcript duplicate=%v err=%v", duplicateTranscript, err)
	}
	duplicateTranscript, err = db.AppendModmailTranscript(ctx, "test", "9001", "9002", 1, "1002", "9002", "member",
		"private synthetic message", "modmail-transcript-append-retry", "1002")
	if err != nil || !duplicateTranscript {
		t.Fatalf("replay Modmail transcript duplicate=%v err=%v", duplicateTranscript, err)
	}
	readTranscript, err := db.ReadModmailTranscript(ctx, "test", "9001", "9003", "9002", 1, "", 8, "modmail-transcript-read")
	if err != nil || len(readTranscript.Entries) != 1 || readTranscript.Entries[0].Content != "private synthetic message" {
		t.Fatalf("read Modmail transcript=%+v err=%v", readTranscript, err)
	}
	memberTranscriptRead, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "modmail-transcript-member-read", Operation: "command-execute",
		Command: "modmail-transcript", Namespace: "test", GuildID: "9001", UserID: "9002", RecipientID: "9002",
		ModmailAction: "read", ModmailGeneration: 1, Limit: 8})
	if err != nil || memberTranscriptRead.OK || memberTranscriptRead.Code != "INVALID_REQUEST" {
		t.Fatalf("member transcript read=%+v err=%v", memberTranscriptRead, err)
	}
	if _, err := store.Compact(make([]byte, 32)); err != nil {
		t.Fatalf("upgrade synthetic store for bounded Modmail outbox receipts: %v", err)
	}
	if _, err := adminDB.RegisterCommand(ctx, "nekotori", "test", v1.CommandDefinition{
		Name: "modmail-outbox", Version: 1, Kind: command.KindModmailOutbox, Enabled: true,
	}); err != nil {
		t.Fatalf("register Modmail delivery outbox command: %v", err)
	}
	for _, action := range []string{"recover", "prune"} {
		request := v1.Request{Version: v1.Version, RequestID: "modmail-outbox-" + action + "-empty",
			Operation: "command-execute", Command: "modmail-outbox", Namespace: "test", GuildID: "9001",
			UserID: "9003", ModmailAction: action, IdempotencyKey: "modmail-outbox-" + action + "-empty-key", Limit: 8}
		response, requestErr := db.Do(ctx, request)
		if requestErr != nil || !response.OK || response.CommandResult == nil ||
			response.CommandResult.Kind != command.KindModmailOutbox || response.CommandResult.ModmailAffected != 0 {
			t.Fatalf("empty Modmail outbox %s response=%+v err=%v", action, response, requestErr)
		}
		replay, replayErr := db.Do(ctx, request)
		if replayErr != nil || !replay.OK || replay.CommandResult == nil || replay.CommandResult.ModmailAffected != 0 {
			t.Fatalf("replayed empty Modmail outbox %s response=%+v err=%v", action, replay, replayErr)
		}
		invalid := request
		invalid.RequestID += "-invalid"
		invalid.IdempotencyKey += "-invalid"
		invalid.Limit = 0
		invalidResponse, invalidErr := db.Do(ctx, invalid)
		if invalidErr != nil || invalidResponse.OK || invalidResponse.Code != "INVALID_REQUEST" {
			t.Fatalf("invalid Modmail outbox %s protocol error=%+v err=%v", action, invalidResponse, invalidErr)
		}
	}
	var maintenance sync.WaitGroup
	maintenanceErrors := make(chan error, 2)
	for _, action := range []string{"recover", "prune"} {
		action := action
		maintenance.Add(1)
		go func() {
			defer maintenance.Done()
			request := v1.Request{Version: v1.Version, RequestID: "modmail-outbox-concurrent-" + action,
				Operation: "command-execute", Command: "modmail-outbox", Namespace: "test", GuildID: "9001",
				UserID: "9003", ModmailAction: action, IdempotencyKey: "modmail-outbox-concurrent-key-" + action, Limit: 8}
			response, requestErr := db.Do(ctx, request)
			if requestErr != nil || !response.OK || response.CommandResult == nil || response.CommandResult.ModmailAffected != 0 {
				maintenanceErrors <- fmt.Errorf("concurrent %s response=%+v err=%v", action, response, requestErr)
			}
		}()
	}
	maintenance.Wait()
	close(maintenanceErrors)
	for maintenanceErr := range maintenanceErrors {
		t.Fatal(maintenanceErr)
	}
	queuedMessage := v1.ModmailDeliveryMessage{GuildID: "9001", MessageID: "1003", MemberID: "9002", Username: "Synthetic Neko",
		Content: "synthetic private delivery", Timestamp: time.Now().UTC()}
	enqueued, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "modmail-outbox-enqueue", Operation: "command-execute",
		Command: "modmail-outbox", Namespace: "test", GuildID: "9001", UserID: "9002", ModmailAction: "enqueue",
		ModmailDelivery: &queuedMessage})
	if err != nil || !enqueued.OK || enqueued.CommandResult == nil || enqueued.CommandResult.Kind != command.KindModmailOutbox {
		t.Fatalf("enqueue Modmail outbox response=%+v err=%v", enqueued, err)
	}
	claimed, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "modmail-outbox-claim", Operation: "command-execute",
		Command: "modmail-outbox", Namespace: "test", GuildID: "9001", UserID: "9003", ModmailAction: "claim", ModmailClaimID: "claim-integration-1"})
	if err != nil || !claimed.OK || claimed.CommandResult == nil || claimed.CommandResult.ModmailDelivery == nil ||
		claimed.CommandResult.ModmailDelivery.Message.Content != queuedMessage.Content {
		t.Fatalf("claim Modmail outbox response=%+v err=%v", claimed, err)
	}
	outboxCompleted, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "modmail-outbox-complete", Operation: "command-execute",
		Command: "modmail-outbox", Namespace: "test", GuildID: "9001", UserID: "9003", ModmailAction: "delivered",
		ModmailMessageID: "1003", ModmailClaimID: "claim-integration-1", ModmailChannelID: "9004", ModmailChannelMessageID: "1004"})
	if err != nil || !outboxCompleted.OK || outboxCompleted.CommandResult == nil || outboxCompleted.CommandResult.ModmailDelivery != nil {
		t.Fatalf("complete Modmail outbox response=%+v err=%v", outboxCompleted, err)
	}
	if _, err := adminDB.RegisterCommand(ctx, "nekotori", "test", v1.CommandDefinition{
		Name: "suggestion-outbox", Version: 1, Kind: command.KindSuggestionOutbox, Enabled: true,
	}); err != nil {
		t.Fatalf("register suggestion delivery outbox command: %v", err)
	}
	suggestionMessage := v1.SuggestionDeliveryMessage{GuildID: "9001", RequestID: "2001", UserID: "9002", ChannelID: "9005",
		Content: "A synthetic suggestion for durable delivery", CreatedAt: time.Now().UTC()}
	suggestionEnqueued, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "suggestion-outbox-enqueue", Operation: "command-execute",
		Command: "suggestion-outbox", Namespace: "test", GuildID: "9001", UserID: "9002", SuggestionAction: "enqueue", SuggestionDelivery: &suggestionMessage})
	if err != nil || !suggestionEnqueued.OK || suggestionEnqueued.CommandResult == nil || suggestionEnqueued.CommandResult.Kind != command.KindSuggestionOutbox {
		t.Fatalf("enqueue suggestion outbox response=%+v err=%v", suggestionEnqueued, err)
	}
	suggestionClaim, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "suggestion-outbox-claim", Operation: "command-execute",
		Command: "suggestion-outbox", Namespace: "test", GuildID: "9001", UserID: "9003", SuggestionAction: "claim", SuggestionClaimID: "suggestion-worker-1"})
	if err != nil || !suggestionClaim.OK || suggestionClaim.CommandResult == nil || suggestionClaim.CommandResult.SuggestionDelivery == nil ||
		suggestionClaim.CommandResult.SuggestionDelivery.Message.Content != suggestionMessage.Content {
		t.Fatalf("claim suggestion outbox response=%+v err=%v", suggestionClaim, err)
	}
	suggestionCompleted, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "suggestion-outbox-complete", Operation: "command-execute",
		Command: "suggestion-outbox", Namespace: "test", GuildID: "9001", UserID: "9003", SuggestionAction: "delivered",
		SuggestionMessageID: "2001", SuggestionClaimID: "suggestion-worker-1", SuggestionDiscordMessageID: "2002"})
	if err != nil || !suggestionCompleted.OK || suggestionCompleted.CommandResult == nil || suggestionCompleted.CommandResult.SuggestionDelivery != nil {
		t.Fatalf("complete suggestion outbox response=%+v err=%v", suggestionCompleted, err)
	}
	if _, err := db.ExecuteCommand(ctx, "test", "weekly", "guild-command", "weekly-user", "", 0,
		"weekly-command-2", "weekly-command-2"); err == nil || !strings.Contains(err.Error(), "COOLDOWN") {
		t.Fatalf("second weekly claim ignored cooldown: %v", err)
	}
	moderationCase, duplicate, err := db.RecordModerationCase(ctx, "test", "guild-command", "moderator-1", "member-1",
		"timeout", "Repeated spam", time.Minute, "moderation-request-1", "discord-interaction-1")
	if err != nil || duplicate || moderationCase.Number != 1 || moderationCase.Duration != int64(time.Minute/time.Millisecond) {
		t.Fatalf("moderation case=%+v duplicate=%v err=%v", moderationCase, duplicate, err)
	}
	replayedCase, duplicate, err := db.RecordModerationCase(ctx, "test", "guild-command", "moderator-1", "member-1",
		"timeout", "Repeated spam", time.Minute, "moderation-retry-1", "discord-interaction-1")
	if err != nil || !duplicate || replayedCase != moderationCase {
		t.Fatalf("moderation replay=%+v duplicate=%v err=%v", replayedCase, duplicate, err)
	}
	intent, duplicate, err := db.BeginModerationCase(ctx, "test", "workflow-guild", "moderator-1", "member-2",
		"kick", "Repeated spam", 0, "moderation-begin-1", "discord-intent-1")
	if err != nil || duplicate || intent.Status != v1.ModerationCaseStatusPending || intent.Number != 1 {
		t.Fatalf("moderation intent=%+v duplicate=%v err=%v", intent, duplicate, err)
	}
	intentReplay, duplicate, err := db.BeginModerationCase(ctx, "test", "workflow-guild", "moderator-1", "member-2",
		"kick", "Repeated spam", 0, "moderation-begin-retry", "discord-intent-1")
	if err != nil || !duplicate || intentReplay != intent {
		t.Fatalf("moderation intent replay=%+v duplicate=%v err=%v", intentReplay, duplicate, err)
	}
	completed, duplicate, err := db.CompleteModerationCase(ctx, "test", "workflow-guild", "moderator-1",
		"discord-intent-1", "succeeded", "moderation-complete-1")
	if err != nil || duplicate || completed.Status != v1.ModerationCaseStatusSucceeded || completed.CompletedAt.IsZero() {
		t.Fatalf("moderation completion=%+v duplicate=%v err=%v", completed, duplicate, err)
	}
	completionReplay, duplicate, err := db.CompleteModerationCase(ctx, "test", "workflow-guild", "moderator-1",
		"discord-intent-1", "succeeded", "moderation-complete-retry")
	if err != nil || !duplicate || completionReplay != completed {
		t.Fatalf("moderation completion replay=%+v duplicate=%v err=%v", completionReplay, duplicate, err)
	}
	uncertain, duplicate, err := db.BeginModerationCase(ctx, "test", "777777777777777777", "333333333333333333",
		"444444444444444444", "kick", "manual review", 0, "case-review-begin", "case-review-intent")
	if err != nil || duplicate || uncertain.Status != v1.ModerationCaseStatusPending {
		t.Fatalf("uncertain case=%+v duplicate=%v err=%v", uncertain, duplicate, err)
	}
	uncertain, _, err = db.CompleteModerationCase(ctx, "test", uncertain.GuildID, uncertain.ActorID,
		"case-review-intent", "unknown", "case-review-unknown")
	if err != nil || uncertain.Status != v1.ModerationCaseStatusUnknown {
		t.Fatalf("unknown case=%+v err=%v", uncertain, err)
	}
	reviewed, duplicate, err := db.ResolveModerationCase(ctx, "test", uncertain.GuildID, "555555555555555555",
		uncertain.Number, "succeeded", "Discord audit entry confirms the kick", "case-review-resolution", "case-review-resolution")
	if err != nil || duplicate || reviewed.Status != v1.ModerationCaseStatusUnknown || reviewed.ResolutionOutcome != "succeeded" ||
		reviewed.ResolvedBy != "555555555555555555" {
		t.Fatalf("reviewed case=%+v duplicate=%v err=%v", reviewed, duplicate, err)
	}
	reviewReplay, duplicate, err := db.ResolveModerationCase(ctx, "test", uncertain.GuildID, "555555555555555555",
		uncertain.Number, "succeeded", "Discord audit entry confirms the kick", "case-review-resolution-retry", "case-review-resolution")
	if err != nil || !duplicate || reviewReplay != reviewed {
		t.Fatalf("review replay=%+v duplicate=%v err=%v", reviewReplay, duplicate, err)
	}
	caseHistory, err := db.RecentModerationCases(ctx, "test", uncertain.GuildID, 2, "case-review-history")
	if err != nil || len(caseHistory) != 1 || caseHistory[0] != reviewed {
		t.Fatalf("reviewed case history=%+v err=%v", caseHistory, err)
	}
	changedOutcome, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "moderation-outcome-changed",
		Operation: "command-execute", Command: "moderation-case", Namespace: "test", GuildID: "workflow-guild",
		UserID: "moderator-1", ModerationPhase: "complete", ModerationOutcome: "failed", IdempotencyKey: "discord-intent-1"})
	if err != nil || changedOutcome.OK || changedOutcome.Code != "INVALID_TRANSITION" {
		t.Fatalf("changed moderation outcome=%+v err=%v", changedOutcome, err)
	}
	changedCase, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "moderation-changed-payload",
		Operation: "command-execute", Command: "moderation-case", Namespace: "test", GuildID: "guild-command",
		UserID: "moderator-1", TargetID: "member-1", ModerationAction: "timeout", Reason: "Changed reason",
		DurationMS: int64(time.Minute / time.Millisecond), IdempotencyKey: "discord-interaction-1"})
	if err != nil || changedCase.OK || changedCase.Code != "IDEMPOTENCY_CONFLICT" {
		t.Fatalf("changed moderation request=%+v err=%v", changedCase, err)
	}
	otherCase, duplicate, err := db.RecordModerationCase(ctx, "test", "guild-other", "moderator-1", "member-1",
		"warn", "Repeated spam", 0, "moderation-request-2", "discord-interaction-1")
	if err != nil || duplicate || otherCase.Number != 1 || otherCase.GuildID != "guild-other" {
		t.Fatalf("guild-isolated moderation case=%+v duplicate=%v err=%v", otherCase, duplicate, err)
	}
	health, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "r1", Operation: "health"})
	if err != nil || !health.OK {
		t.Fatalf("health=%+v err=%v", health, err)
	}
	put := v1.Request{Version: v1.Version, RequestID: "r2", Operation: "put", Namespace: "test", Key: "profile/u1", Value: []byte("synthetic"), IdempotencyKey: "claim-1"}
	created, err := db.Do(ctx, put)
	if err != nil || !created.OK || created.Duplicate || created.Receipt == nil {
		t.Fatalf("put=%+v err=%v", created, err)
	}
	put.RequestID = "r3" // correlation ID is not the idempotency key
	repeated, err := db.Do(ctx, put)
	if err != nil || !repeated.OK || !repeated.Duplicate || repeated.Receipt.Sequence != created.Receipt.Sequence {
		t.Fatalf("idempotent retry=%+v err=%v", repeated, err)
	}
	changedPayload := put
	changedPayload.RequestID = "r3-changed"
	changedPayload.Value = []byte("different")
	conflict, err := db.Do(ctx, changedPayload)
	if err != nil || conflict.OK || conflict.Code != "IDEMPOTENCY_CONFLICT" {
		t.Fatalf("changed-payload retry=%+v err=%v", conflict, err)
	}
	get, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "r4", Operation: "get", Namespace: "test", Key: "profile/u1"})
	if err != nil || !get.OK || !get.Found || string(get.Value) != "synthetic" {
		t.Fatalf("get=%+v err=%v", get, err)
	}
	daily, duplicate, err := db.ClaimDaily(ctx, "test", "guild-1", "user-1", "daily-interaction-1")
	if err != nil || duplicate || daily.Reward != 100 || daily.Balance != 100 || daily.Streak != 1 {
		t.Fatalf("daily=%+v duplicate=%v err=%v", daily, duplicate, err)
	}
	replayed, duplicate, err := db.ClaimDaily(ctx, "test", "guild-1", "user-1", "daily-interaction-1")
	if err != nil || !duplicate || replayed.Balance != daily.Balance || !replayed.ClaimedAt.Equal(daily.ClaimedAt) {
		t.Fatalf("replayed daily=%+v duplicate=%v err=%v", replayed, duplicate, err)
	}
	balance, err := db.Balance(ctx, "test", "guild-1", "user-1", "balance-1")
	if err != nil || balance != 100 {
		t.Fatalf("balance=%d err=%v", balance, err)
	}
	transfer, duplicate, err := db.Transfer(ctx, "test", "guild-1", "user-1", "user-2", 40, "transfer-interaction-1")
	if err != nil || duplicate || transfer.SenderBalance != 60 || transfer.RecipientBalance != 40 {
		t.Fatalf("transfer=%+v duplicate=%v err=%v", transfer, duplicate, err)
	}
	replayedTransfer, duplicate, err := db.Transfer(ctx, "test", "guild-1", "user-1", "user-2", 40, "transfer-interaction-1")
	if err != nil || !duplicate || replayedTransfer != transfer {
		t.Fatalf("replayed transfer=%+v duplicate=%v err=%v", replayedTransfer, duplicate, err)
	}
	audit, err := db.ReconcileWallet(ctx, "test", "guild-1", "user-1", "wallet-audit-1")
	if err != nil || !audit.Consistent || audit.LedgerEntries != 2 {
		t.Fatalf("wallet audit=%+v err=%v", audit, err)
	}
	changedTransfer, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "transfer-changed",
		Operation: "economy-transfer", Namespace: "test", GuildID: "guild-1", UserID: "user-1",
		RecipientID: "user-2", Amount: 39, IdempotencyKey: "transfer-interaction-1"})
	if err != nil || changedTransfer.OK || changedTransfer.Code != "IDEMPOTENCY_CONFLICT" {
		t.Fatalf("changed transfer replay=%+v err=%v", changedTransfer, err)
	}
	if senderBalance, err := db.Balance(ctx, "test", "guild-1", "user-1", "sender-balance"); err != nil || senderBalance != 60 {
		t.Fatalf("sender after transfer=%d err=%v", senderBalance, err)
	}
	if recipientBalance, err := db.Balance(ctx, "test", "guild-1", "user-2", "recipient-balance"); err != nil || recipientBalance != 40 {
		t.Fatalf("recipient after transfer=%d err=%v", recipientBalance, err)
	}
	isolatedDaily, duplicate, err := db.ClaimDaily(ctx, "other", "guild-1", "user-1", "daily-interaction-1")
	if err != nil || duplicate || isolatedDaily.Balance != 100 {
		t.Fatalf("other namespace daily=%+v duplicate=%v err=%v", isolatedDaily, duplicate, err)
	}
	isolatedBalance, err := db.Balance(ctx, "other", "guild-1", "user-1", "other-balance")
	if err != nil || isolatedBalance != 100 {
		t.Fatalf("other namespace balance=%d err=%v", isolatedBalance, err)
	}
	otherGuildDaily, _, err := db.ClaimDaily(ctx, "test", "guild-2", "user-1", "daily-interaction-1")
	if err != nil || otherGuildDaily.Balance != 100 {
		t.Fatalf("guild-isolated daily=%+v err=%v", otherGuildDaily, err)
	}
	denied, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "r5", Operation: "get", Namespace: "private", Key: "profile/u1"})
	if err != nil || denied.OK || denied.Code != "FORBIDDEN" {
		t.Fatalf("namespace denial=%+v err=%v", denied, err)
	}

	otherCert, otherKey := makeClientCertificate(t, certs, "otherapp")
	otherClient, err := client.New(client.Config{Address: listener.Addr().String(), ServerName: "nekodb.test", CAFile: certs.caFile,
		ClientCert: otherCert, ClientKey: otherKey, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = otherClient.Close() })
	ungrantedCert, ungrantedKey := makeClientCertificate(t, certs, "ungranted")
	ungrantedClient, err := client.New(client.Config{Address: listener.Addr().String(), ServerName: "nekodb.test", CAFile: certs.caFile,
		ClientCert: ungrantedCert, ClientKey: ungrantedKey, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ungrantedClient.Close() })
	historyDenied, err := otherClient.Do(ctx, v1.Request{Version: v1.Version, RequestID: "history-forbidden", Operation: "moderation-history",
		Namespace: "test", GuildID: "guild-1", Limit: 1})
	if err != nil || historyDenied.OK || historyDenied.Code != "FORBIDDEN" {
		t.Fatalf("ungranted application history response=%+v err=%v", historyDenied, err)
	}
	ledgerDenied, err := ungrantedClient.Do(ctx, v1.Request{Version: v1.Version, RequestID: "wallet-history-forbidden",
		Operation: "economy-history", Namespace: "test", GuildID: "guild-command", UserID: "user-command", Limit: 10})
	if err != nil || ledgerDenied.OK || ledgerDenied.Code != "FORBIDDEN" {
		t.Fatalf("ungranted economy history response=%+v err=%v", ledgerDenied, err)
	}
	isolated, err := otherClient.Do(ctx, v1.Request{Version: v1.Version, RequestID: "other-1", Operation: "get", Namespace: "test", Key: "profile/u1"})
	if err != nil || !isolated.OK || isolated.Found {
		t.Fatalf("application isolation response=%+v err=%v", isolated, err)
	}
	otherApplicationBalance, err := otherClient.Do(ctx, v1.Request{Version: v1.Version, RequestID: "other-balance",
		Operation: "economy-balance", Namespace: "test", GuildID: "guild-1", UserID: "user-1"})
	if err != nil || !otherApplicationBalance.OK || otherApplicationBalance.Balance == nil || *otherApplicationBalance.Balance != 0 {
		t.Fatalf("other application economy isolation response=%+v err=%v", otherApplicationBalance, err)
	}
	otherCommand, err := otherClient.ExecuteCommand(ctx, "test", "daily", "guild-command", "user-command", "", 0,
		"other-app-command", "other-app-command")
	if err == nil || otherCommand.Daily != nil || !strings.Contains(err.Error(), "NOT_FOUND") {
		t.Fatalf("other application inherited command definition: result=%+v err=%v", otherCommand, err)
	}

	observerCert, observerKey := makeClientCertificate(t, certs, "observer")
	observer, err := client.New(client.Config{Address: listener.Addr().String(), ServerName: "nekodb.test", CAFile: certs.caFile,
		ClientCert: observerCert, ClientKey: observerKey, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = observer.Close() })
	runtimeMetrics, err := observer.RuntimeMetrics(ctx, "runtime-metrics-1")
	if err != nil || runtimeMetrics.CollectedAt.IsZero() || runtimeMetrics.MaxConnections != cfg.MaxConnections ||
		runtimeMetrics.ActiveConnections < 1 || runtimeMetrics.ConnectionsTotal < 1 || runtimeMetrics.RequestsTotal == 0 ||
		runtimeMetrics.CommandExecutionsTotal == 0 || runtimeMetrics.TransactionsCommitted == 0 ||
		runtimeMetrics.StorageBytes <= 0 || runtimeMetrics.MaxStorageBytes <= runtimeMetrics.StorageBytes ||
		runtimeMetrics.WALBytes < 0 || runtimeMetrics.MaxWALBytes <= 0 || runtimeMetrics.WALBytes > runtimeMetrics.MaxWALBytes ||
		runtimeMetrics.TransactionCommitAttempts == 0 || runtimeMetrics.TransactionCommitFailures > runtimeMetrics.TransactionCommitAttempts ||
		runtimeMetrics.TransactionCommitDurationNanosTotal == 0 || runtimeMetrics.LastTransactionCommitAt == nil ||
		runtimeMetrics.CompactionFailures > runtimeMetrics.CompactionAttempts ||
		(runtimeMetrics.CompactionAttempts > runtimeMetrics.CompactionFailures && runtimeMetrics.LastCompactionAt == nil) ||
		runtimeMetrics.HeapAllocBytes == 0 || runtimeMetrics.Goroutines < 1 {
		t.Fatalf("authenticated runtime metrics=%+v err=%v", runtimeMetrics, err)
	}
	if _, err := db.RuntimeMetrics(ctx, "runtime-metrics-ungranted"); err == nil || !strings.Contains(err.Error(), "FORBIDDEN") {
		t.Fatalf("ungranted application metrics error=%v", err)
	}
	const counterName = "economy/visits"
	if value, exists, err := db.CounterGet(ctx, "test", "guild-1", counterName, "counter-before"); err != nil || exists || value != 0 {
		t.Fatalf("new counter value=%d exists=%v err=%v", value, exists, err)
	}
	value, duplicate, _, err := db.CounterAdd(ctx, "test", "guild-1", counterName, 5, "counter-add-1", "counter-idem")
	if err != nil || duplicate || value != 5 {
		t.Fatalf("counter add value=%d duplicate=%v err=%v", value, duplicate, err)
	}
	value, duplicate, _, err = db.CounterAdd(ctx, "test", "guild-1", counterName, 5, "counter-add-replay", "counter-idem")
	if err != nil || !duplicate || value != 5 {
		t.Fatalf("counter replay value=%d duplicate=%v err=%v", value, duplicate, err)
	}
	if _, _, _, err := db.CounterAdd(ctx, "test", "guild-1", counterName, 6, "counter-changed", "counter-idem"); err == nil || !strings.Contains(err.Error(), "IDEMPOTENCY_CONFLICT") {
		t.Fatalf("changed counter replay error=%v", err)
	}
	if value, exists, err := db.CounterGet(ctx, "test", "guild-1", counterName, "counter-after"); err != nil || !exists || value != 5 {
		t.Fatalf("counter read value=%d exists=%v err=%v", value, exists, err)
	}
	if value, duplicate, _, err := db.CounterAdd(ctx, "test", "guild-1", counterName, -2, "counter-subtract", "counter-negative"); err != nil || duplicate || value != 3 {
		t.Fatalf("negative counter add value=%d duplicate=%v err=%v", value, duplicate, err)
	}
	if value, exists, err := db.CounterGet(ctx, "test", "guild-2", counterName, "counter-guild-isolation"); err != nil || exists || value != 0 {
		t.Fatalf("guild counter isolation value=%d exists=%v err=%v", value, exists, err)
	}
	if _, _, _, err := db.CounterAdd(ctx, "test", "guild-2", counterName, 11, "counter-other-guild", "counter-idem"); err != nil {
		t.Fatalf("counter idempotency scope did not isolate guilds: %v", err)
	}
	if _, _, _, err := db.CounterAdd(ctx, "other", "guild-1", counterName, 13, "counter-other-namespace", "counter-idem"); err != nil {
		t.Fatalf("counter idempotency scope did not isolate namespaces: %v", err)
	}
	if _, _, _, err := otherClient.CounterAdd(ctx, "test", "guild-1", counterName, 17, "counter-other-app", "counter-idem"); err != nil {
		t.Fatalf("counter idempotency scope did not isolate applications: %v", err)
	}
	if _, _, _, err := ungrantedClient.CounterAdd(ctx, "test", "guild-1", counterName, 1, "counter-ungranted", "counter-ungranted"); err == nil || !strings.Contains(err.Error(), "FORBIDDEN") {
		t.Fatalf("ungranted counter write error=%v", err)
	}
	if _, _, _, err := observer.CounterAdd(ctx, "test", "guild-1", counterName, 1, "counter-observer-write", "counter-observer-write"); err == nil || !strings.Contains(err.Error(), "FORBIDDEN") {
		t.Fatalf("read-only counter write error=%v", err)
	}
	if value, exists, err := observer.CounterGet(ctx, "test", "guild-1", counterName, "counter-observer-read"); err != nil || exists || value != 0 {
		t.Fatalf("read-only app-isolated counter read value=%d exists=%v err=%v", value, exists, err)
	}
	otherAppValue, otherAppExists, err := otherClient.CounterGet(ctx, "test", "guild-1", counterName, "counter-other-app-read")
	if err != nil || !otherAppExists || otherAppValue != 17 {
		t.Fatalf("application counter isolation value=%d exists=%v err=%v", otherAppValue, otherAppExists, err)
	}
	const sortedSetName = "economy/daily/leaderboard"
	largeScore := int64(9_223_372_036_854_775_000)
	changed, duplicate, _, err := db.SortedSetAdd(ctx, "test", "guild-1", sortedSetName, "user-1", largeScore,
		"sorted-add-request-1", "sorted-add-idem-1")
	if err != nil || !changed || duplicate {
		t.Fatalf("sorted-set add changed=%v duplicate=%v err=%v", changed, duplicate, err)
	}
	changed, duplicate, _, err = db.SortedSetAdd(ctx, "test", "guild-1", sortedSetName, "user-1", largeScore,
		"sorted-add-request-2", "sorted-add-idem-1")
	if err != nil || !changed || !duplicate {
		t.Fatalf("sorted-set idempotent add changed=%v duplicate=%v err=%v", changed, duplicate, err)
	}
	if _, _, _, err := db.SortedSetAdd(ctx, "test", "guild-1", sortedSetName, "user-2", 3,
		"sorted-add-request-3", "sorted-add-idem-1"); err == nil || !strings.Contains(err.Error(), "IDEMPOTENCY_CONFLICT") {
		t.Fatalf("sorted-set changed-payload replay error=%v", err)
	}
	if _, _, _, err := db.SortedSetAdd(ctx, "test", "guild-1", sortedSetName, "user-2", 3,
		"sorted-add-request-4", "sorted-add-idem-2"); err != nil {
		t.Fatalf("second sorted-set add: %v", err)
	}
	if _, _, _, err := db.SortedSetAdd(ctx, "test", "guild-2", sortedSetName, "user-2", 3,
		"sorted-add-other-guild", "sorted-add-idem-1"); err != nil {
		t.Fatalf("same idempotency key in another guild: %v", err)
	}
	if _, _, _, err := db.SortedSetAdd(ctx, "other", "guild-1", sortedSetName, "user-2", 3,
		"sorted-add-other-namespace", "sorted-add-idem-1"); err != nil {
		t.Fatalf("same idempotency key in another namespace: %v", err)
	}
	changed, duplicate, _, err = db.SortedSetRemove(ctx, "test", "guild-1", sortedSetName, "user-2",
		"sorted-remove-request-1", "sorted-remove-idem-1")
	if err != nil || !changed || duplicate {
		t.Fatalf("sorted-set remove changed=%v duplicate=%v err=%v", changed, duplicate, err)
	}
	if _, _, _, err := db.SortedSetAdd(ctx, "test", "guild-1", sortedSetName, "user-2", 3,
		"sorted-add-request-5", "sorted-add-idem-3"); err != nil {
		t.Fatalf("re-add sorted-set member: %v", err)
	}
	changed, duplicate, _, err = db.SortedSetRemove(ctx, "test", "guild-1", sortedSetName, "user-2",
		"sorted-remove-request-2", "sorted-remove-idem-1")
	if err != nil || !changed || !duplicate {
		t.Fatalf("sorted-set remove replay changed=%v duplicate=%v err=%v", changed, duplicate, err)
	}
	entries, err := db.SortedSetMembers(ctx, "test", "guild-1", sortedSetName, "sorted-members-1")
	if err != nil || len(entries) != 2 || entries[0].Member != "user-2" || entries[1].Score != largeScore {
		t.Fatalf("sorted-set entries=%+v err=%v", entries, err)
	}
	otherGuildEntries, err := db.SortedSetMembers(ctx, "test", "guild-2", sortedSetName, "sorted-members-other-guild")
	if err != nil || len(otherGuildEntries) != 1 || otherGuildEntries[0].Member != "user-2" {
		t.Fatalf("other guild sorted-set entries=%+v err=%v", otherGuildEntries, err)
	}
	otherNamespaceEntries, err := db.SortedSetMembers(ctx, "other", "guild-1", sortedSetName, "sorted-members-other-namespace")
	if err != nil || len(otherNamespaceEntries) != 1 || otherNamespaceEntries[0].Member != "user-2" {
		t.Fatalf("other namespace sorted-set entries=%+v err=%v", otherNamespaceEntries, err)
	}
	otherApplicationEntries, err := otherClient.SortedSetMembers(ctx, "test", "guild-1", sortedSetName, "sorted-members-other-app")
	if err != nil || len(otherApplicationEntries) != 0 {
		t.Fatalf("other application sorted-set entries=%+v err=%v", otherApplicationEntries, err)
	}
	if _, _, _, err := otherClient.SortedSetAdd(ctx, "test", "guild-1", sortedSetName, "other-app-user", 4,
		"other-app-sorted-write", "sorted-add-idem-1"); err != nil {
		t.Fatalf("same idempotency key in another application: %v", err)
	}
	otherApplicationEntries, err = otherClient.SortedSetMembers(ctx, "test", "guild-1", sortedSetName, "sorted-members-other-app-after-write")
	if err != nil || len(otherApplicationEntries) != 1 || otherApplicationEntries[0].Member != "other-app-user" {
		t.Fatalf("other application sorted-set entries after scoped write=%+v err=%v", otherApplicationEntries, err)
	}
	if _, _, _, err := ungrantedClient.SortedSetAdd(ctx, "test", "guild-1", sortedSetName, "forbidden", 1,
		"ungranted-sorted-write", "ungranted-sorted-write"); err == nil || !strings.Contains(err.Error(), "FORBIDDEN") {
		t.Fatalf("ungranted application sorted-set write error=%v", err)
	}
	if score, exists, err := db.SortedSetScore(ctx, "test", "guild-1", sortedSetName, "user-1", "sorted-score"); err != nil || !exists || score != largeScore {
		t.Fatalf("sorted score=%d exists=%v err=%v", score, exists, err)
	}
	minScore := int64(largeScore)
	ranged, err := db.SortedSetRange(ctx, "test", "guild-1", sortedSetName, &minScore, nil, 1, "sorted-range")
	if err != nil || len(ranged) != 1 || ranged[0].Member != "user-1" {
		t.Fatalf("sorted range=%+v err=%v", ranged, err)
	}
	const collectionName = "profile/preferences"
	duplicate, _, err = db.HashSet(ctx, "test", "guild-1", collectionName, "theme", []byte("rose"), "hash-set-1", "hash-idem-1")
	if err != nil || duplicate {
		t.Fatalf("hash set duplicate=%v err=%v", duplicate, err)
	}
	duplicate, _, err = db.HashSet(ctx, "test", "guild-1", collectionName, "theme", []byte("rose"), "hash-set-replay", "hash-idem-1")
	if err != nil || !duplicate {
		t.Fatalf("hash replay duplicate=%v err=%v", duplicate, err)
	}
	if _, _, err := db.HashSet(ctx, "test", "guild-1", collectionName, "theme", []byte("violet"), "hash-changed", "hash-idem-1"); err == nil || !strings.Contains(err.Error(), "IDEMPOTENCY_CONFLICT") {
		t.Fatalf("changed hash replay error=%v", err)
	}
	if value, found, err := db.HashGet(ctx, "test", "guild-1", collectionName, "theme", "hash-get"); err != nil || !found || string(value) != "rose" {
		t.Fatalf("hash read value=%q found=%v err=%v", value, found, err)
	}
	if _, _, err := db.HashSet(ctx, "test", "guild-1", collectionName, "empty", []byte{}, "hash-empty-set", "hash-empty-idem"); err != nil {
		t.Fatalf("empty hash value set: %v", err)
	}
	if value, found, err := db.HashGet(ctx, "test", "guild-1", collectionName, "empty", "hash-empty-get"); err != nil || !found || len(value) != 0 {
		t.Fatalf("empty hash read value=%q found=%v err=%v", value, found, err)
	}
	if changed, duplicate, _, err := db.HashDelete(ctx, "test", "guild-1", collectionName, "theme", "hash-delete", "hash-delete-idem"); err != nil || !changed || duplicate {
		t.Fatalf("hash delete changed=%v duplicate=%v err=%v", changed, duplicate, err)
	}
	if changed, duplicate, _, err := db.HashDelete(ctx, "test", "guild-1", collectionName, "theme", "hash-delete-replay", "hash-delete-idem"); err != nil || !changed || !duplicate {
		t.Fatalf("hash delete replay changed=%v duplicate=%v err=%v", changed, duplicate, err)
	}
	if _, found, err := db.HashGet(ctx, "test", "guild-2", collectionName, "theme", "hash-isolation"); err != nil || found {
		t.Fatalf("hash guild isolation found=%v err=%v", found, err)
	}
	if _, _, _, err := db.SetAdd(ctx, "test", "guild-1", collectionName, "student-2", "set-add-1", "set-idem-1"); err != nil {
		t.Fatalf("set add: %v", err)
	}
	if _, duplicate, _, err := db.SetAdd(ctx, "test", "guild-1", collectionName, "student-2", "set-add-replay", "set-idem-1"); err != nil || !duplicate {
		t.Fatalf("set replay duplicate=%v err=%v", duplicate, err)
	}
	if _, _, _, err := db.SetAdd(ctx, "test", "guild-1", collectionName, "student-1", "set-add-2", "set-idem-2"); err != nil {
		t.Fatalf("second set add: %v", err)
	}
	setMembers, err := db.SetMembers(ctx, "test", "guild-1", collectionName, "set-members")
	if err != nil || len(setMembers) != 2 || setMembers[0] != "student-1" || setMembers[1] != "student-2" {
		t.Fatalf("set members=%v err=%v", setMembers, err)
	}
	if exists, err := db.SetContains(ctx, "test", "guild-1", collectionName, "student-1", "set-contains"); err != nil || !exists {
		t.Fatalf("set contains=%v err=%v", exists, err)
	}
	if _, _, _, err := db.SetRemove(ctx, "test", "guild-1", collectionName, "student-1", "set-remove", "set-remove-idem"); err != nil {
		t.Fatalf("set remove: %v", err)
	}
	if _, _, err := db.ListPushBack(ctx, "test", "guild-1", collectionName, []byte("first"), "list-push-1", "list-idem-1"); err != nil {
		t.Fatalf("list push: %v", err)
	}
	if _, _, err := db.ListPushBack(ctx, "test", "guild-1", collectionName, []byte("second"), "list-push-2", "list-idem-2"); err != nil {
		t.Fatalf("second list push: %v", err)
	}
	if _, _, err := db.ListPushBack(ctx, "test", "guild-1", collectionName, []byte{}, "list-push-empty", "list-idem-empty"); err != nil {
		t.Fatalf("empty list push: %v", err)
	}
	if length, err := db.ListLength(ctx, "test", "guild-1", collectionName, "list-length"); err != nil || length != 3 {
		t.Fatalf("list length=%d err=%v", length, err)
	}
	if item, found, err := db.ListGet(ctx, "test", "guild-1", collectionName, 0, "list-get"); err != nil || !found || string(item) != "first" {
		t.Fatalf("list get=%q found=%v err=%v", item, found, err)
	}
	if item, found, err := db.ListGet(ctx, "test", "guild-1", collectionName, 2, "list-get-empty"); err != nil || !found || len(item) != 0 {
		t.Fatalf("empty list get=%q found=%v err=%v", item, found, err)
	}
	item, found, duplicate, _, err := db.ListPopFront(ctx, "test", "guild-1", collectionName, "list-pop", "list-pop-idem")
	if err != nil || duplicate || !found || string(item) != "first" {
		t.Fatalf("list pop=%q found=%v duplicate=%v err=%v", item, found, duplicate, err)
	}
	if _, _, err := db.ListPushFront(ctx, "test", "guild-1", collectionName, []byte("later"), "list-push-3", "list-idem-3"); err != nil {
		t.Fatalf("later list push: %v", err)
	}
	item, found, duplicate, _, err = db.ListPopFront(ctx, "test", "guild-1", collectionName, "list-pop-replay", "list-pop-idem")
	if err != nil || !duplicate || !found || string(item) != "first" {
		t.Fatalf("list pop replay=%q found=%v duplicate=%v err=%v", item, found, duplicate, err)
	}
	if _, _, err := observer.HashSet(ctx, "test", "guild-1", collectionName, "theme", []byte("blocked"), "observer-hash-write", "observer-hash-idem"); err == nil || !strings.Contains(err.Error(), "FORBIDDEN") {
		t.Fatalf("read-only hash write error=%v", err)
	}
	if _, _, _, err := ungrantedClient.SetAdd(ctx, "test", "guild-1", collectionName, "blocked", "ungranted-set-write", "ungranted-set-idem"); err == nil || !strings.Contains(err.Error(), "FORBIDDEN") {
		t.Fatalf("ungranted set write error=%v", err)
	}
	if _, _, _, _, err := observer.ListPopBack(ctx, "test", "guild-1", collectionName, "observer-list-pop", "observer-list-idem"); err == nil || !strings.Contains(err.Error(), "FORBIDDEN") {
		t.Fatalf("read-only list write error=%v", err)
	}
	if observed, found, err := observer.HashGet(ctx, "test", "guild-1", collectionName, "theme", "observer-hash-read"); err != nil || found || observed != nil {
		t.Fatalf("cross-application hash isolation result=%q found=%v err=%v", observed, found, err)
	}
	if _, _, _, err := observer.SortedSetAdd(ctx, "test", "guild-1", sortedSetName, "readonly-write", 1,
		"observer-sorted-write", "observer-sorted-write"); err == nil || !strings.Contains(err.Error(), "FORBIDDEN") {
		t.Fatalf("read-only sorted-set write error=%v", err)
	}
	observedEntries, err := observer.SortedSetMembers(ctx, "test", "guild-1", sortedSetName, "observer-sorted-read")
	if err != nil || len(observedEntries) != 0 {
		t.Fatalf("read-only sorted-set read entries=%+v err=%v", observedEntries, err)
	}
	readOnlyHistory, err := observer.Do(ctx, v1.Request{Version: v1.Version, RequestID: "history-readonly-role", Operation: "moderation-history",
		Namespace: "test", GuildID: "guild-1", Limit: 1})
	if err != nil || readOnlyHistory.OK || readOnlyHistory.Code != "FORBIDDEN" {
		t.Fatalf("read-only role history response=%+v err=%v", readOnlyHistory, err)
	}
	readOnlyLedger, err := observer.EconomyHistory(ctx, "test", "guild-command", "user-command", "", "wallet-history-readonly", 10)
	if err != nil || len(readOnlyLedger.Entries) != 0 || readOnlyLedger.More {
		t.Fatalf("read-only economy history=%+v err=%v", readOnlyLedger, err)
	}
	writeDenied, err := observer.Do(ctx, v1.Request{Version: v1.Version, RequestID: "observer-1", Operation: "put", Namespace: "test", Key: "profile/u2", Value: []byte("x"), IdempotencyKey: "id"})
	if err != nil || writeDenied.OK || writeDenied.Code != "FORBIDDEN" {
		t.Fatalf("read-only role write response=%+v err=%v", writeDenied, err)
	}
	_, err = observer.RegisterCommand(ctx, "nekotori", "test", dailyDefinition)
	if err == nil || !strings.Contains(err.Error(), "FORBIDDEN") {
		t.Fatalf("read-only role registered command: %v", err)
	}
	_, err = observer.ExecuteCommand(ctx, "test", "daily", "guild-command", "user-command", "", 0,
		"observer-command", "observer-command")
	if err == nil || !strings.Contains(err.Error(), "FORBIDDEN") {
		t.Fatalf("read-only role executed command: %v", err)
	}
	observerBalance, err := observer.Do(ctx, v1.Request{Version: v1.Version, RequestID: "observer-balance",
		Operation: "economy-balance", Namespace: "test", GuildID: "guild-1", UserID: "user-1"})
	if err != nil || !observerBalance.OK || observerBalance.Balance == nil || *observerBalance.Balance != 0 {
		t.Fatalf("read-only role balance response=%+v err=%v", observerBalance, err)
	}
	observerAudit, err := observer.ReconcileWallet(ctx, "test", "guild-1", "user-1", "observer-wallet-audit")
	if err != nil || !observerAudit.Consistent || observerAudit.LedgerEntries != 0 {
		t.Fatalf("read-only role wallet audit=%+v err=%v", observerAudit, err)
	}
	deniedAudit, err := otherClient.Do(ctx, v1.Request{Version: v1.Version, RequestID: "wallet-audit-forbidden",
		Operation: "economy-reconcile", Namespace: "test", GuildID: "guild-1", UserID: "user-1"})
	if err != nil || deniedAudit.OK || deniedAudit.Code != "FORBIDDEN" {
		t.Fatalf("ungranted wallet audit response=%+v err=%v", deniedAudit, err)
	}
	observerClaim, err := observer.Do(ctx, v1.Request{Version: v1.Version, RequestID: "observer-claim",
		Operation: "economy-daily", Namespace: "test", GuildID: "guild-1", UserID: "user-1", IdempotencyKey: "observer-claim"})
	if err != nil || observerClaim.OK || observerClaim.Code != "FORBIDDEN" {
		t.Fatalf("read-only role daily response=%+v err=%v", observerClaim, err)
	}
	observerTransfer, err := observer.Do(ctx, v1.Request{Version: v1.Version, RequestID: "observer-transfer",
		Operation: "economy-transfer", Namespace: "test", GuildID: "guild-1", UserID: "user-1",
		RecipientID: "user-2", Amount: 1, IdempotencyKey: "observer-transfer"})
	if err != nil || observerTransfer.OK || observerTransfer.Code != "FORBIDDEN" {
		t.Fatalf("read-only role transfer response=%+v err=%v", observerTransfer, err)
	}

	unknownCert, unknownKey := makeClientCertificate(t, certs, "unregistered")
	unknown, err := client.New(client.Config{Address: listener.Addr().String(), ServerName: "nekodb.test", CAFile: certs.caFile,
		ClientCert: unknownCert, ClientKey: unknownKey, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unknown.Close() })
	if _, err := unknown.Do(ctx, v1.Request{Version: v1.Version, RequestID: "unknown-1", Operation: "health"}); err == nil {
		t.Fatal("unregistered certificate identity received a response")
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close pooled database client: %v", err)
	}
	if _, err := db.Do(ctx, v1.Request{Version: v1.Version, RequestID: "closed-health", Operation: "health"}); err == nil {
		t.Fatal("closed database client accepted a new request")
	}

	caPEM, err := os.ReadFile(certs.caFile)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("test CA could not be parsed")
	}
	noCertificate := &tls.Dialer{NetDialer: &net.Dialer{Timeout: time.Second}, Config: &tls.Config{
		MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13, RootCAs: roots,
		ServerName: "nekodb.test", NextProtos: []string{"nekodb/1"},
	}}
	conn, err := noCertificate.DialContext(ctx, "tcp", listener.Addr().String())
	if err == nil {
		_ = conn.SetDeadline(time.Now().Add(time.Second))
		writeErr := v1.WriteRequest(conn, v1.Request{Version: v1.Version, RequestID: "no-cert", Operation: "health"})
		_, readErr := v1.ReadResponse(conn)
		_ = conn.Close()
		if writeErr == nil && readErr == nil {
			t.Fatal("server accepted a request without a client certificate")
		}
	}
}

func TestReloadTLSPublishesVerifiedIdentityAndKeepsOldStateOnFailure(t *testing.T) {
	certs := makeCertificates(t, "nekotori")
	rotatedCert, rotatedKey := issueLeaf(t, certs.dir, "server-rotated", certs.caCertificate, certs.caKey, certs.now, func(c *x509.Certificate) {
		c.DNSNames = []string{"nekodb.test"}
		c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	})
	store, err := storage.Open(filepath.Join(t.TempDir(), "store.wal"), make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	cfg := DefaultConfig()
	cfg.Address = "127.0.0.1:0"
	cfg.ServerCertFile, cfg.ServerKeyFile, cfg.ClientCAFile = certs.serverCert, certs.serverKey, certs.caFile
	cfg.Principals["nekotori"] = Principal{Role: RoleApplication, Operations: []string{"health"}}
	server, err := New(cfg, store)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Errorf("graceful shutdown: %v", err)
		}
		if err := <-serveDone; err != nil {
			t.Errorf("serve: %v", err)
		}
	})
	database, err := client.New(client.Config{Address: listener.Addr().String(), ServerName: "nekodb.test",
		CAFile: certs.caFile, ClientCert: certs.clientCert, ClientKey: certs.clientKey, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	requestHealth := func(requestID string) error {
		_, err := database.Do(context.Background(), v1.Request{Version: v1.Version, RequestID: requestID, Operation: "health"})
		return err
	}
	if err := requestHealth("client-before-rotation"); err != nil {
		t.Fatalf("initial official client request: %v", err)
	}
	if err := database.ReloadTLS(certs.serverCert, certs.clientCert, certs.clientKey); err == nil {
		t.Fatal("non-CA server trust file was accepted by the client")
	}
	if err := requestHealth("client-after-rejected-rotation"); err != nil {
		t.Fatalf("failed client reload replaced the active TLS identity: %v", err)
	}

	serverLeaf := func() *x509.Certificate {
		t.Helper()
		clientCertificate, err := tls.LoadX509KeyPair(certs.clientCert, certs.clientKey)
		if err != nil {
			t.Fatal(err)
		}
		roots := x509.NewCertPool()
		caPEM, err := os.ReadFile(certs.caFile)
		if err != nil || !roots.AppendCertsFromPEM(caPEM) {
			t.Fatalf("load server verification root: %v", err)
		}
		conn, err := tls.Dial("tcp", listener.Addr().String(), &tls.Config{MinVersion: tls.VersionTLS13,
			RootCAs: roots, Certificates: []tls.Certificate{clientCertificate}, ServerName: "nekodb.test",
			NextProtos: []string{"nekodb/1"}})
		if err != nil {
			t.Fatalf("mTLS handshake: %v", err)
		}
		defer conn.Close()
		peer := conn.ConnectionState().PeerCertificates
		if len(peer) == 0 {
			t.Fatal("server did not present a certificate")
		}
		return peer[0]
	}
	healthWorks := func(clientCertFile, clientKeyFile, trustedCAFile string) bool {
		t.Helper()
		clientCertificate, err := tls.LoadX509KeyPair(clientCertFile, clientKeyFile)
		if err != nil {
			t.Fatal(err)
		}
		caPEM, err := os.ReadFile(trustedCAFile)
		if err != nil {
			t.Fatal(err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(caPEM) {
			t.Fatal("test client CA file contains no valid certificates")
		}
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", listener.Addr().String(), &tls.Config{
			MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{clientCertificate},
			ServerName: "nekodb.test", NextProtos: []string{"nekodb/1"}})
		if err != nil {
			return false
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(time.Second))
		if err := v1.WriteRequest(conn, v1.Request{Version: v1.Version, RequestID: "rotation-health", Operation: "health"}); err != nil {
			return false
		}
		_, err = v1.ReadResponse(conn)
		return err == nil
	}

	initial := serverLeaf()
	if err := server.ReloadTLS(rotatedCert, rotatedKey, certs.caFile, nil); err != nil {
		t.Fatalf("reload valid TLS identity: %v", err)
	}
	rotated := serverLeaf()
	if initial.SerialNumber.Cmp(rotated.SerialNumber) == 0 {
		t.Fatal("new TLS handshake received the pre-rotation server certificate")
	}
	if err := server.ReloadTLS(certs.serverCert, certs.clientKey, certs.caFile, nil); err == nil {
		t.Fatal("mismatched server key was accepted")
	}
	afterFailure := serverLeaf()
	if afterFailure.SerialNumber.Cmp(rotated.SerialNumber) != 0 {
		t.Fatal("failed TLS reload replaced the active server certificate")
	}
	leafAsCAFile := filepath.Join(certs.dir, "invalid-client-ca.pem")
	leafPEM, err := os.ReadFile(certs.serverCert)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(leafAsCAFile, leafPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := server.ReloadTLS(rotatedCert, rotatedKey, leafAsCAFile, nil); err == nil {
		t.Fatal("non-CA certificate was accepted as a client trust root")
	}
	afterCAFailure := serverLeaf()
	if afterCAFailure.SerialNumber.Cmp(rotated.SerialNumber) != 0 {
		t.Fatal("failed CA reload replaced the active TLS generation")
	}

	rotatedClientCA := makeCertificates(t, "unused")
	rotatedClientCert, rotatedClientKey := issueLeaf(t, rotatedClientCA.dir, "rotated-client", rotatedClientCA.caCertificate,
		rotatedClientCA.caKey, rotatedClientCA.now, func(c *x509.Certificate) {
			identity, err := URIForApplication("nekotori")
			if err != nil {
				t.Fatal(err)
			}
			c.URIs = []*url.URL{identity}
			c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		})
	oldCA, err := os.ReadFile(certs.caFile)
	if err != nil {
		t.Fatal(err)
	}
	newCA, err := os.ReadFile(rotatedClientCA.caFile)
	if err != nil {
		t.Fatal(err)
	}
	caOverlapFile := filepath.Join(certs.dir, "client-ca-overlap.pem")
	if err := os.WriteFile(caOverlapFile, append(oldCA, newCA...), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := server.ReloadTLS(rotatedCert, rotatedKey, caOverlapFile, nil); err != nil {
		t.Fatalf("reload overlapping client CA bundle: %v", err)
	}
	if !healthWorks(certs.clientCert, certs.clientKey, certs.caFile) || !healthWorks(rotatedClientCert, rotatedClientKey, certs.caFile) {
		t.Fatal("overlapping client CA bundle did not accept both certificate generations")
	}
	if err := database.ReloadTLS(certs.caFile, rotatedClientCert, rotatedClientKey); err != nil {
		t.Fatalf("rotate official client certificate: %v", err)
	}
	if err := requestHealth("client-after-rotation"); err != nil {
		t.Fatalf("official client could not use its rotated identity: %v", err)
	}
	if err := server.ReloadTLS(rotatedCert, rotatedKey, rotatedClientCA.caFile, nil); err != nil {
		t.Fatalf("remove old client CA after overlap: %v", err)
	}
	if healthWorks(certs.clientCert, certs.clientKey, certs.caFile) {
		t.Fatal("client certificate from retired CA still received a protocol response")
	}
	if !healthWorks(rotatedClientCert, rotatedClientKey, certs.caFile) {
		t.Fatal("client certificate from replacement CA was rejected")
	}

	rotatedClientLeaf, err := tls.LoadX509KeyPair(rotatedClientCert, rotatedClientKey)
	if err != nil {
		t.Fatal(err)
	}
	rotatedClientParsed, err := x509.ParseCertificate(rotatedClientLeaf.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := server.ReloadTLS(rotatedCert, rotatedKey, rotatedClientCA.caFile,
		[]string{rotatedClientParsed.SerialNumber.Text(16)}); err != nil {
		t.Fatalf("reload revocation policy: %v", err)
	}
	if err := database.ReloadTLS(certs.caFile, rotatedClientCert, rotatedClientKey); err != nil {
		t.Fatalf("refresh client connection generation after revocation: %v", err)
	}
	if requestHealth("client-after-revocation") == nil {
		t.Fatal("official client received a response after its certificate was revoked")
	}
	if healthWorks(rotatedClientCert, rotatedClientKey, certs.caFile) {
		t.Fatal("revoked client certificate received a protocol response")
	}
}

func TestReloadTLSClosesEstablishedConnectionForRevokedClient(t *testing.T) {
	certs := makeCertificates(t, "nekotori")
	store, err := storage.Open(filepath.Join(t.TempDir(), "store.wal"), make([]byte, 32))
	if err != nil {
		t.Fatal("open synthetic store:", err)
	}
	defer store.Close()
	cfg := DefaultConfig()
	cfg.Address = "127.0.0.1:0"
	cfg.ServerCertFile, cfg.ServerKeyFile, cfg.ClientCAFile = certs.serverCert, certs.serverKey, certs.caFile
	cfg.Principals["nekotori"] = Principal{Role: RoleApplication, Operations: []string{"health"}}
	server, err := New(cfg, store)
	if err != nil {
		t.Fatal("create synthetic server:", err)
	}
	listener, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		t.Fatal("listen on loopback:", err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Errorf("shutdown synthetic server: %v", err)
		}
		if err := <-serveDone; err != nil {
			t.Errorf("synthetic serve loop: %v", err)
		}
	})

	clientCertificate, err := tls.LoadX509KeyPair(certs.clientCert, certs.clientKey)
	if err != nil {
		t.Fatal("load synthetic client identity:", err)
	}
	leaf, err := x509.ParseCertificate(clientCertificate.Certificate[0])
	if err != nil {
		t.Fatal("parse synthetic client certificate:", err)
	}
	caPEM, err := os.ReadFile(certs.caFile)
	if err != nil {
		t.Fatal("read synthetic client CA:", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("load synthetic client CA")
	}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", listener.Addr().String(), &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{clientCertificate},
		ServerName: "nekodb.test", NextProtos: []string{"nekodb/1"},
	})
	if err != nil {
		t.Fatal("establish synthetic mTLS connection:", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if err := v1.WriteRequest(conn, v1.Request{Version: v1.Version, RequestID: "before-revoke", Operation: "health"}); err != nil {
		t.Fatal("write pre-revocation request:", err)
	}
	if response, err := v1.ReadResponse(conn); err != nil || !response.OK {
		t.Fatalf("pre-revocation health response=%+v err=%v", response, err)
	}

	if err := server.ReloadPrincipals(map[string]Principal{"nekotori": {
		Role: RoleApplication, Operations: []string{"readiness"},
	}}); err != nil {
		t.Fatal("remove health grant from active principal:", err)
	}
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if err := v1.WriteRequest(conn, v1.Request{Version: v1.Version, RequestID: "after-policy-reload-denied", Operation: "health"}); err != nil {
		t.Fatal("write request after policy reload:", err)
	}
	if response, err := v1.ReadResponse(conn); err != nil || response.OK || response.Code != "FORBIDDEN" {
		t.Fatalf("existing connection health response after grant removal=%+v err=%v", response, err)
	}
	if err := v1.WriteRequest(conn, v1.Request{Version: v1.Version, RequestID: "after-policy-reload-allowed", Operation: "readiness"}); err != nil {
		t.Fatal("write request for retained grant:", err)
	}
	if response, err := v1.ReadResponse(conn); err != nil || !response.OK {
		t.Fatalf("existing connection readiness response after policy reload=%+v err=%v", response, err)
	}
	if err := server.ReloadPrincipals(map[string]Principal{"nekotori": {
		Role: RoleApplication, Operations: []string{"health"},
	}}); err != nil {
		t.Fatal("restore health grant for revocation check:", err)
	}

	if err := server.ReloadTLS(certs.serverCert, certs.serverKey, certs.caFile,
		[]string{leaf.SerialNumber.Text(16)}); err != nil {
		t.Fatal("publish client revocation:", err)
	}
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	writeErr := v1.WriteRequest(conn, v1.Request{Version: v1.Version, RequestID: "after-revoke", Operation: "health"})
	if writeErr == nil {
		if response, err := v1.ReadResponse(conn); err == nil {
			t.Fatalf("revoked established connection received response: %+v", response)
		}
	}
}

func TestReloadTLSClosesConnectionWhenClientCAIsRetired(t *testing.T) {
	certs := makeCertificates(t, "nekotori")
	replacementCA := makeCertificates(t, "replacement")
	store, err := storage.Open(filepath.Join(t.TempDir(), "store.wal"), make([]byte, 32))
	if err != nil {
		t.Fatal("open synthetic store:", err)
	}
	defer store.Close()
	cfg := DefaultConfig()
	cfg.Address = "127.0.0.1:0"
	cfg.ServerCertFile, cfg.ServerKeyFile, cfg.ClientCAFile = certs.serverCert, certs.serverKey, certs.caFile
	cfg.Principals["nekotori"] = Principal{Role: RoleApplication, Operations: []string{"health"}}
	server, err := New(cfg, store)
	if err != nil {
		t.Fatal("create synthetic server:", err)
	}
	listener, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		t.Fatal("listen on loopback:", err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Errorf("shutdown synthetic server: %v", err)
		}
		if err := <-serveDone; err != nil {
			t.Errorf("synthetic serve loop: %v", err)
		}
	})

	clientCertificate, err := tls.LoadX509KeyPair(certs.clientCert, certs.clientKey)
	if err != nil {
		t.Fatal("load synthetic client identity:", err)
	}
	caPEM, err := os.ReadFile(certs.caFile)
	if err != nil {
		t.Fatal("read synthetic client CA:", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("load synthetic client CA")
	}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", listener.Addr().String(), &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{clientCertificate},
		ServerName: "nekodb.test", NextProtos: []string{"nekodb/1"},
	})
	if err != nil {
		t.Fatal("establish synthetic mTLS connection:", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if err := v1.WriteRequest(conn, v1.Request{Version: v1.Version, RequestID: "before-ca-overlap", Operation: "health"}); err != nil {
		t.Fatal("write initial request:", err)
	}
	if response, err := v1.ReadResponse(conn); err != nil || !response.OK {
		t.Fatalf("initial health response=%+v err=%v", response, err)
	}

	oldCA, err := os.ReadFile(certs.caFile)
	if err != nil {
		t.Fatal("read old client CA:", err)
	}
	newCA, err := os.ReadFile(replacementCA.caFile)
	if err != nil {
		t.Fatal("read replacement client CA:", err)
	}
	overlapPath := filepath.Join(certs.dir, "client-ca-overlap.pem")
	if err := os.WriteFile(overlapPath, append(oldCA, newCA...), 0o600); err != nil {
		t.Fatal("write synthetic CA overlap:", err)
	}
	if err := server.ReloadTLS(certs.serverCert, certs.serverKey, overlapPath, nil); err != nil {
		t.Fatal("publish overlapping client CAs:", err)
	}
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if err := v1.WriteRequest(conn, v1.Request{Version: v1.Version, RequestID: "during-ca-overlap", Operation: "health"}); err != nil {
		t.Fatalf("old client session closed during CA overlap: %v", err)
	}
	if response, err := v1.ReadResponse(conn); err != nil || !response.OK {
		t.Fatalf("overlap health response=%+v err=%v", response, err)
	}

	if err := server.ReloadTLS(certs.serverCert, certs.serverKey, replacementCA.caFile, nil); err != nil {
		t.Fatal("retire old client CA:", err)
	}
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	writeErr := v1.WriteRequest(conn, v1.Request{Version: v1.Version, RequestID: "after-ca-retirement", Operation: "health"})
	if writeErr == nil {
		if response, err := v1.ReadResponse(conn); err == nil {
			t.Fatalf("retired client CA session received response: %+v", response)
		}
	}
}

func TestReloadPrincipalsRejectsInvalidPolicyAndCopiesValidPolicy(t *testing.T) {
	server := &Server{principals: map[string]Principal{"nekotori": {
		Role: RoleApplication, Namespaces: []string{"nekotori"}, Operations: []string{"health", "get"},
	}}}
	if err := server.ReloadPrincipals(map[string]Principal{"nekotori": {
		Role: RoleApplication, Namespaces: []string{"nekotori"}, Operations: []string{"unknown-operation"},
	}}); err == nil {
		t.Fatal("invalid replacement principal policy was accepted")
	}
	principal, ok := server.principal("nekotori")
	if !ok || len(principal.Operations) != 2 || principal.Operations[0] != "health" {
		t.Fatalf("rejected policy changed the active principal: %+v present=%v", principal, ok)
	}

	replacement := map[string]Principal{"nekotori": {
		Role: RoleReadOnly, Namespaces: []string{"nekotori"}, Operations: []string{"health", "get"},
	}}
	if err := server.ReloadPrincipals(replacement); err != nil {
		t.Fatalf("reload valid principal policy: %v", err)
	}
	replacementPrincipal := replacement["nekotori"]
	replacementPrincipal.Namespaces[0] = "mutated"
	replacementPrincipal.Operations[0] = "economy-adjust"
	replacement["nekotori"] = replacementPrincipal
	principal, ok = server.principal("nekotori")
	if !ok || principal.Role != RoleReadOnly || len(principal.Namespaces) != 1 || principal.Namespaces[0] != "nekotori" ||
		len(principal.Operations) != 2 || principal.Operations[0] != "health" {
		t.Fatalf("caller mutation affected active policy: %+v present=%v", principal, ok)
	}
	if _, ok := server.principal("removed-app"); ok {
		t.Fatal("unknown application matched active principal policy")
	}
}

func TestVectorProtocolRequestValidationAndReadOnlyRoles(t *testing.T) {
	valid := v1.Request{Version: v1.Version, RequestID: "vector-request", Operation: "vector-upsert", Namespace: "nekotori",
		GuildID: "123456789012345678", VectorCollection: "embeddings", VectorID: "doc-1", Vector: []float32{1, 0},
		IdempotencyKey: "vector-write"}
	if !validVectorRequest(valid) {
		t.Fatal("valid vector upsert request was rejected")
	}
	withMetadata := valid
	withMetadata.Operation = "vector-upsert-metadata"
	withMetadata.VectorMetadata = map[string]string{"module": "storage"}
	if !validVectorRequest(withMetadata) {
		t.Fatal("valid metadata upsert request was rejected")
	}
	legacyMetadata := valid
	legacyMetadata.VectorMetadata = map[string]string{"module": "storage"}
	if validVectorRequest(legacyMetadata) {
		t.Fatal("legacy upsert operation accepted fields older servers could ignore")
	}
	filtered := v1.Request{Version: v1.Version, RequestID: "vector-filtered", Operation: "vector-search-filtered", Namespace: "nekotori",
		GuildID: "123456789012345678", VectorCollection: "embeddings", Vector: []float32{1, 0}, VectorMetric: "cosine", VectorTopK: 10,
		VectorMetadataFilter: map[string]string{"module": "storage"}}
	if !validVectorRequest(filtered) {
		t.Fatal("valid filtered search request was rejected")
	}
	withUnexpected := valid
	withUnexpected.Value = []byte("not a vector field")
	if validVectorRequest(withUnexpected) {
		t.Fatal("vector request accepted unrelated generic payload")
	}
	invalidOperation := valid
	invalidOperation.Operation = "health"
	if validVectorRequest(invalidOperation) {
		t.Fatal("non-vector operation passed vector request validation")
	}

	server := &Server{}
	controller := Principal{Role: RoleController, Namespaces: []string{"nekotori"},
		Operations: []string{"vector-get", "vector-search", "vector-upsert"}}
	if !server.authorized(controller, "vector-search", "nekotori") || !server.authorized(controller, "vector-get", "nekotori") {
		t.Fatal("controller could not receive explicitly granted vector reads")
	}
	if !server.authorized(controller, "vector-search-filtered", "nekotori") {
		t.Fatal("filtered search did not preserve the vector-search read grant")
	}
	if server.authorized(controller, "vector-upsert", "nekotori") {
		t.Fatal("controller received vector write access despite an explicit write grant")
	}
	readOnly := Principal{Role: RoleReadOnly, Namespaces: []string{"nekotori"}, Operations: []string{"vector-upsert"}}
	if server.authorized(readOnly, "vector-upsert", "nekotori") {
		t.Fatal("read-only role received vector write access")
	}
}

func TestServerRefusesUnscopedLegacyEconomyState(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "legacy.wal"), make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("legacy-economy-seed", []storage.Mutation{{Key: "economy:v1:account:guild:user", Value: []byte(`{"balance":100}`)}}); err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	cfg.Address = "127.0.0.1:0"
	if _, err := New(cfg, store); !errors.Is(err, ErrLegacyEconomyRequiresMigration) {
		t.Fatalf("legacy economy startup error=%v", err)
	}
}

func TestServerRefusesNonLoopbackWithoutExplicitOptIn(t *testing.T) {
	if err := validateAddress("0.0.0.0:8721", false); err == nil {
		t.Fatal("non-loopback listener accepted without explicit opt-in")
	}
	if err := validateAddress("127.0.0.1:8721", false); err != nil {
		t.Fatalf("loopback listener rejected: %v", err)
	}
}

func TestRevokedClientSerialIsRejectedByTLSVerifier(t *testing.T) {
	certs := makeCertificates(t, "nekotori")
	pair, err := tls.LoadX509KeyPair(certs.clientCert, certs.clientKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(filepath.Join(t.TempDir(), "revocation.wal"), make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cfg := DefaultConfig()
	cfg.ServerCertFile, cfg.ServerKeyFile, cfg.ClientCAFile = certs.serverCert, certs.serverKey, certs.caFile
	cfg.RevokedClientSerials = []string{hex.EncodeToString(leaf.SerialNumber.Bytes())}
	cfg.Principals["nekotori"] = Principal{Role: RoleApplication, Namespaces: []string{"test"}, Operations: []string{"health"}}
	server, err := New(cfg, store)
	if err != nil {
		t.Fatal(err)
	}
	state := tls.ConnectionState{NegotiatedProtocol: "nekodb/1", PeerCertificates: []*x509.Certificate{leaf}}
	if err := tlsConfigForState(server.tlsState.Load()).VerifyConnection(state); err == nil {
		t.Fatal("revoked client certificate passed verifier")
	}
}
