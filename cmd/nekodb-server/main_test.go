package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/client"
	protocol "github.com/Reina-Kousaka1/NekoDB/protocol/v1"
	"github.com/Reina-Kousaka1/NekoDB/server"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestConfiguredDaemonLifecycleUsesAuthenticatedProtocol(t *testing.T) {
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
	keyPath := filepath.Join(dir, "master.key")
	masterKey := make([]byte, 32)
	if err := os.WriteFile(keyPath, masterKey, 0o600); err != nil {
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
	for name, value := range map[string]string{
		"NEKODB_LISTEN_ADDRESS": address, "NEKODB_ALLOW_NON_LOOPBACK": "false",
		"NEKODB_DATA_FILE": dataPath, "NEKODB_MASTER_KEY_FILE": keyPath,
		"NEKODB_SERVER_CERT_FILE": serverCert, "NEKODB_SERVER_KEY_FILE": serverKey,
		"NEKODB_CLIENT_CA_FILE": caPath, "NEKODB_PRINCIPALS_FILE": policyPath,
		"NEKODB_MAX_CONNECTIONS": "8", "NEKODB_REQUESTS_PER_MINUTE": "60",
		"NEKODB_DAILY_REWARD": "100", "NEKODB_DAILY_COOLDOWN": "24h",
		"NEKODB_REVOKED_CLIENT_SERIALS": "",
	} {
		t.Setenv(name, value)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- runContext(slog.New(slog.NewJSONHandler(io.Discard, nil)), ctx) }()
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
		ClientCert: clientCert, ClientKey: clientKey, Timeout: time.Second})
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
	if err := database.Close(); err != nil {
		t.Fatalf("close pooled daemon client: %v", err)
	}
	cancel()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	stopped = true
	store, err := storage.Open(dataPath, masterKey)
	if err != nil {
		t.Fatalf("daemon did not leave a reopenable store: %v", err)
	}
	defer store.Close()
	stats, err := store.Stats()
	if err != nil || !stats.Ready {
		t.Fatalf("reopened daemon store stats=%+v err=%v", stats, err)
	}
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
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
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
