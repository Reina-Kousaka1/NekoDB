package pki

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	nekoclient "github.com/Reina-Kousaka1/NekoDB/client"
	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
	"github.com/Reina-Kousaka1/NekoDB/server"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestGenerateAuthorityAndIssueNekoDBIdentities(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	caCertPath, caKeyPath := filepath.Join(dir, "ca.crt"), filepath.Join(dir, "ca.key")
	caInfo, err := GenerateAuthority(caCertPath, caKeyPath, now)
	if err != nil {
		t.Fatal(err)
	}
	if caInfo.Serial == "" || !caInfo.NotAfter.Equal(now.Add(caValidity).Truncate(time.Second)) {
		t.Fatalf("CA metadata=%+v", caInfo)
	}
	if info, err := os.Stat(caKeyPath); err != nil || (runtime.GOOS != "windows" && info.Mode().Perm() != 0o600) {
		t.Fatalf("CA key permissions info=%v err=%v", info, err)
	}

	serverCertPath, serverKeyPath := filepath.Join(dir, "server.crt"), filepath.Join(dir, "server.key")
	serverInfo, err := IssueServer(caCertPath, caKeyPath, "nekodb.example.test", serverCertPath, serverKeyPath, 30*24*time.Hour, now)
	if err != nil {
		t.Fatal(err)
	}
	serverCert := readCertificate(t, serverCertPath)
	roots := x509.NewCertPool()
	roots.AddCert(readCertificate(t, caCertPath))
	if _, err := serverCert.Verify(x509.VerifyOptions{Roots: roots, DNSName: "nekodb.example.test", CurrentTime: now,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}); err != nil {
		t.Fatalf("verify server certificate: %v", err)
	}
	if len(serverCert.DNSNames) != 1 || serverCert.DNSNames[0] != "nekodb.example.test" ||
		!hasUsage(serverCert, x509.ExtKeyUsageServerAuth) || serverInfo.Identity != "nekodb.example.test" {
		t.Fatalf("server identity info=%+v certificate=%+v", serverInfo, serverCert)
	}

	clientCertPath, clientKeyPath := filepath.Join(dir, "client.crt"), filepath.Join(dir, "client.key")
	clientInfo, err := IssueClient(caCertPath, caKeyPath, "nekotori", clientCertPath, clientKeyPath, 30*24*time.Hour, now)
	if err != nil {
		t.Fatal(err)
	}
	clientCert := readCertificate(t, clientCertPath)
	wantIdentity, err := server.URIForApplication("nekotori")
	if err != nil {
		t.Fatal(err)
	}
	if len(clientCert.URIs) != 1 || clientCert.URIs[0].String() != wantIdentity.String() ||
		clientInfo.Identity != wantIdentity.String() || !hasUsage(clientCert, x509.ExtKeyUsageClientAuth) {
		t.Fatalf("client identity info=%+v certificate=%+v", clientInfo, clientCert)
	}
	if _, err := clientCert.Verify(x509.VerifyOptions{Roots: roots, CurrentTime: now,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		t.Fatalf("verify client certificate: %v", err)
	}
}

func TestIssuedCertificatesAuthenticateNekoDBProtocol(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	caCertificate, caKey := filepath.Join(dir, "ca.crt"), filepath.Join(dir, "ca.key")
	if _, err := GenerateAuthority(caCertificate, caKey, now); err != nil {
		t.Fatal(err)
	}
	serverCertificate, serverKey := filepath.Join(dir, "server.crt"), filepath.Join(dir, "server.key")
	clientCertificate, clientKey := filepath.Join(dir, "client.crt"), filepath.Join(dir, "client.key")
	if _, err := IssueServer(caCertificate, caKey, "nekodb.integration.test", serverCertificate, serverKey, 24*time.Hour, now); err != nil {
		t.Fatal(err)
	}
	if _, err := IssueClient(caCertificate, caKey, "nekotori", clientCertificate, clientKey, 24*time.Hour, now); err != nil {
		t.Fatal(err)
	}

	store, err := storage.Open(filepath.Join(dir, "synthetic.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cfg := server.DefaultConfig()
	cfg.Address = "127.0.0.1:0"
	cfg.ServerCertFile, cfg.ServerKeyFile, cfg.ClientCAFile = serverCertificate, serverKey, caCertificate
	cfg.Principals = map[string]server.Principal{"nekotori": {Role: server.RoleApplication, Namespaces: []string{"nekotori"}, Operations: []string{"health"}}}
	service, err := server.New(cfg, store)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- service.Serve(listener) }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := service.Shutdown(ctx); err != nil {
			t.Errorf("stop synthetic NekoDB server: %v", err)
		}
		select {
		case err := <-serveDone:
			if err != nil {
				t.Errorf("NekoDB server returned: %v", err)
			}
		case <-ctx.Done():
			t.Error("NekoDB server did not stop")
		}
	}()

	database, err := nekoclient.New(nekoclient.Config{Address: listener.Addr().String(), ServerName: "nekodb.integration.test",
		CAFile: caCertificate, ClientCert: clientCertificate, ClientKey: clientKey, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	response, err := database.Do(ctx, v1.Request{Version: v1.Version, RequestID: "pki-health-test", Operation: "health"})
	if err != nil || !response.OK {
		t.Fatalf("authenticated health response=%+v err=%v", response, err)
	}
}

func TestIssueRejectsInvalidInputsAndNeverReplacesFiles(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC().Truncate(time.Second)
	caCert, caKey := filepath.Join(dir, "ca.crt"), filepath.Join(dir, "ca.key")
	if _, err := GenerateAuthority(caCert, caKey, now); err != nil {
		t.Fatal(err)
	}
	if _, err := IssueClient(caCert, caKey, "bad/application", filepath.Join(dir, "bad.crt"), filepath.Join(dir, "bad.key"),
		24*time.Hour, now); err == nil {
		t.Fatal("invalid application identity was accepted")
	}
	if _, err := IssueServer(caCert, caKey, "*.example.test", filepath.Join(dir, "wild.crt"), filepath.Join(dir, "wild.key"),
		24*time.Hour, now); err == nil {
		t.Fatal("wildcard DNS name was accepted")
	}
	if _, err := IssueClient(caCert, caKey, "nekotori", filepath.Join(dir, "long.crt"), filepath.Join(dir, "long.key"),
		maxLeafValidity+time.Second, now); err == nil {
		t.Fatal("overlong leaf validity was accepted")
	}

	certOut, keyOut := filepath.Join(dir, "existing.crt"), filepath.Join(dir, "existing.key")
	if err := os.WriteFile(certOut, []byte("keep certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := IssueClient(caCert, caKey, "nekotori", certOut, keyOut, 24*time.Hour, now); err == nil {
		t.Fatal("existing certificate destination was replaced")
	}
	if _, err := os.Lstat(keyOut); !os.IsNotExist(err) {
		t.Fatalf("preflight created an orphan private key: %v", err)
	}
	if got, err := os.ReadFile(certOut); err != nil || string(got) != "keep certificate" {
		t.Fatalf("existing certificate changed to %q, err=%v", got, err)
	}
}

func TestIssueRejectsMismatchedCAKeyAndExpiredAuthority(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC().Truncate(time.Second)
	caCert, caKey := filepath.Join(dir, "ca.crt"), filepath.Join(dir, "ca.key")
	if _, err := GenerateAuthority(caCert, caKey, now); err != nil {
		t.Fatal(err)
	}
	otherCert, otherKey := filepath.Join(dir, "other-ca.crt"), filepath.Join(dir, "other-ca.key")
	if _, err := GenerateAuthority(otherCert, otherKey, now); err != nil {
		t.Fatal(err)
	}
	if _, err := IssueClient(caCert, otherKey, "nekotori", filepath.Join(dir, "wrong.crt"), filepath.Join(dir, "wrong.key"),
		24*time.Hour, now); err == nil {
		t.Fatal("mismatched CA key was accepted")
	}
	if _, err := IssueClient(caCert, caKey, "nekotori", filepath.Join(dir, "expired.crt"), filepath.Join(dir, "expired.key"),
		24*time.Hour, now.Add(caValidity+time.Hour)); err == nil {
		t.Fatal("expired CA was accepted")
	}
}

func readCertificate(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	block, rest := pem.Decode(data)
	if block == nil || len(rest) != 0 {
		t.Fatalf("invalid PEM certificate %q", filepath.Base(path))
	}
	certificate, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return certificate
}

func hasUsage(certificate *x509.Certificate, usage x509.ExtKeyUsage) bool {
	for _, candidate := range certificate.ExtKeyUsage {
		if candidate == usage {
			return true
		}
	}
	return false
}
