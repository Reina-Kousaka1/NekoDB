// Package pki creates NekoDB-compatible certificate material for controlled
// deployments. Private keys are written as new private files and are never
// returned to callers.
package pki

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
	"github.com/Reina-Kousaka1/NekoDB/server"
)

const (
	minLeafValidity = time.Hour
	maxLeafValidity = 397 * 24 * time.Hour
	caValidity      = 10 * 365 * 24 * time.Hour
	maxCertificate  = 64 << 10
	maxPrivateKey   = 16 << 10
)

// AuthorityInfo describes the public identity of a newly generated CA.
type AuthorityInfo struct {
	Serial   string
	NotAfter time.Time
}

// CertificateInfo describes a newly issued leaf certificate without exposing
// private key material.
type CertificateInfo struct {
	Serial   string
	Identity string
	NotAfter time.Time
}

// GenerateAuthority creates an ECDSA P-256 CA certificate and a separate
// private key file. Both destinations must be absolute, new paths. If the
// second file cannot be published, the first is retained for operator review.
func GenerateAuthority(certificatePath, privateKeyPath string, now time.Time) (AuthorityInfo, error) {
	if err := validateNewOutputPair(certificatePath, privateKeyPath); err != nil {
		if errors.Is(err, securefile.ErrDestinationExists) {
			return AuthorityInfo{}, errors.New("certificate output already exists; no files were changed")
		}
		return AuthorityInfo{}, errors.New("invalid certificate output paths")
	}
	if now.IsZero() {
		return AuthorityInfo{}, errors.New("invalid certificate output paths or clock")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return AuthorityInfo{}, errors.New("unable to generate certificate authority key")
	}
	defer key.D.SetInt64(0)
	keyPEM, err := marshalPrivateKey(key)
	if err != nil {
		return AuthorityInfo{}, errors.New("unable to encode certificate authority key")
	}
	defer clear(keyPEM)
	serial, err := newSerial()
	if err != nil {
		return AuthorityInfo{}, errors.New("unable to generate certificate serial")
	}
	now = now.UTC().Truncate(time.Second)
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "NekoDB Offline Certificate Authority"},
		NotBefore:    now.Add(-5 * time.Minute), NotAfter: now.Add(caValidity),
		IsCA: true, BasicConstraintsValid: true,
		KeyUsage:   x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		MaxPathLen: 1, MaxPathLenZero: false,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return AuthorityInfo{}, errors.New("unable to create certificate authority certificate")
	}
	certificatePEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := securefile.WritePrivateNew(privateKeyPath, keyPEM); err != nil {
		return AuthorityInfo{}, safeWriteError("CA private key", err)
	}
	if err := securefile.WritePrivateNew(certificatePath, certificatePEM); err != nil {
		return AuthorityInfo{}, safeWriteError("CA certificate", err)
	}
	return AuthorityInfo{Serial: serial.Text(16), NotAfter: template.NotAfter}, nil
}

// IssueServer creates a TLS server certificate with one validated DNS SAN.
func IssueServer(caCertificatePath, caPrivateKeyPath, dnsName, certificatePath, privateKeyPath string,
	validFor time.Duration, now time.Time) (CertificateInfo, error) {
	dnsName, ok := canonicalDNSName(dnsName)
	if !ok {
		return CertificateInfo{}, errors.New("invalid server DNS identity")
	}
	return issueLeaf(caCertificatePath, caPrivateKeyPath, certificatePath, privateKeyPath,
		validFor, now, func(template *x509.Certificate) string {
			template.DNSNames = []string{dnsName}
			template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
			return dnsName
		})
}

// IssueClient creates a TLS client certificate whose URI SAN is the exact
// application identity accepted by the NekoDB server.
func IssueClient(caCertificatePath, caPrivateKeyPath, applicationID, certificatePath, privateKeyPath string,
	validFor time.Duration, now time.Time) (CertificateInfo, error) {
	identity, err := server.URIForApplication(applicationID)
	if err != nil {
		return CertificateInfo{}, errors.New("invalid NekoDB application identity")
	}
	return issueLeaf(caCertificatePath, caPrivateKeyPath, certificatePath, privateKeyPath,
		validFor, now, func(template *x509.Certificate) string {
			template.URIs = []*url.URL{identity}
			template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
			return identity.String()
		})
}

func issueLeaf(caCertificatePath, caPrivateKeyPath, certificatePath, privateKeyPath string,
	validFor time.Duration, now time.Time, setIdentity func(*x509.Certificate) string) (CertificateInfo, error) {
	if err := validateNewOutputPair(certificatePath, privateKeyPath); err != nil {
		if errors.Is(err, securefile.ErrDestinationExists) {
			return CertificateInfo{}, errors.New("certificate output already exists; no files were changed")
		}
		return CertificateInfo{}, errors.New("invalid certificate output paths")
	}
	if now.IsZero() || validFor < minLeafValidity || validFor > maxLeafValidity {
		return CertificateInfo{}, errors.New("invalid certificate output paths, clock, or validity")
	}
	caPEM, err := securefile.ReadBounded(caCertificatePath, maxCertificate)
	if err != nil {
		return CertificateInfo{}, errors.New("unable to read certificate authority certificate")
	}
	ca, err := parseCertificate(caPEM)
	clear(caPEM)
	if err != nil || !ca.IsCA || !ca.BasicConstraintsValid || ca.KeyUsage&x509.KeyUsageCertSign == 0 {
		return CertificateInfo{}, errors.New("certificate authority certificate is invalid")
	}
	keyPEM, err := securefile.ReadBounded(caPrivateKeyPath, maxPrivateKey)
	if err != nil {
		return CertificateInfo{}, errors.New("unable to read certificate authority private key")
	}
	caKey, err := parsePrivateKey(keyPEM)
	clear(keyPEM)
	if err != nil {
		return CertificateInfo{}, errors.New("certificate authority key does not match its certificate")
	}
	defer caKey.D.SetInt64(0)
	if !samePublicKey(caKey, ca.PublicKey) {
		return CertificateInfo{}, errors.New("certificate authority key does not match its certificate")
	}
	if now.Before(ca.NotBefore) || !now.Before(ca.NotAfter) {
		return CertificateInfo{}, errors.New("certificate authority is outside its validity period")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return CertificateInfo{}, errors.New("unable to generate client certificate key")
	}
	defer key.D.SetInt64(0)
	leafKeyPEM, err := marshalPrivateKey(key)
	if err != nil {
		return CertificateInfo{}, errors.New("unable to encode leaf certificate key")
	}
	defer clear(leafKeyPEM)
	serial, err := newSerial()
	if err != nil {
		return CertificateInfo{}, errors.New("unable to generate certificate serial")
	}
	now = now.UTC().Truncate(time.Second)
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "NekoDB service identity"},
		NotBefore:    now.Add(-5 * time.Minute), NotAfter: now.Add(validFor),
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature,
	}
	identity := setIdentity(template)
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		return CertificateInfo{}, errors.New("unable to issue NekoDB certificate")
	}
	certificatePEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := securefile.WritePrivateNew(privateKeyPath, leafKeyPEM); err != nil {
		return CertificateInfo{}, safeWriteError("certificate private key", err)
	}
	if err := securefile.WritePrivateNew(certificatePath, certificatePEM); err != nil {
		return CertificateInfo{}, safeWriteError("certificate", err)
	}
	return CertificateInfo{Serial: serial.Text(16), Identity: identity, NotAfter: template.NotAfter}, nil
}

func validateNewOutputPair(certificatePath, privateKeyPath string) error {
	if certificatePath == "" || privateKeyPath == "" || !filepath.IsAbs(certificatePath) || !filepath.IsAbs(privateKeyPath) ||
		pathsEqual(filepath.Clean(certificatePath), filepath.Clean(privateKeyPath)) {
		return errors.New("invalid output paths")
	}
	for _, path := range []string{certificatePath, privateKeyPath} {
		if _, err := filepath.Abs(path); err != nil {
			return errors.New("invalid output path")
		}
		if _, err := os.Lstat(path); err == nil {
			return securefile.ErrDestinationExists
		} else if !errors.Is(err, os.ErrNotExist) {
			return errors.New("unable to inspect output path")
		}
	}
	return nil
}

func pathsEqual(left, right string) bool {
	if runtime.GOOS == "windows" {
		return strings.EqualFold(left, right)
	}
	return left == right
}

func canonicalDNSName(name string) (string, bool) {
	name = strings.ToLower(strings.TrimSpace(name))
	if len(name) == 0 || len(name) > 253 || strings.HasSuffix(name, ".") || net.ParseIP(name) != nil {
		return "", false
	}
	for _, label := range strings.Split(name, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", false
		}
		for _, r := range label {
			if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' {
				return "", false
			}
		}
	}
	return name, true
}

func newSerial() (*big.Int, error) {
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 159))
	if err != nil || serial.Sign() == 0 {
		return nil, errors.New("random serial unavailable")
	}
	return serial, nil
}

func marshalPrivateKey(key *ecdsa.PrivateKey) ([]byte, error) {
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	defer clear(der)
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

func parseCertificate(data []byte) (*x509.Certificate, error) {
	block, rest := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 || len(bytes.TrimSpace(rest)) != 0 {
		return nil, errors.New("invalid certificate PEM")
	}
	return x509.ParseCertificate(block.Bytes)
}

func parsePrivateKey(data []byte) (*ecdsa.PrivateKey, error) {
	block, rest := pem.Decode(data)
	if block == nil || len(block.Headers) != 0 || len(bytes.TrimSpace(rest)) != 0 {
		return nil, errors.New("invalid private key PEM")
	}
	var key any
	var err error
	switch block.Type {
	case "PRIVATE KEY":
		key, err = x509.ParsePKCS8PrivateKey(block.Bytes)
	case "EC PRIVATE KEY":
		key, err = x509.ParseECPrivateKey(block.Bytes)
	default:
		return nil, errors.New("unsupported private key type")
	}
	if err != nil {
		return nil, err
	}
	ecdsaKey, ok := key.(*ecdsa.PrivateKey)
	if !ok || ecdsaKey.Curve.Params().Name != elliptic.P256().Params().Name {
		return nil, errors.New("private key must use ECDSA P-256")
	}
	return ecdsaKey, nil
}

func samePublicKey(privateKey *ecdsa.PrivateKey, publicKey any) bool {
	if privateKey == nil {
		return false
	}
	left, leftErr := x509.MarshalPKIXPublicKey(&privateKey.PublicKey)
	right, rightErr := x509.MarshalPKIXPublicKey(publicKey)
	return leftErr == nil && rightErr == nil && bytes.Equal(left, right)
}

func safeWriteError(label string, err error) error {
	switch {
	case errors.Is(err, securefile.ErrDestinationExists):
		return fmt.Errorf("%s destination already exists; it was not changed", label)
	case errors.Is(err, securefile.ErrPublicationUnknown):
		return fmt.Errorf("%s publication durability is unknown; inspect the destination before retrying", label)
	default:
		return fmt.Errorf("unable to publish %s", label)
	}
}
