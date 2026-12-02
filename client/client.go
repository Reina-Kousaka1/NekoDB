// Package client is the official Go client for the NekoDB protocol v1.
package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
)

const (
	maxServerCAPEM               = 1 << 20
	maxServerCARoots             = 128
	maxClientCertificatePEM      = 64 << 10
	maxClientPrivateKeyPEM       = 64 << 10
	defaultMaxConcurrentRequests = 32
	maxConcurrentRequests        = 256
)

var applicationIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
var capabilityOperationPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,63}$`)
var marketplaceListingPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)
var marketplaceCursorPattern = regexp.MustCompile(`^[0-9]{1,13}:[a-f0-9]{64}$`)
var stockAssetPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)

var (
	ErrTLSIdentityChanged = errors.New("NekoDB client TLS identity changed during connection setup; retry with the same idempotency key")
	ErrCounterConflict    = errors.New("NekoDB counter compare-and-swap conflict")
	// ErrClientBusy means the request was rejected before opening a connection.
	ErrClientBusy = errors.New("NekoDB client concurrency limit reached; request was not sent")
)

type Config struct {
	Address    string
	ServerName string
	CAFile     string
	ClientCert string
	ClientKey  string
	Timeout    time.Duration
	// MaxIdleConnections bounds reusable authenticated connections. Zero selects
	// the default of four; values above 64 are rejected.
	MaxIdleConnections int
	// MaxConcurrentRequests bounds requests that may be active at once. Zero
	// selects the default of 32; values above 256 are rejected. Excess requests
	// fail immediately with ErrClientBusy before any bytes are sent.
	MaxConcurrentRequests int
}

type Client struct {
	address       string
	serverName    string
	timeout       time.Duration
	tls           *tls.Config
	mu            sync.Mutex
	idle          []pooledConnection
	tlsGeneration uint64
	maxIdle       int
	requestSlots  chan struct{}
	closed        bool
}

type pooledConnection struct {
	conn       net.Conn
	generation uint64
}

func New(cfg Config) (*Client, error) {
	if cfg.Address == "" || cfg.ServerName == "" || cfg.CAFile == "" || cfg.ClientCert == "" ||
		cfg.ClientKey == "" || cfg.Timeout <= 0 || cfg.Timeout > 2*time.Minute || cfg.MaxIdleConnections < 0 || cfg.MaxIdleConnections > 64 ||
		cfg.MaxConcurrentRequests < 0 || cfg.MaxConcurrentRequests > maxConcurrentRequests {
		return nil, errors.New("invalid NekoDB client configuration")
	}
	maxIdle := cfg.MaxIdleConnections
	if maxIdle == 0 {
		maxIdle = 4
	}
	maxConcurrent := cfg.MaxConcurrentRequests
	if maxConcurrent == 0 {
		maxConcurrent = defaultMaxConcurrentRequests
	}
	tlsConfig, err := loadTLSConfig(cfg.ServerName, cfg.CAFile, cfg.ClientCert, cfg.ClientKey)
	if err != nil {
		return nil, err
	}
	return &Client{address: cfg.Address, serverName: cfg.ServerName, timeout: cfg.Timeout, maxIdle: maxIdle,
		requestSlots: make(chan struct{}, maxConcurrent),
		tls:          tlsConfig, tlsGeneration: 1}, nil
}

// ReloadTLS validates and atomically installs a new server trust bundle and
// client identity. Idle connections from the previous generation are closed;
// in-flight requests may finish but their connections are not pooled again.
func (c *Client) ReloadTLS(caFile, clientCertFile, clientKeyFile string) error {
	if c == nil {
		return errors.New("NekoDB client is required")
	}
	tlsConfig, err := loadTLSConfig(c.serverName, caFile, clientCertFile, clientKeyFile)
	if err != nil {
		return err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("NekoDB client is closed")
	}
	if c.tlsGeneration == ^uint64(0) {
		c.mu.Unlock()
		return errors.New("NekoDB client TLS generation limit reached")
	}
	oldIdle := c.idle
	c.idle = nil
	c.tls = tlsConfig
	c.tlsGeneration++
	c.mu.Unlock()
	for _, pooled := range oldIdle {
		_ = pooled.conn.Close()
	}
	return nil
}

func loadTLSConfig(serverName, caFile, clientCertFile, clientKeyFile string) (*tls.Config, error) {
	caPEM, err := securefile.ReadBounded(caFile, maxServerCAPEM)
	if err != nil {
		return nil, errors.New("unable to load NekoDB server CA")
	}
	roots := x509.NewCertPool()
	validRoots, rootsErr := appendValidatedRoots(roots, caPEM)
	clear(caPEM)
	if rootsErr != nil || !validRoots {
		return nil, errors.New("NekoDB server CA contains no valid certificates")
	}
	certificatePEM, err := securefile.ReadBounded(clientCertFile, maxClientCertificatePEM)
	if err != nil {
		return nil, errors.New("unable to load NekoDB client certificate")
	}
	privateKeyPEM, err := securefile.ReadPrivate(clientKeyFile, maxClientPrivateKeyPEM)
	if err != nil {
		clear(certificatePEM)
		return nil, errors.New("unable to load NekoDB client certificate")
	}
	certificate, err := tls.X509KeyPair(certificatePEM, privateKeyPEM)
	clear(certificatePEM)
	clear(privateKeyPEM)
	if err != nil {
		return nil, errors.New("unable to load NekoDB client certificate")
	}
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	now := time.Now()
	if err != nil || !now.Before(leaf.NotAfter) || now.Before(leaf.NotBefore) || !allowsClientAuth(leaf.ExtKeyUsage) || !hasApplicationIdentity(leaf) {
		return nil, errors.New("NekoDB client certificate is not currently valid for an application identity")
	}
	certificate.Leaf = leaf
	return &tls.Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13,
		ServerName: serverName, RootCAs: roots, Certificates: []tls.Certificate{certificate},
		NextProtos: []string{"nekodb/1"}}, nil
}

func appendValidatedRoots(pool *x509.CertPool, data []byte) (bool, error) {
	remaining := data
	count := 0
	for {
		remaining = bytes.TrimSpace(remaining)
		if len(remaining) == 0 {
			break
		}
		if count >= maxServerCARoots || !bytes.HasPrefix(remaining, []byte("-----BEGIN CERTIFICATE-----")) {
			return false, errors.New("invalid server CA PEM bundle")
		}
		block, rest := pem.Decode(remaining)
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return false, errors.New("invalid server CA PEM bundle")
		}
		root, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !root.IsCA || !root.BasicConstraintsValid || root.KeyUsage&x509.KeyUsageCertSign == 0 {
			return false, errors.New("server trust bundle contains a non-CA certificate")
		}
		pool.AddCert(root)
		count++
		remaining = rest
	}
	return count > 0, nil
}

func allowsClientAuth(usages []x509.ExtKeyUsage) bool {
	for _, usage := range usages {
		if usage == x509.ExtKeyUsageClientAuth || usage == x509.ExtKeyUsageAny {
			return true
		}
	}
	return false
}

func hasApplicationIdentity(certificate *x509.Certificate) bool {
	if certificate == nil {
		return false
	}
	for _, identity := range certificate.URIs {
		if identity.Scheme != "spiffe" || identity.Host != "nekodb.local" || identity.RawQuery != "" || identity.Fragment != "" {
			continue
		}
		const prefix = "/apps/"
		if !strings.HasPrefix(identity.EscapedPath(), prefix) {
			continue
		}
		id := strings.TrimPrefix(identity.EscapedPath(), prefix)
		if applicationIDPattern.MatchString(id) && !strings.Contains(id, "/") {
			return true
		}
	}
	return false
}

// Do exchanges one request over an authenticated TLS connection, reusing an
// idle connection when available. It never retries automatically; callers
// must resolve unknown mutation outcomes with the same idempotency key.
func (c *Client) Do(ctx context.Context, request v1.Request) (v1.Response, error) {
	if c == nil || ctx == nil || v1.ValidateRequest(request) != nil {
		return v1.Response{}, v1.ErrInvalidFrame
	}
	if err := ctx.Err(); err != nil {
		return v1.Response{}, err
	}
	if err := c.reserveRequest(); err != nil {
		return v1.Response{}, err
	}
	defer c.releaseRequest()
	dialCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	conn, generation, err := c.acquire(dialCtx)
	if err != nil {
		return v1.Response{}, err
	}
	stopClose := context.AfterFunc(dialCtx, func() { _ = conn.Close() })
	reusable := false
	defer func() {
		stopped := stopClose()
		if !reusable || !stopped || dialCtx.Err() != nil {
			_ = conn.Close()
			return
		}
		c.release(conn, generation)
	}()
	deadline := time.Now().Add(c.timeout)
	if ctxDeadline, ok := dialCtx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return v1.Response{}, err
	}
	if err := v1.WriteRequest(conn, request); err != nil {
		return v1.Response{}, err
	}
	response, err := v1.ReadResponse(conn)
	if err != nil {
		return v1.Response{}, err
	}
	if response.RequestID != request.RequestID || response.Version != request.Version {
		return v1.Response{}, v1.ErrInvalidFrame
	}
	reusable = true
	return response, nil
}

func (c *Client) reserveRequest() error {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return errors.New("NekoDB client is closed")
	}
	select {
	case c.requestSlots <- struct{}{}:
	default:
		return ErrClientBusy
	}
	c.mu.Lock()
	closed = c.closed
	c.mu.Unlock()
	if closed {
		c.releaseRequest()
		return errors.New("NekoDB client is closed")
	}
	return nil
}

func (c *Client) releaseRequest() {
	<-c.requestSlots
}

func (c *Client) acquire(ctx context.Context) (net.Conn, uint64, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, 0, errors.New("NekoDB client is closed")
	}
	last := len(c.idle) - 1
	if last >= 0 {
		pooled := c.idle[last]
		c.idle = c.idle[:last]
		generation := c.tlsGeneration
		c.mu.Unlock()
		if pooled.generation == generation {
			return pooled.conn, pooled.generation, nil
		}
		_ = pooled.conn.Close()
		return c.acquire(ctx)
	}
	tlsConfig := c.tls.Clone()
	generation := c.tlsGeneration
	c.mu.Unlock()
	dialer := &tls.Dialer{NetDialer: &net.Dialer{}, Config: tlsConfig}
	conn, err := dialer.DialContext(ctx, "tcp", c.address)
	if err != nil {
		return nil, 0, err
	}
	tlsConn, ok := conn.(*tls.Conn)
	if !ok || tlsConn.ConnectionState().NegotiatedProtocol != "nekodb/1" {
		_ = conn.Close()
		return nil, 0, errors.New("NekoDB server did not negotiate the required ALPN protocol")
	}
	c.mu.Lock()
	closed, changed := c.closed, generation != c.tlsGeneration
	c.mu.Unlock()
	if closed {
		_ = conn.Close()
		return nil, 0, errors.New("NekoDB client is closed")
	}
	if changed {
		_ = conn.Close()
		return nil, 0, ErrTLSIdentityChanged
	}
	return conn, generation, nil
}

func (c *Client) release(conn net.Conn, generation uint64) {
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return
	}
	c.mu.Lock()
	if c.closed || generation != c.tlsGeneration || len(c.idle) >= c.maxIdle {
		c.mu.Unlock()
		_ = conn.Close()
		return
	}
	c.idle = append(c.idle, pooledConnection{conn: conn, generation: generation})
	c.mu.Unlock()
}

// Close prevents new requests and closes all idle connections. In-flight
// requests are allowed to finish and close their connection when returned.
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	idle := c.idle
	c.idle = nil
	c.mu.Unlock()
	var firstErr error
	for _, pooled := range idle {
		if err := pooled.conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// StorageStats returns authorized, bounded storage counters and their hard
// limits. It includes no keys, values, principal data, or filesystem paths.
func (c *Client) StorageStats(ctx context.Context, requestID string) (v1.StorageStats, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "stats"})
	if err != nil {
		return v1.StorageStats{}, err
	}
	if !response.OK || response.Stats == nil {
		return v1.StorageStats{}, fmt.Errorf("NekoDB storage stats were rejected: %s", response.Code)
	}
	stats := *response.Stats
	if !stats.Ready || stats.MaxLiveKeys <= 0 || stats.MaxReceipts <= 0 || stats.MaxWALBytes <= 0 ||
		stats.LiveKeys < 0 || stats.LiveKeys > stats.MaxLiveKeys || stats.Receipts < 0 || stats.Receipts > stats.MaxReceipts ||
		stats.WALBytes < 0 || stats.WALBytes > stats.MaxWALBytes {
		return v1.StorageStats{}, v1.ErrInvalidFrame
	}
	return stats, nil
}

// Capabilities returns the protocol version and operations explicitly
// available to this authenticated principal. Namespace names are never
// returned. The server carries this typed JSON payload in Response.Value so
// the protocol-v1 response schema remains backward compatible.
func (c *Client) Capabilities(ctx context.Context, requestID string) (v1.Capabilities, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "capabilities"})
	if err != nil {
		return v1.Capabilities{}, err
	}
	if !response.OK || len(response.Value) == 0 || len(response.Value) > 16<<10 {
		return v1.Capabilities{}, fmt.Errorf("NekoDB capabilities were rejected: %s", response.Code)
	}
	decoder := json.NewDecoder(bytes.NewReader(response.Value))
	decoder.DisallowUnknownFields()
	var capabilities v1.Capabilities
	if decoder.Decode(&capabilities) != nil || decoder.Decode(new(any)) != io.EOF ||
		capabilities.ProtocolVersion != v1.Version || len(capabilities.Operations) > 64 {
		return v1.Capabilities{}, v1.ErrInvalidFrame
	}
	previous := ""
	for _, operation := range capabilities.Operations {
		if !capabilityOperationPattern.MatchString(operation) || operation <= previous {
			return v1.Capabilities{}, v1.ErrInvalidFrame
		}
		previous = operation
	}
	return capabilities, nil
}

// RuntimeMetrics returns process-wide aggregate counters. The server grants
// this operation explicitly and only to monitoring-appropriate principals.
func (c *Client) RuntimeMetrics(ctx context.Context, requestID string) (v1.RuntimeMetrics, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "metrics"})
	if err != nil {
		return v1.RuntimeMetrics{}, err
	}
	if !response.OK || response.Metrics == nil {
		return v1.RuntimeMetrics{}, fmt.Errorf("NekoDB runtime metrics were rejected: %s", response.Code)
	}
	metrics := *response.Metrics
	if metrics.CollectedAt.IsZero() || metrics.UptimeMilliseconds < 0 || metrics.MaxConnections <= 0 ||
		metrics.ActiveConnections < 0 || metrics.ActiveConnections > metrics.MaxConnections ||
		metrics.ConnectionsTotal < uint64(metrics.ActiveConnections) || metrics.RequestsFailed > metrics.RequestsTotal ||
		metrics.CommandExecutionsFailed > metrics.CommandExecutionsTotal || metrics.CommandExecutionsTotal > metrics.RequestsTotal ||
		metrics.CommandDurationNanosTotal > metrics.RequestDurationNanosTotal || metrics.Goroutines < 1 ||
		metrics.StorageBytes < 0 || metrics.MaxStorageBytes < 1 || metrics.StorageBytes > metrics.MaxStorageBytes ||
		metrics.WALBytes < 0 || metrics.MaxWALBytes < 0 || metrics.WALBytes > metrics.MaxWALBytes ||
		metrics.TransactionCommitFailures > metrics.TransactionCommitAttempts ||
		(metrics.TransactionCommitAttempts == 0 && metrics.LastTransactionCommitAt != nil) ||
		(metrics.TransactionCommitAttempts > metrics.TransactionCommitFailures && metrics.LastTransactionCommitAt == nil) ||
		metrics.CompactionFailures > metrics.CompactionAttempts ||
		(metrics.CompactionAttempts == 0 && metrics.LastCompactionAt != nil) ||
		(metrics.CompactionAttempts > metrics.CompactionFailures && metrics.LastCompactionAt == nil) {
		return v1.RuntimeMetrics{}, v1.ErrInvalidFrame
	}
	return metrics, nil
}

// ClaimDaily forwards one guild-scoped economy claim. Repeating the exact same
// request ID returns its durable prior receipt; callers must keep it stable.
func (c *Client) ClaimDaily(ctx context.Context, namespace, guildID, userID, requestID string) (v1.DailyResult, bool, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID,
		Operation: "economy-daily", Namespace: namespace, GuildID: guildID, UserID: userID, IdempotencyKey: requestID})
	if err != nil {
		return v1.DailyResult{}, false, err
	}
	if !response.OK || response.Daily == nil {
		return v1.DailyResult{}, response.Duplicate, fmt.Errorf("NekoDB economy claim was rejected: %s", response.Code)
	}
	return *response.Daily, response.Duplicate, nil
}

// Transfer moves funds atomically between two wallets within one guild. The
// request ID must remain stable when resolving an unknown network outcome.
func (c *Client) Transfer(ctx context.Context, namespace, guildID, senderID, recipientID string, amount int64, requestID string) (v1.TransferResult, bool, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "economy-transfer", Namespace: namespace,
		GuildID: guildID, UserID: senderID, RecipientID: recipientID, Amount: amount, IdempotencyKey: requestID})
	if err != nil {
		return v1.TransferResult{}, false, err
	}
	if !response.OK || response.Transfer == nil {
		return v1.TransferResult{}, response.Duplicate, fmt.Errorf("NekoDB economy transfer was rejected: %s", response.Code)
	}
	return *response.Transfer, response.Duplicate, nil
}

// Balance reads the guild-scoped balance. A missing account has balance zero.
func (c *Client) Balance(ctx context.Context, namespace, guildID, userID, requestID string) (int64, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID,
		Operation: "economy-balance", Namespace: namespace, GuildID: guildID, UserID: userID})
	if err != nil {
		return 0, err
	}
	if !response.OK || response.Balance == nil {
		return 0, fmt.Errorf("NekoDB economy balance was rejected: %s", response.Code)
	}
	return *response.Balance, nil
}

// EconomyHistory reads a bounded newest-first page for one guild wallet. Keep
// nextCursor unchanged when requesting the following page.
func (c *Client) EconomyHistory(ctx context.Context, namespace, guildID, userID, cursor, requestID string,
	limit int) (v1.EconomyHistoryPage, error) {
	if namespace == "" || guildID == "" || userID == "" || requestID == "" || limit < 1 || limit > 19 {
		return v1.EconomyHistoryPage{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "economy-history",
		Namespace: namespace, GuildID: guildID, UserID: userID, Key: cursor, Limit: limit})
	if err != nil {
		return v1.EconomyHistoryPage{}, err
	}
	if !response.OK || response.EconomyHistory == nil || len(response.EconomyHistory.Entries) > limit ||
		response.EconomyHistory.More != (response.EconomyHistory.NextCursor != "") ||
		(response.EconomyHistory.More && len(response.EconomyHistory.Entries) == 0) {
		return v1.EconomyHistoryPage{}, fmt.Errorf("NekoDB economy history was rejected: %s", response.Code)
	}
	for i, entry := range response.EconomyHistory.Entries {
		if entry.Sequence == 0 || !validHexDigest(entry.ID) || entry.GuildID != guildID || entry.UserID != userID ||
			entry.WalletDelta == 0 || !validEconomyLedgerKind(entry.Kind) || entry.WalletBalance < 0 || entry.BankBalance < 0 ||
			!validHexDigest(entry.Reference) || entry.OccurredAt.IsZero() ||
			(entry.Kind == "adjustment" && (!validEconomyID(entry.ActorID) || !validEconomyReason(entry.Reason))) ||
			(entry.Kind != "adjustment" && (entry.ActorID != "" || entry.Reason != "")) ||
			(entry.Kind == "transfer") != (entry.CounterpartyID != "") ||
			(entry.CounterpartyID != "" && (!validEconomyID(entry.CounterpartyID) || entry.CounterpartyID == userID)) ||
			(entry.Kind != "bank" && entry.BankDelta != 0) ||
			(i > 0 && response.EconomyHistory.Entries[i-1].Sequence <= entry.Sequence) {
			return v1.EconomyHistoryPage{}, v1.ErrInvalidFrame
		}
	}
	return *response.EconomyHistory, nil
}

// AdjustWallet applies one signed wallet correction. The server accepts this
// operation only for an explicitly authorized admin principal; the actor,
// bounded reason, resulting balance, and idempotency receipt are committed
// together. Applications cannot elevate themselves through this client call.
func (c *Client) AdjustWallet(ctx context.Context, namespace, guildID, userID, actorID string,
	amount int64, reason, idempotencyKey, requestID string) (v1.EconomyAdjustment, bool, error) {
	reason = strings.TrimSpace(reason)
	if namespace == "" || guildID == "" || userID == "" || actorID == "" || amount == 0 || !validEconomyReason(reason) ||
		idempotencyKey == "" || requestID == "" {
		return v1.EconomyAdjustment{}, false, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "economy-adjust",
		Namespace: namespace, GuildID: guildID, UserID: userID, ActorID: actorID, Amount: amount,
		Reason: reason, IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.EconomyAdjustment{}, false, err
	}
	result := response.EconomyAdjustment
	if !response.OK || result == nil || result.GuildID != guildID || result.UserID != userID || result.ActorID != actorID ||
		result.Amount != amount || result.Balance < 0 || result.Reason != reason || result.AdjustedAt.IsZero() {
		return v1.EconomyAdjustment{}, response.Duplicate,
			fmt.Errorf("NekoDB economy adjustment was rejected: %s", response.Code)
	}
	return *result, response.Duplicate, nil
}

// ReconcileWallet performs a bounded, read-only audit of one application-scoped
// guild wallet. It returns aggregate evidence only; individual ledger entries
// remain available through the separately authorized history operation.
func (c *Client) ReconcileWallet(ctx context.Context, namespace, guildID, userID, requestID string) (v1.EconomyAudit, error) {
	if namespace == "" || guildID == "" || userID == "" || requestID == "" {
		return v1.EconomyAudit{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "economy-reconcile",
		Namespace: namespace, GuildID: guildID, UserID: userID})
	if err != nil {
		return v1.EconomyAudit{}, err
	}
	if response.EconomyAudit == nil || response.EconomyAudit.GuildID != guildID || response.EconomyAudit.UserID != userID ||
		response.EconomyAudit.LedgerEntries > v1.MaxEconomyAuditEntries ||
		(response.OK && !response.EconomyAudit.Consistent) || (!response.OK && response.EconomyAudit.Consistent) {
		return v1.EconomyAudit{}, v1.ErrInvalidFrame
	}
	if !response.OK {
		return *response.EconomyAudit, fmt.Errorf("NekoDB wallet audit was not verified: %s", response.Code)
	}
	return *response.EconomyAudit, nil
}

func validEconomyLedgerKind(kind string) bool {
	switch kind {
	case "daily", "reward", "purchase", "refund", "transfer", "bank", "adjustment":
		return true
	default:
		return false
	}
}

func validSocialAction(action string) bool {
	switch action {
	case "hug", "boop", "compliment", "highfive":
		return true
	default:
		return false
	}
}

func validEconomyReason(reason string) bool {
	return reason != "" && len(reason) <= 256 && strings.TrimSpace(reason) == reason &&
		utf8.ValidString(reason) && strings.IndexFunc(reason, unicode.IsControl) < 0
}

func validHexDigest(value string) bool {
	if len(value) != 64 || value != strings.ToLower(value) {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func validEconomyID(value string) bool {
	if len(value) == 0 || len(value) > 64 {
		return false
	}
	for i, char := range value {
		if !((char >= 'A' && char <= 'Z') || (char >= 'a' && char <= 'z') ||
			(char >= '0' && char <= '9') || (i > 0 && (char == '_' || char == '.' || char == ':' || char == '-'))) {
			return false
		}
	}
	return true
}

func validDiscordSnowflake(value string) bool {
	if value == "" || len(value) > 20 {
		return false
	}
	for _, char := range value {
		if char < '0' || char > '9' {
			return false
		}
	}
	return true
}

func validTranscriptText(value string) bool {
	if !utf8.ValidString(value) || len(value) == 0 || len(value) > 12<<10 {
		return false
	}
	for _, char := range value {
		if unicode.IsControl(char) && char != '\n' && char != '\r' && char != '\t' {
			return false
		}
	}
	return true
}

// CounterAdd atomically adds delta to one application/namespace/guild counter.
// Keep idempotencyKey stable when resolving an uncertain write result.
func (c *Client) CounterAdd(ctx context.Context, namespace, guildID, name string, delta int64,
	requestID, idempotencyKey string) (value int64, duplicate bool, receipt v1.Receipt, err error) {
	if idempotencyKey == "" {
		return 0, false, v1.Receipt{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "counter-write",
		Namespace: namespace, GuildID: guildID, Key: name, Amount: delta, IdempotencyKey: idempotencyKey})
	if err != nil {
		return 0, false, v1.Receipt{}, err
	}
	if !response.OK || response.Counter == nil || response.CounterExists == nil || !*response.CounterExists || response.Receipt == nil ||
		response.Balance != nil || response.Daily != nil || response.Transfer != nil || response.SetChanged != nil || response.SortedSet != nil {
		return 0, response.Duplicate, v1.Receipt{}, fmt.Errorf("NekoDB counter add was rejected: %s", response.Code)
	}
	return *response.Counter, response.Duplicate, *response.Receipt, nil
}

// CounterCompareAndSwap writes next only if the stored counter's existence and
// value equal the supplied expected state. A conflict is safe to retry after a
// fresh read using the same idempotency key because conflicts are not committed.
func (c *Client) CounterCompareAndSwap(ctx context.Context, namespace, guildID, name string,
	expected int64, expectedExists bool, next int64, requestID, idempotencyKey string) (
	value int64, duplicate bool, receipt v1.Receipt, err error) {
	if idempotencyKey == "" || (!expectedExists && expected != 0) {
		return 0, false, v1.Receipt{}, v1.ErrInvalidFrame
	}
	request := v1.Request{Version: v1.Version, RequestID: requestID, Operation: "counter-write",
		Namespace: namespace, GuildID: guildID, Key: name, IdempotencyKey: idempotencyKey,
		ExpectedCounter: &expected, ExpectedCounterExists: &expectedExists, CounterValue: &next}
	response, err := c.Do(ctx, request)
	if err != nil {
		return 0, false, v1.Receipt{}, err
	}
	if !response.OK {
		if response.Code == "COUNTER_CONFLICT" {
			return 0, false, v1.Receipt{}, ErrCounterConflict
		}
		return 0, response.Duplicate, v1.Receipt{}, fmt.Errorf("NekoDB counter compare-and-swap was rejected: %s", response.Code)
	}
	if response.Counter == nil || response.CounterExists == nil || !*response.CounterExists || response.Receipt == nil ||
		response.Balance != nil || response.Daily != nil || response.Transfer != nil || response.SetChanged != nil || response.SortedSet != nil {
		return 0, response.Duplicate, v1.Receipt{}, errors.New("NekoDB counter compare-and-swap returned an invalid response")
	}
	return *response.Counter, response.Duplicate, *response.Receipt, nil
}

// CounterGet reads one application/namespace/guild counter and distinguishes
// an absent counter from an explicitly stored zero.
func (c *Client) CounterGet(ctx context.Context, namespace, guildID, name, requestID string) (value int64, exists bool, err error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "counter-read",
		Namespace: namespace, GuildID: guildID, Key: name})
	if err != nil {
		return 0, false, err
	}
	if !response.OK || response.CounterExists == nil || (*response.CounterExists && response.Counter == nil) ||
		(!*response.CounterExists && response.Counter != nil) || response.Receipt != nil || response.Duplicate || response.SetChanged != nil || response.SortedSet != nil {
		return 0, false, fmt.Errorf("NekoDB counter read was rejected: %s", response.Code)
	}
	if !*response.CounterExists {
		return 0, false, nil
	}
	return *response.Counter, true, nil
}

// SortedSetAdd inserts or updates a guild-scoped score. Keep requestID unique
// for correlation and idempotencyKey stable when resolving an uncertain write.
func (c *Client) SortedSetAdd(ctx context.Context, namespace, guildID, name, member string, score int64,
	requestID, idempotencyKey string) (changed, duplicate bool, receipt v1.Receipt, err error) {
	if idempotencyKey == "" {
		return false, false, v1.Receipt{}, v1.ErrInvalidFrame
	}
	value := score
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "sorted-set-write",
		DataTypeAction: "add", Namespace: namespace, GuildID: guildID, Key: name, Member: member,
		Score: &value, IdempotencyKey: idempotencyKey})
	if err != nil {
		return false, false, v1.Receipt{}, err
	}
	if !response.OK || response.SetChanged == nil || response.Receipt == nil || response.SetExists != nil || response.SetScore != nil || response.SortedSet != nil {
		return false, response.Duplicate, v1.Receipt{}, fmt.Errorf("NekoDB sorted-set add was rejected: %s", response.Code)
	}
	return *response.SetChanged, response.Duplicate, *response.Receipt, nil
}

// SortedSetRemove removes one member with a durable idempotency result.
func (c *Client) SortedSetRemove(ctx context.Context, namespace, guildID, name, member,
	requestID, idempotencyKey string) (changed, duplicate bool, receipt v1.Receipt, err error) {
	if idempotencyKey == "" {
		return false, false, v1.Receipt{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "sorted-set-write",
		DataTypeAction: "remove", Namespace: namespace, GuildID: guildID, Key: name, Member: member,
		IdempotencyKey: idempotencyKey})
	if err != nil {
		return false, false, v1.Receipt{}, err
	}
	if !response.OK || response.SetChanged == nil || response.Receipt == nil || response.SetExists != nil || response.SetScore != nil || response.SortedSet != nil {
		return false, response.Duplicate, v1.Receipt{}, fmt.Errorf("NekoDB sorted-set remove was rejected: %s", response.Code)
	}
	return *response.SetChanged, response.Duplicate, *response.Receipt, nil
}

// SortedSetScore reads one member's score from a guild-scoped sorted set.
func (c *Client) SortedSetScore(ctx context.Context, namespace, guildID, name, member, requestID string) (score int64, exists bool, err error) {
	response, err := c.doSortedSetRead(ctx, namespace, guildID, name, member, requestID, "score", nil, nil, 0)
	if err != nil {
		return 0, false, err
	}
	if !response.OK || response.SetExists == nil || response.SetChanged != nil || response.Receipt != nil || response.SortedSet != nil ||
		(*response.SetExists && response.SetScore == nil) || (!*response.SetExists && response.SetScore != nil) {
		return 0, false, fmt.Errorf("NekoDB sorted-set score read was rejected: %s", response.Code)
	}
	if !*response.SetExists {
		return 0, false, nil
	}
	return *response.SetScore, true, nil
}

// SortedSetMembers reads the complete bounded sorted set in score/member order.
func (c *Client) SortedSetMembers(ctx context.Context, namespace, guildID, name, requestID string) ([]v1.SortedSetEntry, error) {
	response, err := c.doSortedSetRead(ctx, namespace, guildID, name, "", requestID, "members", nil, nil, 0)
	if err != nil {
		return nil, err
	}
	if !response.OK || response.SortedSet == nil || response.SetChanged != nil || response.SetExists != nil || response.SetScore != nil || response.Receipt != nil ||
		!validSortedSetEntries(*response.SortedSet, 256) {
		return nil, fmt.Errorf("NekoDB sorted-set members read was rejected: %s", response.Code)
	}
	return *response.SortedSet, nil
}

// SortedSetRange reads inclusive score bounds and rejects over-limit results.
func (c *Client) SortedSetRange(ctx context.Context, namespace, guildID, name string, min, max *int64, limit int,
	requestID string) ([]v1.SortedSetEntry, error) {
	response, err := c.doSortedSetRead(ctx, namespace, guildID, name, "", requestID, "range", min, max, limit)
	if err != nil {
		return nil, err
	}
	if !response.OK || response.SortedSet == nil || response.SetChanged != nil || response.SetExists != nil || response.SetScore != nil || response.Receipt != nil ||
		!validSortedSetEntries(*response.SortedSet, limit) {
		return nil, fmt.Errorf("NekoDB sorted-set range was rejected: %s", response.Code)
	}
	return *response.SortedSet, nil
}

func (c *Client) doSortedSetRead(ctx context.Context, namespace, guildID, name, member, requestID, action string,
	min, max *int64, limit int) (v1.Response, error) {
	return c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "sorted-set-read",
		DataTypeAction: action, Namespace: namespace, GuildID: guildID, Key: name, Member: member,
		MinScore: min, MaxScore: max, Limit: limit})
}

// HashGet reads one field from an application-, namespace-, and guild-scoped hash.
func (c *Client) HashGet(ctx context.Context, namespace, guildID, name, field, requestID string) ([]byte, bool, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "hash-read",
		DataTypeAction: "get", Namespace: namespace, GuildID: guildID, Key: name, Member: field})
	if err != nil {
		return nil, false, err
	}
	if !response.OK || response.Receipt != nil || response.Changed != nil || response.Members != nil || response.Counter != nil || response.ListLength != nil {
		return nil, false, fmt.Errorf("NekoDB hash read was rejected: %s", response.Code)
	}
	return append([]byte(nil), response.Value...), response.Found, nil
}

// HashSet durably writes one field and requires a stable idempotency key for retries.
func (c *Client) HashSet(ctx context.Context, namespace, guildID, name, field string, value []byte, requestID, idempotencyKey string) (bool, v1.Receipt, error) {
	if idempotencyKey == "" {
		return false, v1.Receipt{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "hash-write", DataTypeAction: "set",
		Namespace: namespace, GuildID: guildID, Key: name, Member: field, Value: value, IdempotencyKey: idempotencyKey})
	if err != nil {
		return false, v1.Receipt{}, err
	}
	if !response.OK || response.Changed == nil || !*response.Changed || response.Receipt == nil {
		return false, v1.Receipt{}, fmt.Errorf("NekoDB hash set was rejected: %s", response.Code)
	}
	return response.Duplicate, *response.Receipt, nil
}

// HashDelete removes one field idempotently and reports whether it existed at commit.
func (c *Client) HashDelete(ctx context.Context, namespace, guildID, name, field, requestID, idempotencyKey string) (changed, duplicate bool, receipt v1.Receipt, err error) {
	response, err := c.collectionWrite(ctx, "hash-write", "delete", namespace, guildID, name, field, nil, requestID, idempotencyKey)
	if err != nil {
		return false, false, v1.Receipt{}, err
	}
	if !response.OK || response.Changed == nil || response.Receipt == nil {
		return false, response.Duplicate, v1.Receipt{}, fmt.Errorf("NekoDB hash delete was rejected: %s", response.Code)
	}
	return *response.Changed, response.Duplicate, *response.Receipt, nil
}

// SetContains reports whether one member exists in a bounded persistent set.
func (c *Client) SetContains(ctx context.Context, namespace, guildID, name, member, requestID string) (bool, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "set-read", DataTypeAction: "contains",
		Namespace: namespace, GuildID: guildID, Key: name, Member: member})
	if err != nil {
		return false, err
	}
	if !response.OK || response.SetExists == nil || response.Receipt != nil || response.Members != nil {
		return false, fmt.Errorf("NekoDB set contains was rejected: %s", response.Code)
	}
	return *response.SetExists, nil
}

// SetMembers returns the complete bounded set in canonical sorted order.
func (c *Client) SetMembers(ctx context.Context, namespace, guildID, name, requestID string) ([]string, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "set-read", DataTypeAction: "members",
		Namespace: namespace, GuildID: guildID, Key: name})
	if err != nil {
		return nil, err
	}
	if !response.OK || response.Members == nil || len(*response.Members) > 256 || response.Receipt != nil {
		return nil, fmt.Errorf("NekoDB set members was rejected: %s", response.Code)
	}
	return append([]string(nil), (*response.Members)...), nil
}

// SetAdd inserts a member with a durable idempotency result.
func (c *Client) SetAdd(ctx context.Context, namespace, guildID, name, member, requestID, idempotencyKey string) (changed, duplicate bool, receipt v1.Receipt, err error) {
	response, err := c.collectionWrite(ctx, "set-write", "add", namespace, guildID, name, member, nil, requestID, idempotencyKey)
	if err != nil {
		return false, false, v1.Receipt{}, err
	}
	if !response.OK || response.Changed == nil || response.Receipt == nil {
		return false, response.Duplicate, v1.Receipt{}, fmt.Errorf("NekoDB set add was rejected: %s", response.Code)
	}
	return *response.Changed, response.Duplicate, *response.Receipt, nil
}

// SetRemove removes a member with a durable idempotency result.
func (c *Client) SetRemove(ctx context.Context, namespace, guildID, name, member, requestID, idempotencyKey string) (changed, duplicate bool, receipt v1.Receipt, err error) {
	response, err := c.collectionWrite(ctx, "set-write", "remove", namespace, guildID, name, member, nil, requestID, idempotencyKey)
	if err != nil {
		return false, false, v1.Receipt{}, err
	}
	if !response.OK || response.Changed == nil || response.Receipt == nil {
		return false, response.Duplicate, v1.Receipt{}, fmt.Errorf("NekoDB set remove was rejected: %s", response.Code)
	}
	return *response.Changed, response.Duplicate, *response.Receipt, nil
}

// ListLength reads the current bounded list length.
func (c *Client) ListLength(ctx context.Context, namespace, guildID, name, requestID string) (int, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "list-read", DataTypeAction: "length",
		Namespace: namespace, GuildID: guildID, Key: name})
	if err != nil {
		return 0, err
	}
	if !response.OK || response.ListLength == nil || *response.ListLength < 0 || *response.ListLength > 256 {
		return 0, fmt.Errorf("NekoDB list length was rejected: %s", response.Code)
	}
	return *response.ListLength, nil
}

// ListGet reads one zero-based item and distinguishes an absent index.
func (c *Client) ListGet(ctx context.Context, namespace, guildID, name string, index int64, requestID string) ([]byte, bool, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "list-read", DataTypeAction: "get",
		Namespace: namespace, GuildID: guildID, Key: name, Amount: index})
	if err != nil {
		return nil, false, err
	}
	if !response.OK || response.Receipt != nil {
		return nil, false, fmt.Errorf("NekoDB list item read was rejected: %s", response.Code)
	}
	return append([]byte(nil), response.Value...), response.Found, nil
}

// ListPushBack appends an item and returns its durable receipt.
func (c *Client) ListPushBack(ctx context.Context, namespace, guildID, name string, value []byte, requestID, idempotencyKey string) (bool, v1.Receipt, error) {
	return c.listPush(ctx, "push-back", namespace, guildID, name, value, requestID, idempotencyKey)
}

// ListPushFront prepends an item and returns its durable receipt.
func (c *Client) ListPushFront(ctx context.Context, namespace, guildID, name string, value []byte, requestID, idempotencyKey string) (bool, v1.Receipt, error) {
	return c.listPush(ctx, "push-front", namespace, guildID, name, value, requestID, idempotencyKey)
}

func (c *Client) listPush(ctx context.Context, action, namespace, guildID, name string, value []byte, requestID, idempotencyKey string) (bool, v1.Receipt, error) {
	response, err := c.collectionWrite(ctx, "list-write", action, namespace, guildID, name, "", value, requestID, idempotencyKey)
	if err != nil {
		return false, v1.Receipt{}, err
	}
	if !response.OK || response.Changed == nil || !*response.Changed || response.Receipt == nil {
		return false, v1.Receipt{}, fmt.Errorf("NekoDB list push was rejected: %s", response.Code)
	}
	return response.Duplicate, *response.Receipt, nil
}

// ListPopFront removes and returns the first item, preserving the original result on retries.
func (c *Client) ListPopFront(ctx context.Context, namespace, guildID, name, requestID, idempotencyKey string) ([]byte, bool, bool, v1.Receipt, error) {
	return c.listPop(ctx, "pop-front", namespace, guildID, name, requestID, idempotencyKey)
}

// ListPopBack removes and returns the last item, preserving the original result on retries.
func (c *Client) ListPopBack(ctx context.Context, namespace, guildID, name, requestID, idempotencyKey string) ([]byte, bool, bool, v1.Receipt, error) {
	return c.listPop(ctx, "pop-back", namespace, guildID, name, requestID, idempotencyKey)
}

func (c *Client) listPop(ctx context.Context, action, namespace, guildID, name, requestID, idempotencyKey string) ([]byte, bool, bool, v1.Receipt, error) {
	response, err := c.collectionWrite(ctx, "list-write", action, namespace, guildID, name, "", nil, requestID, idempotencyKey)
	if err != nil {
		return nil, false, false, v1.Receipt{}, err
	}
	if !response.OK || response.Receipt == nil {
		return nil, false, response.Duplicate, v1.Receipt{}, fmt.Errorf("NekoDB list pop was rejected: %s", response.Code)
	}
	return append([]byte(nil), response.Value...), response.Found, response.Duplicate, *response.Receipt, nil
}

func (c *Client) collectionWrite(ctx context.Context, operation, action, namespace, guildID, name, member string, value []byte, requestID, idempotencyKey string) (v1.Response, error) {
	if idempotencyKey == "" {
		return v1.Response{}, v1.ErrInvalidFrame
	}
	return c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: operation, DataTypeAction: action,
		Namespace: namespace, GuildID: guildID, Key: name, Member: member, Value: value, IdempotencyKey: idempotencyKey})
}

func validSortedSetEntries(entries []v1.SortedSetEntry, limit int) bool {
	if limit < 0 || len(entries) > limit || len(entries) > 256 {
		return false
	}
	seen := make(map[string]struct{}, len(entries))
	for i, entry := range entries {
		if len(entry.Member) == 0 || len(entry.Member) > 192 || !utf8.ValidString(entry.Member) {
			return false
		}
		for _, char := range entry.Member {
			if unicode.IsControl(char) {
				return false
			}
		}
		if _, exists := seen[entry.Member]; exists {
			return false
		}
		seen[entry.Member] = struct{}{}
		if i > 0 {
			previous := entries[i-1]
			if previous.Score > entry.Score || previous.Score == entry.Score && previous.Member >= entry.Member {
				return false
			}
		}
	}
	return true
}

// RegisterCommand installs a data-only command definition. The definition's
// version is its idempotency identity; changing content requires a new version.
func (c *Client) RegisterCommand(ctx context.Context, targetApplicationID, namespace string, definition v1.CommandDefinition) (bool, error) {
	encoded, err := json.Marshal(definition)
	if err != nil {
		return false, v1.ErrInvalidFrame
	}
	requestID := fmt.Sprintf("command-%s-v%d", definition.Name, definition.Version)
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID,
		Operation: "command-register", Command: definition.Name, TargetApplicationID: targetApplicationID,
		Namespace: namespace, Value: encoded})
	if err != nil {
		return false, err
	}
	if !response.OK {
		return response.Duplicate, fmt.Errorf("NekoDB command definition was rejected: %s", response.Code)
	}
	return response.Duplicate, nil
}

// ExecuteCommand invokes one registered data-only business command. The
// idempotency key is required for mutating command kinds and is never retried
// automatically by this client.
func (c *Client) ExecuteCommand(ctx context.Context, namespace, name, guildID, userID, recipientID string,
	amount int64, requestID, idempotencyKey string) (v1.CommandResult, error) {
	return c.executeCommand(ctx, namespace, name, guildID, userID, recipientID, "", amount, requestID, idempotencyKey)
}

// SetSocialConsent updates the caller's own guild-scoped social preference.
func (c *Client) SetSocialConsent(ctx context.Context, namespace, guildID, userID string, enabled bool,
	requestID, idempotencyKey string) (v1.SocialConsentResult, bool, error) {
	action := "opt-out"
	if enabled {
		action = "opt-in"
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute",
		Command: "social", Namespace: namespace, GuildID: guildID, UserID: userID, SocialAction: action,
		IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.SocialConsentResult{}, false, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "social" ||
		response.CommandResult.Kind != "social.interaction.v1" || response.CommandResult.SocialConsent == nil || response.CommandResult.SocialAction != nil {
		return v1.SocialConsentResult{}, false, fmt.Errorf("NekoDB social consent was rejected: %s", response.Code)
	}
	result := *response.CommandResult.SocialConsent
	if result.GuildID != guildID || result.UserID != userID || result.Enabled != enabled || result.UpdatedAt.IsZero() {
		return v1.SocialConsentResult{}, false, v1.ErrInvalidFrame
	}
	return result, response.CommandResult.Duplicate, nil
}

// ApplySocialAction submits one consent-gated interaction to the atomic NekoDB policy.
func (c *Client) ApplySocialAction(ctx context.Context, namespace, guildID, actorID, recipientID, action,
	requestID, idempotencyKey string) (v1.SocialActionResult, bool, error) {
	if !validEconomyID(recipientID) || actorID == recipientID || !validSocialAction(action) {
		return v1.SocialActionResult{}, false, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute",
		Command: "social", Namespace: namespace, GuildID: guildID, UserID: actorID, RecipientID: recipientID,
		SocialAction: action, IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.SocialActionResult{}, false, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "social" ||
		response.CommandResult.Kind != "social.interaction.v1" || response.CommandResult.SocialAction == nil || response.CommandResult.SocialConsent != nil {
		return v1.SocialActionResult{}, false, fmt.Errorf("NekoDB social action was rejected: %s", response.Code)
	}
	result := *response.CommandResult.SocialAction
	if result.GuildID != guildID || result.ActorID != actorID || result.RecipientID != recipientID ||
		result.Action != action || result.OccurredAt.IsZero() {
		return v1.SocialActionResult{}, false, v1.ErrInvalidFrame
	}
	return result, response.CommandResult.Duplicate, nil
}

// ExecuteCommandWithItem invokes a typed command with one catalog item ID.
// The idempotency key remains separate from the request correlation ID.
func (c *Client) ExecuteCommandWithItem(ctx context.Context, namespace, name, guildID, userID, itemID,
	requestID, idempotencyKey string) (v1.CommandResult, error) {
	return c.executeCommand(ctx, namespace, name, guildID, userID, "", itemID, 0, requestID, idempotencyKey)
}

// ExecuteMarketplace invokes one bounded marketplace operation. Mutations are
// never retried automatically; callers must retain the same idempotency key
// when resolving an unknown transport outcome.
func (c *Client) ExecuteMarketplace(ctx context.Context, namespace, guildID, userID, action, cursor, itemID, listingID string,
	quantity, unitPrice int64, requestID, idempotencyKey string) (v1.CommandResult, error) {
	if c == nil || !applicationIDPattern.MatchString(namespace) || !validEconomyID(guildID) || !validEconomyID(userID) ||
		requestID == "" || len(requestID) > 128 {
		return v1.CommandResult{}, v1.ErrInvalidFrame
	}
	switch action {
	case "browse":
		if cursor != "" && !marketplaceCursorPattern.MatchString(cursor) || itemID != "" || listingID != "" || quantity != 0 || unitPrice != 0 || idempotencyKey != "" {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	case "list":
		if cursor != "" || !validEconomyID(itemID) || listingID != "" || quantity < 1 || quantity > 10_000 ||
			unitPrice < 1 || idempotencyKey == "" || len(idempotencyKey) > 128 {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	case "buy":
		if cursor != "" || itemID != "" || !marketplaceListingPattern.MatchString(listingID) || quantity < 1 || quantity > 10_000 ||
			unitPrice != 0 || idempotencyKey == "" || len(idempotencyKey) > 128 {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	case "cancel":
		if cursor != "" || itemID != "" || !marketplaceListingPattern.MatchString(listingID) || quantity != 0 || unitPrice != 0 ||
			idempotencyKey == "" || len(idempotencyKey) > 128 {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	default:
		return v1.CommandResult{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute",
		Command: "market", Namespace: namespace, GuildID: guildID, UserID: userID, MarketplaceAction: action,
		MarketplaceCursor: cursor, ItemID: itemID, ListingID: listingID, Quantity: quantity, Amount: unitPrice,
		IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.CommandResult{}, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "market" ||
		response.CommandResult.Kind != "economy.marketplace.v1" {
		return v1.CommandResult{}, fmt.Errorf("NekoDB marketplace request was rejected: %s", response.Code)
	}
	result := *response.CommandResult
	switch action {
	case "browse":
		if result.MarketListings == nil || len(result.MarketListings) > 25 || result.MarketListing != nil || result.MarketPurchase != nil {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
		seen := make(map[string]struct{}, len(result.MarketListings))
		for _, listing := range result.MarketListings {
			if !validMarketListing(listing, guildID) {
				return v1.CommandResult{}, v1.ErrInvalidFrame
			}
			if _, exists := seen[listing.ID]; exists {
				return v1.CommandResult{}, v1.ErrInvalidFrame
			}
			seen[listing.ID] = struct{}{}
		}
		if result.MarketMore != (result.MarketCursor != "") || result.MarketCursor != "" && !marketplaceCursorPattern.MatchString(result.MarketCursor) {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	case "list", "cancel":
		if result.MarketListing == nil || result.MarketPurchase != nil || len(result.MarketListings) != 0 ||
			!validMarketListing(result.MarketListing.Listing, guildID) || result.MarketListing.Cancelled != (action == "cancel") {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	case "buy":
		purchase := result.MarketPurchase
		if purchase == nil || result.MarketListing != nil || len(result.MarketListings) != 0 || purchase.GuildID != guildID ||
			purchase.BuyerID != userID || !validEconomyID(purchase.SellerID) || purchase.ListingID != listingID ||
			!validEconomyID(purchase.ItemID) || !validMarketplaceName(purchase.Name) || purchase.Quantity != quantity ||
			purchase.UnitPrice <= 0 || purchase.Quantity > math.MaxInt64/purchase.UnitPrice ||
			purchase.Total != purchase.UnitPrice*purchase.Quantity || purchase.BuyerBalance < 0 || purchase.SellerBalance < 0 || purchase.PurchasedAt.IsZero() {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	}
	return result, nil
}

// ExecuteStockMarket performs one idempotent virtual-market quote, portfolio
// read, purchase, or sale through the typed NekoDB command engine.
func (c *Client) ExecuteStockMarket(ctx context.Context, namespace, guildID, userID, action, assetID string,
	shares int64, requestID, idempotencyKey string) (v1.CommandResult, error) {
	if c == nil || !applicationIDPattern.MatchString(namespace) || !validEconomyID(guildID) || !validEconomyID(userID) ||
		requestID == "" || len(requestID) > 128 || idempotencyKey == "" || len(idempotencyKey) > 128 {
		return v1.CommandResult{}, v1.ErrInvalidFrame
	}
	switch action {
	case "quote", "portfolio", "dividend":
		if assetID != "" || shares != 0 {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	case "buy", "sell":
		if !stockAssetPattern.MatchString(assetID) || shares < 1 || shares > 1_000_000_000 {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	default:
		return v1.CommandResult{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute",
		Command: "stocks", Namespace: namespace, GuildID: guildID, UserID: userID, StockAction: action,
		ItemID: assetID, Quantity: shares, IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.CommandResult{}, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "stocks" ||
		response.CommandResult.Kind != "economy.stockmarket.v1" || response.CommandResult.StockMarket == nil {
		return v1.CommandResult{}, fmt.Errorf("NekoDB stock market request was rejected: %s", response.Code)
	}
	result := response.CommandResult
	market := result.StockMarket
	if market.Action != action || market.GuildID != guildID || market.UserID != userID || market.TransactedAt.IsZero() ||
		market.DefinitionVersion == 0 || len(market.Quotes) > 16 || len(market.Portfolio) > 16 {
		return v1.CommandResult{}, v1.ErrInvalidFrame
	}
	for i, quote := range market.Quotes {
		if !stockAssetPattern.MatchString(quote.AssetID) || quote.Name == "" || len(quote.Name) > 64 || quote.Price < 1 ||
			quote.GuildID != guildID || quote.AsOf.IsZero() || (i > 0 && market.Quotes[i-1].AssetID >= quote.AssetID) {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	}
	for i, position := range market.Portfolio {
		if !stockAssetPattern.MatchString(position.AssetID) || position.Name == "" || len(position.Name) > 64 ||
			position.Shares < 1 || position.Shares > 1_000_000_000 ||
			(i > 0 && market.Portfolio[i-1].AssetID >= position.AssetID) {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	}
	if action == "buy" || action == "sell" {
		if market.AssetID != assetID || market.Shares != shares || market.UnitPrice < 1 || market.Total < 1 ||
			market.Balance < 0 || market.Position < 0 || market.Position > 1_000_000_000 ||
			shares > math.MaxInt64/market.UnitPrice || market.Total != shares*market.UnitPrice {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
		foundQuote := false
		for _, quote := range market.Quotes {
			if quote.AssetID == assetID && quote.Price == market.UnitPrice {
				foundQuote = true
				break
			}
		}
		if !foundQuote {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	} else {
		if market.AssetID != "" || market.Shares != 0 || market.UnitPrice != 0 || market.Total != 0 || market.Position != 0 {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
		if action == "dividend" {
			day, err := time.Parse("2006-01-02", market.DividendDay)
			if market.Dividend <= 0 || market.Balance < market.Dividend || err != nil || day.Format("2006-01-02") != market.DividendDay {
				return v1.CommandResult{}, v1.ErrInvalidFrame
			}
		} else if market.Dividend != 0 || market.DividendDay != "" {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	}
	return *result, nil
}

// ExecuteCompanyPortfolio performs one idempotent company catalog operation.
// Mutating actions require an idempotency key and a configured company ID.
func (c *Client) ExecuteCompanyPortfolio(ctx context.Context, namespace, guildID, userID, action, companyID, companyName,
	requestID, idempotencyKey string) (*v1.CompanyPortfolioResult, bool, error) {
	if c == nil || ctx == nil || !applicationIDPattern.MatchString(namespace) || !validEconomyID(guildID) ||
		!validEconomyID(userID) || requestID == "" || len(requestID) > 128 || len(companyID) > 32 ||
		(companyID != "" && !stockAssetPattern.MatchString(companyID)) || len(companyName) > 256 {
		return nil, false, v1.ErrInvalidFrame
	}
	switch action {
	case "catalog":
		if companyID != "" || companyName != "" || idempotencyKey != "" {
			return nil, false, v1.ErrInvalidFrame
		}
	case "status":
		if companyName != "" || idempotencyKey != "" {
			return nil, false, v1.ErrInvalidFrame
		}
	case "found", "rename":
		if companyID == "" || strings.TrimSpace(companyName) == "" || companyName != strings.TrimSpace(companyName) || idempotencyKey == "" {
			return nil, false, v1.ErrInvalidFrame
		}
	case "collect", "upgrade":
		if companyID == "" || companyName != "" || idempotencyKey == "" {
			return nil, false, v1.ErrInvalidFrame
		}
	default:
		return nil, false, v1.ErrInvalidFrame
	}
	if len(idempotencyKey) > 128 {
		return nil, false, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute",
		Command: "firma", Namespace: namespace, GuildID: guildID, UserID: userID, CompanyAction: action,
		CompanyID: companyID, CompanyName: companyName, IdempotencyKey: idempotencyKey})
	if err != nil {
		return nil, false, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "firma" ||
		response.CommandResult.Kind != "economy.company.v1" || response.CommandResult.CompanyPortfolio == nil {
		return nil, false, fmt.Errorf("NekoDB company portfolio request was rejected: %s", response.Code)
	}
	result := response.CommandResult.CompanyPortfolio
	wantAction := action
	if action == "catalog" {
		wantAction = "status"
	}
	if result.Action != wantAction || result.GuildID != guildID || result.OwnerID != userID || result.CompanyID != companyID ||
		result.Balance < 0 || result.FoundingCost < 0 || result.Revenue < 0 || result.UpgradeCost < 0 ||
		result.DefinitionVersion == 0 || len(result.Assets) == 0 || len(result.Assets) > 16 {
		return nil, false, v1.ErrInvalidFrame
	}
	if (action == "found" && (result.CompanyName != companyName || result.FoundingCost < 1)) ||
		(action == "rename" && result.CompanyName != companyName) || (action == "collect" && result.Revenue < 1) ||
		(action == "upgrade" && result.UpgradeCost < 1) {
		return nil, false, v1.ErrInvalidFrame
	}
	foundSelected := companyID == ""
	for i, asset := range result.Assets {
		if !stockAssetPattern.MatchString(asset.ID) || !validCompanyPortfolioName(asset.Name) || asset.FoundingCost < 1 ||
			asset.DailyRevenue < 1 || asset.Level > 50 || asset.NextUpgradeCost < 0 ||
			asset.Owned != !asset.FoundedAt.IsZero() || (asset.Owned && (!validCompanyPortfolioName(asset.CompanyName) ||
			asset.NextCollectionAt.IsZero() || !asset.LastCollectedAt.IsZero() && asset.LastCollectedAt.Before(asset.FoundedAt))) ||
			(!asset.Owned && (!asset.LastCollectedAt.IsZero() || !asset.NextCollectionAt.IsZero())) ||
			(i > 0 && result.Assets[i-1].ID >= asset.ID) {
			return nil, false, v1.ErrInvalidFrame
		}
		if asset.ID == companyID {
			foundSelected = true
		}
	}
	if !foundSelected {
		return nil, false, v1.ErrInvalidFrame
	}
	if action == "found" || action == "rename" || action == "collect" || action == "upgrade" {
		if len(result.Assets) != 1 || !result.Assets[0].Owned {
			return nil, false, v1.ErrInvalidFrame
		}
	}
	return result, response.CommandResult.Duplicate, nil
}

func validCompanyPortfolioName(value string) bool {
	return utf8.ValidString(value) && value != "" && utf8.RuneCountInString(value) <= 48 &&
		strings.TrimSpace(value) == value && !strings.ContainsAny(value, "\r\n\x00")
}

// ExecuteLoan performs one status read, borrow, or repayment through the
// command engine. Mutating requests use durable idempotency and are never
// replayed automatically after an uncertain transport result.
func (c *Client) ExecuteLoan(ctx context.Context, namespace, guildID, userID, action string, amount int64,
	requestID, idempotencyKey string) (v1.CommandResult, error) {
	if c == nil || !applicationIDPattern.MatchString(namespace) || !validEconomyID(guildID) || !validEconomyID(userID) ||
		requestID == "" || len(requestID) > 128 || idempotencyKey == "" || len(idempotencyKey) > 128 {
		return v1.CommandResult{}, v1.ErrInvalidFrame
	}
	switch action {
	case "status":
		if amount != 0 {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	case "borrow", "repay":
		if amount < 1 {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	default:
		return v1.CommandResult{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute",
		Command: "loan", Namespace: namespace, GuildID: guildID, UserID: userID, LoanAction: action,
		Amount: amount, IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.CommandResult{}, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "loan" ||
		response.CommandResult.Kind != "economy.loan.v1" || response.CommandResult.Loan == nil {
		return v1.CommandResult{}, fmt.Errorf("NekoDB loan request was rejected: %s", response.Code)
	}
	result := response.CommandResult
	loan := result.Loan
	if loan.Action != action || loan.GuildID != guildID || loan.UserID != userID || loan.DebtBalance < 0 || loan.WalletBalance < 0 {
		return v1.CommandResult{}, v1.ErrInvalidFrame
	}
	if action == "status" {
		if loan.Amount != 0 || loan.Fee != 0 || !loan.TransactedAt.IsZero() {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	} else if loan.Amount != amount || loan.Fee < 0 || loan.TransactedAt.IsZero() || loan.DefinitionVersion == 0 ||
		(action == "repay" && loan.Fee != 0) {
		return v1.CommandResult{}, v1.ErrInvalidFrame
	}
	return *result, nil
}

func validMarketListing(listing v1.MarketListing, guildID string) bool {
	return marketplaceListingPattern.MatchString(listing.ID) && listing.GuildID == guildID && validEconomyID(listing.SellerID) &&
		validEconomyID(listing.ItemID) && validMarketplaceName(listing.Name) && listing.UnitPrice > 0 &&
		listing.Quantity > 0 && listing.Quantity <= 10_000 && !listing.CreatedAt.IsZero()
}

func validMarketplaceName(name string) bool {
	if len(name) == 0 || len(name) > 64 || !((name[0] >= 'A' && name[0] <= 'Z') ||
		(name[0] >= 'a' && name[0] <= 'z') || (name[0] >= '0' && name[0] <= '9')) {
		return false
	}
	for i := 1; i < len(name); i++ {
		char := name[i]
		if !(char >= 'A' && char <= 'Z' || char >= 'a' && char <= 'z' || char >= '0' && char <= '9' ||
			strings.ContainsRune(" _-.'!?+", rune(char))) {
			return false
		}
	}
	return true
}

// Wardrobe reads a bounded guild-scoped view of equipped cosmetic items.
func (c *Client) Wardrobe(ctx context.Context, namespace, guildID, userID, requestID string) ([]v1.WardrobeItem, error) {
	result, err := c.executeWardrobe(ctx, namespace, guildID, userID, "", "", requestID, "")
	return result.Wardrobe, err
}

// SetWardrobeSlot equips an owned cosmetic item or clears a slot. The caller
// must retain the idempotency key when resolving an unknown commit outcome.
func (c *Client) SetWardrobeSlot(ctx context.Context, namespace, guildID, userID, slot, itemID,
	requestID, idempotencyKey string) (v1.WardrobeResult, bool, error) {
	result, err := c.executeWardrobe(ctx, namespace, guildID, userID, slot, itemID, requestID, idempotencyKey)
	if err != nil {
		return v1.WardrobeResult{}, false, err
	}
	if result.WardrobeChange == nil {
		return v1.WardrobeResult{}, false, v1.ErrInvalidFrame
	}
	return *result.WardrobeChange, result.Duplicate, nil
}

func (c *Client) executeWardrobe(ctx context.Context, namespace, guildID, userID, slot, itemID,
	requestID, idempotencyKey string) (v1.CommandResult, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute",
		Command: "wardrobe", Namespace: namespace, GuildID: guildID, UserID: userID, Slot: slot, ItemID: itemID,
		IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.CommandResult{}, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "wardrobe" ||
		response.CommandResult.Kind != "boutique.wardrobe.v1" {
		return v1.CommandResult{}, fmt.Errorf("NekoDB wardrobe request was rejected: %s", response.Code)
	}
	if slot == "" {
		if response.CommandResult.Wardrobe == nil || response.CommandResult.WardrobeChange != nil || len(response.CommandResult.Wardrobe) > 16 {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
		for i, item := range response.CommandResult.Wardrobe {
			if !validWardrobeSlot(item.Slot) || !validWardrobeItemID(item.ItemID) || !validWardrobeName(item.Name) || item.EquippedAt.IsZero() ||
				(i > 0 && response.CommandResult.Wardrobe[i-1].Slot >= item.Slot) {
				return v1.CommandResult{}, v1.ErrInvalidFrame
			}
		}
	} else if response.CommandResult.WardrobeChange == nil || response.CommandResult.Wardrobe != nil {
		return v1.CommandResult{}, v1.ErrInvalidFrame
	} else {
		change := response.CommandResult.WardrobeChange
		if change.GuildID != guildID || change.UserID != userID || change.Slot != slot || change.ItemID != itemID ||
			!validWardrobeSlot(change.Slot) || change.EquippedAt.IsZero() ||
			(itemID != "" && (!validWardrobeItemID(change.ItemID) || !validWardrobeName(change.Name))) ||
			(itemID == "" && change.Name != "") {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
	}
	return *response.CommandResult, nil
}

// WardrobePresets lists the member's saved, guild-scoped outfits.
func (c *Client) WardrobePresets(ctx context.Context, namespace, guildID, userID, requestID string) ([]v1.WardrobePreset, error) {
	result, err := c.executeWardrobePreset(ctx, namespace, guildID, userID, "list", "", requestID, "")
	if err != nil {
		return nil, err
	}
	return result.WardrobePresets, nil
}

// SaveWardrobePreset snapshots the member's current outfit with an idempotent write.
func (c *Client) SaveWardrobePreset(ctx context.Context, namespace, guildID, userID, name, requestID, idempotencyKey string) (v1.WardrobePresetResult, bool, error) {
	result, err := c.executeWardrobePreset(ctx, namespace, guildID, userID, "save", name, requestID, idempotencyKey)
	if err != nil || result.WardrobePreset == nil {
		return v1.WardrobePresetResult{}, false, errOrFrame(err)
	}
	return *result.WardrobePreset, result.Duplicate, nil
}

// ApplyWardrobePreset atomically equips a saved outfit after server-side ownership checks.
func (c *Client) ApplyWardrobePreset(ctx context.Context, namespace, guildID, userID, name, requestID, idempotencyKey string) (v1.WardrobePresetResult, bool, error) {
	result, err := c.executeWardrobePreset(ctx, namespace, guildID, userID, "apply", name, requestID, idempotencyKey)
	if err != nil || result.WardrobePreset == nil {
		return v1.WardrobePresetResult{}, false, errOrFrame(err)
	}
	return *result.WardrobePreset, result.Duplicate, nil
}

// DeleteWardrobePreset removes a saved outfit with an idempotent write.
func (c *Client) DeleteWardrobePreset(ctx context.Context, namespace, guildID, userID, name, requestID, idempotencyKey string) (v1.WardrobePresetResult, bool, error) {
	result, err := c.executeWardrobePreset(ctx, namespace, guildID, userID, "delete", name, requestID, idempotencyKey)
	if err != nil || result.WardrobePreset == nil {
		return v1.WardrobePresetResult{}, false, errOrFrame(err)
	}
	return *result.WardrobePreset, result.Duplicate, nil
}

func (c *Client) executeWardrobePreset(ctx context.Context, namespace, guildID, userID, action, name, requestID, idempotencyKey string) (v1.CommandResult, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute",
		Command: "wardrobe", Namespace: namespace, GuildID: guildID, UserID: userID,
		PresetAction: action, PresetName: name, IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.CommandResult{}, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "wardrobe" || response.CommandResult.Kind != "boutique.wardrobe.v1" {
		return v1.CommandResult{}, fmt.Errorf("NekoDB wardrobe preset request was rejected: %s", response.Code)
	}
	result := response.CommandResult
	if action == "list" {
		if result.WardrobePresets == nil || result.WardrobePreset != nil || len(result.WardrobePresets) > 10 {
			return v1.CommandResult{}, v1.ErrInvalidFrame
		}
		for i, preset := range result.WardrobePresets {
			if !validWardrobePresetName(preset.Name) || preset.SavedAt.IsZero() || !validWardrobeEntries(preset.Items) ||
				(i > 0 && result.WardrobePresets[i-1].Name >= preset.Name) {
				return v1.CommandResult{}, v1.ErrInvalidFrame
			}
		}
		return *result, nil
	}
	if result.WardrobePreset == nil || result.WardrobePresets != nil || result.WardrobePreset.GuildID != guildID ||
		result.WardrobePreset.UserID != userID || result.WardrobePreset.Name != name || result.WardrobePreset.At.IsZero() ||
		result.WardrobePreset.Deleted != (action == "delete") || !validWardrobeEntries(result.WardrobePreset.Items) {
		return v1.CommandResult{}, v1.ErrInvalidFrame
	}
	return *result, nil
}

func validWardrobePresetName(value string) bool {
	if len(value) == 0 || len(value) > 24 || value[0] < 'a' || value[0] > 'z' {
		return false
	}
	for i := 1; i < len(value); i++ {
		c := value[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func validWardrobeEntries(items []v1.WardrobeItem) bool {
	if len(items) > 16 {
		return false
	}
	for i, item := range items {
		if !validWardrobeSlot(item.Slot) || !validWardrobeItemID(item.ItemID) || !validWardrobeName(item.Name) || item.EquippedAt.IsZero() ||
			(i > 0 && items[i-1].Slot >= item.Slot) {
			return false
		}
	}
	return true
}

func errOrFrame(err error) error {
	if err != nil {
		return err
	}
	return v1.ErrInvalidFrame
}

func validWardrobeSlot(value string) bool {
	if len(value) == 0 || len(value) > 16 || value[0] < 'a' || value[0] > 'z' {
		return false
	}
	for i := 1; i < len(value); i++ {
		c := value[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func validWardrobeItemID(value string) bool {
	if len(value) == 0 || len(value) > 32 || value[0] < 'a' || value[0] > 'z' {
		return false
	}
	for i := 1; i < len(value); i++ {
		c := value[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func validWardrobeName(value string) bool {
	if len(value) == 0 || len(value) > 64 || !((value[0] >= 'A' && value[0] <= 'Z') ||
		(value[0] >= 'a' && value[0] <= 'z') || (value[0] >= '0' && value[0] <= '9')) {
		return false
	}
	for i := 1; i < len(value); i++ {
		c := value[i]
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' ||
			c == ' ' || c == '_' || c == '-' || c == '.' || c == '\'' || c == '!' || c == '?' || c == '+') {
			return false
		}
	}
	return true
}

// RecordModerationCase submits an already-authorized moderation outcome to a
// configured command. It does not perform the Discord action and never retries
// an uncertain mutation automatically.
func (c *Client) RecordModerationCase(ctx context.Context, namespace, guildID, actorID, targetID, action, reason string,
	duration time.Duration, requestID, idempotencyKey string) (v1.ModerationCase, bool, error) {
	return c.executeModerationCase(ctx, namespace, guildID, actorID, targetID, action, reason, duration,
		0, "", "", requestID, idempotencyKey, v1.ModerationCaseStatusSucceeded)
}

// BeginModerationCase durably reserves a pending case before the caller
// performs an external moderation action. Replaying the same request returns
// the existing state and must never be treated as permission to repeat it.
func (c *Client) BeginModerationCase(ctx context.Context, namespace, guildID, actorID, targetID, action, reason string,
	duration time.Duration, requestID, idempotencyKey string) (v1.ModerationCase, bool, error) {
	return c.executeModerationCase(ctx, namespace, guildID, actorID, targetID, action, reason, duration,
		0, "begin", "", requestID, idempotencyKey, v1.ModerationCaseStatusPending)
}

// BeginModerationPurgeCase reserves a bounded purge intent with the channel ID as its target.
func (c *Client) BeginModerationPurgeCase(ctx context.Context, namespace, guildID, actorID, channelID, reason string,
	count int, requestID, idempotencyKey string) (v1.ModerationCase, bool, error) {
	return c.executeModerationCase(ctx, namespace, guildID, actorID, channelID, "purge", reason, 0,
		count, "begin", "", requestID, idempotencyKey, v1.ModerationCaseStatusPending)
}

// CompleteModerationCase records the confirmed outcome of a previously begun
// case. Unknown outcomes are final until an explicit reconciliation workflow
// exists; the client never retries this mutation automatically.
func (c *Client) CompleteModerationCase(ctx context.Context, namespace, guildID, actorID, idempotencyKey, outcome,
	requestID string) (v1.ModerationCase, bool, error) {
	if actorID == "" || outcome != string(v1.ModerationCaseStatusSucceeded) && outcome != string(v1.ModerationCaseStatusFailed) &&
		outcome != string(v1.ModerationCaseStatusUnknown) {
		return v1.ModerationCase{}, false, v1.ErrInvalidFrame
	}
	return c.executeModerationCase(ctx, namespace, guildID, actorID, "", "", "", 0,
		0, "complete", outcome, requestID, idempotencyKey, v1.ModerationCaseStatus(outcome))
}

// ResolveModerationCase appends a moderator's evidence-based review to an
// unresolved case. It never changes the original execution status or repeats
// the Discord action. Keep idempotencyKey stable across transport retries.
func (c *Client) ResolveModerationCase(ctx context.Context, namespace, guildID, moderatorID string, number uint64,
	outcome, note, requestID, idempotencyKey string) (v1.ModerationCase, bool, error) {
	if c == nil || ctx == nil || namespace == "" || !validDiscordSnowflake(guildID) ||
		!validDiscordSnowflake(moderatorID) || number == 0 ||
		(outcome != string(v1.ModerationCaseStatusSucceeded) && outcome != string(v1.ModerationCaseStatusFailed)) ||
		!validModerationResolutionNote(note) || requestID == "" || idempotencyKey == "" {
		return v1.ModerationCase{}, false, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute",
		Command: "moderation-case", Namespace: namespace, GuildID: guildID, UserID: moderatorID,
		ModerationPhase: "reconcile", ModerationOutcome: outcome, ModerationCaseNumber: number,
		Reason: note, IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.ModerationCase{}, false, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "moderation-case" ||
		response.CommandResult.ModerationCase == nil {
		return v1.ModerationCase{}, false, fmt.Errorf("NekoDB moderation case resolution was rejected: %s", response.Code)
	}
	result := *response.CommandResult.ModerationCase
	if result.GuildID != guildID || result.Number != number || (result.Status != v1.ModerationCaseStatusPending &&
		result.Status != v1.ModerationCaseStatusUnknown) || result.ResolutionOutcome != outcome || result.ResolvedBy != moderatorID ||
		result.ResolutionNote != note || result.ResolvedAt.IsZero() {
		return v1.ModerationCase{}, false, v1.ErrInvalidFrame
	}
	return result, response.CommandResult.Duplicate, nil
}

func validModerationResolutionNote(note string) bool {
	if !utf8.ValidString(note) || strings.TrimSpace(note) != note || len(note) == 0 || len(note) > 512 {
		return false
	}
	return strings.IndexFunc(note, func(r rune) bool { return unicode.IsControl(r) && r != '\n' && r != '\t' }) < 0
}

// RecentModerationCases reads a bounded newest-first history for one guild.
// The caller must be granted the explicit moderation-history operation.
func (c *Client) RecentModerationCases(ctx context.Context, namespace, guildID string, limit int,
	requestID string) ([]v1.ModerationCase, error) {
	if namespace == "" || guildID == "" || limit < 1 || limit > 20 || requestID == "" {
		return nil, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID,
		Operation: "moderation-history", Namespace: namespace, GuildID: guildID, Limit: limit})
	if err != nil {
		return nil, err
	}
	if !response.OK || len(response.ModerationCases) > limit {
		return nil, fmt.Errorf("NekoDB moderation history was rejected: %s", response.Code)
	}
	for i, item := range response.ModerationCases {
		if item.GuildID != guildID || item.Number == 0 || item.ActorID == "" || item.TargetID == "" ||
			len(item.Reason) > 512 || item.CreatedAt.IsZero() || item.PurgeLimit < 0 || item.PurgeLimit > 100 ||
			(i > 0 && response.ModerationCases[i-1].Number <= item.Number) {
			return nil, v1.ErrInvalidFrame
		}
		if item.ResolutionOutcome == "" {
			if item.ResolvedBy != "" || item.ResolutionNote != "" || !item.ResolvedAt.IsZero() {
				return nil, v1.ErrInvalidFrame
			}
		} else if (item.Status != v1.ModerationCaseStatusPending && item.Status != v1.ModerationCaseStatusUnknown) ||
			(item.ResolutionOutcome != string(v1.ModerationCaseStatusSucceeded) && item.ResolutionOutcome != string(v1.ModerationCaseStatusFailed)) ||
			!validDiscordSnowflake(item.ResolvedBy) || !validModerationResolutionNote(item.ResolutionNote) || item.ResolvedAt.IsZero() {
			return nil, v1.ErrInvalidFrame
		}
		switch item.Action {
		case "warn", "timeout", "timeout_clear", "kick", "ban", "unban":
			if item.PurgeLimit != 0 {
				return nil, v1.ErrInvalidFrame
			}
		case "purge":
			if item.PurgeLimit < 1 {
				return nil, v1.ErrInvalidFrame
			}
		default:
			return nil, v1.ErrInvalidFrame
		}
		switch item.Status {
		case v1.ModerationCaseStatusPending:
			if !item.CompletedAt.IsZero() {
				return nil, v1.ErrInvalidFrame
			}
		case v1.ModerationCaseStatusSucceeded, v1.ModerationCaseStatusFailed, v1.ModerationCaseStatusUnknown:
			if item.CompletedAt.IsZero() {
				return nil, v1.ErrInvalidFrame
			}
		default:
			return nil, v1.ErrInvalidFrame
		}
	}
	return response.ModerationCases, nil
}

// ModerationCase reads one guild-scoped case by its durable case number.
// The caller must be granted the explicit moderation-history operation.
func (c *Client) ModerationCase(ctx context.Context, namespace, guildID string, number uint64,
	requestID string) (v1.ModerationCase, error) {
	if c == nil || ctx == nil || namespace == "" || guildID == "" || number == 0 || requestID == "" {
		return v1.ModerationCase{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID,
		Operation: "moderation-history", Namespace: namespace, GuildID: guildID, ModerationCaseNumber: number})
	if err != nil {
		return v1.ModerationCase{}, err
	}
	if !response.OK || len(response.ModerationCases) != 1 || response.ModerationCases[0].GuildID != guildID ||
		response.ModerationCases[0].Number != number || !validProtocolModerationCase(response.ModerationCases[0]) {
		return v1.ModerationCase{}, fmt.Errorf("NekoDB moderation case lookup was rejected: %s", response.Code)
	}
	return response.ModerationCases[0], nil
}

func validProtocolModerationCase(item v1.ModerationCase) bool {
	if item.Number == 0 || item.ActorID == "" || item.TargetID == "" || len(item.Reason) > 512 ||
		item.CreatedAt.IsZero() || item.PurgeLimit < 0 || item.PurgeLimit > 100 {
		return false
	}
	if item.ResolutionOutcome == "" {
		if item.ResolvedBy != "" || item.ResolutionNote != "" || !item.ResolvedAt.IsZero() {
			return false
		}
	} else if (item.Status != v1.ModerationCaseStatusPending && item.Status != v1.ModerationCaseStatusUnknown) ||
		(item.ResolutionOutcome != string(v1.ModerationCaseStatusSucceeded) && item.ResolutionOutcome != string(v1.ModerationCaseStatusFailed)) ||
		!validDiscordSnowflake(item.ResolvedBy) || !validModerationResolutionNote(item.ResolutionNote) || item.ResolvedAt.IsZero() {
		return false
	}
	switch item.Action {
	case "warn", "timeout", "timeout_clear", "kick", "ban", "unban":
		if item.PurgeLimit != 0 {
			return false
		}
	case "purge":
		if item.PurgeLimit < 1 {
			return false
		}
	default:
		return false
	}
	switch item.Status {
	case v1.ModerationCaseStatusPending:
		return item.CompletedAt.IsZero()
	case v1.ModerationCaseStatusSucceeded, v1.ModerationCaseStatusFailed, v1.ModerationCaseStatusUnknown:
		return !item.CompletedAt.IsZero()
	default:
		return false
	}
}

// AutoModConfig reads a guild-scoped detection policy. The caller must have
// the explicit moderation-automod operation grant.
func (c *Client) AutoModConfig(ctx context.Context, namespace, guildID, requestID string) (v1.AutoModConfig, error) {
	if namespace == "" || !validDiscordSnowflake(guildID) || requestID == "" {
		return v1.AutoModConfig{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID,
		Operation: "moderation-automod", AutoModAction: "get-config", Namespace: namespace, GuildID: guildID})
	if err != nil {
		return v1.AutoModConfig{}, err
	}
	if !response.OK || response.AutoModConfig == nil || response.AutoModConfig.GuildID != guildID || !validAutoModConfig(*response.AutoModConfig) {
		return v1.AutoModConfig{}, fmt.Errorf("NekoDB AutoMod configuration was rejected: %s", response.Code)
	}
	return *response.AutoModConfig, nil
}

// ConfigureAutoMod performs an optimistic versioned guild-policy update. The
// idempotency key must remain stable across retries.
func (c *Client) ConfigureAutoMod(ctx context.Context, namespace string, config v1.AutoModConfig, expectedVersion uint64,
	idempotencyKey, requestID string) (v1.AutoModConfig, bool, error) {
	if namespace == "" || !validDiscordSnowflake(config.GuildID) || requestID == "" || idempotencyKey == "" ||
		!validAutoModConfig(config) || config.Version != 0 || expectedVersion == ^uint64(0) {
		return v1.AutoModConfig{}, false, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID,
		Operation: "moderation-automod", AutoModAction: "set-config", Namespace: namespace, GuildID: config.GuildID,
		ExpectedVersion: expectedVersion, AutoModConfig: &config, IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.AutoModConfig{}, false, err
	}
	if !response.OK || response.AutoModConfig == nil || response.AutoModConfig.GuildID != config.GuildID ||
		response.AutoModConfig.Version < expectedVersion+1 || (!response.Duplicate && response.AutoModConfig.Version != expectedVersion+1) ||
		!validAutoModConfig(*response.AutoModConfig) {
		return v1.AutoModConfig{}, false, fmt.Errorf("NekoDB AutoMod update was rejected: %s", response.Code)
	}
	return *response.AutoModConfig, response.Duplicate, nil
}

// RecordAutoModDetection stores a content-free audit record for one matched
// rule; it never requests or triggers a moderation action.
func (c *Client) RecordAutoModDetection(ctx context.Context, namespace string, event v1.AutoModEvent,
	requestID string) (v1.AutoModEvent, bool, error) {
	if namespace == "" || requestID == "" || !validAutoModEvent(event) || event.Ordinal != 0 {
		return v1.AutoModEvent{}, false, v1.ErrInvalidFrame
	}
	event.ObservedAt = event.ObservedAt.UTC().Truncate(time.Millisecond)
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID,
		Operation: "moderation-automod", AutoModAction: "record-detection", Namespace: namespace, GuildID: event.GuildID,
		AutoModEvent: &event})
	if err != nil {
		return v1.AutoModEvent{}, false, err
	}
	if !response.OK || len(response.AutoModEvents) != 1 || !validAutoModEvent(response.AutoModEvents[0]) ||
		response.AutoModEvents[0].GuildID != event.GuildID || response.AutoModEvents[0].MessageID != event.MessageID ||
		response.AutoModEvents[0].ChannelID != event.ChannelID || response.AutoModEvents[0].UserID != event.UserID ||
		response.AutoModEvents[0].RuleID != event.RuleID || response.AutoModEvents[0].ObservedAt != event.ObservedAt ||
		(!response.Duplicate && response.AutoModEvents[0].Ordinal == 0) {
		return v1.AutoModEvent{}, false, fmt.Errorf("NekoDB AutoMod audit was rejected: %s", response.Code)
	}
	return response.AutoModEvents[0], response.Duplicate, nil
}

// RecentAutoModDetections reads a bounded newest-first per-guild detection
// history. No message content is returned.
func (c *Client) RecentAutoModDetections(ctx context.Context, namespace, guildID string, limit int,
	requestID string) ([]v1.AutoModEvent, error) {
	if namespace == "" || !validDiscordSnowflake(guildID) || limit < 1 || limit > 20 || requestID == "" {
		return nil, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID,
		Operation: "moderation-automod", AutoModAction: "history", Namespace: namespace, GuildID: guildID, Limit: limit})
	if err != nil {
		return nil, err
	}
	if !response.OK || len(response.AutoModEvents) > limit {
		return nil, fmt.Errorf("NekoDB AutoMod history was rejected: %s", response.Code)
	}
	for i, event := range response.AutoModEvents {
		if !validAutoModEvent(event) || event.GuildID != guildID || event.Ordinal == 0 ||
			(i > 0 && response.AutoModEvents[i-1].Ordinal <= event.Ordinal) {
			return nil, v1.ErrInvalidFrame
		}
	}
	return response.AutoModEvents, nil
}

func validAutoModConfig(config v1.AutoModConfig) bool {
	if !validDiscordSnowflake(config.GuildID) || len(config.Rules) > 3 ||
		(config.Version == 0 && !config.Updated.IsZero()) || (config.Version > 0 && config.Updated.IsZero()) {
		return false
	}
	seen := make(map[string]struct{}, len(config.Rules))
	for _, rule := range config.Rules {
		if _, exists := seen[rule.ID]; exists {
			return false
		}
		seen[rule.ID] = struct{}{}
		switch rule.ID {
		case "mention-burst":
			if rule.Threshold < 3 || rule.Threshold > 10 || rule.WindowMS != 0 {
				return false
			}
		case "repeated-message":
			if rule.Threshold < 2 || rule.Threshold > 10 || rule.WindowMS < 1000 || rule.WindowMS > int64(10*time.Minute/time.Millisecond) {
				return false
			}
		case "invite-link":
			if rule.Threshold != 1 || rule.WindowMS != 0 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func validAutoModEvent(event v1.AutoModEvent) bool {
	return validDiscordSnowflake(event.GuildID) && validDiscordSnowflake(event.MessageID) &&
		validDiscordSnowflake(event.ChannelID) && validDiscordSnowflake(event.UserID) && event.ObservedAt.UnixMilli() > 0 &&
		(event.RuleID == "mention-burst" || event.RuleID == "repeated-message" || event.RuleID == "invite-link")
}

func (c *Client) executeModerationCase(ctx context.Context, namespace, guildID, actorID, targetID, action, reason string,
	duration time.Duration, affectedCount int, phase, outcome, requestID, idempotencyKey string, wantStatus v1.ModerationCaseStatus) (v1.ModerationCase, bool, error) {
	if duration < 0 || duration%time.Millisecond != 0 || duration > 28*24*time.Hour ||
		requestID == "" || idempotencyKey == "" || len(reason) > 512 ||
		actorID == "" || affectedCount < 0 || affectedCount > 100 || (affectedCount > 0 && action != "purge") ||
		(action == "purge" && (affectedCount < 1 || duration != 0)) || (phase == "complete" && affectedCount != 0) ||
		(phase != "complete" && (targetID == "" || action == "")) {
		return v1.ModerationCase{}, false, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID,
		Operation: "command-execute", Command: "moderation-case", Namespace: namespace,
		GuildID: guildID, UserID: actorID, TargetID: targetID, ModerationAction: action,
		ModerationPhase: phase, ModerationOutcome: outcome, Reason: reason,
		DurationMS: duration.Milliseconds(), PurgeLimit: affectedCount, IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.ModerationCase{}, false, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.ModerationCase == nil {
		return v1.ModerationCase{}, false, fmt.Errorf("NekoDB moderation case was rejected: %s", response.Code)
	}
	result := *response.CommandResult.ModerationCase
	if result.GuildID != guildID || result.ActorID != actorID || len(result.Reason) > 512 || result.Status != wantStatus {
		return v1.ModerationCase{}, false, v1.ErrInvalidFrame
	}
	if phase != "complete" && (result.TargetID != targetID || result.Action != action || result.Duration != duration.Milliseconds() || result.PurgeLimit != affectedCount) {
		return v1.ModerationCase{}, false, v1.ErrInvalidFrame
	}
	if phase == "complete" && (result.TargetID == "" || result.Action == "" || result.Number == 0 || result.CompletedAt.IsZero()) {
		return v1.ModerationCase{}, false, v1.ErrInvalidFrame
	}
	return result, response.CommandResult.Duplicate, nil
}

// AppendModmailTranscript stores one already-delivered message in the encrypted
// transcript. Keep idempotencyKey stable across retries; it should identify the
// Discord message, while requestID remains a per-call correlation identifier.
func (c *Client) AppendModmailTranscript(ctx context.Context, namespace, guildID, memberID string, generation uint64,
	messageID, actorID, direction, content, requestID, idempotencyKey string) (bool, error) {
	if namespace == "" || !validDiscordSnowflake(guildID) || !validDiscordSnowflake(memberID) || generation == 0 ||
		!validDiscordSnowflake(messageID) || !validDiscordSnowflake(actorID) ||
		(direction != "member" && direction != "staff") || !validTranscriptText(content) ||
		requestID == "" || idempotencyKey == "" {
		return false, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute",
		Command: "modmail-transcript", Namespace: namespace, GuildID: guildID, UserID: actorID, RecipientID: memberID,
		ModmailAction: "append", ModmailMessageID: messageID, ModmailDirection: direction, ModmailContent: content,
		ModmailGeneration: generation, Limit: 1, IdempotencyKey: idempotencyKey})
	if err != nil {
		return false, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "modmail-transcript" ||
		response.CommandResult.Kind != "modmail.transcript.v1" || response.CommandResult.ModmailTranscript != nil {
		return false, fmt.Errorf("NekoDB Modmail transcript append was rejected: %s", response.Code)
	}
	return response.CommandResult.Duplicate, nil
}

// ReadModmailTranscript reads one bounded page. Callers must authorize staff
// before invoking this method and render message content without mentions.
func (c *Client) ReadModmailTranscript(ctx context.Context, namespace, guildID, staffID, memberID string,
	generation uint64, cursor string, limit int, requestID string) (v1.ModmailTranscriptPage, error) {
	if namespace == "" || !validDiscordSnowflake(guildID) || !validDiscordSnowflake(staffID) ||
		!validDiscordSnowflake(memberID) || staffID == memberID || generation == 0 || len(cursor) > 256 ||
		limit < 1 || limit > 8 || requestID == "" {
		return v1.ModmailTranscriptPage{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute",
		Command: "modmail-transcript", Namespace: namespace, GuildID: guildID, UserID: staffID, RecipientID: memberID,
		ModmailAction: "read", ModmailGeneration: generation, ModmailCursor: cursor, Limit: limit})
	if err != nil {
		return v1.ModmailTranscriptPage{}, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "modmail-transcript" ||
		response.CommandResult.Kind != "modmail.transcript.v1" || response.CommandResult.ModmailTranscript == nil ||
		response.CommandResult.TranscriptPruned != 0 || len(response.CommandResult.ModmailTranscript.Entries) > limit {
		return v1.ModmailTranscriptPage{}, fmt.Errorf("NekoDB Modmail transcript read was rejected: %s", response.Code)
	}
	page := *response.CommandResult.ModmailTranscript
	if len(page.Cursor) > 256 {
		return v1.ModmailTranscriptPage{}, v1.ErrInvalidFrame
	}
	for _, entry := range page.Entries {
		if entry.GuildID != guildID || entry.MemberID != memberID || entry.Generation != generation ||
			!validDiscordSnowflake(entry.MessageID) || !validDiscordSnowflake(entry.ActorID) ||
			(entry.Direction != "member" && entry.Direction != "staff") || !validTranscriptText(entry.Content) ||
			len(entry.Content) == 0 || len(entry.Content) > 12<<10 || entry.CreatedAt.IsZero() || !entry.ExpiresAt.After(entry.CreatedAt) {
			return v1.ModmailTranscriptPage{}, v1.ErrInvalidFrame
		}
	}
	return page, nil
}

// PruneModmailTranscript removes one bounded page of expired records. The
// caller must use a fresh idempotency key for each page and persist the cursor.
func (c *Client) PruneModmailTranscript(ctx context.Context, namespace, guildID, actorID, cursor string,
	limit int, requestID, idempotencyKey string) (v1.ModmailTranscriptPage, int, error) {
	if namespace == "" || !validDiscordSnowflake(guildID) || !validDiscordSnowflake(actorID) || len(cursor) > 256 ||
		limit < 1 || limit > 32 || requestID == "" || idempotencyKey == "" {
		return v1.ModmailTranscriptPage{}, 0, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute",
		Command: "modmail-transcript", Namespace: namespace, GuildID: guildID, UserID: actorID,
		ModmailAction: "prune", ModmailCursor: cursor, Limit: limit, IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.ModmailTranscriptPage{}, 0, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "modmail-transcript" ||
		response.CommandResult.Kind != "modmail.transcript.v1" || response.CommandResult.ModmailTranscript == nil ||
		len(response.CommandResult.ModmailTranscript.Entries) != 0 || response.CommandResult.TranscriptPruned < 0 ||
		response.CommandResult.TranscriptPruned > limit {
		return v1.ModmailTranscriptPage{}, 0, fmt.Errorf("NekoDB Modmail transcript prune was rejected: %s", response.Code)
	}
	page := *response.CommandResult.ModmailTranscript
	if len(page.Cursor) > 256 {
		return v1.ModmailTranscriptPage{}, 0, v1.ErrInvalidFrame
	}
	return page, response.CommandResult.TranscriptPruned, nil
}

// EnqueueSuggestionDelivery durably stores one suggestion before Discord I/O.
// The Discord interaction ID must remain stable when retrying the same request.
func (c *Client) EnqueueSuggestionDelivery(ctx context.Context, namespace, guildID, userID, interactionID, channelID, content, requestID string, createdAt time.Time) (bool, error) {
	if namespace == "" || !validDiscordSnowflake(guildID) || !validDiscordSnowflake(userID) || !validDiscordSnowflake(interactionID) ||
		!validDiscordSnowflake(channelID) || requestID == "" || createdAt.IsZero() || !utf8.ValidString(content) || len(content) == 0 || len(content) > 6<<10 || utf8.RuneCountInString(content) < 8 || utf8.RuneCountInString(content) > 1500 {
		return false, v1.ErrInvalidFrame
	}
	message := &v1.SuggestionDeliveryMessage{GuildID: guildID, RequestID: interactionID, UserID: userID, ChannelID: channelID, Content: content, CreatedAt: createdAt.UTC()}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute", Command: "suggestion-outbox",
		Namespace: namespace, GuildID: guildID, UserID: userID, SuggestionAction: "enqueue", SuggestionDelivery: message})
	if err != nil {
		return false, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "suggestion-outbox" || response.CommandResult.Kind != "suggestion.delivery.v1" || response.CommandResult.SuggestionDelivery != nil {
		return false, fmt.Errorf("NekoDB suggestion enqueue was rejected: %s", response.Code)
	}
	return response.CommandResult.Duplicate, nil
}

// GetSuggestionDelivery reads one durable receipt by interaction ID.
func (c *Client) GetSuggestionDelivery(ctx context.Context, namespace, guildID, userID, interactionID, requestID string) (v1.SuggestionDeliveryItem, bool, error) {
	if namespace == "" || !validDiscordSnowflake(guildID) || !validDiscordSnowflake(userID) || !validDiscordSnowflake(interactionID) || requestID == "" {
		return v1.SuggestionDeliveryItem{}, false, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute", Command: "suggestion-outbox", Namespace: namespace,
		GuildID: guildID, UserID: userID, SuggestionAction: "get", SuggestionMessageID: interactionID})
	if err != nil {
		return v1.SuggestionDeliveryItem{}, false, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "suggestion-outbox" || response.CommandResult.Kind != "suggestion.delivery.v1" || response.CommandResult.SuggestionAffected != 0 {
		return v1.SuggestionDeliveryItem{}, false, fmt.Errorf("NekoDB suggestion read was rejected: %s", response.Code)
	}
	item := response.CommandResult.SuggestionDelivery
	if item == nil {
		return v1.SuggestionDeliveryItem{}, false, nil
	}
	if !validSuggestionDeliveryItem(*item, guildID, interactionID, userID) {
		return v1.SuggestionDeliveryItem{}, false, v1.ErrInvalidFrame
	}
	return *item, true, nil
}

func validSuggestionDeliveryItem(item v1.SuggestionDeliveryItem, guildID, interactionID, userID string) bool {
	digest, err := hex.DecodeString(item.Digest)
	if err != nil || len(digest) != 32 || item.Message.GuildID != guildID || item.Message.RequestID != interactionID || item.Message.UserID != userID ||
		!validDiscordSnowflake(item.Message.ChannelID) || item.CreatedAt.IsZero() || !item.CreatedAt.Equal(item.Message.CreatedAt) ||
		!item.ExpiresAt.After(item.CreatedAt) || item.ExpiresAt.Sub(item.CreatedAt) < 24*time.Hour || item.ExpiresAt.Sub(item.CreatedAt) > 30*24*time.Hour {
		return false
	}
	switch item.State {
	case "pending":
		return validSuggestionDeliveryMessage(item.Message) && item.ClaimID == "" && item.ClaimUntil.IsZero() && item.DiscordMessageID == "" && item.DeliveredAt.IsZero()
	case "claimed":
		return validSuggestionDeliveryMessage(item.Message) && validSuggestionClaimID(item.ClaimID) && item.ClaimUntil.After(item.CreatedAt) && item.DiscordMessageID == "" && item.DeliveredAt.IsZero()
	case "unknown":
		return validSuggestionDeliveryMessage(item.Message) && item.ClaimID == "" && item.ClaimUntil.IsZero() && item.DiscordMessageID == "" && item.DeliveredAt.IsZero()
	case "delivered":
		return item.Message.Content == "" && item.ClaimID == "" && item.ClaimUntil.IsZero() && validDiscordSnowflake(item.DiscordMessageID) && !item.DeliveredAt.Before(item.CreatedAt)
	case "expired":
		return item.Message.Content == "" && item.ClaimID == "" && item.ClaimUntil.IsZero() && item.DiscordMessageID == "" && item.DeliveredAt.IsZero()
	default:
		return false
	}
}

func validSuggestionDeliveryMessage(message v1.SuggestionDeliveryMessage) bool {
	return validDiscordSnowflake(message.GuildID) && validDiscordSnowflake(message.RequestID) && validDiscordSnowflake(message.UserID) &&
		validDiscordSnowflake(message.ChannelID) && utf8.ValidString(message.Content) && len(message.Content) > 0 && len(message.Content) <= 6<<10 &&
		utf8.RuneCountInString(message.Content) >= 8 && utf8.RuneCountInString(message.Content) <= 1500 && message.CreatedAt.UnixMilli() > 0
}

func validSuggestionClaimID(value string) bool {
	if value == "" || len(value) > 64 {
		return false
	}
	for _, char := range value {
		if !(char >= 'a' && char <= 'z') && !(char >= 'A' && char <= 'Z') && !(char >= '0' && char <= '9') && char != '-' && char != '_' {
			return false
		}
	}
	return true
}

// ClaimSuggestionDelivery leases the oldest pending suggestion for one guild.
func (c *Client) ClaimSuggestionDelivery(ctx context.Context, namespace, guildID, workerID, requestID string) (v1.SuggestionDeliveryItem, bool, error) {
	if namespace == "" || !validDiscordSnowflake(guildID) || workerID == "" || len(workerID) > 64 || requestID == "" {
		return v1.SuggestionDeliveryItem{}, false, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute", Command: "suggestion-outbox", Namespace: namespace,
		GuildID: guildID, UserID: workerID, SuggestionAction: "claim", SuggestionClaimID: workerID})
	if err != nil {
		return v1.SuggestionDeliveryItem{}, false, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "suggestion-outbox" || response.CommandResult.Kind != "suggestion.delivery.v1" || response.CommandResult.SuggestionAffected != 0 {
		return v1.SuggestionDeliveryItem{}, false, fmt.Errorf("NekoDB suggestion claim was rejected: %s", response.Code)
	}
	item := response.CommandResult.SuggestionDelivery
	if item == nil {
		return v1.SuggestionDeliveryItem{}, false, nil
	}
	if !validSuggestionDeliveryItem(*item, guildID, item.Message.RequestID, item.Message.UserID) || item.State != "claimed" || item.ClaimID != workerID {
		return v1.SuggestionDeliveryItem{}, false, v1.ErrInvalidFrame
	}
	return *item, true, nil
}

// ResolveSuggestionDelivery records delivery, an ambiguous outcome, or a safe no-send release.
func (c *Client) ResolveSuggestionDelivery(ctx context.Context, namespace, guildID, workerID, interactionID, action, discordMessageID, requestID string) error {
	if namespace == "" || !validDiscordSnowflake(guildID) || workerID == "" || !validDiscordSnowflake(interactionID) || requestID == "" ||
		(action != "delivered" && action != "unknown" && action != "release") || (action == "delivered" && !validDiscordSnowflake(discordMessageID)) || (action != "delivered" && discordMessageID != "") {
		return v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute", Command: "suggestion-outbox", Namespace: namespace,
		GuildID: guildID, UserID: workerID, SuggestionAction: action, SuggestionMessageID: interactionID, SuggestionClaimID: workerID, SuggestionDiscordMessageID: discordMessageID})
	if err != nil {
		return err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "suggestion-outbox" || response.CommandResult.Kind != "suggestion.delivery.v1" || response.CommandResult.SuggestionDelivery != nil || response.CommandResult.SuggestionAffected != 0 {
		return fmt.Errorf("NekoDB suggestion resolution was rejected: %s", response.Code)
	}
	return nil
}

// MaintainSuggestionOutbox performs one bounded recovery or retention-prune page.
func (c *Client) MaintainSuggestionOutbox(ctx context.Context, namespace, guildID, actorID, action, key, requestID string, limit int) (int, error) {
	if namespace == "" || !validDiscordSnowflake(guildID) || !validDiscordSnowflake(actorID) || (action != "recover" && action != "prune") || key == "" || requestID == "" || limit < 1 || limit > 64 {
		return 0, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "command-execute", Command: "suggestion-outbox", Namespace: namespace,
		GuildID: guildID, UserID: actorID, SuggestionAction: action, Limit: limit, IdempotencyKey: key})
	if err != nil {
		return 0, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "suggestion-outbox" || response.CommandResult.Kind != "suggestion.delivery.v1" || response.CommandResult.SuggestionDelivery != nil || response.CommandResult.SuggestionAffected < 0 || response.CommandResult.SuggestionAffected > limit {
		return 0, fmt.Errorf("NekoDB suggestion maintenance was rejected: %s", response.Code)
	}
	return response.CommandResult.SuggestionAffected, nil
}

// ExecuteCatalog reads products from the same versioned definition used for
// purchases. It carries no mutation idempotency key and performs no write.
func (c *Client) ExecuteCatalog(ctx context.Context, namespace, name, guildID, userID, requestID string) ([]v1.CatalogProduct, error) {
	result, err := c.executeCommand(ctx, namespace, name, guildID, userID, "", "", 0, requestID, "")
	if err != nil {
		return nil, err
	}
	if result.Catalog == nil || len(result.Catalog) > 64 {
		return nil, v1.ErrInvalidFrame
	}
	for _, product := range result.Catalog {
		if !v1.ValidCatalogPreviewURL(product.PreviewURL) {
			return nil, v1.ErrInvalidFrame
		}
	}
	return result.Catalog, nil
}

// Refund reverses the caller's purchase in one guild. The purchase reference
// identifies the original purchase request; idempotencyKey must remain stable
// when resolving an unknown refund outcome. The client never retries a mutation.
func (c *Client) Refund(ctx context.Context, namespace, guildID, userID, purchaseReference,
	requestID, idempotencyKey string) (v1.RefundResult, bool, error) {
	if namespace == "" || guildID == "" || userID == "" || purchaseReference == "" ||
		len(purchaseReference) > 64 || requestID == "" || idempotencyKey == "" {
		return v1.RefundResult{}, false, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID,
		Operation: "command-execute", Command: "refund", Namespace: namespace, GuildID: guildID,
		UserID: userID, PurchaseReference: purchaseReference, IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.RefundResult{}, false, err
	}
	if !response.OK || response.CommandResult == nil || response.CommandResult.Name != "refund" ||
		response.CommandResult.Refund == nil {
		return v1.RefundResult{}, false, fmt.Errorf("NekoDB refund was rejected: %s", response.Code)
	}
	result := *response.CommandResult.Refund
	if result.GuildID != guildID || result.UserID != userID || result.Reference != purchaseReference ||
		result.ItemID == "" || result.Name == "" || result.Amount <= 0 || result.Balance < 0 || result.Quantity < 0 || result.RefundedAt.IsZero() {
		return v1.RefundResult{}, false, v1.ErrInvalidFrame
	}
	return result, response.CommandResult.Duplicate, nil
}

func (c *Client) executeCommand(ctx context.Context, namespace, name, guildID, userID, recipientID, itemID string,
	amount int64, requestID, idempotencyKey string) (v1.CommandResult, error) {
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID,
		Operation: "command-execute", Command: name, Namespace: namespace, GuildID: guildID,
		UserID: userID, RecipientID: recipientID, ItemID: itemID, Amount: amount, IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.CommandResult{}, err
	}
	if !response.OK || response.CommandResult == nil {
		return v1.CommandResult{}, fmt.Errorf("NekoDB command execution was rejected: %s", response.Code)
	}
	return *response.CommandResult, nil
}
