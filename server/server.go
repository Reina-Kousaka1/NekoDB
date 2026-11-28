// Package server provides the authenticated NekoDB protocol v1 listener.
package server

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/economy"
	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	RoleAdmin       = "admin"
	RoleApplication = "application"
	RoleController  = "controller"
	RoleReadOnly    = "read-only"
)

var ErrLegacyEconomyRequiresMigration = errors.New("unscoped economy records require an explicit application-namespace migration")

var appIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
var namespacePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
var keyPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,255}$`)
var economyIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$`)

type Principal struct {
	Role       string   `json:"role"`
	Namespaces []string `json:"namespaces"`
	Operations []string `json:"operations"`
}

type Config struct {
	Address              string
	AllowNonLoopback     bool
	ServerCertFile       string
	ServerKeyFile        string
	ClientCAFile         string
	MaxConnections       int
	RequestsPerMinute    int
	ReadTimeout          time.Duration
	WriteTimeout         time.Duration
	RevokedClientSerials []string
	Principals           map[string]Principal
	DailyReward          int64
	DailyCooldown        time.Duration
}

func DefaultConfig() Config {
	return Config{Address: "127.0.0.1:8721", MaxConnections: 64, RequestsPerMinute: 120,
		DailyReward: 100, DailyCooldown: 24 * time.Hour,
		ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, Principals: make(map[string]Principal)}
}

type Server struct {
	store      *storage.Store
	tlsConfig  *tls.Config
	config     Config
	principals map[string]Principal
	semaphore  chan struct{}
	rateMu     sync.Mutex
	buckets    map[string]bucket
	lifeMu     sync.Mutex
	listener   net.Listener
	active     map[net.Conn]struct{}
	serveDone  chan struct{}
	stopping   bool
}

type bucket struct {
	tokens float64
	last   time.Time
}

func New(cfg Config, store *storage.Store) (*Server, error) {
	if cfg.DailyReward == 0 && cfg.DailyCooldown == 0 {
		cfg.DailyReward, cfg.DailyCooldown = 100, 24*time.Hour
	}
	if store == nil || cfg.Address == "" || cfg.MaxConnections < 1 || cfg.MaxConnections > 4096 ||
		cfg.RequestsPerMinute < 1 || cfg.RequestsPerMinute > 10000 || cfg.ReadTimeout <= 0 ||
		cfg.WriteTimeout <= 0 || cfg.ReadTimeout > 2*time.Minute || cfg.WriteTimeout > 2*time.Minute {
		return nil, errors.New("invalid NekoDB server configuration")
	}
	legacyEconomy, err := hasLegacyEconomyState(store)
	if err != nil {
		return nil, errors.New("unable to verify economy storage scope")
	}
	if legacyEconomy {
		return nil, ErrLegacyEconomyRequiresMigration
	}
	if _, err := economy.New(store, economy.DailyConfig{Reward: cfg.DailyReward, Cooldown: cfg.DailyCooldown}); err != nil {
		return nil, errors.New("invalid NekoDB economy configuration")
	}
	if err := validateAddress(cfg.Address, cfg.AllowNonLoopback); err != nil {
		return nil, err
	}
	certificate, err := tls.LoadX509KeyPair(cfg.ServerCertFile, cfg.ServerKeyFile)
	if err != nil {
		return nil, errors.New("unable to load NekoDB server certificate")
	}
	caPEM, err := os.ReadFile(cfg.ClientCAFile)
	if err != nil {
		return nil, errors.New("unable to load NekoDB client CA")
	}
	clientCAs := x509.NewCertPool()
	if !clientCAs.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("NekoDB client CA file contains no valid certificates")
	}
	principals := make(map[string]Principal, len(cfg.Principals))
	for id, p := range cfg.Principals {
		if !appIDPattern.MatchString(id) || !validRole(p.Role) || len(p.Operations) == 0 {
			return nil, errors.New("invalid NekoDB principal policy")
		}
		p.Namespaces = append([]string(nil), p.Namespaces...)
		p.Operations = append([]string(nil), p.Operations...)
		seen := make(map[string]bool)
		for _, namespace := range p.Namespaces {
			if !namespacePattern.MatchString(namespace) || seen[namespace] {
				return nil, errors.New("invalid NekoDB namespace policy")
			}
			seen[namespace] = true
		}
		seen = make(map[string]bool)
		requiresNamespace := false
		for _, operation := range p.Operations {
			if !knownOperation(operation) || seen[operation] {
				return nil, errors.New("invalid NekoDB operation policy")
			}
			if operation == "get" || operation == "put" || operation == "delete" {
				requiresNamespace = true
			}
			seen[operation] = true
		}
		if requiresNamespace && len(p.Namespaces) == 0 {
			return nil, errors.New("data operations require an explicit NekoDB namespace")
		}
		principals[id] = p
	}
	revokedSerials := make(map[string]bool, len(cfg.RevokedClientSerials))
	for _, serial := range cfg.RevokedClientSerials {
		decoded, ok := new(big.Int).SetString(serial, 16)
		if !ok || decoded.Sign() <= 0 || len(decoded.Bytes()) > 20 {
			return nil, errors.New("invalid revoked client certificate serial")
		}
		revokedSerials[decoded.Text(16)] = true
	}
	tlsConfig := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		MaxVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{certificate},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    clientCAs,
		NextProtos:   []string{"nekodb/1"},
		VerifyConnection: func(state tls.ConnectionState) error {
			if state.NegotiatedProtocol != "nekodb/1" {
				return errors.New("NekoDB protocol ALPN required")
			}
			if len(state.PeerCertificates) == 0 || revokedSerials[strings.ToLower(state.PeerCertificates[0].SerialNumber.Text(16))] {
				return errors.New("NekoDB client certificate is revoked or missing")
			}
			return nil
		},
	}
	return &Server{store: store, tlsConfig: tlsConfig, config: cfg, principals: principals,
		semaphore: make(chan struct{}, cfg.MaxConnections), buckets: make(map[string]bucket),
		active: make(map[net.Conn]struct{})}, nil
}

func hasLegacyEconomyState(store *storage.Store) (bool, error) {
	for _, prefix := range []string{
		"economy:v1:account:", "economy:v1:receipt:", "economy:v1:history:",
		"economy:v1:transfer-receipt:", "economy:v1:transfer-history:",
	} {
		entries, _, _, err := store.Scan(prefix, "", 1)
		if err != nil {
			return false, err
		}
		if len(entries) != 0 {
			return true, nil
		}
	}
	return false, nil
}

// Serve accepts a listener supplied by the caller and always wraps it in
// mutually authenticated TLS 1.3. Closing listener stops accepting; active
// connections finish or expire at their configured deadlines.
func (s *Server) Serve(listener net.Listener) error {
	if s == nil || listener == nil {
		return errors.New("NekoDB server and listener are required")
	}
	s.lifeMu.Lock()
	if s.stopping || s.listener != nil || s.serveDone != nil {
		s.lifeMu.Unlock()
		return errors.New("NekoDB server may only serve once")
	}
	s.listener = listener
	s.serveDone = make(chan struct{})
	s.lifeMu.Unlock()
	tlsListener := tls.NewListener(listener, s.tlsConfig.Clone())
	var workers sync.WaitGroup
	defer func() {
		workers.Wait()
		s.lifeMu.Lock()
		close(s.serveDone)
		s.listener = nil
		s.lifeMu.Unlock()
	}()
	for {
		conn, err := tlsListener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return fmt.Errorf("accept NekoDB client: %w", err)
		}
		select {
		case s.semaphore <- struct{}{}:
			s.lifeMu.Lock()
			if s.stopping {
				s.lifeMu.Unlock()
				<-s.semaphore
				_ = conn.Close()
				continue
			}
			s.active[conn] = struct{}{}
			s.lifeMu.Unlock()
			workers.Add(1)
			go func() {
				defer workers.Done()
				defer func() {
					s.lifeMu.Lock()
					delete(s.active, conn)
					s.lifeMu.Unlock()
					<-s.semaphore
				}()
				s.serveConnection(conn)
			}()
		default:
			_ = conn.Close()
		}
	}
}

// Shutdown stops accepting requests, lets active connections finish until ctx
// expires, then closes them so Serve can return. An interrupted mutation must
// be resolved through its stable idempotency key after reopening the Store.
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil || ctx == nil {
		return errors.New("NekoDB server and shutdown context are required")
	}
	s.lifeMu.Lock()
	s.stopping = true
	listener := s.listener
	done := s.serveDone
	if listener != nil {
		_ = listener.Close()
	}
	s.lifeMu.Unlock()
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
	}
	s.lifeMu.Lock()
	for conn := range s.active {
		_ = conn.Close()
	}
	s.lifeMu.Unlock()
	<-done
	return ctx.Err()
}

func (s *Server) serveConnection(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(s.config.ReadTimeout))
	tlsConn, ok := conn.(*tls.Conn)
	if !ok || tlsConn.Handshake() != nil {
		return
	}
	state := tlsConn.ConnectionState()
	if !state.HandshakeComplete || len(state.VerifiedChains) == 0 || len(state.PeerCertificates) == 0 {
		return
	}
	appID := applicationID(state.PeerCertificates[0])
	principal, ok := s.principals[appID]
	if !ok {
		return
	}
	for {
		if err := tlsConn.SetReadDeadline(time.Now().Add(s.config.ReadTimeout)); err != nil {
			return
		}
		request, err := v1.ReadRequest(tlsConn)
		if err != nil {
			return
		}
		response := s.handle(appID, principal, request)
		if err := tlsConn.SetWriteDeadline(time.Now().Add(s.config.WriteTimeout)); err != nil {
			return
		}
		if err := v1.WriteResponse(tlsConn, response); err != nil {
			return
		}
	}
}

func (s *Server) handle(appID string, principal Principal, req v1.Request) v1.Response {
	response := v1.Response{Version: v1.Version, RequestID: req.RequestID}
	if !s.allowRate(appID, time.Now()) {
		response.Code, response.Message = "RATE_LIMITED", "request rate limit exceeded"
		return response
	}
	if !s.authorized(principal, req.Operation, req.Namespace) {
		response.Code, response.Message = "FORBIDDEN", "operation is not authorized"
		return response
	}
	switch req.Operation {
	case "health":
		if req.Namespace != "" || req.Key != "" || req.GuildID != "" || req.UserID != "" || req.RecipientID != "" || req.Amount != 0 || len(req.Value) != 0 || req.IdempotencyKey != "" {
			response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
			return response
		}
		response.OK = true
		return response
	case "readiness", "stats":
		if req.Key != "" || req.GuildID != "" || req.UserID != "" || req.RecipientID != "" || req.Amount != 0 || len(req.Value) != 0 || req.IdempotencyKey != "" {
			response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
			return response
		}
		stats, err := s.store.Stats()
		if err != nil || !stats.Ready {
			response.Code, response.Message = "NOT_READY", "database is not ready"
			return response
		}
		response.OK = true
		response.Stats = &v1.StorageStats{Sequence: stats.Sequence, LiveKeys: stats.LiveKeys,
			Receipts: stats.Receipts, WALBytes: stats.WALBytes, Ready: stats.Ready}
		return response
	case "get":
		if !validDataRequest(req) || len(req.Value) != 0 || req.IdempotencyKey != "" {
			response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
			return response
		}
		value, found, err := s.store.Get(storageKey(appID, req.Namespace, req.Key))
		if err != nil {
			response.Code, response.Message = "NOT_READY", "database operation is unavailable"
			return response
		}
		response.OK, response.Found, response.Value = true, found, value
		return response
	case "economy-balance":
		if !validEconomyRequest(req) || len(req.Value) != 0 || req.IdempotencyKey != "" {
			response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
			return response
		}
		economyEngine, err := s.economyFor(appID, req.Namespace)
		if err != nil {
			response.Code, response.Message = "UNAVAILABLE", "economy balance is unavailable"
			return response
		}
		balance, err := economyEngine.Balance(req.GuildID, req.UserID)
		if err != nil {
			response.Code, response.Message = "UNAVAILABLE", "economy balance is unavailable"
			return response
		}
		response.OK, response.Balance = true, &balance
		return response
	case "economy-daily":
		if !validEconomyRequest(req) || len(req.Value) != 0 || req.IdempotencyKey == "" {
			response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
			return response
		}
		economyEngine, err := s.economyFor(appID, req.Namespace)
		if err != nil {
			response.Code, response.Message = "UNAVAILABLE", "economy operation is unavailable"
			return response
		}
		result, err := economyEngine.ClaimDaily(req.GuildID, req.UserID, req.IdempotencyKey)
		if err != nil {
			switch {
			case errors.Is(err, economy.ErrCooldown):
				response.Code, response.Message = "COOLDOWN", "daily reward is on cooldown"
			case errors.Is(err, economy.ErrOverflow):
				response.Code, response.Message = "LIMIT_REACHED", "economy balance limit reached"
			case errors.Is(err, economy.ErrIdempotency), errors.Is(err, storage.ErrIdempotencyConflict):
				response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "idempotency key was reused with another request"
			case errors.Is(err, storage.ErrOutcomeUnknown):
				response.Code, response.Message = "COMMIT_UNKNOWN", "commit outcome is unknown; retry only with the same idempotency key"
			case errors.Is(err, economy.ErrInvalidRequest):
				response.Code, response.Message = "INVALID_REQUEST", "economy request is invalid"
			default:
				response.Code, response.Message = "UNAVAILABLE", "economy operation is unavailable"
			}
			return response
		}
		response.OK, response.Daily = true, &v1.DailyResult{GuildID: result.GuildID, UserID: result.UserID,
			Reward: result.Reward, Balance: result.Balance, Streak: result.Streak, ClaimedAt: result.ClaimedAt}
		response.Duplicate = result.Duplicate
		return response
	case "economy-transfer":
		if !validEconomyTransferRequest(req) || len(req.Value) != 0 {
			response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
			return response
		}
		economyEngine, err := s.economyFor(appID, req.Namespace)
		if err != nil {
			response.Code, response.Message = "UNAVAILABLE", "economy transfer is unavailable"
			return response
		}
		result, err := economyEngine.Transfer(req.GuildID, req.UserID, req.RecipientID, req.Amount, req.IdempotencyKey)
		if err != nil {
			switch {
			case errors.Is(err, economy.ErrInsufficient):
				response.Code, response.Message = "INSUFFICIENT_FUNDS", "sender balance is insufficient"
			case errors.Is(err, economy.ErrOverflow):
				response.Code, response.Message = "LIMIT_REACHED", "economy balance limit reached"
			case errors.Is(err, economy.ErrIdempotency), errors.Is(err, storage.ErrIdempotencyConflict):
				response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "idempotency key was reused with another request"
			case errors.Is(err, storage.ErrOutcomeUnknown):
				response.Code, response.Message = "COMMIT_UNKNOWN", "commit outcome is unknown; retry only with the same idempotency key"
			case errors.Is(err, economy.ErrInvalidRequest):
				response.Code, response.Message = "INVALID_REQUEST", "economy transfer is invalid"
			default:
				response.Code, response.Message = "UNAVAILABLE", "economy transfer is unavailable"
			}
			return response
		}
		response.OK = true
		response.Duplicate = result.Duplicate
		response.Transfer = &v1.TransferResult{GuildID: result.GuildID, SenderID: result.SenderID,
			RecipientID: result.RecipientID, Amount: result.Amount, SenderBalance: result.SenderBalance,
			RecipientBalance: result.RecipientBalance, TransferredAt: result.TransferredAt}
		return response
	case "put", "delete":
		if !validDataRequest(req) || req.IdempotencyKey == "" || (req.Operation == "delete" && len(req.Value) != 0) {
			response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
			return response
		}
		return s.mutate(appID, req, response)
	default:
		response.Code, response.Message = "UNSUPPORTED", "operation is not supported"
		return response
	}
}

func (s *Server) economyFor(appID, namespace string) (*economy.Engine, error) {
	return economy.NewScoped(s.store, economy.DailyConfig{Reward: s.config.DailyReward, Cooldown: s.config.DailyCooldown}, appID+"\x00"+namespace)
}

func (s *Server) mutate(appID string, req v1.Request, response v1.Response) v1.Response {
	storageID := "protocol:" + hashString(appID+"\x00"+req.Namespace+"\x00"+req.IdempotencyKey)
	requestBytes, _ := json.Marshal(struct {
		Operation string `json:"operation"`
		Namespace string `json:"namespace"`
		Key       string `json:"key"`
		Value     []byte `json:"value,omitempty"`
	}{req.Operation, req.Namespace, req.Key, req.Value})
	requestHash := hashString(string(requestBytes))
	key := storageKey(appID, req.Namespace, req.Key)
	mutation := storage.Mutation{Key: key, Value: req.Value, Delete: req.Operation == "delete"}
	receipt, err := s.store.Transact(storageID, requestHash, func(storage.ReadTx) ([]storage.Mutation, error) {
		return []storage.Mutation{mutation}, nil
	})
	if err != nil {
		switch {
		case errors.Is(err, storage.ErrIdempotencyConflict):
			response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "idempotency key was reused with another request"
		case errors.Is(err, storage.ErrOutcomeUnknown):
			response.Code, response.Message = "COMMIT_UNKNOWN", "commit outcome is unknown; reconnect and query before retrying"
		case errors.Is(err, storage.ErrLimit):
			response.Code, response.Message = "LIMIT_REACHED", "database storage limit reached"
		default:
			response.Code, response.Message = "UNAVAILABLE", "database operation is unavailable"
		}
		return response
	}
	response.OK = true
	response.Duplicate = receipt.Duplicate
	response.Receipt = &v1.Receipt{Sequence: receipt.Sequence, Digest: receipt.Digest}
	return response
}

func (s *Server) authorized(principal Principal, operation, namespace string) bool {
	if !knownOperation(operation) || !contains(principal.Operations, operation) {
		return false
	}
	if operation == "health" || operation == "readiness" || operation == "stats" {
		if namespace != "" {
			return false
		}
	} else if !namespacePattern.MatchString(namespace) || !contains(principal.Namespaces, namespace) {
		return false
	}
	if principal.Role == RoleReadOnly || principal.Role == RoleController {
		return operation == "health" || operation == "readiness" || operation == "stats" || operation == "get" || operation == "economy-balance"
	}
	if principal.Role == RoleApplication || principal.Role == RoleAdmin {
		return true // operations and namespaces still must be explicitly granted above
	}
	return false
}

func (s *Server) allowRate(appID string, now time.Time) bool {
	s.rateMu.Lock()
	defer s.rateMu.Unlock()
	limit := float64(s.config.RequestsPerMinute)
	b, ok := s.buckets[appID]
	if !ok {
		b = bucket{tokens: limit, last: now}
	}
	if now.After(b.last) {
		b.tokens += now.Sub(b.last).Minutes() * limit
		if b.tokens > limit {
			b.tokens = limit
		}
		b.last = now
	}
	if b.tokens < 1 {
		s.buckets[appID] = b
		return false
	}
	b.tokens--
	s.buckets[appID] = b
	return true
}

func applicationID(cert *x509.Certificate) string {
	if cert == nil {
		return ""
	}
	for _, identity := range cert.URIs {
		if identity.Scheme == "spiffe" && identity.Host == "nekodb.local" && identity.RawQuery == "" && identity.Fragment == "" {
			const prefix = "/apps/"
			if strings.HasPrefix(identity.EscapedPath(), prefix) {
				id := strings.TrimPrefix(identity.EscapedPath(), prefix)
				if appIDPattern.MatchString(id) && !strings.Contains(id, "/") {
					return id
				}
			}
		}
	}
	return ""
}

func validateAddress(address string, allowRemote bool) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil || port == "" {
		return errors.New("invalid NekoDB listen address")
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 0 || portNumber > 65535 {
		return errors.New("invalid NekoDB listen port")
	}
	ip := net.ParseIP(host)
	if !allowRemote && (ip == nil || !ip.IsLoopback()) {
		return errors.New("non-loopback NekoDB binding requires explicit opt-in")
	}
	return nil
}

func validRole(role string) bool {
	return role == RoleAdmin || role == RoleApplication || role == RoleController || role == RoleReadOnly
}

func knownOperation(operation string) bool {
	switch operation {
	case "health", "readiness", "stats", "get", "put", "delete", "economy-balance", "economy-daily", "economy-transfer":
		return true
	default:
		return false
	}
}

func validDataRequest(req v1.Request) bool {
	return namespacePattern.MatchString(req.Namespace) && keyPattern.MatchString(req.Key) && req.GuildID == "" &&
		req.UserID == "" && req.RecipientID == "" && req.Amount == 0
}

func validEconomyRequest(req v1.Request) bool {
	return namespacePattern.MatchString(req.Namespace) && req.Key == "" &&
		economyIDPattern.MatchString(req.GuildID) && economyIDPattern.MatchString(req.UserID) &&
		req.RecipientID == "" && req.Amount == 0
}

func validEconomyTransferRequest(req v1.Request) bool {
	return namespacePattern.MatchString(req.Namespace) && req.Key == "" &&
		economyIDPattern.MatchString(req.GuildID) && economyIDPattern.MatchString(req.UserID) &&
		economyIDPattern.MatchString(req.RecipientID) && req.UserID != req.RecipientID &&
		req.Amount > 0 && req.IdempotencyKey != ""
}

func storageKey(appID, namespace, key string) string {
	return "protocol:v1:app:" + appID + ":ns:" + namespace + ":" + key
}

func hashString(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func contains(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

// URIForApplication documents the required client certificate identity SAN.
func URIForApplication(appID string) (*url.URL, error) {
	if !appIDPattern.MatchString(appID) {
		return nil, errors.New("invalid application identity")
	}
	return url.Parse("spiffe://nekodb.local/apps/" + appID)
}
