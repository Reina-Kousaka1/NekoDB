// Package server provides the authenticated NekoDB protocol v1 listener.
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/url"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/command"
	"github.com/Reina-Kousaka1/NekoDB/datatype"
	"github.com/Reina-Kousaka1/NekoDB/economy"
	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
	"github.com/Reina-Kousaka1/NekoDB/moderation"
	"github.com/Reina-Kousaka1/NekoDB/modmail"
	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
	"github.com/Reina-Kousaka1/NekoDB/relationship"
	"github.com/Reina-Kousaka1/NekoDB/reminder"
	"github.com/Reina-Kousaka1/NekoDB/social"
	"github.com/Reina-Kousaka1/NekoDB/storage"
	"github.com/Reina-Kousaka1/NekoDB/suggestion"
	"github.com/Reina-Kousaka1/NekoDB/vectordb"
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
var commandNamePattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)
var productIDPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
var keyPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,255}$`)
var economyIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$`)

const (
	maxServerCertificatePEM = 64 << 10
	maxServerPrivateKeyPEM  = 64 << 10
	maxClientCAPEM          = 1 << 20
	maxRevokedClientSerials = 10000
)

type Principal struct {
	Role           string   `json:"role"`
	Namespaces     []string `json:"namespaces"`
	Operations     []string `json:"operations"`
	CommandTargets []string `json:"command_targets,omitempty"`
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
	store         *storage.Store
	commands      *command.Engine
	tlsConfig     *tls.Config
	tlsState      atomic.Pointer[tlsState]
	tlsReload     sync.Mutex
	config        Config
	principalMu   sync.RWMutex
	principals    map[string]Principal
	semaphore     chan struct{}
	rateMu        sync.Mutex
	buckets       map[string]bucket
	lifeMu        sync.Mutex
	listener      net.Listener
	active        map[net.Conn]clientIdentity
	serveDone     chan struct{}
	stopping      bool
	startedAt     time.Time
	metrics       runtimeCounters
	errorReporter atomic.Pointer[errorReporterFunc]
}

type errorReporterFunc func(string)

type tlsState struct {
	certificate tls.Certificate
	clientCAs   *x509.CertPool
	revoked     map[string]struct{}
}

type clientIdentity struct {
	certificates []*x509.Certificate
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
	commandEngine, err := command.New(store)
	if err != nil {
		return nil, errors.New("unable to initialize NekoDB command engine")
	}
	if err := validateAddress(cfg.Address, cfg.AllowNonLoopback); err != nil {
		return nil, err
	}
	initialTLSState, err := loadTLSState(cfg.ServerCertFile, cfg.ServerKeyFile, cfg.ClientCAFile, cfg.RevokedClientSerials)
	if err != nil {
		return nil, err
	}
	principals, err := validatePrincipals(cfg.Principals)
	if err != nil {
		return nil, err
	}
	server := &Server{store: store, commands: commandEngine, config: cfg, principals: principals,
		semaphore: make(chan struct{}, cfg.MaxConnections), buckets: make(map[string]bucket),
		active: make(map[net.Conn]clientIdentity), startedAt: time.Now()}
	server.tlsState.Store(initialTLSState)
	server.tlsConfig = &tls.Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13,
		ClientAuth: tls.RequireAndVerifyClientCert, NextProtos: []string{"nekodb/1"}}
	server.tlsConfig.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		state := server.tlsState.Load()
		if state == nil {
			return nil, errors.New("NekoDB TLS identity is unavailable")
		}
		return tlsConfigForState(state), nil
	}
	return server, nil
}

func validatePrincipals(input map[string]Principal) (map[string]Principal, error) {
	principals := make(map[string]Principal, len(input))
	for id, p := range input {
		if !appIDPattern.MatchString(id) || !validRole(p.Role) || len(p.Operations) == 0 ||
			(len(p.CommandTargets) > 0 && p.Role != RoleAdmin) {
			return nil, errors.New("invalid NekoDB principal policy")
		}
		p.Namespaces = append([]string(nil), p.Namespaces...)
		p.Operations = append([]string(nil), p.Operations...)
		p.CommandTargets = append([]string(nil), p.CommandTargets...)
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
			if operation == "get" || operation == "put" || operation == "delete" || operation == "sorted-set-read" || operation == "sorted-set-write" || operation == "counter-read" || operation == "counter-write" {
				requiresNamespace = true
			}
			if operation == "command-register" || operation == "command-execute" || operation == "economy-history" || operation == "economy-reconcile" {
				requiresNamespace = true
			}
			seen[operation] = true
		}
		if requiresNamespace && len(p.Namespaces) == 0 {
			return nil, errors.New("data operations require an explicit NekoDB namespace")
		}
		seenTargets := make(map[string]bool, len(p.CommandTargets))
		for _, target := range p.CommandTargets {
			if !appIDPattern.MatchString(target) || seenTargets[target] {
				return nil, errors.New("invalid NekoDB command target policy")
			}
			seenTargets[target] = true
		}
		principals[id] = p
	}
	return principals, nil
}

// ReloadTLS validates a complete replacement TLS identity and trust policy
// before publishing it to new handshakes. Active connections whose certificates
// are revoked or no longer trusted by the replacement client CA are closed
// after publication. An invalid replacement leaves the current identity active.
func (s *Server) ReloadTLS(serverCertFile, serverKeyFile, clientCAFile string, revokedClientSerials []string) error {
	if s == nil {
		return errors.New("NekoDB server is required")
	}
	s.tlsReload.Lock()
	defer s.tlsReload.Unlock()
	state, err := loadTLSState(serverCertFile, serverKeyFile, clientCAFile, revokedClientSerials)
	if err != nil {
		return err
	}
	s.tlsState.Store(state)
	s.lifeMu.Lock()
	for conn, identity := range s.active {
		if len(identity.certificates) == 0 {
			continue
		}
		if !clientIdentityTrusted(state, identity.certificates) {
			_ = conn.Close()
		}
	}
	s.lifeMu.Unlock()
	return nil
}

// ReloadPrincipals validates and atomically replaces the authorization policy.
// The new policy is used for the next request, including on an existing TLS
// connection; a request already dispatched with its policy snapshot may finish.
func (s *Server) ReloadPrincipals(principals map[string]Principal) error {
	if s == nil {
		return errors.New("NekoDB server is required")
	}
	validated, err := validatePrincipals(principals)
	if err != nil {
		return err
	}
	s.principalMu.Lock()
	s.principals = validated
	s.principalMu.Unlock()
	return nil
}

func (s *Server) principal(application string) (Principal, bool) {
	if s == nil {
		return Principal{}, false
	}
	s.principalMu.RLock()
	principal, ok := s.principals[application]
	s.principalMu.RUnlock()
	return principal, ok
}

func loadTLSState(serverCertFile, serverKeyFile, clientCAFile string, revokedClientSerials []string) (*tlsState, error) {
	if len(revokedClientSerials) > maxRevokedClientSerials {
		return nil, errors.New("NekoDB client certificate revocation list exceeds its limit")
	}
	certificatePEM, err := securefile.ReadBounded(serverCertFile, maxServerCertificatePEM)
	if err != nil {
		return nil, errors.New("unable to load NekoDB server certificate")
	}
	privateKeyPEM, err := securefile.ReadPrivate(serverKeyFile, maxServerPrivateKeyPEM)
	if err != nil {
		clear(certificatePEM)
		return nil, errors.New("unable to load NekoDB server certificate")
	}
	certificate, err := tls.X509KeyPair(certificatePEM, privateKeyPEM)
	clear(certificatePEM)
	clear(privateKeyPEM)
	if err != nil {
		return nil, errors.New("unable to load NekoDB server certificate")
	}
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	now := time.Now()
	if err != nil || !now.Before(leaf.NotAfter) || now.Before(leaf.NotBefore) || !allowsServerAuth(leaf.ExtKeyUsage) {
		return nil, errors.New("NekoDB server certificate is not currently valid for server authentication")
	}
	certificate.Leaf = leaf
	caPEM, err := securefile.ReadBounded(clientCAFile, maxClientCAPEM)
	if err != nil {
		return nil, errors.New("unable to load NekoDB client CA")
	}
	clientCAs := x509.NewCertPool()
	validCA, caErr := appendValidatedCAs(clientCAs, caPEM)
	clear(caPEM)
	if caErr != nil || !validCA {
		return nil, errors.New("NekoDB client CA file contains no valid certificates")
	}
	revoked := make(map[string]struct{}, len(revokedClientSerials))
	for _, serial := range revokedClientSerials {
		decoded, ok := new(big.Int).SetString(serial, 16)
		if !ok || decoded.Sign() <= 0 || len(decoded.Bytes()) > 20 {
			return nil, errors.New("invalid revoked client certificate serial")
		}
		revoked[strings.ToLower(decoded.Text(16))] = struct{}{}
	}
	return &tlsState{certificate: certificate, clientCAs: clientCAs, revoked: revoked}, nil
}

func allowsServerAuth(usages []x509.ExtKeyUsage) bool {
	for _, usage := range usages {
		if usage == x509.ExtKeyUsageServerAuth || usage == x509.ExtKeyUsageAny {
			return true
		}
	}
	return false
}

func appendValidatedCAs(pool *x509.CertPool, data []byte) (bool, error) {
	remaining := data
	count := 0
	for {
		remaining = bytes.TrimSpace(remaining)
		if len(remaining) == 0 {
			break
		}
		if !bytes.HasPrefix(remaining, []byte("-----BEGIN CERTIFICATE-----")) {
			return false, errors.New("invalid client CA PEM bundle")
		}
		block, rest := pem.Decode(remaining)
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return false, errors.New("invalid client CA PEM bundle")
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !certificate.IsCA || !certificate.BasicConstraintsValid || certificate.KeyUsage&x509.KeyUsageCertSign == 0 {
			return false, errors.New("client CA bundle contains a non-CA certificate")
		}
		pool.AddCert(certificate)
		count++
		remaining = rest
	}
	return count > 0, nil
}

func tlsConfigForState(state *tlsState) *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13,
		Certificates: []tls.Certificate{state.certificate}, ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs: state.clientCAs, NextProtos: []string{"nekodb/1"},
		VerifyConnection: func(connection tls.ConnectionState) error {
			if connection.NegotiatedProtocol != "nekodb/1" {
				return errors.New("NekoDB protocol ALPN required")
			}
			if len(connection.PeerCertificates) == 0 {
				return errors.New("NekoDB client certificate is revoked or missing")
			}
			serial := strings.ToLower(connection.PeerCertificates[0].SerialNumber.Text(16))
			if _, revoked := state.revoked[serial]; revoked {
				return errors.New("NekoDB client certificate is revoked or missing")
			}
			return nil
		}}
}

func hasLegacyEconomyState(store *storage.Store) (bool, error) {
	for _, prefix := range []string{
		"economy:v1:account:", "economy:v1:receipt:", "economy:v1:history:",
		"economy:v1:ledger:", "economy:v1:ledger-sequence:",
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
		s.metrics.connectionsTotal.Add(1)
		select {
		case s.semaphore <- struct{}{}:
			s.lifeMu.Lock()
			if s.stopping {
				s.lifeMu.Unlock()
				<-s.semaphore
				_ = conn.Close()
				continue
			}
			s.active[conn] = clientIdentity{}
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
	leaf := state.PeerCertificates[0]
	if !s.registerActiveIdentity(conn, state.PeerCertificates) {
		return
	}
	appID := applicationID(leaf)
	if _, ok := s.principal(appID); !ok {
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
		principal, ok := s.principal(appID)
		if !ok {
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

// registerActiveIdentity closes the gap where a handshake that used an older
// TLS generation completes concurrently with ReloadTLS publishing a revocation.
func (s *Server) registerActiveIdentity(conn net.Conn, certificates []*x509.Certificate) bool {
	s.lifeMu.Lock()
	defer s.lifeMu.Unlock()
	if s.stopping {
		return false
	}
	if _, active := s.active[conn]; !active {
		return false
	}
	state := s.tlsState.Load()
	if state == nil {
		return false
	}
	if !clientIdentityTrusted(state, certificates) {
		return false
	}
	s.active[conn] = clientIdentity{certificates: append([]*x509.Certificate(nil), certificates...)}
	return true
}

func clientIdentityTrusted(state *tlsState, certificates []*x509.Certificate) bool {
	if state == nil || state.clientCAs == nil || len(certificates) == 0 || certificates[0] == nil ||
		certificates[0].SerialNumber == nil {
		return false
	}
	serial := strings.ToLower(certificates[0].SerialNumber.Text(16))
	if _, revoked := state.revoked[serial]; revoked {
		return false
	}
	intermediates := x509.NewCertPool()
	for _, certificate := range certificates[1:] {
		if certificate != nil {
			intermediates.AddCert(certificate)
		}
	}
	_, err := certificates[0].Verify(x509.VerifyOptions{Roots: state.clientCAs, Intermediates: intermediates,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	return err == nil
}

func (s *Server) handle(appID string, principal Principal, req v1.Request) v1.Response {
	started := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), s.config.ReadTimeout)
	defer cancel()
	response := s.handleRequest(ctx, appID, principal, req)
	s.recordRequest(req.Operation, response.OK, time.Since(started))
	if !response.OK {
		if reporter := s.errorReporter.Load(); reporter != nil {
			code := response.Code
			if !errorCodePattern.MatchString(code) {
				code = "REQUEST_FAILED"
			}
			(*reporter)(code)
		}
	}
	return response
}

var errorCodePattern = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)

// SetErrorReporter installs a non-blocking metadata callback for failed
// protocol operations. It receives only a validated stable code; request
// values, response messages, and credentials are never forwarded.
func (s *Server) SetErrorReporter(report func(string)) {
	if s == nil {
		return
	}
	if report == nil {
		s.errorReporter.Store(nil)
		return
	}
	callback := errorReporterFunc(report)
	s.errorReporter.Store(&callback)
}

func (s *Server) handleRequest(ctx context.Context, appID string, principal Principal, req v1.Request) v1.Response {
	response := v1.Response{Version: v1.Version, RequestID: req.RequestID}
	if !s.allowRate(appID, time.Now()) {
		response.Code, response.Message = "RATE_LIMITED", "request rate limit exceeded"
		return response
	}
	if !s.authorized(principal, req.Operation, req.Namespace) {
		response.Code, response.Message = "FORBIDDEN", "operation is not authorized"
		return response
	}
	if req.Operation != "command-execute" && req.Operation != "economy-adjust" && (req.ResponseContext != "" || req.ResponseLocale != "" || req.BankAction != "" || req.LoanAction != "" || req.BountyAction != "" || req.BountyID != "" || req.BountyDescription != "" || req.GiveawayAction != "" || req.GiveawayID != "" || req.GiveawayTitle != "" || req.UpgradeAction != "" || req.CompanyAction != "" || req.CompanyName != "" || req.CompanyID != "" || req.PropertyAction != "" || req.PropertyID != "" || req.MiningRigAction != "" || req.PrestigeAction != "" || req.AchievementAction != "" || req.AchievementID != "" || req.ReminderAction != "" || req.ReminderID != "" || req.ReminderText != "" || req.ReminderDueAt != nil || req.ReminderClaimID != "" || req.ReminderLimit != 0 || req.StockAction != "" || req.CryptoAction != "" || req.TransformationAction != "" || req.SocialAction != "" || req.RelationshipAction != "" || req.ModerationAction != "" || req.ModmailAction != "" ||
		req.ModmailMessageID != "" || req.ModmailDirection != "" || req.ModmailContent != "" || req.ModmailGeneration != 0 || req.ModmailCursor != "" || req.ModerationPhase != "" ||
		req.ModmailDelivery != nil || req.ModmailClaimID != "" || req.ModmailChannelID != "" || req.ModmailChannelMessageID != "" ||
		req.SuggestionAction != "" || req.SuggestionMessageID != "" || req.SuggestionDelivery != nil || req.SuggestionClaimID != "" || req.SuggestionDiscordMessageID != "" ||
		req.ModerationOutcome != "" || req.TargetID != "" || req.Reason != "" || req.DurationMS != 0 || req.PurgeLimit != 0 ||
		req.MarketplaceAction != "" || req.MarketplaceCursor != "" || req.ListingID != "" || req.Quantity != 0) {
		response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
		return response
	}
	if req.Operation != "command-execute" && req.Operation != "moderation-history" &&
		(req.ModerationCaseNumber != 0 || req.CareerAction != "" || req.CareerCode != "" || req.CareerActivity != "") {
		response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
		return response
	}
	if req.Operation != "economy-adjust" && req.ActorID != "" {
		response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
		return response
	}
	if req.Operation != "counter-write" && (req.ExpectedCounter != nil || req.ExpectedCounterExists != nil || req.CounterValue != nil) {
		response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
		return response
	}
	if req.Operation != "moderation-automod" && (req.AutoModAction != "" || req.ExpectedVersion != 0 || req.AutoModConfig != nil || req.AutoModEvent != nil) {
		response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
		return response
	}
	datatypeOperation := strings.HasPrefix(req.Operation, "hash-") || strings.HasPrefix(req.Operation, "set-") || strings.HasPrefix(req.Operation, "list-")
	if req.Operation != "sorted-set-read" && req.Operation != "sorted-set-write" && !datatypeOperation &&
		(req.DataTypeAction != "" || req.Member != "" || req.Score != nil || req.MinScore != nil || req.MaxScore != nil) {
		response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
		return response
	}
	if req.Operation != "moderation-history" && req.Operation != "moderation-automod" && req.Operation != "economy-history" &&
		!(req.Operation == "sorted-set-read" && req.DataTypeAction == "range") &&
		!(req.Operation == "command-execute" && (req.Command == "modmail-transcript" || req.Command == "modmail-outbox" || req.Command == "suggestion-outbox")) && req.Limit != 0 {
		response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
		return response
	}
	switch req.Operation {
	case "capabilities":
		if !validEmptyMonitoringRequest(req) {
			response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
			return response
		}
		payload, err := json.Marshal(v1.Capabilities{ProtocolVersion: v1.Version, Operations: s.capabilities(principal)})
		if err != nil || len(payload) > v1.MaxFrameBytes {
			response.Code, response.Message = "UNAVAILABLE", "database capabilities are unavailable"
			return response
		}
		response.OK = true
		response.Value = payload
		return response
	case "counter-read", "counter-write":
		if !validCounterRequest(req) {
			response.Code, response.Message = "INVALID_REQUEST", "counter request is invalid"
			return response
		}
		if req.Operation == "counter-write" && principal.Role != RoleAdmin && principal.Role != RoleApplication {
			response.Code, response.Message = "FORBIDDEN", "principal role cannot mutate counters"
			return response
		}
		return s.handleCounter(appID, req, response)
	case "sorted-set-read", "sorted-set-write":
		if !validSortedSetRequest(req) {
			response.Code, response.Message = "INVALID_REQUEST", "sorted-set request is invalid"
			return response
		}
		if req.Operation == "sorted-set-write" && principal.Role != RoleAdmin && principal.Role != RoleApplication {
			response.Code, response.Message = "FORBIDDEN", "principal role cannot mutate sorted sets"
			return response
		}
		return s.handleSortedSet(appID, req, response)
	case "hash-read", "hash-write", "set-read", "set-write", "list-read", "list-write":
		if !validCollectionRequest(req) {
			response.Code, response.Message = "INVALID_REQUEST", "collection request is invalid"
			return response
		}
		if strings.HasSuffix(req.Operation, "-write") && principal.Role != RoleAdmin && principal.Role != RoleApplication {
			response.Code, response.Message = "FORBIDDEN", "principal role cannot mutate collections"
			return response
		}
		return s.handleCollection(appID, req, response)
	case "vector-collection-create", "vector-upsert", "vector-upsert-metadata", "vector-get", "vector-delete", "vector-search", "vector-search-filtered":
		if !validVectorRequest(req) {
			response.Code, response.Message = "INVALID_REQUEST", "vector request is invalid"
			return response
		}
		writeOperation := req.Operation == "vector-collection-create" || req.Operation == "vector-upsert" ||
			req.Operation == "vector-upsert-metadata" || req.Operation == "vector-delete"
		if writeOperation && principal.Role != RoleAdmin && principal.Role != RoleApplication {
			response.Code, response.Message = "FORBIDDEN", "principal role cannot mutate vectors"
			return response
		}
		return s.handleVector(ctx, appID, req, response)
	case "health":
		if req.Command != "" || req.TargetApplicationID != "" || req.Namespace != "" || req.Key != "" || req.GuildID != "" || req.UserID != "" || req.RecipientID != "" || req.ItemID != "" || req.Slot != "" || req.PresetAction != "" || req.PresetName != "" || req.Amount != 0 || len(req.Value) != 0 || req.IdempotencyKey != "" {
			response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
			return response
		}
		response.OK = true
		return response
	case "readiness", "stats":
		if req.Command != "" || req.TargetApplicationID != "" || req.Key != "" || req.GuildID != "" || req.UserID != "" || req.RecipientID != "" || req.ItemID != "" || req.Slot != "" || req.PresetAction != "" || req.PresetName != "" || req.Amount != 0 || len(req.Value) != 0 || req.IdempotencyKey != "" {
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
			Receipts: stats.Receipts, WALBytes: stats.WALBytes, MaxLiveKeys: stats.MaxLiveKeys,
			MaxReceipts: stats.MaxReceipts, MaxWALBytes: stats.MaxWALBytes, Ready: stats.Ready}
		return response
	case "metrics":
		if !validEmptyMonitoringRequest(req) {
			response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
			return response
		}
		metrics, err := s.RuntimeMetrics()
		if err != nil {
			response.Code, response.Message = "NOT_READY", "database metrics are unavailable"
			return response
		}
		response.OK = true
		response.Metrics = &metrics
		return response
	case "moderation-history":
		if !validModerationHistoryRequest(req) {
			response.Code, response.Message = "INVALID_REQUEST", "moderation history request is invalid"
			return response
		}
		engine, err := moderation.NewScoped(s.store, appID+"\x00"+req.Namespace)
		if err != nil {
			response.Code, response.Message = "UNAVAILABLE", "moderation history is unavailable"
			return response
		}
		var cases []moderation.Case
		if req.ModerationCaseNumber != 0 {
			item, getErr := engine.Get(req.GuildID, req.ModerationCaseNumber)
			if getErr == nil {
				cases = []moderation.Case{item}
			} else if !errors.Is(getErr, moderation.ErrNotFound) {
				err = getErr
			}
		} else {
			cases, err = engine.Recent(req.GuildID, req.Limit)
		}
		if err != nil {
			response.Code, response.Message = "UNAVAILABLE", "moderation history is unavailable"
			return response
		}
		response.ModerationCases = make([]v1.ModerationCase, len(cases))
		for i, item := range cases {
			response.ModerationCases[i] = v1.ModerationCase{GuildID: item.GuildID, Number: item.Number,
				ActorID: item.ActorID, TargetID: item.TargetID, Action: string(item.Action), Reason: item.Reason,
				Duration: item.Duration, PurgeLimit: item.PurgeLimit, CreatedAt: item.CreatedAt, Status: v1.ModerationCaseStatus(item.Status),
				CompletedAt: item.CompletedAt, ResolutionOutcome: string(item.ResolutionOutcome),
				ResolvedBy: item.ResolvedBy, ResolutionNote: item.ResolutionNote, ResolvedAt: item.ResolvedAt}
		}
		response.OK = true
		return response
	case "moderation-automod":
		if !validAutoModRequest(req) {
			response.Code, response.Message = "INVALID_REQUEST", "AutoMod request is invalid"
			return response
		}
		engine, err := moderation.NewScoped(s.store, appID+"\x00"+req.Namespace)
		if err != nil {
			response.Code, response.Message = "UNAVAILABLE", "AutoMod storage is unavailable"
			return response
		}
		switch req.AutoModAction {
		case "get-config":
			config, configErr := engine.GetAutoModConfig(req.GuildID)
			if configErr != nil {
				response.Code, response.Message = "UNAVAILABLE", "AutoMod configuration is unavailable"
				return response
			}
			response.AutoModConfig = autoModConfigToProtocol(config)
		case "set-config":
			config, duplicate, configErr := engine.ConfigureAutoMod(autoModConfigFromProtocol(*req.AutoModConfig), req.ExpectedVersion, req.IdempotencyKey)
			if configErr != nil {
				switch {
				case errors.Is(configErr, moderation.ErrAutoModConfigConflict):
					response.Code, response.Message = "CONFLICT", "AutoMod configuration changed; reload it before retrying"
				case errors.Is(configErr, moderation.ErrIdempotency):
					response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "request key was reused with different AutoMod settings"
				default:
					response.Code, response.Message = "UNAVAILABLE", "AutoMod configuration could not be saved"
				}
				return response
			}
			response.AutoModConfig, response.Duplicate = autoModConfigToProtocol(config), duplicate
		case "record-detection":
			event, duplicate, eventErr := engine.RecordAutoModDetection(autoModEventFromProtocol(*req.AutoModEvent))
			if eventErr != nil {
				switch {
				case errors.Is(eventErr, moderation.ErrAutoModRuleDisabled):
					response.Code, response.Message = "DISABLED", "AutoMod guild or rule is disabled"
				case errors.Is(eventErr, moderation.ErrIdempotency):
					response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "event identifier was reused with different detection data"
				case errors.Is(eventErr, storage.ErrReceiptRetentionRequiresCheckpoint):
					response.Code, response.Message = "UPGRADE_REQUIRED", "AutoMod audit requires checkpoint-v3 or key-ID checkpoint-v5 storage"
				default:
					response.Code, response.Message = "UNAVAILABLE", "AutoMod audit could not be recorded"
				}
				return response
			}
			response.AutoModEvents, response.Duplicate = []v1.AutoModEvent{autoModEventToProtocol(event)}, duplicate
		case "history":
			events, historyErr := engine.RecentAutoModDetections(req.GuildID, req.Limit)
			if historyErr != nil {
				response.Code, response.Message = "UNAVAILABLE", "AutoMod history is unavailable"
				return response
			}
			response.AutoModEvents = make([]v1.AutoModEvent, len(events))
			for i, event := range events {
				response.AutoModEvents[i] = autoModEventToProtocol(event)
			}
		}
		response.OK = true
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
	case "command-register":
		if !contains(principal.CommandTargets, req.TargetApplicationID) {
			response.Code, response.Message = "FORBIDDEN", "command target is not authorized"
			return response
		}
		if !validCommandRegistration(req) {
			response.Code, response.Message = "INVALID_REQUEST", "command definition request is invalid"
			return response
		}
		var definition v1.CommandDefinition
		decoder := json.NewDecoder(bytes.NewReader(req.Value))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&definition) != nil || decoder.Decode(new(any)) != io.EOF || definition.Name != req.Command {
			response.Code, response.Message = "INVALID_REQUEST", "command definition request is invalid"
			return response
		}
		duplicate, err := s.commands.PutDefinition(req.TargetApplicationID, req.Namespace, command.Definition{
			Name: definition.Name, Version: definition.Version, Kind: definition.Kind, Enabled: definition.Enabled,
			DailyReward: definition.DailyReward, RewardAmount: definition.RewardAmount, CooldownMS: definition.CooldownMS,
			MaxBet: definition.MaxBet, RobSuccessBPS: definition.RobSuccessBPS, RobMaxAmount: definition.RobMaxAmount,
			LoanLimit: definition.LoanLimit, LoanInterestBPS: definition.LoanInterestBPS,
			BountyMaxReward: definition.BountyMaxReward, GiveawayMaxReward: definition.GiveawayMaxReward,
			UpgradeBaseCost: definition.UpgradeBaseCost, UpgradeCostStep: definition.UpgradeCostStep,
			UpgradeMaxLevel: definition.UpgradeMaxLevel, UpgradeBonusBPS: definition.UpgradeBonusBPS,
			CompanyFoundingCost: definition.CompanyFoundingCost, CompanyDailyRevenue: definition.CompanyDailyRevenue,
			CompanyUpgradeBaseCost: definition.CompanyUpgradeBaseCost, CompanyUpgradeCostStep: definition.CompanyUpgradeCostStep,
			CompanyRevenuePerLevel: definition.CompanyRevenuePerLevel, CompanyMaxLevel: definition.CompanyMaxLevel,
			CompanyAssets:        commandCompanyAssets(definition.CompanyAssets),
			PropertyPurchaseCost: definition.PropertyPurchaseCost, PropertyDailyIncome: definition.PropertyDailyIncome,
			PropertyAssets:        commandPropertyAssets(definition.PropertyAssets),
			MiningRigPurchaseCost: definition.MiningRigPurchaseCost, MiningRigPowerCost: definition.MiningRigPowerCost,
			MiningRigAssetID: definition.MiningRigAssetID, MiningRigUnits: definition.MiningRigUnits,
			Achievements: commandAchievementDefinitions(definition.Achievements),
			SlotSymbols:  commandSlotSymbols(definition.SlotSymbols), StockAssets: commandStockAssets(definition.StockAssets), CryptoAssets: commandCryptoAssets(definition.CryptoAssets),
			CrateID: definition.CrateID, CrateName: definition.CrateName, CrateOutcomes: commandCrateOutcomes(definition.CrateOutcomes),
			Products: commandProducts(definition.Products), Rotation: commandRotation(definition.Rotation),
			CalendarCommand: definition.CalendarCommand, Calendar: commandCalendar(definition.Calendar),
			Transformations: commandTransformations(definition.Transformations), ResponseVariants: commandPersonaResponseVariants(definition.ResponseVariants),
			CareerSwitchCooldownMS: definition.CareerSwitchCooldownMS, Careers: commandCareers(definition.Careers),
			TranscriptRetentionMS: definition.TranscriptRetentionMS,
			SocialCooldownMS:      definition.SocialCooldownMS,
		})
		if err != nil {
			switch {
			case errors.Is(err, command.ErrVersionConflict), errors.Is(err, storage.ErrIdempotencyConflict):
				response.Code, response.Message = "VERSION_CONFLICT", "command definition version conflicts with stored definition"
			case errors.Is(err, command.ErrInvalid):
				response.Code, response.Message = "INVALID_REQUEST", "command definition request is invalid"
			default:
				response.Code, response.Message = "UNAVAILABLE", "command definition could not be stored"
			}
			return response
		}
		response.OK, response.Duplicate = true, duplicate
		return response
	case "command-execute":
		if !validCommandExecution(req) {
			response.Code, response.Message = "INVALID_REQUEST", "command invocation is invalid"
			return response
		}
		var reminderDueAt time.Time
		var transcriptLimit, suggestionLimit int
		if req.ReminderDueAt != nil {
			reminderDueAt = *req.ReminderDueAt
		}
		if req.Command == "modmail-transcript" || req.Command == "modmail-outbox" {
			transcriptLimit = req.Limit
		}
		if req.Command == "suggestion-outbox" {
			suggestionLimit = req.Limit
		}
		result, err := s.commands.Execute(command.Invocation{ApplicationID: appID, Namespace: req.Namespace,
			Name: req.Command, GuildID: req.GuildID, UserID: req.UserID, RecipientID: req.RecipientID, ItemID: req.ItemID,
			ListingID: req.ListingID, MarketplaceCursor: req.MarketplaceCursor, MarketplaceAction: req.MarketplaceAction,
			StockAction: req.StockAction, CryptoAction: req.CryptoAction, Quantity: req.Quantity,
			Slot: req.Slot, PresetAction: req.PresetAction, PresetName: req.PresetName, TransformationAction: req.TransformationAction,
			SocialAction: req.SocialAction, RelationshipAction: req.RelationshipAction,
			CareerAction: req.CareerAction, CareerCode: req.CareerCode, CareerActivity: req.CareerActivity,
			PurchaseReference: req.PurchaseReference,
			BankAction:        req.BankAction, LoanAction: req.LoanAction, BountyAction: req.BountyAction,
			GiveawayAction: req.GiveawayAction, GiveawayID: req.GiveawayID, GiveawayTitle: req.GiveawayTitle,
			UpgradeAction: req.UpgradeAction, CompanyAction: req.CompanyAction, CompanyName: req.CompanyName, CompanyID: req.CompanyID,
			PropertyAction: req.PropertyAction, PropertyID: req.PropertyID,
			MiningRigAction: req.MiningRigAction,
			PrestigeAction:  req.PrestigeAction, AchievementAction: req.AchievementAction, AchievementID: req.AchievementID,
			ReminderAction: req.ReminderAction, ReminderID: req.ReminderID, ReminderText: req.ReminderText,
			ReminderClaimID: req.ReminderClaimID, ReminderLimit: req.ReminderLimit, ReminderDueAt: reminderDueAt,
			BountyID: req.BountyID, BountyDescription: req.BountyDescription, Amount: req.Amount,
			ModerationAction: req.ModerationAction, ModerationPhase: req.ModerationPhase,
			ModerationOutcome: req.ModerationOutcome, ModerationCaseNumber: req.ModerationCaseNumber, TargetID: req.TargetID,
			Reason: req.Reason, DurationMS: req.DurationMS, PurgeLimit: req.PurgeLimit,
			ModmailAction: req.ModmailAction, ModmailMessageID: req.ModmailMessageID, ModmailDirection: req.ModmailDirection,
			ModmailContent: req.ModmailContent, ModmailGeneration: req.ModmailGeneration, ModmailCursor: req.ModmailCursor,
			ModmailDelivery: modmailDeliveryFromProtocol(req.ModmailDelivery), ModmailClaimID: req.ModmailClaimID,
			ModmailChannelID: req.ModmailChannelID, ModmailChannelMessageID: req.ModmailChannelMessageID,
			SuggestionAction: req.SuggestionAction, SuggestionMessageID: req.SuggestionMessageID,
			SuggestionDelivery: suggestionDeliveryFromProtocol(req.SuggestionDelivery), SuggestionClaimID: req.SuggestionClaimID,
			SuggestionDiscordMessageID: req.SuggestionDiscordMessageID, SuggestionLimit: suggestionLimit,
			TranscriptLimit: transcriptLimit, ResponseContext: req.ResponseContext, ResponseLocale: req.ResponseLocale,
			SelectionKey:   responseSelectionKey(req),
			IdempotencyKey: req.IdempotencyKey})
		if err != nil {
			switch {
			case errors.Is(err, command.ErrNotFound):
				response.Code, response.Message = "NOT_FOUND", "command is not configured"
			case errors.Is(err, command.ErrDisabled):
				response.Code, response.Message = "DISABLED", "command is disabled"
			case errors.Is(err, economy.ErrCooldown):
				response.Code, response.Message = "COOLDOWN", "economy reward is on cooldown"
			case errors.Is(err, economy.ErrCareerNotSelected):
				response.Code, response.Message = "CAREER_NOT_SELECTED", "a career must be selected before practice"
			case errors.Is(err, economy.ErrCareerNotFound):
				response.Code, response.Message = "CAREER_NOT_FOUND", "career or activity is not configured"
			case errors.Is(err, economy.ErrCareerActionLocked):
				response.Code, response.Message = "CAREER_ACTION_LOCKED", "career action requires a higher career level"
			case errors.Is(err, economy.ErrPrestigeLevel):
				response.Code, response.Message = "PRESTIGE_LEVEL", "prestige requires a higher profile level"
			case errors.Is(err, economy.ErrAchievementLocked):
				response.Code, response.Message = "ACHIEVEMENT_LOCKED", "achievement requirements are not met"
			case errors.Is(err, economy.ErrAchievementClaimed):
				response.Code, response.Message = "ACHIEVEMENT_CLAIMED", "achievement reward was already claimed"
			case errors.Is(err, economy.ErrInsufficient):
				response.Code, response.Message = "INSUFFICIENT_FUNDS", "wallet balance is insufficient"
			case errors.Is(err, economy.ErrUpgradeMaxLevel):
				response.Code, response.Message = "UPGRADE_MAX_LEVEL", "work upgrade is already at its maximum level"
			case errors.Is(err, economy.ErrCompanyExists):
				response.Code, response.Message = "COMPANY_EXISTS", "guild member already owns a company"
			case errors.Is(err, economy.ErrCompanyLegacyConflict):
				response.Code, response.Message = "COMPANY_LEGACY_CONFLICT", "an existing company record requires an explicit migration before portfolio access"
			case errors.Is(err, economy.ErrCompanyNotFound):
				response.Code, response.Message = "COMPANY_NOT_FOUND", "guild member has no company"
			case errors.Is(err, economy.ErrCompanyName):
				response.Code, response.Message = "COMPANY_NAME_UNCHANGED", "new company name matches the current name"
			case errors.Is(err, economy.ErrCompanyCooldown):
				response.Code, response.Message = "COMPANY_COOLDOWN", "company revenue is not ready to collect"
			case errors.Is(err, economy.ErrCompanyMaxLevel):
				response.Code, response.Message = "COMPANY_MAX_LEVEL", "company is already at its maximum level"
			case errors.Is(err, economy.ErrPropertyOwned):
				response.Code, response.Message = "PROPERTY_OWNED", "guild member already owns a property"
			case errors.Is(err, economy.ErrPropertyMissing):
				response.Code, response.Message = "PROPERTY_MISSING", "guild member has no property"
			case errors.Is(err, economy.ErrPropertyCooldown):
				response.Code, response.Message = "PROPERTY_COOLDOWN", "property income is not ready to collect"
			case errors.Is(err, economy.ErrRigOwned):
				response.Code, response.Message = "RIG_OWNED", "guild member already owns a mining rig"
			case errors.Is(err, economy.ErrRigMissing):
				response.Code, response.Message = "RIG_MISSING", "guild member has no mining rig"
			case errors.Is(err, economy.ErrRigPowerActive):
				response.Code, response.Message = "RIG_POWER_ACTIVE", "mining rig electricity is already paid for this cycle"
			case errors.Is(err, economy.ErrRigPowerNeeded):
				response.Code, response.Message = "RIG_POWER_NEEDED", "mining rig needs a paid electricity cycle"
			case errors.Is(err, economy.ErrRigNotReady):
				response.Code, response.Message = "RIG_NOT_READY", "mining cycle is not ready"
			case errors.Is(err, economy.ErrRigDefinitionChanged):
				response.Code, response.Message = "RIG_DEFINITION_CHANGED", "stored mining rig configuration does not match this command"
			case errors.Is(err, economy.ErrItemNotFound):
				response.Code, response.Message = "ITEM_NOT_FOUND", "catalog item is unavailable"
			case errors.Is(err, economy.ErrItemNotOwned):
				response.Code, response.Message = "ITEM_NOT_OWNED", "cosmetic item is not owned in this server"
			case errors.Is(err, economy.ErrSoldOut):
				response.Code, response.Message = "ITEM_SOLD_OUT", "catalog item is sold out"
			case errors.Is(err, economy.ErrPurchaseNotFound):
				response.Code, response.Message = "PURCHASE_NOT_FOUND", "purchase is not available for this account"
			case errors.Is(err, economy.ErrAlreadyRefunded):
				response.Code, response.Message = "ALREADY_REFUNDED", "purchase was already refunded"
			case errors.Is(err, economy.ErrItemEquipped):
				response.Code, response.Message = "ITEM_EQUIPPED", "unequip this cosmetic item before refunding its last copy"
			case errors.Is(err, economy.ErrMarketListingNotFound):
				response.Code, response.Message = "MARKET_LISTING_NOT_FOUND", "marketplace listing is unavailable in this server"
			case errors.Is(err, economy.ErrMarketOwnListing):
				response.Code, response.Message = "MARKET_OWN_LISTING", "you cannot buy your own marketplace listing"
			case errors.Is(err, economy.ErrMarketQuantity):
				response.Code, response.Message = "MARKET_QUANTITY_UNAVAILABLE", "the requested listing quantity is unavailable"
			case errors.Is(err, economy.ErrMarketFull):
				response.Code, response.Message = "MARKET_LIMIT_REACHED", "this server's marketplace listing limit has been reached"
			case errors.Is(err, economy.ErrMarketInsufficientShares):
				response.Code, response.Message = "INSUFFICIENT_SHARES", "share balance is insufficient"
			case errors.Is(err, economy.ErrCryptoInsufficientUnits):
				response.Code, response.Message = "INSUFFICIENT_VIRTUAL_ASSETS", "virtual token balance is insufficient"
			case errors.Is(err, economy.ErrDividendAlreadyClaimed):
				response.Code, response.Message = "DIVIDEND_ALREADY_CLAIMED", "daily portfolio dividend was already claimed"
			case errors.Is(err, economy.ErrNoDividend):
				response.Code, response.Message = "NO_DIVIDEND", "portfolio has no eligible dividend today"
			case errors.Is(err, economy.ErrLoanOutstanding):
				response.Code, response.Message = "LOAN_OUTSTANDING", "an existing loan must be repaid before borrowing again"
			case errors.Is(err, economy.ErrLoanNoDebt):
				response.Code, response.Message = "LOAN_NOT_AVAILABLE", "there is no matching loan debt to repay"
			case errors.Is(err, economy.ErrBountyNotFound):
				response.Code, response.Message = "BOUNTY_NOT_FOUND", "bounty does not exist in this server"
			case errors.Is(err, economy.ErrBountyNotOpen):
				response.Code, response.Message = "BOUNTY_NOT_OPEN", "bounty is not in a state for this action"
			case errors.Is(err, economy.ErrBountyNotOwner):
				response.Code, response.Message = "BOUNTY_FORBIDDEN", "only the bounty creator may perform this action"
			case errors.Is(err, economy.ErrBountySelfClaim):
				response.Code, response.Message = "BOUNTY_SELF_CLAIM", "the bounty creator cannot claim their own task"
			case errors.Is(err, economy.ErrBountyFull), errors.Is(err, economy.ErrBountyHistory):
				response.Code, response.Message = "BOUNTY_LIMIT_REACHED", "bounty or transition limit reached"
			case errors.Is(err, economy.ErrGiveawayNotFound):
				response.Code, response.Message = "GIVEAWAY_NOT_FOUND", "giveaway does not exist in this server"
			case errors.Is(err, economy.ErrGiveawayNotOpen):
				response.Code, response.Message = "GIVEAWAY_NOT_OPEN", "giveaway is not open for this action"
			case errors.Is(err, economy.ErrGiveawayNotOwner):
				response.Code, response.Message = "GIVEAWAY_FORBIDDEN", "only the giveaway creator may perform this action"
			case errors.Is(err, economy.ErrGiveawayJoined):
				response.Code, response.Message = "GIVEAWAY_ALREADY_ENTERED", "member has already entered this giveaway"
			case errors.Is(err, economy.ErrGiveawayFull), errors.Is(err, economy.ErrGiveawayEntries):
				response.Code, response.Message = "GIVEAWAY_LIMIT_REACHED", "giveaway capacity limit reached"
			case errors.Is(err, economy.ErrWardrobePresetNotFound):
				response.Code, response.Message = "PRESET_NOT_FOUND", "wardrobe preset is not available for this user"
			case errors.Is(err, economy.ErrWardrobePresetLimit):
				response.Code, response.Message = "LIMIT_REACHED", "wardrobe preset limit reached"
			case errors.Is(err, economy.ErrOverflow), errors.Is(err, economy.ErrInventoryFull), errors.Is(err, storage.ErrLimit):
				response.Code, response.Message = "LIMIT_REACHED", "economy or storage limit reached"
			case errors.Is(err, storage.ErrTransactionConflict):
				response.Code, response.Message = "TRANSACTION_CONFLICT", "concurrent update detected; retry with the same request identifier"
			case errors.Is(err, economy.ErrIdempotency), errors.Is(err, storage.ErrIdempotencyConflict):
				response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "idempotency key was reused with another request"
			case errors.Is(err, moderation.ErrIdempotency):
				response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "idempotency key was reused with another request"
			case errors.Is(err, moderation.ErrInvalidTransition):
				response.Code, response.Message = "INVALID_TRANSITION", "moderation case outcome is already final or belongs to another actor"
			case errors.Is(err, modmail.ErrAssigned), errors.Is(err, modmail.ErrClosed):
				response.Code, response.Message = "INVALID_TRANSITION", "Modmail session is closed or assigned to another moderator"
			case errors.Is(err, modmail.ErrNotFound):
				response.Code, response.Message = "NOT_FOUND", "Modmail session does not exist"
			case errors.Is(err, modmail.ErrTranscriptUnavailable):
				response.Code, response.Message = "SESSION_UNAVAILABLE", "Modmail transcript is unavailable for this session"
			case errors.Is(err, social.ErrConsentRequired):
				response.Code, response.Message = "CONSENT_REQUIRED", "both members must opt in to social interactions"
			case errors.Is(err, social.ErrCooldown):
				response.Code, response.Message = "COOLDOWN", "social interaction is on cooldown"
			case errors.Is(err, social.ErrIdempotency):
				response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "idempotency key was reused with another request"
			case errors.Is(err, relationship.ErrConflict):
				response.Code, response.Message = "RELATIONSHIP_CONFLICT", "one participant already has an active relationship in this server"
			case errors.Is(err, relationship.ErrNoProposal):
				response.Code, response.Message = "NO_PENDING_PROPOSAL", "there is no matching pending proposal for this action"
			case errors.Is(err, relationship.ErrNotMarried):
				response.Code, response.Message = "NOT_MARRIED", "there is no active relationship to end"
			case errors.Is(err, relationship.ErrIdempotency):
				response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "idempotency key was reused with another request"
			case errors.Is(err, modmail.ErrIdempotency):
				response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "idempotency key was reused with another request"
			case errors.Is(err, modmail.ErrOutboxConflict):
				response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "Modmail source message conflicts with a recorded delivery"
			case errors.Is(err, modmail.ErrOutboxFull):
				response.Code, response.Message = "QUEUE_FULL", "Modmail delivery queue is full"
			case errors.Is(err, suggestion.ErrConflict):
				response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "suggestion request conflicts with a recorded delivery"
			case errors.Is(err, suggestion.ErrFull):
				response.Code, response.Message = "QUEUE_FULL", "suggestion delivery queue is full"
			case errors.Is(err, suggestion.ErrClaim):
				response.Code, response.Message = "CLAIM_INVALID", "suggestion delivery claim is no longer valid"
			case errors.Is(err, reminder.ErrConflict):
				response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "reminder identity conflicts with an existing request"
			case errors.Is(err, reminder.ErrLimit):
				response.Code, response.Message = "LIMIT_REACHED", "reminder limit reached"
			case errors.Is(err, reminder.ErrClaim):
				response.Code, response.Message = "CLAIM_INVALID", "reminder claim is no longer valid"
			case errors.Is(err, storage.ErrOutcomeUnknown):
				response.Code, response.Message = "COMMIT_UNKNOWN", "commit outcome is unknown; retry only with the same idempotency key"
			case errors.Is(err, command.ErrInvalid), errors.Is(err, economy.ErrInvalidRequest), errors.Is(err, moderation.ErrInvalidRequest), errors.Is(err, modmail.ErrInvalidRequest), errors.Is(err, reminder.ErrInvalidRequest), errors.Is(err, suggestion.ErrInvalid), errors.Is(err, social.ErrInvalid), errors.Is(err, relationship.ErrInvalid):
				response.Code, response.Message = "INVALID_REQUEST", "command invocation is invalid"
			default:
				response.Code, response.Message = "UNAVAILABLE", "command execution is unavailable"
			}
			return response
		}
		response.OK = true
		response.CommandResult = &v1.CommandResult{Name: result.Name, DefinitionVersion: result.DefinitionVersion,
			Kind: result.Kind, Duplicate: result.Duplicate, Balance: result.Balance, PersonaResponse: result.PersonaResponse,
			ModmailAffected: result.ModmailAffected}
		if item := result.ModmailDelivery; item != nil {
			response.CommandResult.ModmailDelivery = modmailDeliveryItemToProtocol(*item)
		}
		if item := result.SuggestionDelivery; item != nil {
			response.CommandResult.SuggestionDelivery = suggestionDeliveryItemToProtocol(*item)
		}
		response.CommandResult.SuggestionAffected = result.SuggestionAffected
		if item := result.Reminder; item != nil {
			response.CommandResult.Reminder = reminderItemToProtocol(*item)
		}
		for _, item := range result.Reminders {
			response.CommandResult.Reminders = append(response.CommandResult.Reminders, *reminderItemToProtocol(item))
		}
		response.CommandResult.ReminderAffected = result.ReminderAffected
		if result.SocialConsent != nil {
			response.CommandResult.SocialConsent = &v1.SocialConsentResult{GuildID: result.SocialConsent.GuildID,
				UserID: result.SocialConsent.UserID, Enabled: result.SocialConsent.Enabled, Changed: result.SocialConsent.Changed,
				UpdatedAt: result.SocialConsent.UpdatedAt}
		}
		if result.SocialAction != nil {
			response.CommandResult.SocialAction = &v1.SocialActionResult{GuildID: result.SocialAction.GuildID,
				ActorID: result.SocialAction.ActorID, RecipientID: result.SocialAction.RecipientID,
				Action: result.SocialAction.Action, OccurredAt: result.SocialAction.OccurredAt}
		}
		if result.Relationship != nil {
			item := result.Relationship.Relationship
			if item != nil {
				response.CommandResult.Relationship = &v1.RelationshipResult{ID: item.ID, GuildID: item.GuildID,
					ProposerID: item.ProposerID, RecipientID: item.RecipientID, Status: item.Status,
					ProposedAt: item.ProposedAt, RespondedAt: item.RespondedAt, EndedAt: item.EndedAt}
			}
			response.CommandResult.Duplicate = result.Relationship.Duplicate
			if !result.Relationship.Found {
				response.CommandResult.Relationship = nil
			}
		}
		if result.CareerProfile != nil {
			response.CommandResult.CareerProfile = careerProfileToProtocol(result.CareerProfile)
		}
		if result.Career != nil {
			item := result.Career
			response.CommandResult.Career = &v1.CareerResult{GuildID: item.GuildID, UserID: item.UserID,
				CareerCode: item.CareerCode, CareerName: item.CareerName, ActionCode: item.ActionCode, ActionName: item.ActionName,
				ExperienceAwarded: item.ExperienceAwarded, ExperienceTotal: item.ExperienceTotal, Level: item.Level,
				Reward: item.Reward, Balance: item.Balance, CompletedAt: item.CompletedAt, DefinitionVersion: item.DefinitionVersion}
		}
		if result.ActiveCollection != nil {
			active := result.ActiveCollection
			response.CommandResult.ActiveCollection = &v1.ActiveCollection{GuildID: active.GuildID, CollectionID: active.CollectionID, Name: active.Name,
				TimeZone: active.TimeZone, LocalDate: active.LocalDate, Season: active.Season, Segment: active.Segment,
				EventID: active.EventID, EvaluatedAt: active.EvaluatedAt}
		}
		if result.Daily != nil {
			response.CommandResult.Daily = &v1.DailyResult{GuildID: result.Daily.GuildID, UserID: result.Daily.UserID,
				Reward: result.Daily.Reward, Balance: result.Daily.Balance, Streak: result.Daily.Streak,
				ClaimedAt: result.Daily.ClaimedAt, DefinitionVersion: result.Daily.DefinitionVersion}
		}
		if result.Transfer != nil {
			response.CommandResult.Transfer = &v1.TransferResult{GuildID: result.Transfer.GuildID,
				SenderID: result.Transfer.SenderID, RecipientID: result.Transfer.RecipientID, Amount: result.Transfer.Amount,
				SenderBalance: result.Transfer.SenderBalance, RecipientBalance: result.Transfer.RecipientBalance,
				TransferredAt: result.Transfer.TransferredAt, DefinitionVersion: result.Transfer.DefinitionVersion}
		}
		if result.Rob != nil {
			item := result.Rob
			response.CommandResult.Rob = &v1.RobResult{GuildID: item.GuildID, ActorID: item.ActorID,
				TargetID: item.TargetID, Succeeded: item.Succeeded, Amount: item.Amount,
				ActorBalance: item.ActorBalance, TargetBalance: item.TargetBalance,
				AttemptedAt: item.AttemptedAt, DefinitionVersion: item.DefinitionVersion}
		}
		if result.StockMarket != nil {
			response.CommandResult.StockMarket = stockMarketToProtocol(result.StockMarket)
		}
		if result.CryptoMarket != nil {
			response.CommandResult.CryptoMarket = cryptoMarketToProtocol(result.CryptoMarket)
		}
		if result.Bank != nil {
			response.CommandResult.Bank = &v1.BankResult{Action: result.Bank.Action, GuildID: result.Bank.GuildID,
				UserID: result.Bank.UserID, Amount: result.Bank.Amount, WalletBalance: result.Bank.WalletBalance,
				BankBalance: result.Bank.BankBalance, TransactedAt: result.Bank.TransactedAt,
				DefinitionVersion: result.Bank.DefinitionVersion}
		}
		if result.Loan != nil {
			response.CommandResult.Loan = &v1.LoanResult{Action: result.Loan.Action, GuildID: result.Loan.GuildID,
				UserID: result.Loan.UserID, Amount: result.Loan.Amount, Fee: result.Loan.Fee,
				DebtBalance: result.Loan.DebtBalance, WalletBalance: result.Loan.WalletBalance,
				TransactedAt: result.Loan.TransactedAt, DefinitionVersion: result.Loan.DefinitionVersion}
		}
		if result.Bounty != nil {
			item := result.Bounty
			bounties := make([]v1.BountyResult, len(item.Bounties))
			for i, bounty := range item.Bounties {
				bounties[i] = bountyResultToProtocol(bounty)
			}
			converted := bountyResultToProtocol(*item)
			converted.Bounties = bounties
			response.CommandResult.Bounty = &converted
		}
		if result.Giveaway != nil {
			item := result.Giveaway
			converted := giveawayResultToProtocol(*item)
			for _, giveaway := range item.Giveaways {
				converted.Giveaways = append(converted.Giveaways, giveawayResultToProtocol(giveaway))
			}
			response.CommandResult.Giveaway = &converted
		}
		if result.Upgrade != nil {
			item := result.Upgrade
			response.CommandResult.Upgrade = &v1.UpgradeResult{Action: item.Action, GuildID: item.GuildID, UserID: item.UserID,
				Level: item.Level, MaxLevel: item.MaxLevel, BonusPerLevelBPS: item.BonusPerLevelBPS,
				Cost: item.Cost, NextCost: item.NextCost, Balance: item.Balance, TransactedAt: item.TransactedAt,
				DefinitionVersion: item.DefinitionVersion}
		}
		if result.Company != nil {
			item := result.Company
			response.CommandResult.Company = &v1.CompanyResult{Action: item.Action, GuildID: item.GuildID, OwnerID: item.OwnerID,
				Name: item.Name, FoundingCost: item.FoundingCost, Revenue: item.Revenue, Balance: item.Balance,
				DailyRevenue: item.DailyRevenue, Level: item.Level, UpgradeCost: item.UpgradeCost, NextUpgradeCost: item.NextUpgradeCost,
				FoundedAt: item.FoundedAt, LastCollectedAt: item.LastCollectedAt, NextCollectionAt: item.NextCollectionAt,
				DefinitionVersion: item.DefinitionVersion}
		}
		if result.Property != nil {
			item := result.Property
			response.CommandResult.Property = &v1.PropertyResult{Action: item.Action, GuildID: item.GuildID, OwnerID: item.OwnerID,
				PurchaseCost: item.PurchaseCost, Income: item.Income, Balance: item.Balance, PurchasedAt: item.PurchasedAt,
				LastCollectedAt: item.LastCollectedAt, NextCollectionAt: item.NextCollectionAt, DefinitionVersion: item.DefinitionVersion}
		}
		if result.PropertyPortfolio != nil {
			item := result.PropertyPortfolio
			portfolio := &v1.PropertyPortfolioResult{Action: item.Action, GuildID: item.GuildID, OwnerID: item.OwnerID,
				PropertyID: item.PropertyID, PurchaseCost: item.PurchaseCost, Income: item.Income, Balance: item.Balance,
				DefinitionVersion: item.DefinitionVersion, Assets: make([]v1.PropertyAssetState, 0, len(item.Assets))}
			for _, asset := range item.Assets {
				portfolio.Assets = append(portfolio.Assets, v1.PropertyAssetState{ID: asset.ID, Name: asset.Name,
					PurchaseCost: asset.PurchaseCost, DailyIncome: asset.DailyIncome, Owned: asset.Owned,
					PurchasedAt: asset.PurchasedAt, LastCollectedAt: asset.LastCollectedAt, NextCollectionAt: asset.NextCollectionAt})
			}
			response.CommandResult.PropertyPortfolio = portfolio
		}
		if result.CompanyPortfolio != nil {
			item := result.CompanyPortfolio
			portfolio := &v1.CompanyPortfolioResult{Action: item.Action, GuildID: item.GuildID, OwnerID: item.OwnerID,
				CompanyID: item.CompanyID, CompanyName: item.CompanyName, FoundingCost: item.FoundingCost,
				Revenue: item.Revenue, UpgradeCost: item.UpgradeCost, Balance: item.Balance,
				DefinitionVersion: item.DefinitionVersion, Assets: make([]v1.CompanyAssetState, 0, len(item.Assets))}
			for _, asset := range item.Assets {
				portfolio.Assets = append(portfolio.Assets, v1.CompanyAssetState{ID: asset.ID, Name: asset.Name,
					CompanyName: asset.CompanyName, FoundingCost: asset.FoundingCost, DailyRevenue: asset.DailyRevenue,
					Level: asset.Level, NextUpgradeCost: asset.NextUpgradeCost, Owned: asset.Owned, FoundedAt: asset.FoundedAt,
					LastCollectedAt: asset.LastCollectedAt, NextCollectionAt: asset.NextCollectionAt})
			}
			response.CommandResult.CompanyPortfolio = portfolio
		}
		if result.MiningRig != nil {
			item := result.MiningRig
			response.CommandResult.MiningRig = &v1.MiningRigResult{Action: item.Action, GuildID: item.GuildID, OwnerID: item.OwnerID,
				AssetID: item.AssetID, AssetBalance: item.AssetBalance, WalletBalance: item.WalletBalance, Cost: item.Cost,
				Units: item.Units, PowerPaid: item.PowerPaid, ProductionReadyAt: item.ProductionReadyAt,
				PurchasedAt: item.PurchasedAt, LastMinedAt: item.LastMinedAt, DefinitionVersion: item.DefinitionVersion}
		}
		if result.Prestige != nil {
			item := result.Prestige
			response.CommandResult.Prestige = &v1.PrestigeResult{GuildID: item.GuildID, UserID: item.UserID,
				PreviousExperience: item.PreviousExperience, PreviousLevel: item.PreviousLevel, Prestige: item.Prestige,
				ClaimedAt: item.ClaimedAt, DefinitionVersion: item.DefinitionVersion}
		}
		if result.Achievements != nil {
			item := result.Achievements
			converted := &v1.AchievementsResult{Action: item.Action, GuildID: item.GuildID, UserID: item.UserID,
				AchievementID: item.AchievementID, RewardNekoCoins: item.RewardNekoCoins, Balance: item.Balance,
				ClaimedAt: item.ClaimedAt, DefinitionVersion: item.DefinitionVersion}
			converted.Items = make([]v1.AchievementItem, len(item.Items))
			for index, achievement := range item.Items {
				converted.Items[index] = v1.AchievementItem{ID: achievement.ID, Name: achievement.Name,
					RewardNekoCoins: achievement.RewardNekoCoins, Unlocked: achievement.Unlocked, Claimed: achievement.Claimed}
			}
			response.CommandResult.Achievements = converted
		}
		if result.Reward != nil {
			response.CommandResult.Reward = &v1.RewardResult{Kind: result.Reward.Kind, GuildID: result.Reward.GuildID,
				UserID: result.Reward.UserID, Amount: result.Reward.Amount, BaseAmount: result.Reward.BaseAmount,
				UpgradeLevel: result.Reward.UpgradeLevel, OutcomeID: result.Reward.OutcomeID,
				OutcomeName: result.Reward.OutcomeName, Balance: result.Reward.Balance,
				ClaimedAt: result.Reward.ClaimedAt, DefinitionVersion: result.Reward.DefinitionVersion}
		}
		if result.Slots != nil {
			item := result.Slots
			response.CommandResult.Slots = &v1.SlotsResult{GuildID: item.GuildID, UserID: item.UserID, Bet: item.Bet,
				Payout: item.Payout, Net: item.Net, Balance: item.Balance, Symbols: item.Symbols,
				PlayedAt: item.PlayedAt, DefinitionVersion: item.DefinitionVersion}
		}
		if result.Coinflip != nil {
			item := result.Coinflip
			response.CommandResult.Coinflip = &v1.CoinflipResult{GuildID: item.GuildID, UserID: item.UserID,
				Choice: item.Choice, Outcome: item.Outcome, Won: item.Won, Bet: item.Bet, Payout: item.Payout,
				Net: item.Net, Balance: item.Balance, PlayedAt: item.PlayedAt, DefinitionVersion: item.DefinitionVersion}
		}
		if result.RockPaperScissors != nil {
			item := result.RockPaperScissors
			response.CommandResult.RockPaperScissors = &v1.RockPaperScissorsResult{GuildID: item.GuildID,
				UserID: item.UserID, Choice: item.Choice, Outcome: item.Outcome, Won: item.Won, Tie: item.Tie,
				Bet: item.Bet, Payout: item.Payout, Net: item.Net, Balance: item.Balance,
				PlayedAt: item.PlayedAt, DefinitionVersion: item.DefinitionVersion}
		}
		if result.CrateOpen != nil {
			item := result.CrateOpen
			rewards := make([]v1.CrateReward, len(item.Rewards))
			for i, reward := range item.Rewards {
				rewards[i] = v1.CrateReward{ID: reward.ID, Name: reward.Name, Count: reward.Count}
			}
			response.CommandResult.CrateOpen = &v1.CrateOpenResult{GuildID: item.GuildID, UserID: item.UserID,
				CrateID: item.CrateID, CrateName: item.CrateName, Opened: item.Opened, Rewards: rewards,
				OpenedAt: item.OpenedAt, DefinitionVersion: item.DefinitionVersion}
		}
		if result.Profile != nil {
			response.CommandResult.Profile = &v1.ProfileResult{GuildID: result.Profile.GuildID, UserID: result.Profile.UserID,
				Balance: result.Profile.Balance, DailyStreak: result.Profile.DailyStreak,
				BankBalance: result.Profile.BankBalance, Experience: result.Profile.Experience, Level: result.Profile.Level,
				Prestige:       result.Profile.Prestige,
				LastDailyClaim: result.Profile.LastDailyClaim}
		}
		if result.Purchase != nil {
			response.CommandResult.Purchase = &v1.PurchaseResult{GuildID: result.Purchase.GuildID, UserID: result.Purchase.UserID,
				Reference: result.Purchase.Reference, ItemID: result.Purchase.ItemID, Name: result.Purchase.Name, Price: result.Purchase.Price,
				StockLimit: result.Purchase.StockLimit, RemainingStock: result.Purchase.RemainingStock,
				Balance: result.Purchase.Balance, Quantity: result.Purchase.Quantity,
				PurchasedAt: result.Purchase.PurchasedAt, DefinitionVersion: result.Purchase.DefinitionVersion}
		}
		if result.MarketListings != nil {
			response.CommandResult.MarketListings = make([]v1.MarketListing, len(result.MarketListings))
			for i, item := range result.MarketListings {
				response.CommandResult.MarketListings[i] = v1.MarketListing{ID: item.ID, GuildID: item.GuildID,
					SellerID: item.SellerID, ItemID: item.ItemID, Name: item.Name, UnitPrice: item.UnitPrice,
					Quantity: item.Quantity, CreatedAt: item.CreatedAt}
			}
			response.CommandResult.MarketCursor = result.MarketCursor
			response.CommandResult.MarketMore = result.MarketMore
		}
		if result.MarketListing != nil {
			item := result.MarketListing.Listing
			response.CommandResult.MarketListing = &v1.MarketListingResult{Listing: v1.MarketListing{ID: item.ID,
				GuildID: item.GuildID, SellerID: item.SellerID, ItemID: item.ItemID, Name: item.Name,
				UnitPrice: item.UnitPrice, Quantity: item.Quantity, CreatedAt: item.CreatedAt}, Cancelled: result.MarketListing.Cancelled}
		}
		if item := result.MarketPurchase; item != nil {
			response.CommandResult.MarketPurchase = &v1.MarketPurchaseResult{GuildID: item.GuildID, BuyerID: item.BuyerID,
				SellerID: item.SellerID, ListingID: item.ListingID, ItemID: item.ItemID, Name: item.Name,
				Quantity: item.Quantity, UnitPrice: item.UnitPrice, Total: item.Total, BuyerBalance: item.BuyerBalance,
				SellerBalance: item.SellerBalance, PurchasedAt: item.PurchasedAt}
		}
		if result.Refund != nil {
			response.CommandResult.Refund = &v1.RefundResult{GuildID: result.Refund.GuildID, UserID: result.Refund.UserID,
				Reference: result.Refund.Reference, ItemID: result.Refund.ItemID, Name: result.Refund.Name, Amount: result.Refund.Amount,
				Balance: result.Refund.Balance, Quantity: result.Refund.Quantity, RefundedAt: result.Refund.RefundedAt}
		}
		if result.Catalog != nil {
			response.CommandResult.Catalog = make([]v1.CatalogProduct, len(result.Catalog))
			for i, product := range result.Catalog {
				response.CommandResult.Catalog[i] = v1.CatalogProduct{ID: product.ID, Name: product.Name, Price: product.Price,
					StockLimit: product.StockLimit, RemainingStock: product.RemainingStock,
					CollectionID: product.CollectionID, Category: product.Category, NailDesign: product.NailDesign,
					PreviewURL: product.PreviewURL}
			}
		}
		if result.Inventory != nil {
			response.CommandResult.Inventory = make([]v1.InventoryItem, len(result.Inventory))
			for i, item := range result.Inventory {
				response.CommandResult.Inventory[i] = v1.InventoryItem{ItemID: item.ItemID, Quantity: item.Quantity}
			}
		}
		if result.Wardrobe != nil {
			response.CommandResult.Wardrobe = make([]v1.WardrobeItem, len(result.Wardrobe))
			for i, item := range result.Wardrobe {
				response.CommandResult.Wardrobe[i] = v1.WardrobeItem{Slot: item.Slot, ItemID: item.ItemID,
					Name: item.Name, EquippedAt: item.EquippedAt, DefinitionVersion: item.DefinitionVersion}
			}
		}
		if result.WardrobeChange != nil {
			item := result.WardrobeChange
			response.CommandResult.WardrobeChange = &v1.WardrobeResult{GuildID: item.GuildID, UserID: item.UserID,
				Slot: item.Slot, ItemID: item.ItemID, Name: item.Name, EquippedAt: item.EquippedAt,
				DefinitionVersion: item.DefinitionVersion}
		}
		if result.WardrobePresets != nil {
			response.CommandResult.WardrobePresets = make([]v1.WardrobePreset, len(result.WardrobePresets))
			for i, preset := range result.WardrobePresets {
				response.CommandResult.WardrobePresets[i] = v1.WardrobePreset{Name: preset.Name, SavedAt: preset.SavedAt,
					Items: make([]v1.WardrobeItem, len(preset.Items))}
				for j, item := range preset.Items {
					response.CommandResult.WardrobePresets[i].Items[j] = v1.WardrobeItem{Slot: item.Slot, ItemID: item.ItemID,
						Name: item.Name, EquippedAt: item.EquippedAt, DefinitionVersion: item.DefinitionVersion}
				}
			}
		}
		if result.WardrobePreset != nil {
			preset := result.WardrobePreset
			response.CommandResult.WardrobePreset = &v1.WardrobePresetResult{GuildID: preset.GuildID, UserID: preset.UserID,
				Name: preset.Name, At: preset.At, Deleted: preset.Deleted, Items: make([]v1.WardrobeItem, len(preset.Items))}
			for i, item := range preset.Items {
				response.CommandResult.WardrobePreset.Items[i] = v1.WardrobeItem{Slot: item.Slot, ItemID: item.ItemID,
					Name: item.Name, EquippedAt: item.EquippedAt, DefinitionVersion: item.DefinitionVersion}
			}
		}
		if result.Transformation != nil {
			item := result.Transformation
			response.CommandResult.Transformation = &v1.Transformation{GuildID: item.GuildID, UserID: item.UserID, Variant: item.Variant,
				Ears: item.Ears, Tail: item.Tail, Outfit: item.Outfit, StartedAt: item.StartedAt, ExpiresAt: item.ExpiresAt}
			response.CommandResult.TransformationActive = result.TransformationActive
		}
		if result.Experience != nil {
			response.CommandResult.Experience = &v1.ExperienceResult{GuildID: result.Experience.GuildID,
				UserID: result.Experience.UserID, Amount: result.Experience.Amount, Total: result.Experience.Total,
				Level: result.Experience.Level, AwardedAt: result.Experience.AwardedAt,
				DefinitionVersion: result.Experience.DefinitionVersion}
		}
		if result.ModerationCase != nil {
			item := result.ModerationCase
			response.CommandResult.ModerationCase = &v1.ModerationCase{GuildID: item.GuildID, Number: item.Number,
				ActorID: item.ActorID, TargetID: item.TargetID, Action: string(item.Action), Reason: item.Reason,
				Duration: item.Duration, PurgeLimit: item.PurgeLimit,
				CreatedAt: item.CreatedAt, Status: v1.ModerationCaseStatus(item.Status), CompletedAt: item.CompletedAt,
				ResolutionOutcome: string(item.ResolutionOutcome), ResolvedBy: item.ResolvedBy,
				ResolutionNote: item.ResolutionNote, ResolvedAt: item.ResolvedAt}
		}
		if item := result.ModmailSession; item != nil {
			session := &v1.ModmailSession{GuildID: item.GuildID, MemberID: item.MemberID, Generation: item.Generation,
				State: string(item.State), AssignedTo: item.AssignedTo, CreatedAt: item.CreatedAt, UpdatedAt: item.UpdatedAt,
				ClosedAt: item.ClosedAt, RecentEvents: make([]v1.ModmailSessionEvent, len(item.RecentEvents))}
			for i, event := range item.RecentEvents {
				session.RecentEvents[i] = v1.ModmailSessionEvent{Action: string(event.Action), Actor: event.Actor, At: event.At}
			}
			response.CommandResult.ModmailSession = session
		}
		if item := result.ModmailTranscript; item != nil {
			page := &v1.ModmailTranscriptPage{Entries: make([]v1.ModmailTranscriptEntry, len(item.Entries)), Cursor: item.Cursor, More: item.More}
			for i, entry := range item.Entries {
				page.Entries[i] = v1.ModmailTranscriptEntry{GuildID: entry.GuildID, MemberID: entry.MemberID,
					Generation: entry.Generation, MessageID: entry.MessageID, ActorID: entry.ActorID,
					Direction: entry.Direction, Content: entry.Content, CreatedAt: entry.CreatedAt, ExpiresAt: entry.ExpiresAt}
			}
			response.CommandResult.ModmailTranscript = page
		}
		response.CommandResult.TranscriptPruned = result.TranscriptPruned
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
	case "economy-history":
		if !validEconomyHistoryRequest(req) {
			response.Code, response.Message = "INVALID_REQUEST", "economy history request is invalid"
			return response
		}
		economyEngine, err := s.economyFor(appID, req.Namespace)
		if err != nil {
			response.Code, response.Message = "UNAVAILABLE", "economy history is unavailable"
			return response
		}
		entries, next, more, err := economyEngine.LedgerPage(req.GuildID, req.UserID, req.Key, req.Limit)
		if err != nil {
			response.Code, response.Message = "UNAVAILABLE", "economy history is unavailable"
			return response
		}
		page := &v1.EconomyHistoryPage{Entries: make([]v1.EconomyLedgerEntry, len(entries)), NextCursor: next, More: more}
		for i, entry := range entries {
			page.Entries[i] = v1.EconomyLedgerEntry{Sequence: entry.Sequence, ID: entry.ID, GuildID: entry.GuildID,
				UserID: entry.UserID, Kind: entry.Kind, WalletDelta: entry.WalletDelta, BankDelta: entry.BankDelta,
				WalletBalance: entry.WalletBalance, BankBalance: entry.BankBalance, LoanDelta: entry.LoanDelta, LoanBalance: entry.LoanBalance,
				CounterpartyID: entry.CounterpartyID,
				AssetID:        entry.AssetID, Shares: entry.Shares, ActorID: entry.ActorID, Reason: entry.Reason,
				Reference: entry.Reference, OccurredAt: entry.OccurredAt}
		}
		response.OK, response.EconomyHistory = true, page
		return response
	case "economy-adjust":
		if principal.Role != RoleAdmin {
			response.Code, response.Message = "FORBIDDEN", "only an administrator principal can adjust economy balances"
			return response
		}
		if !validEconomyAdjustmentRequest(req) {
			response.Code, response.Message = "INVALID_REQUEST", "economy adjustment request is invalid"
			return response
		}
		economyEngine, err := s.economyFor(appID, req.Namespace)
		if err != nil {
			response.Code, response.Message = "UNAVAILABLE", "economy adjustment is unavailable"
			return response
		}
		result, err := economyEngine.AdjustWallet(req.GuildID, req.UserID, req.ActorID, req.Amount, req.Reason, req.IdempotencyKey)
		if err != nil {
			switch {
			case errors.Is(err, economy.ErrInsufficient):
				response.Code, response.Message = "INSUFFICIENT_FUNDS", "wallet adjustment would overdraw the account"
			case errors.Is(err, economy.ErrOverflow):
				response.Code, response.Message = "LIMIT_REACHED", "economy balance limit reached"
			case errors.Is(err, economy.ErrIdempotency), errors.Is(err, storage.ErrIdempotencyConflict):
				response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "idempotency key was reused with another request"
			case errors.Is(err, storage.ErrTransactionConflict):
				response.Code, response.Message = "TRANSACTION_CONFLICT", "concurrent update detected; retry with the same request identifier"
			case errors.Is(err, storage.ErrOutcomeUnknown):
				response.Code, response.Message = "COMMIT_UNKNOWN", "commit outcome is unknown; retry only with the same idempotency key"
			case errors.Is(err, economy.ErrInvalidRequest):
				response.Code, response.Message = "INVALID_REQUEST", "economy adjustment request is invalid"
			default:
				response.Code, response.Message = "UNAVAILABLE", "economy adjustment is unavailable"
			}
			return response
		}
		response.OK, response.Duplicate = true, result.Duplicate
		response.EconomyAdjustment = &v1.EconomyAdjustment{GuildID: result.GuildID, UserID: result.UserID,
			ActorID: result.ActorID, Amount: result.Amount, Balance: result.Balance, Reason: result.Reason, AdjustedAt: result.AdjustedAt}
		return response
	case "economy-reconcile":
		if !validEconomyRequest(req) || len(req.Value) != 0 || req.IdempotencyKey != "" {
			response.Code, response.Message = "INVALID_REQUEST", "request fields are invalid"
			return response
		}
		auditor, err := economy.NewAuditor(s.store, appID+"\x00"+req.Namespace)
		if err != nil {
			response.Code, response.Message = "UNAVAILABLE", "economy audit is unavailable"
			return response
		}
		report, auditErr := auditor.ReconcileWallet(req.GuildID, req.UserID)
		response.EconomyAudit = &v1.EconomyAudit{GuildID: report.GuildID, UserID: report.UserID,
			LedgerEntries: report.LedgerEntries, Consistent: report.Consistent}
		if auditErr != nil {
			switch {
			case errors.Is(auditErr, economy.ErrLedgerBaselineUnknown):
				response.Code, response.Message = "UNKNOWN_BASELINE", "wallet history has no verifiable starting point"
			case errors.Is(auditErr, economy.ErrLedgerAuditLimit):
				response.Code, response.Message = "LIMIT_EXCEEDED", "wallet history exceeds the audit limit"
			case errors.Is(auditErr, economy.ErrLedgerMismatch), errors.Is(auditErr, storage.ErrCorrupt):
				response.Code, response.Message = "INCONSISTENT", "wallet history does not match stored state"
			default:
				response.Code, response.Message = "UNAVAILABLE", "economy audit is unavailable"
			}
			return response
		}
		response.OK = true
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
				response.Code, response.Message = "COOLDOWN", "economy reward is on cooldown"
			case errors.Is(err, economy.ErrOverflow):
				response.Code, response.Message = "LIMIT_REACHED", "economy balance limit reached"
			case errors.Is(err, economy.ErrIdempotency), errors.Is(err, storage.ErrIdempotencyConflict):
				response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "idempotency key was reused with another request"
			case errors.Is(err, storage.ErrTransactionConflict):
				response.Code, response.Message = "TRANSACTION_CONFLICT", "concurrent update detected; retry with the same request identifier"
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
			case errors.Is(err, storage.ErrTransactionConflict):
				response.Code, response.Message = "TRANSACTION_CONFLICT", "concurrent update detected; retry with the same request identifier"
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

func responseSelectionKey(req v1.Request) string {
	if req.ResponseContext == "" {
		return ""
	}
	return req.RequestID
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
		case errors.Is(err, storage.ErrTransactionConflict):
			response.Code, response.Message = "TRANSACTION_CONFLICT", "concurrent update detected; retry with the same request identifier"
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
	if operation == "vector-upsert-metadata" {
		operation = "vector-upsert"
	} else if operation == "vector-search-filtered" {
		operation = "vector-search"
	}
	if !knownOperation(operation) || !contains(principal.Operations, operation) {
		return false
	}
	if operation == "capabilities" || operation == "health" || operation == "readiness" || operation == "stats" || operation == "metrics" {
		if namespace != "" {
			return false
		}
	} else if !namespacePattern.MatchString(namespace) || !contains(principal.Namespaces, namespace) {
		return false
	}
	if operation == "command-register" && principal.Role != RoleAdmin {
		return false
	}
	if operation == "command-execute" && principal.Role != RoleAdmin && principal.Role != RoleApplication {
		return false
	}
	if principal.Role == RoleReadOnly || principal.Role == RoleController {
		return operation == "capabilities" || operation == "health" || operation == "readiness" || operation == "stats" || operation == "metrics" || operation == "get" ||
			operation == "economy-balance" || operation == "economy-history" || operation == "economy-reconcile" || operation == "sorted-set-read" || operation == "counter-read" ||
			operation == "hash-read" || operation == "set-read" || operation == "list-read" || operation == "vector-get" || operation == "vector-search"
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
	for _, supported := range protocolCapabilityOperations {
		if operation == supported {
			return true
		}
	}
	return false
}

var protocolCapabilityOperations = []string{
	"capabilities", "command-execute", "command-register", "counter-read", "counter-write", "delete", "economy-adjust",
	"economy-balance", "economy-daily", "economy-history", "economy-reconcile", "economy-transfer", "get", "hash-read",
	"hash-write", "health", "list-read", "list-write", "metrics", "moderation-automod", "moderation-history", "put",
	"readiness", "set-read", "set-write", "sorted-set-read", "sorted-set-write", "stats", "vector-collection-create", "vector-delete",
	"vector-get", "vector-search", "vector-search-filtered", "vector-upsert", "vector-upsert-metadata",
}

func validVectorRequest(req v1.Request) bool {
	if !namespacePattern.MatchString(req.Namespace) || !economyIDPattern.MatchString(req.GuildID) {
		return false
	}
	unexpected := req
	unexpected.Version = 0
	unexpected.RequestID = ""
	unexpected.Operation = ""
	unexpected.Namespace = ""
	unexpected.GuildID = ""
	unexpected.VectorCollection = ""
	unexpected.VectorID = ""
	unexpected.Vector = nil
	unexpected.VectorDimensions = 0
	unexpected.VectorMetric = ""
	unexpected.VectorTopK = 0
	unexpected.VectorMinScore = nil
	unexpected.VectorMaxDistance = nil
	unexpected.VectorUpdatedAfter = nil
	unexpected.VectorUpdatedBefore = nil
	unexpected.VectorMetadata = nil
	unexpected.VectorMetadataFilter = nil
	unexpected.IdempotencyKey = ""
	if !reflect.DeepEqual(unexpected, v1.Request{}) {
		return false
	}
	noSearchFilters := req.VectorMinScore == nil && req.VectorMaxDistance == nil &&
		req.VectorUpdatedAfter == nil && req.VectorUpdatedBefore == nil && len(req.VectorMetadataFilter) == 0
	switch req.Operation {
	case "vector-collection-create":
		return req.VectorCollection != "" && req.VectorDimensions >= 1 && req.VectorDimensions <= v1.MaxVectorDimensions &&
			req.IdempotencyKey != "" && req.VectorID == "" && len(req.Vector) == 0 && req.VectorMetric == "" && req.VectorTopK == 0 && noSearchFilters && len(req.VectorMetadata) == 0
	case "vector-upsert":
		return req.VectorCollection != "" && req.VectorID != "" && len(req.Vector) >= 1 && len(req.Vector) <= v1.MaxVectorDimensions &&
			req.VectorDimensions == 0 && req.VectorMetric == "" && req.VectorTopK == 0 && req.IdempotencyKey != "" && noSearchFilters && len(req.VectorMetadata) == 0
	case "vector-upsert-metadata":
		return req.VectorCollection != "" && req.VectorID != "" && len(req.Vector) >= 1 && len(req.Vector) <= v1.MaxVectorDimensions &&
			req.VectorDimensions == 0 && req.VectorMetric == "" && req.VectorTopK == 0 && req.IdempotencyKey != "" && noSearchFilters
	case "vector-get":
		return req.VectorCollection != "" && req.VectorID != "" && len(req.Vector) == 0 && req.VectorDimensions == 0 &&
			req.VectorMetric == "" && req.VectorTopK == 0 && req.IdempotencyKey == "" && noSearchFilters && len(req.VectorMetadata) == 0
	case "vector-delete":
		return req.VectorCollection != "" && req.VectorID != "" && len(req.Vector) == 0 && req.VectorDimensions == 0 &&
			req.VectorMetric == "" && req.VectorTopK == 0 && req.IdempotencyKey != "" && noSearchFilters && len(req.VectorMetadata) == 0
	case "vector-search":
		return req.VectorCollection != "" && req.VectorID == "" && len(req.Vector) >= 1 && len(req.Vector) <= v1.MaxVectorDimensions &&
			req.VectorDimensions == 0 && (req.VectorMetric == string(vectordb.CosineSimilarity) || req.VectorMetric == string(vectordb.DotProduct) || req.VectorMetric == string(vectordb.L2Distance)) &&
			req.VectorTopK >= 1 && req.VectorTopK <= v1.MaxVectorTopK && req.IdempotencyKey == "" && noSearchFilters && len(req.VectorMetadataFilter) == 0
	case "vector-search-filtered":
		return req.VectorCollection != "" && req.VectorID == "" && len(req.Vector) >= 1 && len(req.Vector) <= v1.MaxVectorDimensions &&
			req.VectorDimensions == 0 && (req.VectorMetric == string(vectordb.CosineSimilarity) || req.VectorMetric == string(vectordb.DotProduct) || req.VectorMetric == string(vectordb.L2Distance)) &&
			req.VectorTopK >= 1 && req.VectorTopK <= v1.MaxVectorTopK && req.IdempotencyKey == ""
	default:
		return false
	}
}

func (s *Server) handleVector(ctx context.Context, appID string, req v1.Request, response v1.Response) v1.Response {
	engine, err := vectordb.New(s.store, appID, req.Namespace)
	if err != nil {
		response.Code, response.Message = "INVALID_REQUEST", "vector scope is invalid"
		return response
	}
	setReceipt := func(receipt storage.Receipt) {
		response.Duplicate = receipt.Duplicate
		response.Receipt = &v1.Receipt{Sequence: receipt.Sequence, Digest: receipt.Digest}
	}
	mapError := func(operationErr error) v1.Response {
		switch {
		case errors.Is(operationErr, vectordb.ErrInvalidRequest), errors.Is(operationErr, vectordb.ErrInvalidVector):
			response.Code, response.Message = "INVALID_REQUEST", "vector request is invalid"
		case errors.Is(operationErr, vectordb.ErrInvalidMetadata):
			response.Code, response.Message = "INVALID_REQUEST", "vector metadata is invalid or exceeds configured limits"
		case errors.Is(operationErr, vectordb.ErrDimensionMismatch):
			response.Code, response.Message = "DIMENSION_MISMATCH", "vector dimensions do not match the collection"
		case errors.Is(operationErr, vectordb.ErrNotFound):
			response.Code, response.Message = "NOT_FOUND", "vector collection or record was not found"
		case errors.Is(operationErr, vectordb.ErrCollectionExists):
			response.Code, response.Message = "CONFLICT", "vector collection already exists"
		case errors.Is(operationErr, vectordb.ErrLimit), errors.Is(operationErr, storage.ErrLimit):
			response.Code, response.Message = "LIMIT_REACHED", "vector storage limit reached"
		case errors.Is(operationErr, storage.ErrIdempotencyConflict):
			response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "idempotency key was reused with a different vector operation"
		case errors.Is(operationErr, storage.ErrOutcomeUnknown):
			response.Code, response.Message = "COMMIT_UNKNOWN", "commit outcome is unknown; query the record before retrying with the same idempotency key"
		case errors.Is(operationErr, storage.ErrTransactionConflict):
			response.Code, response.Message = "TRANSACTION_CONFLICT", "concurrent vector update detected; retry with the same idempotency key"
		case errors.Is(operationErr, vectordb.ErrCorrupt), errors.Is(operationErr, storage.ErrCorrupt):
			response.Code, response.Message = "CORRUPT", "vector data failed integrity verification"
		case errors.Is(operationErr, context.DeadlineExceeded):
			response.Code, response.Message = "TIMEOUT", "vector query exceeded the request timeout"
		case errors.Is(operationErr, context.Canceled):
			response.Code, response.Message = "CANCELED", "vector query was canceled"
		default:
			response.Code, response.Message = "UNAVAILABLE", "vector operation is unavailable"
		}
		return response
	}
	switch req.Operation {
	case "vector-collection-create":
		collection, receipt, createErr := engine.CreateCollection(req.GuildID, req.VectorCollection, req.VectorDimensions, req.IdempotencyKey)
		if createErr != nil {
			return mapError(createErr)
		}
		response.VectorCollection = &v1.VectorCollection{Name: collection.Name, GuildID: collection.GuildID,
			Dimensions: collection.Dimensions, Count: collection.Count}
		setReceipt(receipt)
	case "vector-upsert", "vector-upsert-metadata":
		record, receipt, upsertErr := engine.UpsertWithMetadata(req.GuildID, req.VectorCollection, req.VectorID,
			req.Vector, req.VectorMetadata, req.IdempotencyKey)
		if upsertErr != nil {
			return mapError(upsertErr)
		}
		response.VectorRecord = &v1.VectorRecord{ID: record.ID, Values: record.Values, Metadata: record.Metadata, UpdatedAt: record.UpdatedAt}
		setReceipt(receipt)
	case "vector-get":
		record, found, getErr := engine.Get(req.GuildID, req.VectorCollection, req.VectorID)
		if getErr != nil {
			return mapError(getErr)
		}
		if !found {
			response.Code, response.Message = "NOT_FOUND", "vector record was not found"
			return response
		}
		response.VectorRecord = &v1.VectorRecord{ID: record.ID, Values: record.Values, Metadata: record.Metadata, UpdatedAt: record.UpdatedAt}
	case "vector-delete":
		deleted, receipt, deleteErr := engine.Delete(req.GuildID, req.VectorCollection, req.VectorID, req.IdempotencyKey)
		if deleteErr != nil {
			return mapError(deleteErr)
		}
		response.Found = deleted
		setReceipt(receipt)
	case "vector-search", "vector-search-filtered":
		results, searchErr := engine.SearchContext(ctx, req.GuildID, req.VectorCollection, req.Vector,
			vectordb.Metric(req.VectorMetric), req.VectorTopK, vectordb.SearchOptions{MinScore: req.VectorMinScore,
				MaxDistance: req.VectorMaxDistance, UpdatedAfter: req.VectorUpdatedAfter, UpdatedBefore: req.VectorUpdatedBefore,
				Metadata: req.VectorMetadataFilter})
		if searchErr != nil {
			return mapError(searchErr)
		}
		response.VectorResults = make([]v1.VectorResult, len(results))
		for i, result := range results {
			response.VectorResults[i] = v1.VectorResult{ID: result.ID, Score: result.Score}
		}
	}
	response.OK = true
	return response
}

func (s *Server) capabilities(principal Principal) []string {
	operations := make([]string, 0, len(protocolCapabilityOperations))
	for _, operation := range protocolCapabilityOperations {
		if !knownOperation(operation) {
			continue
		}
		if s.authorized(principal, operation, "") {
			operations = append(operations, operation)
			continue
		}
		for _, namespace := range principal.Namespaces {
			if s.authorized(principal, operation, namespace) {
				operations = append(operations, operation)
				break
			}
		}
	}
	sort.Strings(operations)
	return operations
}

func validCollectionRequest(req v1.Request) bool {
	if !namespacePattern.MatchString(req.Namespace) || !keyPattern.MatchString(req.Key) || !economyIDPattern.MatchString(req.GuildID) ||
		req.Command != "" || req.TargetApplicationID != "" || req.UserID != "" || req.RecipientID != "" || req.ItemID != "" ||
		req.Slot != "" || req.PresetAction != "" || req.PresetName != "" || req.PurchaseReference != "" || req.BankAction != "" || req.LoanAction != "" ||
		req.BountyAction != "" || req.BountyID != "" || req.BountyDescription != "" ||
		req.Limit != 0 || req.Score != nil || req.MinScore != nil || req.MaxScore != nil || req.ModerationAction != "" ||
		req.ModerationPhase != "" || req.ModerationOutcome != "" || req.TargetID != "" || req.Reason != "" || req.DurationMS != 0 || req.PurgeLimit != 0 {
		return false
	}
	read := strings.HasSuffix(req.Operation, "-read")
	if read && req.IdempotencyKey != "" {
		return false
	}
	if !read && req.IdempotencyKey == "" {
		return false
	}
	switch req.Operation {
	case "hash-read":
		return req.DataTypeAction == "get" && req.Member != "" && req.Amount == 0 && len(req.Value) == 0
	case "hash-write":
		return req.Amount == 0 && req.Member != "" && ((req.DataTypeAction == "set" && len(req.Value) <= 64<<10) || (req.DataTypeAction == "delete" && len(req.Value) == 0))
	case "set-read":
		return req.Amount == 0 && len(req.Value) == 0 && ((req.DataTypeAction == "contains" && req.Member != "") || (req.DataTypeAction == "members" && req.Member == ""))
	case "set-write":
		return req.Amount == 0 && len(req.Value) == 0 && req.Member != "" && (req.DataTypeAction == "add" || req.DataTypeAction == "remove")
	case "list-read":
		return len(req.Value) == 0 && req.Member == "" && (req.DataTypeAction == "length" && req.Amount == 0 || req.DataTypeAction == "get" && req.Amount >= 0)
	case "list-write":
		if req.Amount != 0 || req.Member != "" {
			return false
		}
		switch req.DataTypeAction {
		case "push-front", "push-back":
			return len(req.Value) <= 64<<10
		case "pop-front", "pop-back":
			return len(req.Value) == 0
		default:
			return false
		}
	default:
		return false
	}
}

func (s *Server) handleCollection(appID string, req v1.Request, response v1.Response) v1.Response {
	identity := sha256.Sum256([]byte(appID + "\x00" + req.Namespace + "\x00" + req.GuildID + "\x00" + req.Key))
	name := "protocol/" + hex.EncodeToString(identity[:])
	transactionID := func(kind string) string {
		hash := sha256.Sum256([]byte("nekodb/protocol/" + kind + "/idempotency/v1\x00" + appID + "\x00" + req.Namespace + "\x00" + req.GuildID + "\x00" + req.IdempotencyKey))
		return "protocol-" + kind + ":" + hex.EncodeToString(hash[:])
	}
	setReceipt := func(receipt storage.Receipt) {
		response.Duplicate = receipt.Duplicate
		response.Receipt = &v1.Receipt{Sequence: receipt.Sequence, Digest: receipt.Digest}
	}
	var err error
	switch req.Operation {
	case "hash-read", "hash-write":
		var hashes *datatype.Hashes
		hashes, err = datatype.NewHashes(s.store)
		if err != nil {
			break
		}
		switch req.DataTypeAction {
		case "get":
			response.Value, response.Found, err = hashes.Get(name, req.Member)
			if response.Found && response.Value == nil {
				response.Value = []byte{}
			}
		case "set":
			var receipt storage.Receipt
			receipt, err = hashes.Set(transactionID("hash"), name, req.Member, req.Value)
			if err == nil {
				response.Changed = boolPointer(true)
				setReceipt(receipt)
			}
		case "delete":
			var changed bool
			var receipt storage.Receipt
			changed, receipt, err = hashes.Delete(transactionID("hash"), name, req.Member)
			if err == nil {
				response.Changed = boolPointer(changed)
				setReceipt(receipt)
			}
		}
	case "set-read", "set-write":
		var sets *datatype.Sets
		sets, err = datatype.NewSets(s.store)
		if err != nil {
			break
		}
		switch req.DataTypeAction {
		case "contains":
			var members []string
			members, err = sets.Members(name)
			if err == nil {
				exists := false
				for _, member := range members {
					if member == req.Member {
						exists = true
						break
					}
				}
				response.SetExists = boolPointer(exists)
			}
		case "members":
			var members []string
			members, err = sets.Members(name)
			if err == nil {
				response.Members = &members
			}
		case "add", "remove":
			var changed bool
			var receipt storage.Receipt
			if req.DataTypeAction == "add" {
				changed, receipt, err = sets.Add(transactionID("set"), name, req.Member)
			} else {
				changed, receipt, err = sets.Remove(transactionID("set"), name, req.Member)
			}
			if err == nil {
				response.Changed = boolPointer(changed)
				setReceipt(receipt)
			}
		}
	case "list-read", "list-write":
		var lists *datatype.Lists
		lists, err = datatype.NewLists(s.store)
		if err != nil {
			break
		}
		switch req.DataTypeAction {
		case "length":
			var items [][]byte
			items, err = lists.Items(name)
			if err == nil {
				length := len(items)
				response.ListLength = &length
			}
		case "get":
			var items [][]byte
			items, err = lists.Items(name)
			if err == nil && req.Amount < int64(len(items)) {
				response.Value, response.Found = append([]byte{}, items[req.Amount]...), true
			}
		case "push-front", "push-back":
			var receipt storage.Receipt
			if req.DataTypeAction == "push-front" {
				receipt, err = lists.PushFront(transactionID("list"), name, req.Value)
			} else {
				receipt, err = lists.PushBack(transactionID("list"), name, req.Value)
			}
			if err == nil {
				response.Changed = boolPointer(true)
				setReceipt(receipt)
			}
		case "pop-front", "pop-back":
			var value []byte
			var found bool
			var receipt storage.Receipt
			if req.DataTypeAction == "pop-front" {
				value, found, receipt, err = lists.PopFront(transactionID("list"), name)
			} else {
				value, found, receipt, err = lists.PopBack(transactionID("list"), name)
			}
			if err == nil {
				response.Value, response.Found = value, found
				if found && response.Value == nil {
					response.Value = []byte{}
				}
				setReceipt(receipt)
			}
		}
	}
	if err != nil {
		response.OK = false
		response.Code, response.Message = collectionError(err)
		return response
	}
	response.OK = true
	return response
}

func collectionError(err error) (string, string) {
	switch {
	case errors.Is(err, storage.ErrIdempotencyConflict):
		return "IDEMPOTENCY_CONFLICT", "idempotency key was reused with another request"
	case errors.Is(err, storage.ErrOutcomeUnknown):
		return "COMMIT_UNKNOWN", "commit outcome is unknown; retry only with the same idempotency key"
	case errors.Is(err, storage.ErrLimit), errors.Is(err, datatype.ErrHashLimit), errors.Is(err, datatype.ErrSetLimit), errors.Is(err, datatype.ErrListLimit), errors.Is(err, datatype.ErrListItemLimit):
		return "LIMIT_REACHED", "collection limit reached"
	case errors.Is(err, datatype.ErrHashCorrupt), errors.Is(err, datatype.ErrSetCorrupt), errors.Is(err, datatype.ErrListCorrupt):
		return "CORRUPT", "collection data failed integrity validation"
	case errors.Is(err, datatype.ErrInvalidName), errors.Is(err, datatype.ErrInvalidHashField), errors.Is(err, datatype.ErrInvalidSetMember):
		return "INVALID_REQUEST", "collection request is invalid"
	default:
		return "UNAVAILABLE", "collection operation is unavailable"
	}
}

func validCounterRequest(req v1.Request) bool {
	if !namespacePattern.MatchString(req.Namespace) || !keyPattern.MatchString(req.Key) || !economyIDPattern.MatchString(req.GuildID) ||
		req.Command != "" || req.TargetApplicationID != "" || req.UserID != "" || req.RecipientID != "" || req.ItemID != "" ||
		req.Slot != "" || req.PresetAction != "" || req.PresetName != "" || req.DataTypeAction != "" || req.Member != "" ||
		req.PurchaseReference != "" || req.BankAction != "" || req.LoanAction != "" || req.BountyAction != "" || req.BountyID != "" || req.BountyDescription != "" || req.Limit != 0 || req.Score != nil || req.MinScore != nil || req.MaxScore != nil ||
		req.ModerationAction != "" || req.ModerationPhase != "" || req.ModerationOutcome != "" || req.TargetID != "" || req.Reason != "" ||
		req.DurationMS != 0 || req.PurgeLimit != 0 || len(req.Value) != 0 {
		return false
	}
	if req.Operation == "counter-read" {
		return req.IdempotencyKey == "" && req.Amount == 0 && req.ExpectedCounter == nil &&
			req.ExpectedCounterExists == nil && req.CounterValue == nil
	}
	if req.Operation != "counter-write" || req.IdempotencyKey == "" {
		return false
	}
	casFields := req.ExpectedCounter != nil || req.ExpectedCounterExists != nil || req.CounterValue != nil
	if !casFields {
		return true
	}
	return req.Amount == 0 && req.ExpectedCounter != nil && req.ExpectedCounterExists != nil &&
		req.CounterValue != nil && (*req.ExpectedCounterExists || *req.ExpectedCounter == 0)
}

func (s *Server) handleCounter(appID string, req v1.Request, response v1.Response) v1.Response {
	counters, err := datatype.NewCounters(s.store)
	if err != nil {
		response.Code, response.Message = "NOT_READY", "counter storage is unavailable"
		return response
	}
	identity := sha256.Sum256([]byte(appID + "\x00" + req.Namespace + "\x00" + req.GuildID + "\x00" + req.Key))
	name := "protocol/" + hex.EncodeToString(identity[:])
	if req.Operation == "counter-read" {
		value, exists, err := counters.Get(name)
		if err != nil {
			return counterError(response, err)
		}
		response.OK = true
		response.CounterExists = &exists
		if exists {
			response.Counter = &value
		}
		return response
	}
	transactionHash := sha256.Sum256([]byte("nekodb/protocol/counter/idempotency/v1\x00" + appID + "\x00" +
		req.Namespace + "\x00" + req.GuildID + "\x00" + req.IdempotencyKey))
	transactionID := "protocol-counter:" + hex.EncodeToString(transactionHash[:])
	var value int64
	var receipt storage.Receipt
	if req.CounterValue != nil {
		value, receipt, err = counters.CompareAndSwap(transactionID, name, *req.ExpectedCounter, *req.ExpectedCounterExists, *req.CounterValue)
	} else {
		value, receipt, err = counters.Add(transactionID, name, req.Amount)
	}
	if err != nil {
		return counterError(response, err)
	}
	response.OK = true
	response.Counter, response.CounterExists = &value, boolPointer(true)
	response.Duplicate = receipt.Duplicate
	response.Receipt = &v1.Receipt{Sequence: receipt.Sequence, Digest: receipt.Digest}
	return response
}

func counterError(response v1.Response, err error) v1.Response {
	switch {
	case errors.Is(err, datatype.ErrInvalidName):
		response.Code, response.Message = "INVALID_REQUEST", "counter request is invalid"
	case errors.Is(err, datatype.ErrCounterOverflow), errors.Is(err, storage.ErrLimit):
		response.Code, response.Message = "LIMIT_REACHED", "counter limit reached"
	case errors.Is(err, datatype.ErrCounterCorrupt):
		response.Code, response.Message = "CORRUPT", "counter data failed integrity validation"
	case errors.Is(err, datatype.ErrCounterConflict):
		response.Code, response.Message = "COUNTER_CONFLICT", "counter changed before the conditional write"
	case errors.Is(err, storage.ErrIdempotencyConflict):
		response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "idempotency key was reused with another request"
	case errors.Is(err, storage.ErrOutcomeUnknown):
		response.Code, response.Message = "COMMIT_UNKNOWN", "commit outcome is unknown; retry only with the same idempotency key"
	default:
		response.Code, response.Message = "UNAVAILABLE", "counter operation is unavailable"
	}
	return response
}

func boolPointer(value bool) *bool { return &value }

func validSortedSetRequest(req v1.Request) bool {
	if !namespacePattern.MatchString(req.Namespace) || !keyPattern.MatchString(req.Key) || !economyIDPattern.MatchString(req.GuildID) ||
		req.Command != "" || req.TargetApplicationID != "" || req.UserID != "" || req.RecipientID != "" || req.ItemID != "" ||
		req.Slot != "" || req.PresetAction != "" || req.PresetName != "" || req.PurchaseReference != "" || req.BankAction != "" ||
		req.Amount != 0 || req.ModerationAction != "" || req.ModerationPhase != "" || req.ModerationOutcome != "" ||
		req.TargetID != "" || req.Reason != "" || req.DurationMS != 0 || req.PurgeLimit != 0 || len(req.Value) != 0 {
		return false
	}
	if req.Operation == "sorted-set-write" {
		if req.IdempotencyKey == "" || req.Limit != 0 || req.MinScore != nil || req.MaxScore != nil {
			return false
		}
		switch req.DataTypeAction {
		case "add":
			return req.Member != "" && req.Score != nil
		case "remove":
			return req.Member != "" && req.Score == nil
		default:
			return false
		}
	}
	if req.IdempotencyKey != "" || req.Score != nil {
		return false
	}
	switch req.DataTypeAction {
	case "score":
		return req.Member != "" && req.MinScore == nil && req.MaxScore == nil && req.Limit == 0
	case "members":
		return req.Member == "" && req.MinScore == nil && req.MaxScore == nil && req.Limit == 0
	case "range":
		return req.Member == "" && req.Limit >= 1 && req.Limit <= 256 &&
			(req.MinScore == nil || req.MaxScore == nil || *req.MinScore <= *req.MaxScore)
	default:
		return false
	}
}

func (s *Server) handleSortedSet(appID string, req v1.Request, response v1.Response) v1.Response {
	sets, err := datatype.NewSortedSets(s.store)
	if err != nil {
		response.Code, response.Message = "NOT_READY", "sorted-set storage is unavailable"
		return response
	}
	identity := sha256.Sum256([]byte(appID + "\x00" + req.Namespace + "\x00" + req.GuildID + "\x00" + req.Key))
	name := "protocol/" + hex.EncodeToString(identity[:])
	transactionID := sortedSetTransactionID(appID, req)
	switch req.DataTypeAction {
	case "add":
		changed, receipt, err := sets.Add(transactionID, name, req.Member, *req.Score)
		if err != nil {
			return sortedSetError(response, err)
		}
		response.OK = true
		response.SetChanged = &changed
		response.Duplicate = receipt.Duplicate
		response.Receipt = &v1.Receipt{Sequence: receipt.Sequence, Digest: receipt.Digest}
	case "remove":
		changed, receipt, err := sets.Remove(transactionID, name, req.Member)
		if err != nil {
			return sortedSetError(response, err)
		}
		response.OK = true
		response.SetChanged = &changed
		response.Duplicate = receipt.Duplicate
		response.Receipt = &v1.Receipt{Sequence: receipt.Sequence, Digest: receipt.Digest}
	case "score":
		score, exists, err := sets.Score(name, req.Member)
		if err != nil {
			return sortedSetError(response, err)
		}
		response.OK = true
		response.SetExists = &exists
		if exists {
			response.SetScore = &score
		}
	case "members", "range":
		var entries []datatype.SortedSetEntry
		if req.DataTypeAction == "range" {
			entries, err = sets.Range(name, req.MinScore, req.MaxScore, req.Limit)
		} else {
			entries, err = sets.Members(name)
		}
		if err != nil {
			return sortedSetError(response, err)
		}
		result := make([]v1.SortedSetEntry, len(entries))
		for i, entry := range entries {
			result[i] = v1.SortedSetEntry{Member: entry.Member, Score: entry.Score}
		}
		response.SortedSet = &result
		response.OK = true
	}
	return response
}

func sortedSetTransactionID(appID string, req v1.Request) string {
	identity := sha256.Sum256([]byte("nekodb/protocol/sorted-set/idempotency/v1\x00" + appID + "\x00" +
		req.Namespace + "\x00" + req.GuildID + "\x00" + req.IdempotencyKey))
	return "protocol-sorted-set:" + hex.EncodeToString(identity[:])
}

func sortedSetError(response v1.Response, err error) v1.Response {
	switch {
	case errors.Is(err, datatype.ErrInvalidName), errors.Is(err, datatype.ErrInvalidSortedSetMember), errors.Is(err, datatype.ErrInvalidSortedSetRange):
		response.Code, response.Message = "INVALID_REQUEST", "sorted-set request is invalid"
	case errors.Is(err, datatype.ErrSortedSetLimit), errors.Is(err, storage.ErrLimit):
		response.Code, response.Message = "LIMIT_REACHED", "sorted-set limit reached"
	case errors.Is(err, storage.ErrIdempotencyConflict):
		response.Code, response.Message = "IDEMPOTENCY_CONFLICT", "idempotency key was reused with another request"
	case errors.Is(err, storage.ErrOutcomeUnknown):
		response.Code, response.Message = "COMMIT_UNKNOWN", "commit outcome is unknown; retry only with the same idempotency key"
	default:
		response.Code, response.Message = "UNAVAILABLE", "sorted-set operation is unavailable"
	}
	return response
}

func validModerationHistoryRequest(req v1.Request) bool {
	validSelector := req.ModerationCaseNumber == 0 && req.Limit >= 1 && req.Limit <= 20 ||
		req.ModerationCaseNumber > 0 && req.Limit == 0
	return validSelector && req.Command == "" && req.TargetApplicationID == "" && req.Key == "" && req.Slot == "" && req.PresetAction == "" && req.PresetName == "" && len(req.Value) == 0 &&
		namespacePattern.MatchString(req.Namespace) && economyIDPattern.MatchString(req.GuildID) &&
		req.UserID == "" && req.RecipientID == "" && req.ItemID == "" && req.PurchaseReference == "" &&
		req.BankAction == "" && req.LoanAction == "" && req.BountyAction == "" && req.BountyID == "" && req.BountyDescription == "" &&
		req.Amount == 0 && req.IdempotencyKey == "" && req.ModerationPhase == "" &&
		req.ModerationAction == "" && req.ModerationOutcome == "" && req.ActorID == "" && req.TargetID == "" && req.Reason == "" && req.DurationMS == 0 && req.PurgeLimit == 0 &&
		req.CareerAction == "" && req.CareerCode == "" && req.CareerActivity == ""
}

func validAutoModRequest(req v1.Request) bool {
	if req.Command != "" || req.TargetApplicationID != "" || req.Key != "" || req.UserID != "" || req.RecipientID != "" ||
		req.ItemID != "" || req.Slot != "" || req.PresetAction != "" || req.PresetName != "" || req.PurchaseReference != "" ||
		req.BankAction != "" || req.LoanAction != "" || req.BountyAction != "" || req.BountyID != "" || req.BountyDescription != "" || req.Amount != 0 || req.Score != nil || req.MinScore != nil || req.MaxScore != nil ||
		req.DataTypeAction != "" || req.Member != "" || req.ModerationAction != "" || req.ModerationPhase != "" ||
		req.ModerationOutcome != "" || req.ModmailAction != "" || req.ModmailMessageID != "" || req.ModmailDirection != "" ||
		req.SuggestionAction != "" || req.SuggestionMessageID != "" || req.SuggestionDelivery != nil || req.SuggestionClaimID != "" || req.SuggestionDiscordMessageID != "" ||
		req.ModmailContent != "" || req.ModmailGeneration != 0 || req.ModmailCursor != "" ||
		req.TransformationAction != "" || req.TargetID != "" || req.Reason != "" || req.DurationMS != 0 || req.PurgeLimit != 0 || len(req.Value) != 0 ||
		!namespacePattern.MatchString(req.Namespace) || !economyIDPattern.MatchString(req.GuildID) {
		return false
	}
	switch req.AutoModAction {
	case "get-config":
		return req.AutoModConfig == nil && req.AutoModEvent == nil && req.ExpectedVersion == 0 && req.IdempotencyKey == "" && req.Limit == 0
	case "set-config":
		return req.AutoModConfig != nil && req.AutoModEvent == nil && req.AutoModConfig.GuildID == req.GuildID &&
			req.IdempotencyKey != "" && req.Limit == 0
	case "record-detection":
		return req.AutoModConfig == nil && req.AutoModEvent != nil && req.AutoModEvent.GuildID == req.GuildID &&
			req.ExpectedVersion == 0 && req.IdempotencyKey == "" && req.Limit == 0
	case "history":
		return req.AutoModConfig == nil && req.AutoModEvent == nil && req.ExpectedVersion == 0 && req.IdempotencyKey == "" && req.Limit >= 1 && req.Limit <= 20
	default:
		return false
	}
}

func autoModConfigFromProtocol(config v1.AutoModConfig) moderation.AutoModConfig {
	rules := make([]moderation.AutoModRule, len(config.Rules))
	for i, rule := range config.Rules {
		rules[i] = moderation.AutoModRule{ID: moderation.AutoModRuleID(rule.ID), Enabled: rule.Enabled,
			Threshold: rule.Threshold, WindowMS: rule.WindowMS}
	}
	return moderation.AutoModConfig{GuildID: config.GuildID, Version: config.Version, Enabled: config.Enabled, Rules: rules, Updated: config.Updated}
}

func autoModConfigToProtocol(config moderation.AutoModConfig) *v1.AutoModConfig {
	rules := make([]v1.AutoModRule, len(config.Rules))
	for i, rule := range config.Rules {
		rules[i] = v1.AutoModRule{ID: string(rule.ID), Enabled: rule.Enabled, Threshold: rule.Threshold, WindowMS: rule.WindowMS}
	}
	return &v1.AutoModConfig{GuildID: config.GuildID, Version: config.Version, Enabled: config.Enabled, Rules: rules, Updated: config.Updated}
}

func autoModEventFromProtocol(event v1.AutoModEvent) moderation.AutoModEvent {
	return moderation.AutoModEvent{GuildID: event.GuildID, Ordinal: event.Ordinal, MessageID: event.MessageID,
		ChannelID: event.ChannelID, UserID: event.UserID, RuleID: moderation.AutoModRuleID(event.RuleID), ObservedAt: event.ObservedAt}
}

func autoModEventToProtocol(event moderation.AutoModEvent) v1.AutoModEvent {
	return v1.AutoModEvent{GuildID: event.GuildID, Ordinal: event.Ordinal, MessageID: event.MessageID,
		ChannelID: event.ChannelID, UserID: event.UserID, RuleID: string(event.RuleID), ObservedAt: event.ObservedAt}
}

func validDataRequest(req v1.Request) bool {
	return req.Command == "" && req.TargetApplicationID == "" && req.ItemID == "" && req.Slot == "" && req.PresetAction == "" && req.PresetName == "" && namespacePattern.MatchString(req.Namespace) && keyPattern.MatchString(req.Key) && req.GuildID == "" &&
		req.UserID == "" && req.RecipientID == "" && req.Amount == 0
}

func validEconomyRequest(req v1.Request) bool {
	return req.Command == "" && req.TargetApplicationID == "" && req.ItemID == "" && req.Slot == "" && req.PresetAction == "" && req.PresetName == "" && namespacePattern.MatchString(req.Namespace) && req.Key == "" &&
		economyIDPattern.MatchString(req.GuildID) && economyIDPattern.MatchString(req.UserID) &&
		req.RecipientID == "" && req.Amount == 0
}

func validEconomyAdjustmentRequest(req v1.Request) bool {
	return req.Command == "" && req.TargetApplicationID == "" && req.Key == "" && req.RecipientID == "" && req.ItemID == "" &&
		req.Slot == "" && req.PresetAction == "" && req.PresetName == "" && req.BankAction == "" && req.LoanAction == "" && req.BountyAction == "" && req.BountyID == "" && req.BountyDescription == "" && req.TransformationAction == "" &&
		req.DataTypeAction == "" && req.Member == "" && req.PurchaseReference == "" && req.Limit == 0 && req.Score == nil &&
		req.MinScore == nil && req.MaxScore == nil && req.ModerationAction == "" && req.ModerationPhase == "" && req.ModerationOutcome == "" &&
		req.AutoModAction == "" && req.AutoModConfig == nil && req.AutoModEvent == nil && req.ModmailAction == "" && req.ModmailMessageID == "" &&
		req.ModmailDirection == "" && req.ModmailContent == "" && req.ModmailGeneration == 0 && req.ModmailCursor == "" &&
		req.ModmailDelivery == nil && req.ModmailClaimID == "" && req.ModmailChannelID == "" && req.ModmailChannelMessageID == "" &&
		req.SuggestionAction == "" && req.SuggestionMessageID == "" && req.SuggestionDelivery == nil && req.SuggestionClaimID == "" && req.SuggestionDiscordMessageID == "" &&
		req.TargetID == "" && req.DurationMS == 0 && req.PurgeLimit == 0 && len(req.Value) == 0 &&
		namespacePattern.MatchString(req.Namespace) && economyIDPattern.MatchString(req.GuildID) && economyIDPattern.MatchString(req.UserID) &&
		economyIDPattern.MatchString(req.ActorID) && req.Amount != 0 && len(req.Reason) <= 256 && strings.TrimSpace(req.Reason) == req.Reason &&
		req.Reason != "" && req.IdempotencyKey != ""
}

func validEconomyHistoryRequest(req v1.Request) bool {
	return req.Command == "" && req.TargetApplicationID == "" && req.ItemID == "" && req.Slot == "" &&
		req.PresetAction == "" && req.PresetName == "" && req.BankAction == "" && req.LoanAction == "" && req.BountyAction == "" && req.BountyID == "" && req.BountyDescription == "" && req.PurchaseReference == "" &&
		namespacePattern.MatchString(req.Namespace) && economyIDPattern.MatchString(req.GuildID) &&
		economyIDPattern.MatchString(req.UserID) && req.RecipientID == "" && req.Amount == 0 &&
		req.Limit >= 1 && req.Limit <= 19 && req.IdempotencyKey == "" && len(req.Key) <= 256 &&
		len(req.Value) == 0 && req.ModerationAction == "" && req.ModerationPhase == "" &&
		req.ModerationOutcome == "" && req.TargetID == "" && req.Reason == "" && req.DurationMS == 0 && req.PurgeLimit == 0
}

func validEconomyTransferRequest(req v1.Request) bool {
	return req.Command == "" && req.TargetApplicationID == "" && req.ItemID == "" && req.Slot == "" && req.PresetAction == "" && req.PresetName == "" && namespacePattern.MatchString(req.Namespace) && req.Key == "" &&
		economyIDPattern.MatchString(req.GuildID) && economyIDPattern.MatchString(req.UserID) &&
		economyIDPattern.MatchString(req.RecipientID) && req.UserID != req.RecipientID &&
		req.Amount > 0 && req.IdempotencyKey != ""
}

func validCommandRegistration(req v1.Request) bool {
	return appIDPattern.MatchString(req.TargetApplicationID) && namespacePattern.MatchString(req.Namespace) && commandNamePattern.MatchString(req.Command) &&
		req.MiningRigAction == "" && req.PrestigeAction == "" && req.AchievementAction == "" && req.AchievementID == "" && req.ReminderAction == "" && req.ReminderID == "" && req.ReminderText == "" && req.ReminderDueAt == nil && req.ReminderClaimID == "" && req.ReminderLimit == 0 &&
		req.ResponseLocale == "" && req.TransformationAction == "" && req.SocialAction == "" && req.RelationshipAction == "" && req.CareerAction == "" && req.CareerCode == "" && req.CareerActivity == "" && req.StockAction == "" && req.CryptoAction == "" &&
		req.BountyAction == "" && req.BountyID == "" && req.BountyDescription == "" &&
		req.ItemID == "" && req.Slot == "" && req.PresetAction == "" && req.PresetName == "" && req.Key == "" && req.GuildID == "" && req.UserID == "" && req.RecipientID == "" && req.Amount == 0 &&
		req.ModerationAction == "" && req.TargetID == "" && req.Reason == "" && req.DurationMS == 0 && req.PurgeLimit == 0 &&
		req.ModerationPhase == "" && req.ModerationOutcome == "" && req.ModmailDelivery == nil && req.ModmailClaimID == "" &&
		req.SuggestionAction == "" && req.SuggestionMessageID == "" && req.SuggestionDelivery == nil && req.SuggestionClaimID == "" && req.SuggestionDiscordMessageID == "" &&
		req.ModmailChannelID == "" && req.ModmailChannelMessageID == "" && req.ModmailMessageID == "" && req.ModmailDirection == "" &&
		req.ModmailContent == "" && req.ModmailGeneration == 0 && req.ModmailCursor == "" &&
		req.BankAction == "" && req.LoanAction == "" && req.IdempotencyKey == "" && len(req.Value) > 0 && len(req.Value) <= 8<<10
}

func validCommandExecution(req v1.Request) bool {
	validModerationPhase := req.ModerationPhase == "" || req.ModerationPhase == "begin" || req.ModerationPhase == "complete" || req.ModerationPhase == "reconcile"
	validModerationOutcome := req.ModerationOutcome == "" || req.ModerationOutcome == "succeeded" ||
		req.ModerationOutcome == "failed" || req.ModerationOutcome == "unknown"
	validModerationCaseNumber := req.ModerationPhase == "reconcile" && req.ModerationCaseNumber > 0 ||
		req.ModerationPhase != "reconcile" && req.ModerationCaseNumber == 0
	validSocialAction := req.SocialAction == "" || req.SocialAction == "opt-in" || req.SocialAction == "opt-out" ||
		social.SupportedAction(req.SocialAction)
	validRelationshipAction := req.RelationshipAction == "" || req.RelationshipAction == "get" || req.RelationshipAction == "propose" ||
		req.RelationshipAction == "accept" || req.RelationshipAction == "decline" || req.RelationshipAction == "cancel" || req.RelationshipAction == "divorce"
	return req.TargetApplicationID == "" && (req.ItemID == "" || productIDPattern.MatchString(req.ItemID)) && len(req.Slot) <= 16 && len(req.PresetAction) <= 8 && len(req.PresetName) <= 24 && len(req.TransformationAction) <= 8 && namespacePattern.MatchString(req.Namespace) && commandNamePattern.MatchString(req.Command) && req.Key == "" && len(req.Value) == 0 &&
		(req.StockAction == "" || req.StockAction == "quote" || req.StockAction == "portfolio" || req.StockAction == "buy" || req.StockAction == "sell" || req.StockAction == "dividend") &&
		(req.CryptoAction == "" || req.CryptoAction == "market" || req.CryptoAction == "wallet" || req.CryptoAction == "buy" || req.CryptoAction == "sell") &&
		(req.LoanAction == "" || req.LoanAction == "status" || req.LoanAction == "borrow" || req.LoanAction == "repay") &&
		(req.BountyAction == "" || req.BountyAction == "list" || req.BountyAction == "status" || req.BountyAction == "create" ||
			req.BountyAction == "claim" || req.BountyAction == "approve" || req.BountyAction == "decline" || req.BountyAction == "cancel") &&
		len(req.BountyID) <= 16 && len(req.BountyDescription) <= 1024 &&
		(req.GiveawayAction == "" || req.GiveawayAction == "list" || req.GiveawayAction == "status" || req.GiveawayAction == "create" || req.GiveawayAction == "enter" || req.GiveawayAction == "end" || req.GiveawayAction == "cancel") &&
		len(req.GiveawayID) <= 16 && len(req.GiveawayTitle) <= 160 &&
		(req.UpgradeAction == "" || req.UpgradeAction == "status" || req.UpgradeAction == "buy") &&
		(req.CompanyAction == "" || req.CompanyAction == "catalog" || req.CompanyAction == "status" || req.CompanyAction == "found" || req.CompanyAction == "rename" || req.CompanyAction == "collect" || req.CompanyAction == "upgrade") &&
		len(req.CompanyName) <= 256 && len(req.CompanyID) <= 32 && (req.CompanyID == "" || productIDPattern.MatchString(req.CompanyID)) &&
		len(req.PropertyID) <= 32 && (req.PropertyID == "" || productIDPattern.MatchString(req.PropertyID)) &&
		(req.PropertyAction == "" || req.PropertyAction == "status" || req.PropertyAction == "catalog" || req.PropertyAction == "buy" || req.PropertyAction == "collect") &&
		(req.MiningRigAction == "" || req.MiningRigAction == "status" || req.MiningRigAction == "build" || req.MiningRigAction == "power" || req.MiningRigAction == "collect") &&
		(req.PrestigeAction == "" || req.PrestigeAction == "claim") &&
		(req.AchievementAction == "" || req.AchievementAction == "list" || req.AchievementAction == "claim") &&
		(req.AchievementID == "" || productIDPattern.MatchString(req.AchievementID)) &&
		len(req.PurchaseReference) <= 64 && len(req.ResponseContext) <= 32 && len(req.ResponseLocale) <= 35 &&
		economyIDPattern.MatchString(req.GuildID) && economyIDPattern.MatchString(req.UserID) &&
		validModerationPhase && validModerationOutcome && validModerationCaseNumber && len(req.BankAction) <= 8 && len(req.LoanAction) <= 8 &&
		len(req.BountyAction) <= 8 && len(req.ModerationAction) <= 32 && len(req.TargetID) <= 64 &&
		len(req.Reason) <= 512 && req.DurationMS >= 0 && req.DurationMS <= int64((28*24*time.Hour)/time.Millisecond) && req.PurgeLimit >= 0 && req.PurgeLimit <= 100 &&
		validSocialAction && validRelationshipAction && len(req.CareerAction) <= 16 && len(req.CareerCode) <= 24 && len(req.CareerActivity) <= 24 &&
		validReminderCommandFields(req) &&
		(req.ModmailAction == "" || req.ModmailAction == "get" || req.ModmailAction == "receive" || req.ModmailAction == "assign" ||
			req.ModmailAction == "release" || req.ModmailAction == "close" || req.ModmailAction == "reopen" || req.ModmailAction == "append" ||
			req.ModmailAction == "read" || req.ModmailAction == "prune" || req.ModmailAction == "enqueue" || req.ModmailAction == "claim" ||
			req.ModmailAction == "delivered" || req.ModmailAction == "unknown" || req.ModmailAction == "recover") &&
		(req.SuggestionAction == "" || req.Command == "suggestion-outbox" && (req.SuggestionAction == "get" || req.SuggestionAction == "enqueue" || req.SuggestionAction == "claim" || req.SuggestionAction == "delivered" || req.SuggestionAction == "unknown" || req.SuggestionAction == "release" || req.SuggestionAction == "recover" || req.SuggestionAction == "prune")) &&
		((req.ModerationPhase != "complete" && req.ModerationPhase != "reconcile") || req.ModerationOutcome != "") &&
		((req.ModerationPhase == "complete" || req.ModerationPhase == "reconcile") || req.ModerationOutcome == "") &&
		(req.ModerationPhase != "reconcile" || ((req.ModerationOutcome == "succeeded" || req.ModerationOutcome == "failed") &&
			req.ModerationAction == "" && req.TargetID == "" && req.DurationMS == 0 && req.PurgeLimit == 0 && req.Reason != ""))
}

func validReminderCommandFields(req v1.Request) bool {
	if req.ReminderAction == "" {
		return req.ReminderID == "" && req.ReminderText == "" && req.ReminderDueAt == nil && req.ReminderClaimID == "" && req.ReminderLimit == 0
	}
	if req.Command != "reminder" || (req.ReminderDueAt != nil && req.ReminderDueAt.IsZero()) {
		return false
	}
	switch req.ReminderAction {
	case "create", "list", "cancel", "claim", "delivered", "unknown", "release", "recover", "prune":
		return true
	default:
		return false
	}
}

func commandTransformations(values []v1.TransformationVariant) []command.TransformationVariant {
	if len(values) == 0 {
		return nil
	}
	result := make([]command.TransformationVariant, len(values))
	for i, value := range values {
		result[i] = command.TransformationVariant{ID: value.ID, Name: value.Name, Ears: value.Ears, Tail: value.Tail, Outfit: value.Outfit}
	}
	return result
}

func commandSlotSymbols(values []v1.SlotSymbol) []economy.SlotSymbol {
	if len(values) == 0 {
		return nil
	}
	result := make([]economy.SlotSymbol, len(values))
	for i, value := range values {
		result[i] = economy.SlotSymbol{ID: value.ID, Name: value.Name, Weight: value.Weight, PayoutMultiplier: value.PayoutMultiplier}
	}
	return result
}

func commandCrateOutcomes(values []v1.CrateOutcome) []economy.CrateOutcome {
	if values == nil {
		return nil
	}
	result := make([]economy.CrateOutcome, len(values))
	for i, value := range values {
		result[i] = economy.CrateOutcome{ID: value.ID, Name: value.Name, Count: value.Count, Weight: value.Weight}
	}
	return result
}

func commandCareers(values []v1.CareerTrack) []command.CareerTrack {
	if len(values) == 0 {
		return nil
	}
	result := make([]command.CareerTrack, len(values))
	for i, track := range values {
		result[i] = command.CareerTrack{Code: track.Code, Name: track.Name, Actions: make([]command.CareerAction, len(track.Actions))}
		for j, action := range track.Actions {
			prerequisites := make([]command.CareerPrerequisite, len(action.Prerequisites))
			for k, prerequisite := range action.Prerequisites {
				prerequisites[k] = command.CareerPrerequisite{CareerCode: prerequisite.CareerCode, ActionCode: prerequisite.ActionCode}
			}
			result[i].Actions[j] = command.CareerAction{Code: action.Code, Name: action.Name,
				Experience: action.Experience, Reward: action.Reward, CooldownMS: action.CooldownMS,
				RequiredLevel: action.RequiredLevel, RequiredItemID: action.RequiredItemID, Prerequisites: prerequisites}
		}
	}
	return result
}

func careerProfileToProtocol(profile *economy.CareerProfile) *v1.CareerProfile {
	if profile == nil {
		return nil
	}
	result := &v1.CareerProfile{GuildID: profile.GuildID, UserID: profile.UserID, SelectedCode: profile.SelectedCode,
		SelectedAt: profile.SelectedAt, SwitchReadyAt: profile.SwitchReadyAt, Careers: make([]v1.CareerProgress, len(profile.Careers))}
	for i, track := range profile.Careers {
		result.Careers[i] = v1.CareerProgress{Code: track.Code, Name: track.Name, Experience: track.Experience,
			Level: track.Level, Selected: track.Selected, Actions: make([]v1.CareerActionProgress, len(track.Actions))}
		for j, action := range track.Actions {
			prerequisites := make([]v1.CareerPrerequisite, len(action.Prerequisites))
			for k, prerequisite := range action.Prerequisites {
				prerequisites[k] = v1.CareerPrerequisite{CareerCode: prerequisite.CareerCode, ActionCode: prerequisite.ActionCode}
			}
			missingPrerequisites := make([]v1.CareerPrerequisite, len(action.MissingPrerequisites))
			for k, prerequisite := range action.MissingPrerequisites {
				missingPrerequisites[k] = v1.CareerPrerequisite{CareerCode: prerequisite.CareerCode, ActionCode: prerequisite.ActionCode}
			}
			result.Careers[i].Actions[j] = v1.CareerActionProgress{Code: action.Code, Name: action.Name,
				Experience: action.Experience, Reward: action.Reward, RequiredLevel: action.RequiredLevel,
				RequiredItemID: action.RequiredItemID, Prerequisites: prerequisites, MissingPrerequisites: missingPrerequisites,
				PrerequisitesMet: action.PrerequisitesMet, ItemEquipped: action.ItemEquipped, Unlocked: action.Unlocked,
				CooldownMS:          action.Cooldown.Milliseconds(),
				CooldownRemainingMS: action.CooldownRemaining.Milliseconds(), Available: action.Available}
		}
	}
	return result
}

func modmailDeliveryFromProtocol(value *v1.ModmailDeliveryMessage) *modmail.DeliveryMessage {
	if value == nil {
		return nil
	}
	attachments := make([]modmail.DeliveryAttachment, len(value.Attachments))
	for i, attachment := range value.Attachments {
		attachments[i] = modmail.DeliveryAttachment{Name: attachment.Name, URL: attachment.URL}
	}
	return &modmail.DeliveryMessage{GuildID: value.GuildID, MessageID: value.MessageID, MemberID: value.MemberID,
		Username: value.Username, Content: value.Content, Timestamp: value.Timestamp, Attachments: attachments}
}

func modmailDeliveryItemToProtocol(value modmail.DeliveryItem) *v1.ModmailDeliveryItem {
	attachments := make([]v1.ModmailDeliveryAttachment, len(value.Message.Attachments))
	for i, attachment := range value.Message.Attachments {
		attachments[i] = v1.ModmailDeliveryAttachment{Name: attachment.Name, URL: attachment.URL}
	}
	return &v1.ModmailDeliveryItem{Message: v1.ModmailDeliveryMessage{GuildID: value.Message.GuildID,
		MessageID: value.Message.MessageID, MemberID: value.Message.MemberID, Username: value.Message.Username,
		Content: value.Message.Content, Timestamp: value.Message.Timestamp, Attachments: attachments},
		State: value.State, ContentDigest: value.ContentDigest, EnqueuedAt: value.EnqueuedAt, ExpiresAt: value.ExpiresAt,
		ClaimID: value.ClaimID, ClaimUntil: value.ClaimUntil, ChannelID: value.ChannelID,
		ChannelMessageID: value.ChannelMessageID, DeliveredAt: value.DeliveredAt}
}

func suggestionDeliveryFromProtocol(value *v1.SuggestionDeliveryMessage) *suggestion.Message {
	if value == nil {
		return nil
	}
	return &suggestion.Message{GuildID: value.GuildID, RequestID: value.RequestID, UserID: value.UserID,
		ChannelID: value.ChannelID, Content: value.Content, CreatedAt: value.CreatedAt}
}

func suggestionDeliveryItemToProtocol(value suggestion.Item) *v1.SuggestionDeliveryItem {
	return &v1.SuggestionDeliveryItem{Message: v1.SuggestionDeliveryMessage{GuildID: value.Message.GuildID,
		RequestID: value.Message.RequestID, UserID: value.Message.UserID, ChannelID: value.Message.ChannelID,
		Content: value.Message.Content, CreatedAt: value.Message.CreatedAt}, State: value.State, Digest: value.Digest,
		CreatedAt: value.CreatedAt, ExpiresAt: value.ExpiresAt, ClaimID: value.ClaimID, ClaimUntil: value.ClaimUntil,
		DiscordMessageID: value.DiscordMessageID, DeliveredAt: value.DeliveredAt}
}

func reminderItemToProtocol(value reminder.Item) *v1.ReminderItem {
	return &v1.ReminderItem{GuildID: value.GuildID, UserID: value.UserID, ID: value.ID, Text: value.Text,
		PayloadDigest: value.PayloadDigest, DueAt: value.DueAt, CreatedAt: value.CreatedAt, ExpiresAt: value.ExpiresAt,
		State: value.State, ClaimID: value.ClaimID, ClaimUntil: value.ClaimUntil, DeliveredAt: value.DeliveredAt}
}

func commandPersonaResponseVariants(values []v1.PersonaResponseVariant) []command.PersonaResponseVariant {
	if len(values) == 0 {
		return nil
	}
	result := make([]command.PersonaResponseVariant, len(values))
	for i, value := range values {
		result[i] = command.PersonaResponseVariant{ID: value.ID, Context: value.Context, Locale: value.Locale, Text: value.Text, Weight: value.Weight}
	}
	return result
}

func commandProducts(products []v1.CatalogProduct) []command.Product {
	if len(products) == 0 {
		return nil
	}
	result := make([]command.Product, len(products))
	for i, product := range products {
		var pricing *economy.PriceRule
		if product.Pricing != nil {
			pricing = &economy.PriceRule{Step: product.Pricing.Step, Floor: product.Pricing.Floor, Ceiling: product.Pricing.Ceiling}
		}
		result[i] = command.Product{ID: product.ID, Name: product.Name, Price: product.Price, Pricing: pricing, StockLimit: product.StockLimit,
			CollectionID: product.CollectionID, Slot: product.Slot, Category: product.Category, NailDesign: product.NailDesign,
			PreviewURL: product.PreviewURL, RotationWeight: product.RotationWeight}
	}
	return result
}

func commandStockAssets(assets []v1.StockDefinition) []economy.StockDefinition {
	if assets == nil {
		return nil
	}
	result := make([]economy.StockDefinition, len(assets))
	for i, asset := range assets {
		result[i] = economy.StockDefinition{ID: asset.ID, Name: asset.Name, InitialPrice: asset.InitialPrice,
			MinimumPrice: asset.MinimumPrice, MaximumPrice: asset.MaximumPrice, MaxDailyMoveBPS: asset.MaxDailyMoveBPS,
			DividendBPS: asset.DividendBPS}
	}
	return result
}

func commandCryptoAssets(assets []v1.CryptoDefinition) []economy.CryptoDefinition {
	if assets == nil {
		return nil
	}
	result := make([]economy.CryptoDefinition, len(assets))
	for i, asset := range assets {
		result[i] = economy.CryptoDefinition{ID: asset.ID, Name: asset.Name, PriceNekoCoins: asset.PriceNekoCoins}
	}
	return result
}

func commandPropertyAssets(assets []v1.PropertyAssetDefinition) []economy.PropertyAssetDefinition {
	if len(assets) == 0 {
		return nil
	}
	result := make([]economy.PropertyAssetDefinition, 0, len(assets))
	for _, asset := range assets {
		result = append(result, economy.PropertyAssetDefinition{ID: asset.ID, Name: asset.Name,
			PurchaseCost: asset.PurchaseCost, DailyIncome: asset.DailyIncome})
	}
	return result
}

func commandCompanyAssets(assets []v1.CompanyAssetDefinition) []economy.CompanyAssetDefinition {
	if assets == nil {
		return nil
	}
	result := make([]economy.CompanyAssetDefinition, 0, len(assets))
	for _, asset := range assets {
		result = append(result, economy.CompanyAssetDefinition{ID: asset.ID, Name: asset.Name,
			FoundingCost: asset.FoundingCost, DailyRevenue: asset.DailyRevenue, UpgradeBaseCost: asset.UpgradeBaseCost,
			UpgradeCostStep: asset.UpgradeCostStep, RevenuePerLevel: asset.RevenuePerLevel, MaxLevel: asset.MaxLevel})
	}
	return result
}

func commandAchievementDefinitions(definitions []v1.AchievementDefinition) []economy.AchievementDefinition {
	if definitions == nil {
		return nil
	}
	result := make([]economy.AchievementDefinition, len(definitions))
	for index, definition := range definitions {
		result[index] = economy.AchievementDefinition{ID: definition.ID, Name: definition.Name,
			RequiredExperience: definition.RequiredExperience, RequiredDailyStreak: definition.RequiredDailyStreak,
			RequiredWalletBalance: definition.RequiredWalletBalance, RequiredLevel: definition.RequiredLevel,
			RewardNekoCoins: definition.RewardNekoCoins}
	}
	return result
}

func stockMarketToProtocol(value *economy.StockResult) *v1.StockMarketResult {
	if value == nil {
		return nil
	}
	result := &v1.StockMarketResult{Action: value.Action, GuildID: value.GuildID, UserID: value.UserID,
		AssetID: value.AssetID, Shares: value.Shares, UnitPrice: value.UnitPrice, Total: value.Total,
		Balance: value.Balance, Position: value.Position, Dividend: value.Dividend, DividendDay: value.DividendDay, TransactedAt: value.TransactedAt,
		DefinitionVersion: value.DefinitionVersion}
	if value.Quotes != nil {
		result.Quotes = make([]v1.StockQuote, len(value.Quotes))
		for i, quote := range value.Quotes {
			result.Quotes[i] = v1.StockQuote{AssetID: quote.AssetID, Name: quote.Name, Price: quote.Price,
				AsOf: quote.AsOf, Change: quote.Change, GuildID: quote.GuildID}
		}
	}
	if value.Portfolio != nil {
		result.Portfolio = make([]v1.StockPosition, len(value.Portfolio))
		for i, position := range value.Portfolio {
			result.Portfolio[i] = v1.StockPosition{AssetID: position.AssetID, Name: position.Name, Shares: position.Shares}
		}
	}
	return result
}

func cryptoMarketToProtocol(value *economy.CryptoResult) *v1.CryptoMarketResult {
	if value == nil {
		return nil
	}
	result := &v1.CryptoMarketResult{Action: value.Action, GuildID: value.GuildID, UserID: value.UserID,
		AssetID: value.AssetID, Units: value.Units, UnitPrice: value.UnitPrice, Total: value.Total,
		NekoCoinBalance: value.NekoCoinBalance, Holding: value.Holding, TransactedAt: value.TransactedAt,
		DefinitionVersion: value.DefinitionVersion}
	if value.Holdings != nil {
		result.Holdings = make([]v1.CryptoHolding, len(value.Holdings))
		for i, holding := range value.Holdings {
			result.Holdings[i] = v1.CryptoHolding{AssetID: holding.AssetID, Name: holding.Name, Units: holding.Units}
		}
	}
	if value.Quotes != nil {
		result.Quotes = make([]v1.CryptoQuote, len(value.Quotes))
		for i, quote := range value.Quotes {
			result.Quotes[i] = v1.CryptoQuote{AssetID: quote.AssetID, Name: quote.Name, PriceNekoCoins: quote.PriceNekoCoins}
		}
	}
	return result
}

func bountyResultToProtocol(value economy.BountyResult) v1.BountyResult {
	return v1.BountyResult{Action: value.Action, GuildID: value.GuildID, BountyID: value.BountyID,
		CreatorID: value.CreatorID, ClaimantID: value.ClaimantID, Description: value.Description, State: value.State,
		Reward: value.Reward, WalletBalance: value.WalletBalance, UpdatedAt: value.UpdatedAt,
		DefinitionVersion: value.DefinitionVersion}
}

func giveawayResultToProtocol(value economy.GiveawayResult) v1.GiveawayResult {
	return v1.GiveawayResult{Action: value.Action, GuildID: value.GuildID, GiveawayID: value.GiveawayID,
		CreatorID: value.CreatorID, Title: value.Title, State: value.State, Reward: value.Reward,
		Participants: value.Participants, WinnerID: value.WinnerID, WalletBalance: value.WalletBalance,
		UpdatedAt: value.UpdatedAt, DefinitionVersion: value.DefinitionVersion}
}

func commandRotation(rotation *v1.CatalogRotation) *command.CatalogRotation {
	if rotation == nil {
		return nil
	}
	return &command.CatalogRotation{IntervalMS: rotation.IntervalMS, Count: rotation.Count}
}

func commandCalendar(calendar *v1.FashionCalendar) *command.FashionCalendar {
	if calendar == nil {
		return nil
	}
	result := &command.FashionCalendar{TimeZone: calendar.TimeZone, Region: calendar.Region,
		DefaultCollection: calendar.DefaultCollection, Seasons: make([]command.SeasonRange, len(calendar.Seasons)),
		Segments: make([]command.DaySegment, len(calendar.Segments)), Events: make([]command.CalendarEvent, len(calendar.Events)),
		Rules: make([]command.CollectionRule, len(calendar.Rules)), Guilds: make([]command.GuildCalendarSettings, len(calendar.Guilds))}
	for i, guild := range calendar.Guilds {
		result.Guilds[i] = command.GuildCalendarSettings{GuildID: guild.GuildID, TimeZone: guild.TimeZone,
			Region: guild.Region, DefaultCollection: guild.DefaultCollection}
	}
	for i, season := range calendar.Seasons {
		result.Seasons[i] = command.SeasonRange{Name: season.Name, StartDate: season.StartDate, EndDate: season.EndDate}
	}
	for i, segment := range calendar.Segments {
		result.Segments[i] = command.DaySegment{Name: segment.Name, StartTime: segment.StartTime, EndTime: segment.EndTime, Priority: segment.Priority}
	}
	for i, event := range calendar.Events {
		result.Events[i] = command.CalendarEvent{ID: event.ID, Name: event.Name, Date: event.Date, Region: event.Region}
	}
	for i, rule := range calendar.Rules {
		var weekday *int
		if rule.Weekday != nil {
			value := *rule.Weekday
			weekday = &value
		}
		result.Rules[i] = command.CollectionRule{GuildID: rule.GuildID, CollectionID: rule.CollectionID, Name: rule.Name, Priority: rule.Priority,
			Season: rule.Season, Weekday: weekday, Segment: rule.Segment, EventID: rule.EventID}
	}
	return result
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
