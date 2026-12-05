package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/command"
	"github.com/Reina-Kousaka1/NekoDB/internal/pki"
	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
	nekodbserver "github.com/Reina-Kousaka1/NekoDB/server"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

type clientCountingListener struct {
	net.Listener
	accepted atomic.Int64
}

func (l *clientCountingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.accepted.Add(1)
	}
	return conn, err
}

func TestOfficialClientTimeoutClosesMTLSConnectionAndReconnects(t *testing.T) {
	root := t.TempDir()
	caCert := filepath.Join(root, "ca.crt")
	caKey := filepath.Join(root, "ca.key")
	serverCert := filepath.Join(root, "server.crt")
	serverKey := filepath.Join(root, "server.key")
	clientCert := filepath.Join(root, "client.crt")
	clientKey := filepath.Join(root, "client.key")
	now := time.Now().UTC()
	if _, err := pki.GenerateAuthority(caCert, caKey, now); err != nil {
		t.Fatal("generate synthetic CA:", err)
	}
	if _, err := pki.IssueServer(caCert, caKey, "nekodb.test", serverCert, serverKey, 2*time.Hour, now); err != nil {
		t.Fatal("issue synthetic server identity:", err)
	}
	if _, err := pki.IssueClient(caCert, caKey, "timeout-test", clientCert, clientKey, 2*time.Hour, now); err != nil {
		t.Fatal("issue synthetic client identity:", err)
	}
	certificate, err := tls.LoadX509KeyPair(serverCert, serverKey)
	if err != nil {
		t.Fatal("load synthetic server identity:", err)
	}
	caPEM, err := os.ReadFile(caCert)
	if err != nil {
		t.Fatal("read synthetic CA certificate:", err)
	}
	clientRoots := x509.NewCertPool()
	if !clientRoots.AppendCertsFromPEM(caPEM) {
		t.Fatal("load synthetic client CA certificate")
	}
	clear(caPEM)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal("listen on loopback:", err)
	}
	defer listener.Close()
	counted := &clientCountingListener{Listener: listener}
	tlsListener := tls.NewListener(counted, &tls.Config{
		MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13,
		Certificates: []tls.Certificate{certificate}, ClientCAs: clientRoots,
		ClientAuth: tls.RequireAndVerifyClientCert, NextProtos: []string{"nekodb/1"},
	})
	firstRequestRead := make(chan struct{})
	serverDone := make(chan error, 1)
	go func() {
		for attempt := 0; attempt < 2; attempt++ {
			conn, err := tlsListener.Accept()
			if err != nil {
				serverDone <- fmt.Errorf("accept TLS request %d: %w", attempt+1, err)
				return
			}
			request, err := v1.ReadRequest(conn)
			if err != nil {
				_ = conn.Close()
				serverDone <- fmt.Errorf("read TLS request %d: %w", attempt+1, err)
				return
			}
			if attempt == 0 {
				close(firstRequestRead)
				var probe [1]byte
				_, _ = conn.Read(probe[:])
				_ = conn.Close()
				continue
			}
			response := v1.Response{Version: v1.Version, RequestID: request.RequestID, OK: true}
			if err := v1.WriteResponse(conn, response); err != nil {
				_ = conn.Close()
				serverDone <- fmt.Errorf("write response after reconnect: %w", err)
				return
			}
			_ = conn.Close()
		}
		serverDone <- nil
	}()

	client, err := New(Config{Address: listener.Addr().String(), ServerName: "nekodb.test", CAFile: caCert,
		ClientCert: clientCert, ClientKey: clientKey, Timeout: 300 * time.Millisecond, MaxIdleConnections: 2})
	if err != nil {
		t.Fatal("create official NekoDB client:", err)
	}
	defer client.Close()
	firstRequest := v1.Request{Version: v1.Version, RequestID: "timeout-first", Operation: "health"}
	if _, err := client.Do(context.Background(), firstRequest); err == nil {
		t.Fatal("request to a non-responding server unexpectedly succeeded")
	}
	select {
	case <-firstRequestRead:
	case <-time.After(2 * time.Second):
		t.Fatal("server did not receive the first authenticated request")
	}
	client.mu.Lock()
	idleAfterTimeout := len(client.idle)
	client.mu.Unlock()
	if idleAfterTimeout != 0 {
		t.Fatalf("timed-out TLS connection returned to pool: idle=%d", idleAfterTimeout)
	}
	if _, err := client.Do(context.Background(), v1.Request{Version: v1.Version, RequestID: "timeout-reconnect", Operation: "health"}); err != nil {
		t.Fatalf("request after timeout did not reconnect: %v", err)
	}
	if accepted := counted.accepted.Load(); accepted != 2 {
		t.Fatalf("timeout and reconnect used %d TCP connections, want 2", accepted)
	}
	if err := <-serverDone; err != nil {
		t.Fatal("synthetic mTLS server:", err)
	}
}

func TestOfficialClientMTLSCommandIdempotencyPoolingAndIdentityReload(t *testing.T) {
	root := t.TempDir()
	caCert := filepath.Join(root, "ca.crt")
	caKey := filepath.Join(root, "ca.key")
	serverCert := filepath.Join(root, "server.crt")
	serverKey := filepath.Join(root, "server.key")
	clientCert := filepath.Join(root, "client.crt")
	clientKey := filepath.Join(root, "client.key")
	rotatedCert := filepath.Join(root, "client-rotated.crt")
	rotatedKey := filepath.Join(root, "client-rotated.key")
	adminCert := filepath.Join(root, "admin.crt")
	adminKey := filepath.Join(root, "admin.key")
	now := time.Now().UTC()
	if _, err := pki.GenerateAuthority(caCert, caKey, now); err != nil {
		t.Fatal("generate synthetic CA:", err)
	}
	if _, err := pki.IssueServer(caCert, caKey, "nekodb.test", serverCert, serverKey, 2*time.Hour, now); err != nil {
		t.Fatal("issue synthetic server identity:", err)
	}
	if _, err := pki.IssueClient(caCert, caKey, "nekotori", clientCert, clientKey, 2*time.Hour, now); err != nil {
		t.Fatal("issue synthetic client identity:", err)
	}
	if _, err := pki.IssueClient(caCert, caKey, "nekotori", rotatedCert, rotatedKey, 2*time.Hour, now); err != nil {
		t.Fatal("issue rotated synthetic client identity:", err)
	}
	if _, err := pki.IssueClient(caCert, caKey, "nekodb-admin", adminCert, adminKey, 2*time.Hour, now); err != nil {
		t.Fatal("issue synthetic admin identity:", err)
	}

	storeKeyID := "client-test-v1"
	masterKey := []byte("0123456789abcdef0123456789abcdef")
	keyring, err := storage.NewKeyring(storeKeyID, map[string][]byte{storeKeyID: masterKey}, "")
	if err != nil {
		t.Fatal("create synthetic keyring:", err)
	}
	store, err := storage.OpenWithKeyring(filepath.Join(root, "store.wal"), keyring)
	if err != nil {
		t.Fatal("open synthetic store:", err)
	}
	if _, err := store.Compact(masterKey); err != nil {
		_ = store.Close()
		t.Fatal("upgrade synthetic store for bounded suggestion receipts:", err)
	}
	commandEngine, err := command.New(store)
	if err != nil {
		_ = store.Close()
		t.Fatal("create command engine:", err)
	}
	if _, err := commandEngine.PutDefinition("nekotori", "nekotori", command.Definition{
		Name: "daily", Version: 1, Kind: command.KindDaily, Enabled: true,
		DailyReward: 100, CooldownMS: int64(24 * time.Hour / time.Millisecond),
	}); err != nil {
		_ = store.Close()
		t.Fatal("configure synthetic daily command:", err)
	}
	if _, err := commandEngine.PutDefinition("nekotori", "nekotori", command.Definition{
		Name: "loan", Version: 1, Kind: command.KindLoan, Enabled: true, LoanLimit: 100, LoanInterestBPS: 500,
	}); err != nil {
		_ = store.Close()
		t.Fatal("configure synthetic loan command:", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = store.Close()
		t.Fatal("listen on loopback:", err)
	}
	counted := &clientCountingListener{Listener: listener}
	serverConfig := nekodbserver.DefaultConfig()
	serverConfig.Address = listener.Addr().String()
	serverConfig.ServerCertFile = serverCert
	serverConfig.ServerKeyFile = serverKey
	serverConfig.ClientCAFile = caCert
	serverConfig.MaxConnections = 8
	serverConfig.RequestsPerMinute = 300
	serverConfig.Principals = map[string]nekodbserver.Principal{
		"nekotori": {Role: nekodbserver.RoleApplication, Namespaces: []string{"nekotori"}, Operations: []string{
			"capabilities", "stats", "metrics", "command-execute", "economy-daily", "economy-balance", "economy-transfer",
			"economy-history", "economy-reconcile",
			"counter-read", "counter-write", "sorted-set-read", "sorted-set-write", "hash-read", "hash-write",
			"set-read", "set-write", "list-read", "list-write", "vector-collection-create", "vector-upsert", "vector-get", "vector-delete", "vector-search",
		}},
		"nekodb-admin": {Role: nekodbserver.RoleAdmin, Namespaces: []string{"nekotori"}, Operations: []string{
			"command-register", "economy-adjust", "economy-balance",
		}, CommandTargets: []string{"nekotori"}},
	}
	runtime, err := nekodbserver.New(serverConfig, store)
	if err != nil {
		_ = listener.Close()
		_ = store.Close()
		t.Fatal("create synthetic NekoDB server:", err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- runtime.Serve(counted) }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := runtime.Shutdown(ctx); err != nil {
			t.Errorf("stop synthetic NekoDB server: %v", err)
		}
		select {
		case err := <-serveDone:
			if err != nil {
				t.Errorf("synthetic NekoDB server returned: %v", err)
			}
		case <-ctx.Done():
			t.Error("synthetic NekoDB server did not stop")
		}
		if err := store.Close(); err != nil {
			t.Errorf("close synthetic NekoDB store: %v", err)
		}
	}()

	client, err := New(Config{Address: listener.Addr().String(), ServerName: "nekodb.test", CAFile: caCert,
		ClientCert: clientCert, ClientKey: clientKey, Timeout: 2 * time.Second, MaxIdleConnections: 2})
	if err != nil {
		t.Fatal("create official NekoDB client:", err)
	}
	defer client.Close()
	admin, err := New(Config{Address: listener.Addr().String(), ServerName: "nekodb.test", CAFile: caCert,
		ClientCert: adminCert, ClientKey: adminKey, Timeout: 2 * time.Second, MaxIdleConnections: 1})
	if err != nil {
		t.Fatal("create synthetic admin client:", err)
	}
	defer admin.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	capabilities, err := client.Capabilities(ctx, "capabilities-1")
	if err != nil || capabilities.ProtocolVersion != 1 || !slices.Contains(capabilities.Operations, "command-execute") ||
		!slices.Contains(capabilities.Operations, "economy-daily") {
		t.Fatalf("authenticated capability discovery=%+v err=%v", capabilities, err)
	}
	for _, operation := range []string{"vector-collection-create", "vector-upsert", "vector-get", "vector-delete", "vector-search"} {
		if !slices.Contains(capabilities.Operations, operation) {
			t.Fatalf("capability discovery omitted explicitly granted vector operation %q", operation)
		}
	}
	stats, err := client.StorageStats(ctx, "stats-1")
	if err != nil || !stats.Ready || stats.MaxWALBytes <= 0 {
		t.Fatalf("authenticated storage stats=%+v err=%v", stats, err)
	}
	metrics, err := client.RuntimeMetrics(ctx, "metrics-1")
	if err != nil || metrics.MaxConnections != serverConfig.MaxConnections || metrics.Goroutines < 1 {
		t.Fatalf("authenticated aggregate metrics=%+v err=%v", metrics, err)
	}
	client.mu.Lock()
	idleConnections := len(client.idle)
	if idleConnections != 1 {
		client.mu.Unlock()
		t.Fatalf("client has %d idle connections before stale-pool test, want 1", idleConnections)
	}
	staleConnection := client.idle[0].conn
	client.mu.Unlock()
	if err := staleConnection.Close(); err != nil {
		t.Fatal("close synthetic pooled connection:", err)
	}
	connectionsBeforeStaleRequest := counted.accepted.Load()
	if _, err := client.Do(ctx, v1.Request{Version: v1.Version, RequestID: "stale-pool-first", Operation: "stats"}); err == nil {
		t.Fatal("request on a closed pooled connection unexpectedly succeeded")
	}
	if accepted := counted.accepted.Load(); accepted != connectionsBeforeStaleRequest {
		t.Fatalf("failed request was automatically replayed on a new connection: accepted=%d before=%d",
			accepted, connectionsBeforeStaleRequest)
	}
	if _, err := client.StorageStats(ctx, "stale-pool-next-request"); err != nil {
		t.Fatalf("the request after a stale pooled connection did not reconnect: %v", err)
	}
	if accepted := counted.accepted.Load(); accepted != connectionsBeforeStaleRequest+1 {
		t.Fatalf("next request opened %d fresh TLS connections, want one", accepted-connectionsBeforeStaleRequest)
	}

	const vectorGuild = "111111111111111111"
	collection, duplicate, _, err := client.CreateVectorCollection(ctx, "nekotori", vectorGuild, "embeddings", 2,
		"vector-create-1", "vector-create-idem")
	if err != nil || duplicate || collection.Count != 0 || collection.Dimensions != 2 {
		t.Fatalf("create vector collection=%+v duplicate=%v err=%v", collection, duplicate, err)
	}
	firstVector, duplicate, _, err := client.UpsertVectorWithMetadata(ctx, "nekotori", vectorGuild, "embeddings", "doc-a", []float32{1, 0},
		map[string]string{"module": "storage", "severity": "error"}, "vector-upsert-a", "vector-upsert-idem-a")
	if err != nil || duplicate || firstVector.ID != "doc-a" || len(firstVector.Values) != 2 || firstVector.Metadata["module"] != "storage" {
		t.Fatalf("upsert first vector=%+v duplicate=%v err=%v", firstVector, duplicate, err)
	}
	secondVector, duplicate, _, err := client.UpsertVector(ctx, "nekotori", vectorGuild, "embeddings", "doc-b", []float32{0.8, 0.6},
		"vector-upsert-b", "vector-upsert-idem-b")
	if err != nil || duplicate || secondVector.ID != "doc-b" {
		t.Fatalf("upsert second vector=%+v duplicate=%v err=%v", secondVector, duplicate, err)
	}
	vectorReplay, duplicate, replayReceipt, err := client.UpsertVectorWithMetadata(ctx, "nekotori", vectorGuild, "embeddings", "doc-a", []float32{1, 0},
		map[string]string{"module": "storage", "severity": "error"}, "vector-upsert-a-retry", "vector-upsert-idem-a")
	if err != nil || !duplicate || vectorReplay.UpdatedAt != firstVector.UpdatedAt || replayReceipt.Sequence == 0 {
		t.Fatalf("vector idempotency replay=%+v duplicate=%v receipt=%+v err=%v", vectorReplay, duplicate, replayReceipt, err)
	}
	if _, _, _, err := client.UpsertVector(ctx, "nekotori", vectorGuild, "embeddings", "doc-a", []float32{0, 1},
		"vector-upsert-conflict", "vector-upsert-idem-a"); err == nil || !strings.Contains(err.Error(), "IDEMPOTENCY_CONFLICT") {
		t.Fatalf("conflicting vector replay error=%v", err)
	}
	storedVector, err := client.GetVector(ctx, "nekotori", vectorGuild, "embeddings", "doc-a", "vector-get-a")
	if err != nil || storedVector.UpdatedAt != firstVector.UpdatedAt || storedVector.Values[0] != 1 || storedVector.Metadata["severity"] != "error" {
		t.Fatalf("read vector=%+v err=%v", storedVector, err)
	}
	search, err := client.SearchVectors(ctx, "nekotori", vectorGuild, "embeddings", []float32{1, 0}, "cosine", 2, "vector-search-a")
	if err != nil || len(search) != 2 || search[0].ID != "doc-a" || search[1].ID != "doc-b" || math.Abs(search[1].Score-0.8) > 1e-6 {
		t.Fatalf("exact cosine search=%+v err=%v", search, err)
	}
	minScore := 0.9
	filteredSearch, err := client.SearchVectorsWithOptions(ctx, "nekotori", vectorGuild, "embeddings", []float32{1, 0},
		"cosine", 2, "vector-search-filtered", &minScore, nil, nil, nil, map[string]string{"module": "storage"})
	if err != nil || len(filteredSearch) != 1 || filteredSearch[0].ID != "doc-a" {
		t.Fatalf("metadata/score-filtered search=%+v err=%v", filteredSearch, err)
	}
	vectorMetrics, err := client.RuntimeMetrics(ctx, "vector-runtime-metrics")
	if err != nil || vectorMetrics.VectorQueriesTotal == 0 || vectorMetrics.VectorQueryDurationNanosTotal == 0 ||
		vectorMetrics.VectorQueryP50Milliseconds <= 0 || vectorMetrics.VectorQueryP95Milliseconds <= 0 || vectorMetrics.VectorQueryP99Milliseconds <= 0 {
		t.Fatalf("vector runtime metrics=%+v err=%v", vectorMetrics, err)
	}
	if _, err := client.GetVector(ctx, "nekotori", "222222222222222222", "embeddings", "doc-a", "vector-cross-guild"); err == nil || !strings.Contains(err.Error(), "NOT_FOUND") {
		t.Fatalf("cross-guild vector access error=%v", err)
	}
	deleted, duplicate, _, err := client.DeleteVector(ctx, "nekotori", vectorGuild, "embeddings", "doc-b", "vector-delete-b", "vector-delete-idem-b")
	if err != nil || duplicate || !deleted {
		t.Fatalf("delete vector deleted=%v duplicate=%v err=%v", deleted, duplicate, err)
	}
	deleted, duplicate, _, err = client.DeleteVector(ctx, "nekotori", vectorGuild, "embeddings", "doc-b", "vector-delete-b-retry", "vector-delete-idem-b")
	if err != nil || !duplicate || !deleted {
		t.Fatalf("delete replay deleted=%v duplicate=%v err=%v", deleted, duplicate, err)
	}

	const guildID, senderID, recipientID = "111111111111111111", "222222222222222222", "333333333333333333"
	daily, duplicate, err := client.ClaimDaily(ctx, "nekotori", guildID, senderID, "daily-1")
	if err != nil || duplicate || daily.Reward != 100 || daily.Balance != 100 {
		t.Fatalf("first durable daily claim=%+v duplicate=%t err=%v", daily, duplicate, err)
	}
	replay, duplicate, err := client.ClaimDaily(ctx, "nekotori", guildID, senderID, "daily-1")
	if err != nil || !duplicate || replay != daily {
		t.Fatalf("daily replay=%+v duplicate=%t err=%v; want same receipt", replay, duplicate, err)
	}
	transfer, duplicate, err := client.Transfer(ctx, "nekotori", guildID, senderID, recipientID, 35, "transfer-1")
	if err != nil || duplicate || transfer.SenderBalance != 65 || transfer.RecipientBalance != 35 {
		t.Fatalf("atomic transfer=%+v duplicate=%t err=%v", transfer, duplicate, err)
	}
	transferReplay, duplicate, err := client.Transfer(ctx, "nekotori", guildID, senderID, recipientID, 35, "transfer-1")
	if err != nil || !duplicate || transferReplay != transfer {
		t.Fatalf("transfer replay=%+v duplicate=%t err=%v; want same receipt", transferReplay, duplicate, err)
	}
	if _, _, err := client.Transfer(ctx, "nekotori", guildID, senderID, recipientID, 36, "transfer-1"); err == nil || !strings.Contains(err.Error(), "IDEMPOTENCY_CONFLICT") {
		t.Fatalf("changed transfer payload reused an idempotency key: %v", err)
	}
	commandResult, err := client.ExecuteCommand(ctx, "nekotori", "daily", guildID, "444444444444444444", "", 0,
		"command-daily-1", "command-daily-id-1")
	if err != nil || commandResult.Daily == nil || commandResult.Daily.Reward != 100 || commandResult.Daily.Balance != 100 {
		t.Fatalf("native command execution=%+v err=%v", commandResult, err)
	}
	const loanUser = "555555555555555555"
	borrow, err := client.ExecuteLoan(ctx, "nekotori", guildID, loanUser, "borrow", 50, "loan-borrow-1", "loan-borrow-1")
	if err != nil || borrow.Loan == nil || borrow.Loan.Fee != 3 || borrow.Loan.DebtBalance != 53 ||
		borrow.Loan.WalletBalance != 50 || borrow.Duplicate {
		t.Fatalf("durable loan borrow=%+v err=%v", borrow, err)
	}
	borrowReplay, err := client.ExecuteLoan(ctx, "nekotori", guildID, loanUser, "borrow", 50, "loan-borrow-1", "loan-borrow-1")
	if err != nil || borrowReplay.Loan == nil || !borrowReplay.Duplicate || borrowReplay.Loan.DebtBalance != 53 {
		t.Fatalf("durable loan replay=%+v err=%v", borrowReplay, err)
	}
	repayment, err := client.ExecuteLoan(ctx, "nekotori", guildID, loanUser, "repay", 20, "loan-repay-1", "loan-repay-1")
	if err != nil || repayment.Loan == nil || repayment.Loan.DebtBalance != 33 || repayment.Loan.WalletBalance != 30 {
		t.Fatalf("durable loan repayment=%+v err=%v", repayment, err)
	}
	loanStatus, err := client.ExecuteLoan(ctx, "nekotori", guildID, loanUser, "status", 0, "loan-status-1", "loan-status-1")
	if err != nil || loanStatus.Loan == nil || loanStatus.Loan.DebtBalance != 33 || loanStatus.Loan.WalletBalance != 30 {
		t.Fatalf("durable loan status=%+v err=%v", loanStatus, err)
	}
	if _, err := admin.RegisterCommand(ctx, "nekotori", "nekotori", v1.CommandDefinition{Name: "firma", Version: 1,
		Kind: "economy.company.v1", Enabled: true, CompanyAssets: []v1.CompanyAssetDefinition{
			{ID: "tea-shop", Name: "Tea Shop", FoundingCost: 10, DailyRevenue: 4},
			{ID: "bakery", Name: "Bakery", FoundingCost: 15, DailyRevenue: 5},
		}}); err != nil {
		t.Fatalf("register company portfolio: %v", err)
	}
	const companyUser = "666666666666666666"
	if _, _, err := client.ClaimDaily(ctx, "nekotori", guildID, companyUser, "company-user-fund"); err != nil {
		t.Fatalf("fund company portfolio user: %v", err)
	}
	companyCatalog, duplicate, err := client.ExecuteCompanyPortfolio(ctx, "nekotori", guildID, companyUser,
		"catalog", "", "", "company-catalog-1", "")
	if err != nil || duplicate || companyCatalog == nil || len(companyCatalog.Assets) != 2 {
		t.Fatalf("company catalog=%+v duplicate=%t err=%v", companyCatalog, duplicate, err)
	}
	company, duplicate, err := client.ExecuteCompanyPortfolio(ctx, "nekotori", guildID, companyUser,
		"found", "tea-shop", "Moonlight Tea", "company-found-1", "company-found-idem")
	if err != nil || duplicate || company == nil || company.CompanyName != "Moonlight Tea" || company.Balance != 90 || len(company.Assets) != 1 {
		t.Fatalf("company found=%+v duplicate=%t err=%v", company, duplicate, err)
	}
	companyReplay, duplicate, err := client.ExecuteCompanyPortfolio(ctx, "nekotori", guildID, companyUser,
		"found", "tea-shop", "Moonlight Tea", "company-found-retry", "company-found-idem")
	if err != nil || !duplicate || companyReplay == nil || companyReplay.Balance != 90 || !companyReplay.Assets[0].Owned {
		t.Fatalf("company replay=%+v duplicate=%t err=%v", companyReplay, duplicate, err)
	}
	company, _, err = client.ExecuteCompanyPortfolio(ctx, "nekotori", guildID, companyUser,
		"found", "bakery", "Wonder Bakery", "company-found-2", "company-found-idem-2")
	if err != nil || company == nil || company.Balance != 75 {
		t.Fatalf("second company=%+v err=%v", company, err)
	}
	companyPortfolioStatus, _, err := client.ExecuteCompanyPortfolio(ctx, "nekotori", guildID, companyUser,
		"status", "", "", "company-status-1", "")
	if err != nil || companyPortfolioStatus == nil || len(companyPortfolioStatus.Assets) != 2 ||
		!companyPortfolioStatus.Assets[0].Owned || !companyPortfolioStatus.Assets[1].Owned || companyPortfolioStatus.Balance != 75 {
		t.Fatalf("company portfolio status=%+v err=%v", companyPortfolioStatus, err)
	}
	senderBalance, err := client.Balance(ctx, "nekotori", guildID, senderID, "balance-sender")
	if err != nil || senderBalance != 65 {
		t.Fatalf("sender balance=%d err=%v", senderBalance, err)
	}
	recipientBalance, err := client.Balance(ctx, "nekotori", guildID, recipientID, "balance-recipient")
	if err != nil || recipientBalance != 35 {
		t.Fatalf("recipient balance=%d err=%v", recipientBalance, err)
	}
	history, err := client.EconomyHistory(ctx, "nekotori", guildID, senderID, "", "history-1", 10)
	if err != nil || len(history.Entries) != 2 || history.More {
		t.Fatalf("bounded economy history=%+v err=%v", history, err)
	}
	audit, err := client.ReconcileWallet(ctx, "nekotori", guildID, senderID, "reconcile-1")
	if err != nil || !audit.Consistent || audit.LedgerEntries != 2 {
		t.Fatalf("wallet reconciliation=%+v err=%v", audit, err)
	}
	if _, _, err := client.AdjustWallet(ctx, "nekotori", guildID, senderID, "444444444444444444", 5,
		"synthetic admin test", "adjust-app-denied", "adjust-app-denied"); err == nil {
		t.Fatal("application principal performed an admin-only wallet adjustment")
	}
	if accepted := counted.accepted.Load(); accepted != 3 {
		t.Fatalf("pooled application and admin requests opened %d TLS connections, want one initial TLS connection per identity plus one reconnect",
			accepted)
	}
	if duplicate, err := admin.RegisterCommand(ctx, "nekotori", "nekotori", v1.CommandDefinition{
		Name: "daily", Version: 1, Kind: command.KindDaily, Enabled: true,
		DailyReward: 100, CooldownMS: int64(24 * time.Hour / time.Millisecond),
	}); err != nil || !duplicate {
		t.Fatalf("idempotent admin command registration duplicate=%t err=%v", duplicate, err)
	}
	adjustment, duplicate, err := admin.AdjustWallet(ctx, "nekotori", guildID, senderID, "444444444444444444", 5,
		"synthetic admin test", "adjust-admin-1", "adjust-admin-1")
	if err != nil || duplicate || adjustment.Balance != 5 {
		t.Fatalf("authorized admin wallet adjustment=%+v duplicate=%t err=%v", adjustment, duplicate, err)
	}
	adminBalance, err := admin.Balance(ctx, "nekotori", guildID, senderID, "admin-balance-after-adjustment")
	if err != nil || adminBalance != 5 {
		t.Fatalf("admin-scoped balance after adjustment=%d err=%v", adminBalance, err)
	}
	senderBalance, err = client.Balance(ctx, "nekotori", guildID, senderID, "balance-after-admin-adjustment")
	if err != nil || senderBalance != 65 {
		t.Fatalf("application balance changed by another principal=%d err=%v", senderBalance, err)
	}
	if duplicate, err := admin.RegisterCommand(ctx, "nekotori", "nekotori", v1.CommandDefinition{
		Name: "suggestion-outbox", Version: 1, Kind: command.KindSuggestionOutbox, Enabled: true,
	}); err != nil || duplicate {
		t.Fatalf("register suggestion outbox duplicate=%t err=%v", duplicate, err)
	}
	suggestionAt := time.Now().UTC()
	duplicate, err = client.EnqueueSuggestionDelivery(ctx, "nekotori", guildID, senderID, "555555555555555555", "666666666666666666",
		"Please add a useful feature", "suggestion-enqueue-1", suggestionAt)
	if err != nil || duplicate {
		t.Fatalf("enqueue suggestion duplicate=%t err=%v", duplicate, err)
	}
	duplicate, err = client.EnqueueSuggestionDelivery(ctx, "nekotori", guildID, senderID, "555555555555555555", "666666666666666666",
		"Please add a useful feature", "suggestion-enqueue-replay", suggestionAt.Add(time.Minute))
	if err != nil || !duplicate {
		t.Fatalf("suggestion replay duplicate=%t err=%v", duplicate, err)
	}
	if _, err := client.EnqueueSuggestionDelivery(ctx, "nekotori", guildID, senderID, "555555555555555555", "666666666666666666",
		"Please add a different useful feature", "suggestion-enqueue-conflict", suggestionAt); err == nil {
		t.Fatal("suggestion payload change under one interaction ID was accepted")
	}
	claimedSuggestion, found, err := client.ClaimSuggestionDelivery(ctx, "nekotori", guildID, "777777777777777777", "suggestion-claim-1")
	if err != nil || !found || claimedSuggestion.Message.Content != "Please add a useful feature" {
		t.Fatalf("claim suggestion=%+v found=%v err=%v", claimedSuggestion, found, err)
	}
	if err := client.ResolveSuggestionDelivery(ctx, "nekotori", guildID, "777777777777777777", "555555555555555555", "delivered", "888888888888888888", "suggestion-delivered-1"); err != nil {
		t.Fatal("resolve suggestion delivery:", err)
	}
	storedSuggestion, found, err := client.GetSuggestionDelivery(ctx, "nekotori", guildID, senderID, "555555555555555555", "suggestion-get-1")
	if err != nil || !found || storedSuggestion.State != "delivered" || storedSuggestion.Message.Content != "" || storedSuggestion.DiscordMessageID != "888888888888888888" {
		t.Fatalf("suggestion receipt=%+v found=%v err=%v", storedSuggestion, found, err)
	}

	counter, duplicate, _, err := client.CounterAdd(ctx, "nekotori", guildID, "messages", 7, "counter-write-1", "counter-idempotency-1")
	if err != nil || duplicate || counter != 7 {
		t.Fatalf("counter write=%d duplicate=%t err=%v", counter, duplicate, err)
	}
	if counter, exists, err := client.CounterGet(ctx, "nekotori", guildID, "messages", "counter-read-1"); err != nil || !exists || counter != 7 {
		t.Fatalf("counter read=%d exists=%t err=%v", counter, exists, err)
	}
	if value, duplicate, _, err := client.CounterCompareAndSwap(ctx, "nekotori", guildID, "counting", 0, false, 1,
		"counting-cas-1", "counting-message-1"); err != nil || duplicate || value != 1 {
		t.Fatalf("initial counter CAS value=%d duplicate=%t err=%v", value, duplicate, err)
	}
	if _, _, _, err := client.CounterCompareAndSwap(ctx, "nekotori", guildID, "counting", 0, false, 9,
		"counting-cas-stale", "counting-message-2"); !errors.Is(err, ErrCounterConflict) {
		t.Fatalf("stale counter CAS error=%v", err)
	}
	if value, duplicate, _, err := client.CounterCompareAndSwap(ctx, "nekotori", guildID, "counting", 1, true, 2,
		"counting-cas-retry", "counting-message-2"); err != nil || duplicate || value != 2 {
		t.Fatalf("counter CAS after conflict value=%d duplicate=%t err=%v", value, duplicate, err)
	}
	if value, duplicate, _, err := client.CounterCompareAndSwap(ctx, "nekotori", guildID, "counting", 1, true, 2,
		"counting-cas-replay", "counting-message-2"); err != nil || !duplicate || value != 2 {
		t.Fatalf("counter CAS replay value=%d duplicate=%t err=%v", value, duplicate, err)
	}
	if value, exists, err := client.CounterGet(ctx, "nekotori", guildID, "counting", "counting-read-final"); err != nil || !exists || value != 2 {
		t.Fatalf("counter CAS final value=%d exists=%t err=%v", value, exists, err)
	}
	// Stay below this integration server's explicit eight-connection cap while
	// still racing real authenticated client requests against one another.
	const casWorkers = 6
	var casWait sync.WaitGroup
	casErrors := make(chan error, casWorkers)
	for worker := range casWorkers {
		casWait.Add(1)
		go func(worker int) {
			defer casWait.Done()
			idempotencyKey := fmt.Sprintf("counting-concurrent-%d", worker)
			for attempt := 0; attempt < 64; attempt++ {
				requestID := fmt.Sprintf("counting-concurrent-read-%d-%d", worker, attempt)
				current, exists, err := client.CounterGet(ctx, "nekotori", guildID, "counting", requestID)
				if err != nil {
					casErrors <- err
					return
				}
				_, _, _, err = client.CounterCompareAndSwap(ctx, "nekotori", guildID, "counting", current, exists, current+1,
					fmt.Sprintf("counting-concurrent-write-%d-%d", worker, attempt), idempotencyKey)
				if errors.Is(err, ErrCounterConflict) {
					continue
				}
				if err != nil {
					casErrors <- err
				}
				return
			}
			casErrors <- errors.New("counter CAS retries exhausted")
		}(worker)
	}
	casWait.Wait()
	close(casErrors)
	for err := range casErrors {
		t.Fatalf("concurrent end-to-end counter CAS: %v", err)
	}
	if value, exists, err := client.CounterGet(ctx, "nekotori", guildID, "counting", "counting-read-concurrent-final"); err != nil || !exists || value != 2+casWorkers {
		t.Fatalf("concurrent end-to-end counter value=%d exists=%t err=%v", value, exists, err)
	}
	if changed, duplicate, _, err := client.SortedSetAdd(ctx, "nekotori", guildID, "leaderboard", senderID, 10, "zadd-1", "zadd-id-1"); err != nil || !changed || duplicate {
		t.Fatalf("sorted-set first insert changed=%t duplicate=%t err=%v", changed, duplicate, err)
	}
	if changed, duplicate, _, err := client.SortedSetAdd(ctx, "nekotori", guildID, "leaderboard", recipientID, 20, "zadd-2", "zadd-id-2"); err != nil || !changed || duplicate {
		t.Fatalf("sorted-set second insert changed=%t duplicate=%t err=%v", changed, duplicate, err)
	}
	if score, exists, err := client.SortedSetScore(ctx, "nekotori", guildID, "leaderboard", senderID, "zscore-1"); err != nil || !exists || score != 10 {
		t.Fatalf("sorted-set score=%d exists=%t err=%v", score, exists, err)
	}
	entries, err := client.SortedSetRange(ctx, "nekotori", guildID, "leaderboard", nil, nil, 10, "zrange-1")
	if err != nil || len(entries) != 2 || entries[0].Member != senderID || entries[1].Member != recipientID {
		t.Fatalf("sorted-set range=%+v err=%v", entries, err)
	}
	if changed, duplicate, _, err := client.SortedSetRemove(ctx, "nekotori", guildID, "leaderboard", recipientID, "zremove-1", "zremove-id-1"); err != nil || !changed || duplicate {
		t.Fatalf("sorted-set remove changed=%t duplicate=%t err=%v", changed, duplicate, err)
	}
	if duplicate, _, err := client.HashSet(ctx, "nekotori", guildID, "profile", "style", []byte("moonlit"), "hset-1", "hset-id-1"); err != nil || duplicate {
		t.Fatalf("hash set duplicate=%t err=%v", duplicate, err)
	}
	if value, found, err := client.HashGet(ctx, "nekotori", guildID, "profile", "style", "hget-1"); err != nil || !found || !bytes.Equal(value, []byte("moonlit")) {
		t.Fatalf("hash get=%q found=%t err=%v", value, found, err)
	}
	if changed, duplicate, _, err := client.HashDelete(ctx, "nekotori", guildID, "profile", "style", "hdel-1", "hdel-id-1"); err != nil || !changed || duplicate {
		t.Fatalf("hash delete changed=%t duplicate=%t err=%v", changed, duplicate, err)
	}
	if changed, duplicate, _, err := client.SetAdd(ctx, "nekotori", guildID, "favorites", "moon-bow", "sadd-1", "sadd-id-1"); err != nil || !changed || duplicate {
		t.Fatalf("set add changed=%t duplicate=%t err=%v", changed, duplicate, err)
	}
	if found, err := client.SetContains(ctx, "nekotori", guildID, "favorites", "moon-bow", "scontains-1"); err != nil || !found {
		t.Fatalf("set contains=%t err=%v", found, err)
	}
	if members, err := client.SetMembers(ctx, "nekotori", guildID, "favorites", "smembers-1"); err != nil || len(members) != 1 || members[0] != "moon-bow" {
		t.Fatalf("set members=%v err=%v", members, err)
	}
	if changed, duplicate, _, err := client.SetRemove(ctx, "nekotori", guildID, "favorites", "moon-bow", "sremove-1", "sremove-id-1"); err != nil || !changed || duplicate {
		t.Fatalf("set remove changed=%t duplicate=%t err=%v", changed, duplicate, err)
	}
	if duplicate, _, err := client.ListPushBack(ctx, "nekotori", guildID, "recent", []byte("first"), "lpushback-1", "lpushback-id-1"); err != nil || duplicate {
		t.Fatalf("list push-back duplicate=%t err=%v", duplicate, err)
	}
	if duplicate, _, err := client.ListPushFront(ctx, "nekotori", guildID, "recent", []byte("second"), "lpushfront-1", "lpushfront-id-1"); err != nil || duplicate {
		t.Fatalf("list push-front duplicate=%t err=%v", duplicate, err)
	}
	if length, err := client.ListLength(ctx, "nekotori", guildID, "recent", "llength-1"); err != nil || length != 2 {
		t.Fatalf("list length=%d err=%v", length, err)
	}
	if value, found, err := client.ListGet(ctx, "nekotori", guildID, "recent", 0, "lget-1"); err != nil || !found || !bytes.Equal(value, []byte("second")) {
		t.Fatalf("list get=%q found=%t err=%v", value, found, err)
	}
	if value, found, duplicate, _, err := client.ListPopBack(ctx, "nekotori", guildID, "recent", "lpopback-1", "lpopback-id-1"); err != nil || !found || duplicate || !bytes.Equal(value, []byte("first")) {
		t.Fatalf("list pop-back=%q found=%t duplicate=%t err=%v", value, found, duplicate, err)
	}
	if value, found, duplicate, _, err := client.ListPopFront(ctx, "nekotori", guildID, "recent", "lpopfront-1", "lpopfront-id-1"); err != nil || !found || duplicate || !bytes.Equal(value, []byte("second")) {
		t.Fatalf("list pop-front=%q found=%t duplicate=%t err=%v", value, found, duplicate, err)
	}
	connectionsBeforeRotation := counted.accepted.Load()
	if err := client.ReloadTLS(caCert, rotatedCert, rotatedKey); err != nil {
		t.Fatal("install replacement client identity:", err)
	}
	if _, err := client.Capabilities(ctx, "capabilities-after-rotation"); err != nil {
		t.Fatal("request after TLS identity rotation:", err)
	}
	if accepted := counted.accepted.Load(); accepted != connectionsBeforeRotation+1 {
		t.Fatalf("TLS rotation reused an old connection or opened unexpected connections: before=%d after=%d",
			connectionsBeforeRotation, accepted)
	}
	if err := client.Close(); err != nil {
		t.Fatal("close official NekoDB client:", err)
	}
	if _, err := client.Capabilities(ctx, "capabilities-after-close"); err == nil {
		t.Fatal("closed client accepted a new request")
	}
}
