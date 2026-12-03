package server

import (
	"errors"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
	"github.com/Reina-Kousaka1/NekoDB/vectordb"
)

type runtimeCounters struct {
	connectionsTotal          atomic.Uint64
	requestsTotal             atomic.Uint64
	requestsFailed            atomic.Uint64
	requestDurationNanosTotal atomic.Uint64
	commandsTotal             atomic.Uint64
	commandsFailed            atomic.Uint64
	commandDurationNanosTotal atomic.Uint64
}

func validEmptyMonitoringRequest(req v1.Request) bool {
	return req.Command == "" && req.ResponseContext == "" && req.TargetApplicationID == "" && req.Namespace == "" &&
		req.Key == "" && req.GuildID == "" && req.UserID == "" && req.ActorID == "" && req.RecipientID == "" &&
		req.ItemID == "" && req.Slot == "" && req.PresetAction == "" && req.PresetName == "" && req.TransformationAction == "" &&
		req.DataTypeAction == "" && req.Member == "" && req.PurchaseReference == "" && req.BankAction == "" && req.LoanAction == "" &&
		req.BountyAction == "" && req.BountyID == "" && req.BountyDescription == "" && req.Amount == 0 &&
		req.Limit == 0 && req.Score == nil && req.MinScore == nil && req.MaxScore == nil && req.ModerationAction == "" &&
		req.ModerationPhase == "" && req.ModerationOutcome == "" && req.ModerationCaseNumber == 0 && req.AutoModAction == "" &&
		req.ExpectedVersion == 0 && req.AutoModConfig == nil && req.AutoModEvent == nil && req.ModmailAction == "" &&
		req.ModmailMessageID == "" && req.ModmailDirection == "" && req.ModmailContent == "" && req.ModmailGeneration == 0 &&
		req.ModmailCursor == "" && req.ModmailDelivery == nil && req.ModmailClaimID == "" && req.ModmailChannelID == "" &&
		req.ModmailChannelMessageID == "" && req.SuggestionAction == "" && req.SuggestionMessageID == "" && req.SuggestionDelivery == nil &&
		req.SuggestionClaimID == "" && req.SuggestionDiscordMessageID == "" && req.SocialAction == "" && req.TargetID == "" && req.Reason == "" &&
		req.DurationMS == 0 && req.PurgeLimit == 0 && len(req.Value) == 0 && req.IdempotencyKey == "" &&
		req.VectorCollection == "" && req.VectorID == "" && len(req.Vector) == 0 && req.VectorDimensions == 0 &&
		req.VectorMetric == "" && req.VectorTopK == 0 && req.VectorMinScore == nil && req.VectorMaxDistance == nil &&
		req.VectorUpdatedAfter == nil && req.VectorUpdatedBefore == nil && len(req.VectorMetadata) == 0 && len(req.VectorMetadataFilter) == 0
}

// RuntimeMetrics returns a process-wide aggregate snapshot without client,
// namespace, key, or payload details. Counters cover completed requests before
// the snapshot; the metrics request itself is recorded after its response.
func (s *Server) RuntimeMetrics() (v1.RuntimeMetrics, error) {
	if s == nil || s.store == nil || s.config.MaxConnections < 1 || s.startedAt.IsZero() {
		return v1.RuntimeMetrics{}, errors.New("NekoDB runtime metrics are unavailable")
	}
	stats, err := s.store.Stats()
	if err != nil || !stats.Ready {
		return v1.RuntimeMetrics{}, errors.New("NekoDB runtime metrics are unavailable")
	}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	s.lifeMu.Lock()
	active := len(s.active)
	s.lifeMu.Unlock()
	if active > s.config.MaxConnections {
		return v1.RuntimeMetrics{}, errors.New("NekoDB runtime metrics are inconsistent")
	}
	var lastCompactionAt *time.Time
	if !stats.LastCompactionAt.IsZero() {
		lastCompactionAt = &stats.LastCompactionAt
	}
	var lastTransactionCommitAt *time.Time
	if !stats.LastTransactionCommitAt.IsZero() {
		lastTransactionCommitAt = &stats.LastTransactionCommitAt
	}
	vectorMetrics := vectordb.Metrics()
	return v1.RuntimeMetrics{
		CollectedAt:                         time.Now().UTC(),
		UptimeMilliseconds:                  max(int64(0), time.Since(s.startedAt).Milliseconds()),
		ConnectionsTotal:                    s.metrics.connectionsTotal.Load(),
		ActiveConnections:                   active,
		MaxConnections:                      s.config.MaxConnections,
		RequestsTotal:                       s.metrics.requestsTotal.Load(),
		RequestsFailed:                      s.metrics.requestsFailed.Load(),
		RequestDurationNanosTotal:           s.metrics.requestDurationNanosTotal.Load(),
		VectorQueriesTotal:                  vectorMetrics.TotalQueries,
		VectorQueriesFailed:                 vectorMetrics.FailedQueries,
		VectorQueriesActive:                 vectorMetrics.ActiveQueries,
		VectorQueryDurationNanosTotal:       vectorMetrics.DurationNanosTotal,
		VectorQueryP50Milliseconds:          vectorMetrics.P50Milliseconds,
		VectorQueryP95Milliseconds:          vectorMetrics.P95Milliseconds,
		VectorQueryP99Milliseconds:          vectorMetrics.P99Milliseconds,
		CommandExecutionsTotal:              s.metrics.commandsTotal.Load(),
		CommandExecutionsFailed:             s.metrics.commandsFailed.Load(),
		CommandDurationNanosTotal:           s.metrics.commandDurationNanosTotal.Load(),
		TransactionsCommitted:               stats.Sequence,
		StorageBytes:                        stats.StorageBytes,
		MaxStorageBytes:                     stats.MaxStorageBytes,
		WALBytes:                            stats.WALBytes,
		MaxWALBytes:                         stats.MaxWALBytes,
		TransactionCommitAttempts:           stats.TransactionCommitAttempts,
		TransactionCommitFailures:           stats.TransactionCommitFailures,
		TransactionCommitDurationNanosTotal: stats.TransactionCommitDurationNanosTotal,
		LastTransactionCommitAt:             lastTransactionCommitAt,
		CompactionAttempts:                  stats.CompactionAttempts,
		CompactionFailures:                  stats.CompactionFailures,
		CompactionDurationNanosTotal:        stats.CompactionDurationNanosTotal,
		LastCompactionAt:                    lastCompactionAt,
		HeapAllocBytes:                      memory.HeapAlloc,
		HeapSysBytes:                        memory.HeapSys,
		Goroutines:                          runtime.NumGoroutine(),
		GarbageCollections:                  memory.NumGC,
	}, nil
}

func (s *Server) recordRequest(operation string, ok bool, elapsed time.Duration) {
	if s == nil {
		return
	}
	nanos := uint64(max(int64(0), elapsed.Nanoseconds()))
	s.metrics.requestsTotal.Add(1)
	s.metrics.requestDurationNanosTotal.Add(nanos)
	if !ok {
		s.metrics.requestsFailed.Add(1)
	}
	if operation == "command-execute" {
		s.metrics.commandsTotal.Add(1)
		s.metrics.commandDurationNanosTotal.Add(nanos)
		if !ok {
			s.metrics.commandsFailed.Add(1)
		}
	}
}
