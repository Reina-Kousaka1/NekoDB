# Encrypted suggestion delivery outbox

`suggestion.delivery.v1` is an optional, guild-scoped command for applications
that deliver user suggestions to Discord. It stores a bounded payload in the
existing authenticated encrypted NekoDB store; it does not create another
database or expose a listing operation.

Provision a versioned `suggestion-outbox` command definition in the owning
application namespace and explicitly enable it. Applications must not enqueue
suggestion text unless their privacy notice and destination configuration allow
the retention. The destination must be validated by the bot before enqueueing.
NekoDB does not send Discord messages or validate Discord channel permissions.

The configured `delivery_retention_ms` must be between 86,400,000 (24 hours)
and 2,592,000,000 (30 days). If omitted, the default is 604,800,000 (7 days).
The store must already use checkpoint-v3 so bounded idempotency receipts can
expire. Enabling this command against a legacy store fails closed. Each guild is
limited to 128 pending and 256 total retained deliveries. Suggestion text is
limited to 1,500 Unicode code points and 6 KiB. Delivery receipts erase text
after a confirmed Discord response; `unknown` keeps it only until expiry for
private reconciliation. The record carries a content digest, but no ordinary
logs contain payloads.

## State and recovery

- `enqueue` writes the suggestion and idempotency receipt in one transaction.
  The stable interaction ID is the record identity. Replaying the same content,
  user, guild and destination is idempotent even if the retry timestamp differs;
  changed payload under the same interaction ID is rejected.
- `claim` atomically leases the oldest pending suggestion for two minutes.
  Callers use a fresh, random claim token per attempt and keep it stable only
  while resolving that attempt.
- `delivered` stores the Discord message ID and clears suggestion text atomically.
- `release` is permitted only when the caller can prove that no send occurred.
- `unknown` records an ambiguous Discord outcome and is never automatically
  requeued. Expired claims recover to `unknown`, not `pending`.
- `prune` removes expired records and indexes in bounded pages.

Discord and NekoDB do not share a transaction coordinator. A crash after
Discord accepts a post but before the delivery receipt commits remains an
unknown outcome. This mechanism provides durable acceptance and conservative
recovery; it does not claim exactly-once Discord delivery. Keep access limited
to the owning authenticated application and avoid logging suggestion text or
interaction identifiers.
