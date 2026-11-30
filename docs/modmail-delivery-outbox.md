# Encrypted Modmail delivery outbox

`modmail.delivery.v1` is an optional command definition for applications that
need to retain a private Modmail message until its Discord delivery outcome is
recorded. It uses NekoDB's existing encrypted transactional store; it does not
create an external queue or database.

## Privacy and prerequisites

Provision a versioned `modmail-outbox` command definition in the owning
application's namespace with `enabled: true`. The application must explicitly
opt in before it sends message text or attachment links to this command. Pending
content is encrypted at rest and retained for the configured period. Set
`delivery_retention_ms` to a value from 86,400,000 (24 hours) through
31,536,000,000 (365 days); if omitted, the compatible default is 2,592,000,000
(30 days). Increase the command definition version when changing this policy.
After confirmed
delivery, text and attachment links are cleared in the same commit that records
the Discord references. `unknown` outcomes retain content only until the same
expiry so an operator can reconcile them through the bot's private procedures.
NekoDB does not expose an outbox listing operation or log message bodies.

The outbox uses bounded idempotency receipts with the configured retention. It
therefore rejects writes unless the store is already checkpoint-v3. Upgrade a legacy store using the
documented offline procedure; do not enable the command against a store that
has not been verified after upgrade. Queue capacity is 256 pending messages and
512 total retained delivery records per guild. Message text is capped at 8 KiB; there may be at most ten HTTPS
attachments, each with a bounded name and URL. NekoDB stores but never fetches
attachment URLs.

## State transitions

- `enqueue` persists a new message before an external send. Repeating the same
  source Discord message with the same payload is idempotent; changed content
  under the same guild/message identity is rejected.
- `get` reads one exact message ID and returns its retained state and receipt
  only to the owning authenticated application. It is not a listing operation.
- `claim` leases the oldest pending message for two minutes. Use a cryptographically
  random, unique claim ID per worker attempt. A retry with that same ID returns
  the same in-flight claim. Do not run two Discord sends concurrently for one
  claim ID.
- `delivered` records the private destination channel and Discord message IDs
  and clears the body and links atomically.
- `release` is only for a caller that knows the Discord send never began or was
  definitively rejected. It returns the item to pending.
- `unknown` is for a send whose result cannot be determined. It is not eligible
  for automatic redelivery.
- `recover` changes expired leases to `unknown`; it never assumes an interrupted
  external send did not happen.
- `prune` deletes expired payloads and metadata in bounded pages. Active claims
  are retained until their lease expires.

Discord and NekoDB do not share a transaction coordinator. A process can stop
after Discord accepts a post but before `delivered` is committed. That outcome
must stay `unknown` until a private reconciliation step confirms it; automatic
retry would risk a duplicate. The outbox provides durable acceptance and
conservative recovery, not exactly-once Discord delivery.

## Caller requirements

The bot must validate its destination and membership policy before enqueueing,
run the sender outside the Discord gateway event handler, and avoid writing
payloads or IDs into ordinary logs. It must call `release` only when no post
could have occurred, `delivered` only after receiving a valid Discord message
reference, and `unknown` when delivery is ambiguous. The bot must surface queue
capacity and persistence failures to the member rather than claim success.

Legacy Modmail delivery metadata and opt-in transcript storage remain separate
features. Enabling this outbox does not automatically enable transcript
archiving.
