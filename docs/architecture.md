# NekoDB architecture — initial Go storage and economy slices

NekoDB is a new Go implementation. The original GPL-3.0 license, README
branding asset, and project history are preserved. The inspected database
family uses AGPL-3.0-only, while the archived Java bot uses Apache-2.0. No
implementation code from those projects is copied here; they are requirements
and compatibility references only.

## Implemented now

- A local append-only storage file with an authenticated format header.
- The `datatype` package offers bounded persistent counters, hashes, string
  sets, byte lists, and sorted sets on top of the Store's transactional WAL.
  Mutations commit with durable idempotency receipts; operations with value
  results preserve their original result for retries. Counters, hashes, sets,
  and lists are exposed through separately granted protocol-v1 operations;
  sorted sets retain their separate read/write grants. Network scopes combine
  the authenticated application, authorized namespace, and explicit guild ID.
  Protocol counters support compare-and-swap writes so clients can serialize
  state transitions across concurrent requests without read-then-add races.
- AES-256-GCM encrypted records and HKDF-SHA-256-derived encryption and header
  authentication keys using Go's standard cryptography packages.
- Each WAL frame stores one batch transaction. The sequence is authenticated
  as AEAD associated data and strictly increases during recovery.
- `Commit` appends one encrypted frame, calls `File.Sync`, and only then applies
  it to the in-memory index and returns a receipt.
- `Transact` evaluates bounded read/modify/write callbacks without holding the
  store lock. Each attempt reads one MVCC snapshot at its starting sequence.
  Prior values needed by active transactions are retained in memory, bounded to
  65,536 versions and 16 MiB. If retaining another version would exceed either
  bound, active transactions are invalidated and retry from a fresh sequence;
  no transaction can commit using an incomplete snapshot. This history is
  transient and is not part of the durable format. Reads are still optimistic:
  a changed observed key conflicts at commit, even if later writes restore its
  original bytes. A transaction that scans conflicts with any store commit
  during that attempt. Conflicts and invalidated snapshots retry internally up
  to a fixed bound of 64 attempts; exhausted conflicts return an error without
  a commit. Active transactions (64 per Store), per-attempt read sets, and
  retained delete tombstones (250,000) are bounded; reaching a bound fails
  closed. Callbacks must be deterministic and free of external side effects
  because they may run repeatedly. Read sets are validated before returning
  callback errors as well as before committing, and a concurrent matching
  receipt takes precedence over a stale callback error. Durable receipts are
  checked before running a callback for an already committed request. A
  transaction tracks at most 256 scan pages of up to 1,000 records each. A
  transaction-backed `ScanAllEach` collects matching keys in one pass, then
  copies values in bounded pages; it no longer rescans and sorts the whole map
  for every page. Any committed store change during a tracked scan invalidates
  the attempt, preserving the conservative serializable conflict rule. The
  256-page budget covers the 250,000-live-key limit.
- Bounded lexical prefix scans return copied values. Paging is not a stable
  snapshot across concurrent writes. `ReadTx.Scan` inside `Transact` is
  read from that attempt's MVCC sequence; a conflicting commit invalidates the
  attempt. Direct `Store.Scan` remains a page from the current state.
- `document` implements versioned JSON collections with durable schema
  metadata, scalar top-level secondary indexes, atomic unique-index enforcement,
  consistent bounded equality and ordered range-index reads, and per-collection
  multi-document batches. `ApplyAcrossCollections` extends atomic writes to
  multiple collections sharing one Store. Range indexes order booleans, signed
  64-bit JSON integers, and UTF-8 strings; fractional or out-of-range numbers
  are rejected. Documents and their indexes update in one storage transaction.
  A bounded ID-ordered collection scan reads each page from one consistent
  store view and advances through expired entries without returning them.
  Optional persisted top-level required/type constraints are enforced within
  the same Store transaction boundary. Schema v3 adds inclusive signed-int64
  numeric bounds for bounded `number` fields. Explicit schema migration
  validates the current collection snapshot before atomically publishing a new
  revision; incompatible records abort the migration, and old handles fail
  closed. See `docs/documents.md` for limits and rollback compatibility.
- Standalone backup v1 authenticates either a complete encrypted WAL artifact
  or a compact checkpoint payload and restores it to a new path after full
  normal recovery/replay. Permanent and unexpired transaction receipts remain
  available after restore; expired receipts are ignored by recovery. Artifacts
  are independent of the source path.
- Compact checkpoint v3 writes the current complete key/value state and all
  permanent or unexpired idempotency receipts into a separately encrypted
  generation. It reopens and verifies the temporary generation before
  publishing it to a new, previously unused path; the source store is never
  truncated or replaced. Checkpoint-v2 stores remain readable. See
  `docs/checkpoint-format.md`.
- `cmd/nekodb-admin` exposes offline bounded store statistics, backup,
  full restore-based verification, restore to a new path, retained backup
  generations, checkpoints, compact rekey copies, and full-store economy
  export/import aliases that preserve the shared economy and idempotency state;
  it reads the 32-byte key only from a file and does not print stored keys or
  values.
- `nekodb-admin verify-store --store <path>` opens the stopped store through
  read-only handles and authenticated WAL recovery, then verifies every
  declared document collection and its index entries. It requires the existing
  stable lock sidecar and fails closed if the store is active or the sidecar is
  absent. It creates no files, changes no permissions, and reports aggregate
  counts only. This is not a full business-ledger audit; use
  `nekodb-admin reconcile` for a specific wallet, and treat absent legacy
  ledger baselines as unknown rather than healthy.
- The initial economy slice provides guild/user-scoped daily rewards,
  fixed-amount rolling-cooldown rewards, weighted fishing and mining outcomes,
  transaction history, and idempotency
  results in one storage transaction. Daily streaks reset after more than two
  configured cooldown periods without a claim. Weekly and work rewards use
  separate explicitly configured cooldowns; no calendar reset is implied.
- Guild-scoped wallet transfers atomically debit and credit both accounts and
  persist a transfer-history record and idempotency receipt. Concurrent sends
  serialize through the storage transaction boundary and cannot overdraw a
  wallet.
- Configured robbery attempts are durable and guild-scoped. NekoDB uses
  cryptographic randomness, a persistent per-actor cooldown, an atomic result
  receipt, and paired ledger entries on success; failed attempts leave balances
  unchanged while still consuming their cooldown.
- Wallet and guild bank balances share one account record. Versioned bank
  commands deposit or withdraw in one transaction with durable history and
  idempotency receipts; old account records default the bank balance to zero.
- Catalog purchases atomically debit the guild wallet, increment a bounded
  per-user inventory, append purchase history, and persist a stable
  idempotency result. Inventory reads are consistent, sorted, and fail closed
  above the fixed 64-item bound. Product labels are validated plain text.
  Optional limited stock is counted per guild and item, checked and decremented
  in the same WAL transaction as the purchase, and surfaced in a consistent
  catalog view. Optional sales-based pricing is limited to finite stock and
  applies a configured signed price step per prior sale, clamped to explicit
  positive bounds. Catalog reads report the current price from the same stock
  counter; purchases recompute it inside the atomic transaction and record the
  charged value in history and the idempotency receipt. A refund restores one
  unit only when its original purchase used limited stock.
- Purchase definitions may opt into deterministic weighted catalog rotation.
  The selected subset is stable for a definition version and fixed UTC period,
  including across process restarts; limited stock is scoped to that generation.
  Selection uses bounded static definitions and adds no timer or worker.
- A purchase can be refunded once. Refund atomically credits its original
  amount, decrements the purchased item, and stores refund history, replay
  receipt, and a permanent refunded marker. The reference is the original
  purchase idempotency key; another refund key cannot apply a second credit.
- The versioned `boutique.wardrobe.v1` command reads up to 16 equipped
  guild-scoped cosmetic slots and equips or clears a slot through an explicit
  item/slot allowlist. An item must be owned in the same guild and application
  namespace. Slot state, an audit record, and its idempotency receipt commit in
  one WAL transaction; repeated requests return the original result. Refunds
  cannot remove a member's last owned copy while it remains equipped; clear
  the slot and retry the refund with a new request ID.
- Members can save up to ten named outfit presets per guild. Applying a preset
  validates every item against the current allowlist and owned inventory, then
  replaces all equipped slots with one idempotent WAL transaction. Preset
  listing, saving, applying, and deletion never cross guild or user boundaries.
- The `persona.transformation.v1` command stores voluntary cosmetic looks per
  application, guild, and member. Each configured variant is allowlisted;
  selection and restore are idempotent WAL transactions. Looks expire after
  one hour and reads report an expired look as inactive. This data does not
  modify Discord profiles, roles, or nicknames.
- The `social.interaction.v1` command stores per-member opt-in state and
  applies a small allowlist of harmless social actions only when both guild
  members have opted in. Consent, per-actor cooldown, and action idempotency
  are checked transactionally. It stores no message content or relationship
  timeline; records remain bounded by the Store's existing limits. It is not a
  queryable interaction timeline. Relationship lifecycle is provided
  separately by `social.relationship.v1` with guild-scoped proposals,
  recipient acceptance/decline, proposer cancellation, and participant-initiated divorce,
  atomic participant indexing. Ended relationships leave current state while
  permanent idempotency receipts preserve request replay results.
- Purchase catalog definitions may carry validated, versioned nail design
  metadata (colors, shape, length, design, finish, rarity, and optional season).
  Catalog reads expose this data to clients; inventory ownership, purchase
  receipts, and wardrobe equipment continue through the existing atomic paths.
- Catalog definitions may include a bounded HTTPS `preview_url` for
  presentation. The database validates URL syntax and returns the link but
  neither fetches it nor verifies public reachability; operators must configure
  public, non-secret URLs.
- The `boutique.calendar.v1` command evaluates configured local-time segments,
  recurring month/day seasons, explicit regional event dates, and guild-specific
  time-zone/default overrides. It is read-only and deterministic at a given
  instant; changing a definition requires an authorized versioned registration.
  Purchase definitions may reference a calendar command and scope products to
  collection IDs. Catalog reads filter by the active guild collection, and new
  purchases fail closed when that collection is inactive. A committed replay
  still returns its original receipt after a rotation.
- Experience awards atomically update the guild-scoped account, award history,
  and durable idempotency receipt. The configured award is fixed per event,
  and command definitions enforce at least a 60-second per-user cooldown.
  Profile level is `1 + floor(sqrt(total_xp / 100))`; level `L+1` begins at
  `100 * L²` total XP. Existing account records default to zero XP and level 1.
- Storage status reports sequence, live key count, receipt count, WAL bytes,
  their hard capacity bounds, and readiness without exposing stored values.
- First-time store initialization writes and syncs a private temporary file,
  then publishes it without replacement before reopening and acquiring the
  lifetime store lock. Concurrent first opens therefore cannot expose a
  partially initialized public path; after publication only one opener owns
  the store. Interrupted initialization may leave a small private temporary
  file, which is not treated as a valid store and is not auto-deleted.
- A versioned JSON protocol library provides length-prefixed, bounded frames.
- A TLS 1.3-only mTLS server library requires verified client chains, the
  `spiffe://nekodb.local/apps/<id>` URI SAN, explicit principal grants, namespace
  isolation per application, operation allowlists, connection limits, and a
  per-application request token bucket. Configured client serials can be
  revoked; TLS and ALPN have no plaintext or version fallback.
- The official Go client validates the server CA/name and presents an
  individual client certificate. It reuses bounded idle authenticated
  connections for sequential framed requests, and never retries a mutation
  automatically.
- Protocol v1 offers direct daily-reward, balance, and guild-scoped transfer
  operations through explicit principal grants. Versioned command execution
  also supports configured daily, weekly, work, fishing, and mining rewards,
  profile reads,
  balance reads, transfers, catalog reads, fixed or sales-priced purchases, inventory
  reads, one-time purchase refunds, XP awards, and moderation case recording. The guild ID is separate
  from the app policy namespace. Economy mutations atomically write affected
  balances, history, and their durable idempotency receipts.
- Network economy state is isolated by both authenticated application identity
  and authorized namespace. The server refuses to open a store containing the
  earlier unscoped economy key layout; an explicit data-mapping migration is
  required before serving such a store.
- The native command engine stores versioned, application-and-namespace-scoped
  data-only definitions. Its compiled allowlist contains daily, weekly, work,
  fishing and mining rewards, XP awards, profile and balance reads, wallet
  transfers,
  guild-bank deposits and withdrawals, catalog purchases, inventory reads,
  one-time purchase refunds, moderation case recording, and bounded weighted
  persona response pools with exact-locale, language, and default fallback;
  arbitrary scripts and expression evaluation are not supported. A separately
  authorized admin principal can register definitions only for explicitly
  allowlisted application IDs.
  Executions return the definition version used, and economy idempotency
  receipts preserve that version across retries and restarts.
- The moderation ledger records actions already authorized and performed by
  the calling Discord application. It allocates a per-guild case number and
  atomically stores the immutable case and idempotency receipt in the encrypted
  WAL. Replaying the same request returns the original case; changed payloads
  under the same key are rejected. The separately granted `moderation-history`
  operation returns a bounded newest-first view from one consistent store
  snapshot and fails closed on missing or corrupt numbered records. It does not
  authorize or execute Discord actions.
- Detection-only AutoMod policy is separately scoped to each authenticated
  application, namespace, and guild. Version-checked configuration changes and
  content-free detections are committed through the same encrypted transactional
  store; bounded history is capped at 1,000 entries per guild. Detection event
  receipts use a 30-day TTL and therefore require checkpoint-v3. NekoDB does
  not receive message content, run detectors, or perform moderation actions.
- The `modmail.delivery.v1` command is a separately provisioned encrypted
  delivery outbox for applications that explicitly opt in to retaining
  undelivered Modmail content. It requires checkpoint-v3 bounded receipts,
  limits each guild to 256 pending and 512 retained delivery records, and
  expires payloads using the command definition's bounded 24-hour to 365-day
  retention (30 days by default),
  and moves expired claims to an ambiguous state rather than automatically
  retrying them. It does not make Discord delivery exactly once.
- The `suggestion.delivery.v1` command is a separate, bounded encrypted outbox
  for explicitly retained suggestion text. It uses stable interaction IDs,
  stores delivery receipts, clears text after confirmed delivery, and turns
  expired claims into `unknown` rather than risking an automatic duplicate.
  It requires checkpoint-v3 receipt retention and does not guarantee exactly-once
  delivery to Discord.
- `economy.Engine.ReconcileWallet` performs a bounded, consistent read of one
  guild wallet, validates every ledger sequence and the chained wallet/bank
  balances, and compares the final ledger values with the stored account. It
  fails closed on gaps, duplicate entry IDs, corrupt records, mismatches, or a
  nonzero legacy account whose pre-ledger baseline is unavailable. The offline
  `nekodb-admin reconcile` command exposes this check for a stopped store; it
  never repairs or changes economy data.
- `cmd/nekodb-server` provides a daemon entry point with strict, size-limited
  principal-policy loading, absolute-path configuration, raw 32-byte key-file
  input, loopback binding by default, JSON structured logs, and bounded
  shutdown. A synthetic-certificate integration test starts the actual daemon
  path, performs mTLS health/economy calls, stops it, and reopens its temporary
  store.

## Durability and limits

A commit acknowledgment means the complete frame was written and the host OS
reported a successful file sync. It does not guarantee survival of every
power, controller, filesystem, or media failure. A write or sync error after
append begins leaves the outcome unknown; that handle is poisoned and must be
reopened before a retry. Recovery rejects partial, reordered, oversized,
unauthenticated, or malformed records rather than silently truncating data.
The storage test suite also starts a child process, commits a synthetic economy
record, exits immediately after the durable acknowledgment without closing the
store, then reopens the file and verifies both the committed state and
idempotent replay. This covers abrupt process exit after acknowledgment; it is
not a simulated power loss or a storage-device failure test. A separate child
process test exits after writing only part of the next WAL frame. Reopening
then fails with `ErrCorrupt` and leaves the file unchanged; this verifies the
fail-closed behavior for an ambiguous partial append, not automatic recovery
of that unacknowledged transaction.

The initial store is capped at 256 MiB, individual transaction frames at 8
MiB, live keys at 250,000, and active idempotency receipts at 100,000. Permanent
receipts remain the default. An explicit bounded receipt-TTL transaction API
is available only on checkpoint-v3 stores for operations safe to repeat after
expiry; it must not be used for economy mutations. Checkpoint v3 filters expired
receipts while preserving every permanent and still-live receipt. See
[`idempotency-retention.md`](idempotency-retention.md). Offline compaction can
publish a verified compact generation to a new path, and `Store.Compact` can
replace the active WAL with a verified checkpoint. Store opens hold both the
WAL lock and a stable sidecar lock for their lifetime so
new-version processes coordinate across atomic file replacement. Stop older
NekoDB binaries before using active compaction; they do not acquire the
sidecar lock. The current store has one active WAL; deleting separate archived
WAL generations is not implemented. Active-WAL checkpoint compaction is
implemented, including the opt-in scheduled path described in
`docs/scheduled-backups.md`. Expired receipt bytes are removed only by verified
checkpointing or compaction; no automatic compaction is implied by the TTL
feature.

The local `Store.Stats` API and offline `nekodb-admin stats` report the
authenticated header/checkpoint base separately from appended WAL frames and
total file size. `wal_bytes` excludes the compact checkpoint payload;
`storage_bytes` is the value constrained by the 256 MiB file limit. A
checkpoint used as an active store can therefore report a nonzero base and
zero WAL bytes before its next committed transaction. Protocol v1 `stats`
continues to expose its existing storage fields. Its separate, explicitly
granted `metrics` operation reports aggregate process counters, command and
request durations, connections, store sequence, current and maximum total-store
and WAL bytes, transaction commit attempts/failures/duration/last success,
compaction attempts/failures/duration/last success, and Go heap usage without
identity labels or stored content. Transaction and compaction counters are
process-local and reset when a process opens the store. The snapshot is
in-memory and resets on restart; it is neither an audit log nor a latency
histogram.
The offline `nekodb-admin stats` command also reports available filesystem
bytes for the store directory on Linux and Windows; other platforms or
unavailable filesystem queries report `unknown`. This is a point-in-time
diagnostic, not a reservation or guarantee that later writes will fit.

The WAL itself is locked while open: Unix uses non-blocking `flock`, and
Windows uses exclusive `LockFileEx`. A second process receives
`ErrStoreLocked`; closing the handle or process exit releases the OS lock.
Cross-process behavior is tested with a real subprocess on Windows. Concurrent
first-open publication is tested with synthetic stores and never replaces an
existing database file. Network
filesystem lock semantics have not been validated and remain unsupported for
production claims.

Existing store files are opened without following a final-component symlink
or Windows reparse point, and the opened handle is checked to be a regular
file before recovery. On Unix, after acquiring the exclusive file lock, NekoDB
changes an existing store file's mode to `0600`; it fails to open the store if
that permission change fails. On Windows, writable opens apply a protected
DACL granting access only to the current account, for both new and existing
store files. A read-only open does not change the ACL. The containing
directory's ownership and permissions remain the operator's responsibility.
On Unix, file locks are inode-scoped; the containing directory must also be
protected from untrusted writers so they cannot rename or replace the path
while the store is open. On Windows, the store handle does not share delete
access, preventing replacement while that handle remains open.

The server master key, principal policy, and offline product catalog are read
through bounded regular-file readers. They reject a final-component symlink or
Windows reparse point and limit bytes while reading, not only from a
preliminary file-size check. Master keys, keyring entries, CA private keys, and
TLS private keys additionally require private file permissions: Unix rejects
group/other access bits, while Windows requires a protected DACL granting
access only to the current service account. Public certificates, principal
policy, and the offline product catalog use bounded reads without the private
key ACL check. Parent-directory permissions and ownership remain the
operator's responsibility.
The offline admin CLI can create a compact logical-state copy using a
replacement key, but it does not switch active stores, securely erase old key
material, or preserve raw WAL frames; see `docs/key-migration.md`.

CI runs bounded fuzz sessions against backup-manifest verification, standalone
restore, WAL recovery, and protocol request/response decoding. The restore
target asserts that malformed input never publishes a destination and that
every accepted artifact can be reopened. These short runs complement
deterministic corruption and size-bound tests; they do not replace sustained
fuzzing or recovery qualification under hardware failures.

## Not implemented

There is a multi-architecture Dockerfile, local Neko-Tori Compose stack, and
CI image build, but no published package or local Docker runtime verification.
The Go 1.27.4 Bookworm build image and Distroless Debian 13 nonroot runtime are
pinned by verified OCI index digest; both indexes include Linux AMD64 and
ARM64. The Dockerfile frontend and GitHub Actions dependencies are pinned to
verified digests or full commit SHAs, with readable upstream version comments.
Updating a base image or action requires reviewing the upstream version and
new immutable reference together, then passing CI. Updating either base image
also requires the multi-architecture Docker build to pass.
Offline ECDSA P-256 CA and leaf-certificate provisioning is available through
`nekodb-admin pki-ca`, `pki-server`, and `pki-client`; CA custody, automated
issuance and renewal, service cutover, and revocation distribution remain
operator responsibilities. Automated key rotation, physical pruning of
archived WAL generations, and an external rollback trust anchor are not
implemented. The server library
and official Go client expose validated in-process TLS identity reloads. On
non-Windows systems, the standalone daemon also handles `SIGHUP` by reloading
its principal policy, server certificate/key, client CA bundle, and client
revocation list; Windows still requires a controlled restart because it has no
equivalent signal handler here. Principal policy changes apply to the next
request, including on an established connection; requests already dispatched
with an earlier policy snapshot may finish. Revocation can be supplied as a comma-separated
`NEKODB_REVOKED_CLIENT_SERIALS` value or an absolute
`NEKODB_REVOKED_CLIENT_SERIALS_FILE` path, but not both. The file is read as
bounded newline-separated serials on each reload, allowing operators to stage
file replacements without placing serials in process arguments. This is a
reload trigger, not automated issuance or a zero-downtime rotation guarantee;
existing connections remain active until retired. The daemon has an opt-in
scheduled compact-backup worker; after a verified generation is published, it
can compact the active WAL at a bounded configurable threshold. It is disabled
unless an existing backup directory is configured. Backup generation
retention remains bounded and verified. The
implemented economy is a bounded set of documented, compiled
operations; arbitrary user-defined rules and additional economy features are
not implemented. Moderation case storage records the original external action
status and permits one append-only, evidence-based moderator resolution for a
pending or unknown case. Discord authorization/actions remain outside NekoDB;
the caller must authenticate the reviewing moderator. Full-WAL backup mode copies up to the 256 MiB store cap;
compact backups preserve current state and receipts while omitting superseded
frames. The server/client packages have local synthetic-certificate integration coverage
only. No production-readiness or performance claim is made. Replication,
consensus, and automatic failover are not implemented. The single-store
boundary, scaling options, and design gates for future replication are
documented in `docs/replication-assessment.md`.

## Architecture self-review

No separate Architect tool is available here. This is a documented
self-review, not an independent review. Checks considered: authenticated
header and frames; strict replay; sync before acknowledgment; unknown commit
outcomes poison the handle; bounded record/file/key/receipt sizes; read-set
validation for successful and rejected transactions; and no plaintext
fallback. Remaining high-risk gaps include network-filesystem lock semantics,
key provisioning and file permissions, active-WAL pruning, automated key
rotation, sustained protocol and WAL-recovery fuzzing, server lifecycle
packaging, and recovery qualification under hardware failures.
Active compaction uses an atomic same-directory replacement and stable sidecar
lock, but older binaries do not honor that lock and must be stopped before the
operation. The local review also checked
no-follow store/config opens, bounded configuration reads, and Unix store-mode
enforcement; Windows store and private-key ACL enforcement are covered by
local and CI tests. Parent-directory trust and provisioning files for a
different service identity remain operator responsibilities. Purchase-specific checks considered
transaction atomicity across wallet/history/inventory/receipt, stable replay
semantics, item-key scoping, nonnegative balances and XP, integer overflow,
level threshold boundaries, restricted product labels, bounded XP cooldowns,
and bounded catalog/inventory sizes. Moderation case checks cover bounds,
timeout limits, idempotency, guild isolation, and concurrent case numbering.
The offline catalog loader rejects
symlinks, non-regular files, unknown JSON fields, trailing data, and files
over 8 KiB.
