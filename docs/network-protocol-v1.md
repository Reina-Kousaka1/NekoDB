# NekoDB network protocol v1 (development contract)

This contract matches the Go packages in `protocol/v1`, `server`, and `client`.
It is an early development protocol, not a stable compatibility promise.

## Transport and framing

- TLS 1.3 only. The listener requires a client certificate verified by the
  configured client CA and negotiates ALPN `nekodb/1`.
- The client verifies the server certificate chain and configured DNS/IP name.
- Client identity is the URI SAN `spiffe://nekodb.local/apps/<application-id>`.
  The identity must map to an explicit principal policy. Unknown identities are
  disconnected; there is no bearer-token or cleartext fallback.
- Each message is a four-byte unsigned big-endian JSON byte length followed by
  exactly one JSON object. The maximum frame is 1 MiB and the decoded value
  field is capped at 700 KiB. Unknown JSON fields and trailing objects fail
  closed.
- Request IDs correlate one request and response only. Mutations require a
  separate idempotency key.

The official client reuses up to four idle authenticated connections by
default; `MaxIdleConnections` can set a smaller or larger bound (maximum 64).
It also limits active requests to 32 by default; `MaxConcurrentRequests` can
set a smaller or larger bound (maximum 256). Calls above that limit fail fast
with `client.ErrClientBusy` before a connection is opened or request bytes are
sent. They may be retried by the caller because the operation was not
submitted; retries after any transport error still require the same
idempotency key for mutations because the commit outcome may be unknown.
Call `Client.Close` during application shutdown to close idle sockets. Active
requests finish normally and their connections are discarded if the client is
closed before they return. A stale pooled connection can fail a request; the
client never retries it, so a mutation with an unknown result must be resolved
using the same idempotency key.

The request and response frame decoders have Go fuzz targets in
`protocol/v1/wire_test.go`; encrypted store recovery has a separate fuzz target
in `storage/store_test.go`. Short local fuzz runs are useful parser checks, not
proof of exhaustive input coverage; CI currently runs the deterministic seed
corpus through `go test` and does not run a sustained fuzz campaign.

## Operations

| Operation | Required fields | Effect |
| --- | --- | --- |
| `capabilities` | none | Returns the authenticated principal's explicitly granted operations allowed by its role, plus protocol version. A namespaced operation is listed only if at least one configured namespace permits it; namespace names are not disclosed. This is operation-level discovery, not proof that a command definition or other business resource is provisioned. Requires an explicit `capabilities` grant and is available to controller/read-only roles. The typed JSON payload is carried in the existing `value` field to preserve the protocol-v1 response schema. |
| `health` | none | Confirms the authenticated protocol listener responded. |
| `readiness` | none | Returns readiness and bounded storage counters. |
| `stats` | none | Returns sequence, bounded counters, actual appended WAL bytes (excluding the header/checkpoint base), and the remaining WAL capacity under the store-file limit. Protocol v1 does not expose base or total file bytes. |
| `metrics` | none | Returns process-wide aggregate request, command, connection, transaction-sequence, uptime, and Go heap metrics. Requires an explicit grant. No client identities, namespaces, keys, payloads, or filesystem paths are returned. |
| `get` | namespace, key | Reads one application-scoped value. |
| `put` | namespace, key, value, idempotency key | Durable encrypted WAL transaction. |
| `delete` | namespace, key, idempotency key | Durable encrypted WAL transaction. |
| `sorted-set-read` | namespace, guild ID, set key, action | Reads a score, all bounded members, or an inclusive score range. Requires an explicit `sorted-set-read` grant. |
| `sorted-set-write` | namespace, guild ID, set key, action, member; add also requires score and an idempotency key | Adds/updates or removes one member atomically. Requires an explicit `sorted-set-write` grant and an application/admin role. |
| `counter-read` | namespace, guild ID, counter key | Reads one signed 64-bit value; response distinguishes absent from stored zero. Requires an explicit `counter-read` grant. |
| `counter-write` | namespace, guild ID, counter key, signed `amount`, idempotency key; or `expected_counter`, `expected_counter_exists`, `counter_value`, idempotency key | Atomically adds the signed delta, or performs a compare-and-swap against the expected existence/value and sets the new signed value. Both forms return a durable result and receipt. Requires an explicit `counter-write` grant and an application/admin role. |
| `hash-read` | namespace, guild ID, hash key, action `get`, field in `member` | Reads one field; `found` distinguishes absent fields from stored empty values. Requires an explicit `hash-read` grant. |
| `hash-write` | namespace, guild ID, hash key, action `set` or `delete`, field in `member`, idempotency key | Stores or deletes one field atomically and returns a durable receipt; delete also returns whether the field existed at commit. Requires an explicit `hash-write` grant and an application/admin role. |
| `set-read` | namespace, guild ID, set key, action `contains` or `members` | Checks one member or returns the complete bounded, sorted member list. Requires an explicit `set-read` grant. |
| `set-write` | namespace, guild ID, set key, action `add` or `remove`, member, idempotency key | Changes membership atomically and returns the stable changed result and durable receipt. Requires an explicit `set-write` grant and an application/admin role. |
| `list-read` | namespace, guild ID, list key, action `length` or zero-based `get` using `amount` | Reads the current bounded length or one item; `found` distinguishes an absent index from an empty item. Requires an explicit `list-read` grant. |
| `list-write` | namespace, guild ID, list key, action `push-front`, `push-back`, `pop-front`, or `pop-back`, idempotency key | Mutates the bounded list atomically. Pop retries return their original item and presence result. Requires an explicit `list-write` grant and an application/admin role. |
| `vector-collection-create` | namespace, guild ID, collection name, dimensions, idempotency key | Creates an immutable-dimension collection in the existing encrypted store. Requires an explicit grant and application/admin role. |
| `vector-upsert` | namespace, guild ID, collection, vector ID, finite vector values, idempotency key | Atomically stores or replaces one bounded dense vector and returns its durable receipt. Requires an explicit grant and application/admin role. |
| `vector-upsert-metadata` | same as `vector-upsert`, with optional bounded `vector_metadata` | Stores vector and metadata atomically. This distinct operation makes older v1 servers reject the request instead of silently ignoring metadata. Uses the existing `vector-upsert` permission grant. |
| `vector-get` | namespace, guild ID, collection, vector ID | Reads one record after checksum verification. Requires an explicit grant; controller/read-only roles may be granted this operation. |
| `vector-delete` | namespace, guild ID, collection, vector ID, idempotency key | Atomically removes one vector and adjusts the collection count. Requires an explicit grant and application/admin role. |
| `vector-search` | namespace, guild ID, collection, finite query vector, `vector_metric` (`cosine`, `dot`, `l2`), `vector_top_k` | Performs exact deterministic top-k search over at most 1,000 records. Similarities sort descending, L2 distance ascending, ties by vector ID. Requires an explicit grant; controller/read-only roles may be granted this operation. |
| `vector-search-filtered` | same as `vector-search`, with optional threshold, update-time and exact-match `vector_metadata_filter` | Applies bounded filters during exact search. This distinct operation makes older v1 servers reject the request instead of silently ignoring filters. Uses the existing `vector-search` permission grant. |
| `economy-balance` | authorized application namespace, `guild_id`, `user_id` | Reads one guild-scoped balance; absent accounts return zero. |
| `economy-reconcile` | explicitly granted application namespace, `guild_id`, `user_id` | Verifies the complete bounded wallet ledger against current wallet and bank balances and returns aggregate evidence only. Read-only. |
| `economy-daily` | authorized application namespace, `guild_id`, `user_id`, idempotency key | Atomically updates balance, daily history and durable claim result. |
| `economy-transfer` | authorized application namespace, `guild_id`, `user_id`, `recipient_id`, positive `amount`, idempotency key | Atomically debits one wallet, credits another, and records transfer history and result. |
| `economy-adjust` | explicitly granted admin principal, namespace, `guild_id`, target `user_id`, operator `actor_id`, nonzero signed `amount`, bounded `reason`, idempotency key | Atomically applies one operator correction, records actor and reason in the wallet ledger, and returns the stable committed balance. Application, controller, and read-only roles are denied even if granted the operation. |
| `moderation-history` | explicitly granted application namespace, `guild_id`, and either `limit` from 1 to 20 or one positive `moderation_case_number` | Returns newest cases for the guild or one exact guild-scoped case; exact lookup uses no `limit`. This operation is not granted to read-only or controller roles. |
| `moderation-automod` | explicitly granted application namespace, `guild_id`, action-specific fields | Reads or version-updates one guild's detection-only policy, records one content-free detection, or reads up to 20 recent events. It is not granted to read-only or controller roles. |
| `command-register` | admin-granted namespace, target application ID, command name, versioned definition JSON | Atomically installs or updates one allowlisted data-only command definition. Definition version and content form its idempotency identity. |
| `command-execute` | application-granted namespace, command name, `guild_id`, `user_id`; purchases require `item_id`; wardrobe changes use `slot` and optional `item_id`; refunds require `purchase_reference`; social commands use `social_action` and, for an interaction, `recipient_id`; relationship commands use `relationship_action` and a target `recipient_id` for proposals; upgrade commands use `upgrade_action`; company commands use `company_action`, optional `company_id`, and `company_name` when founding or renaming; property commands use `property_action`; mining-rig commands use `mining_rig_action`; mutations require an idempotency key | Executes configured rewards, XP awards, profile/balance reads, transfers, catalog reads and purchases, inventory and wardrobe reads, wardrobe changes, one-time purchase refunds, moderation-case recording, bounded Modmail lifecycle actions, encrypted Modmail transcript and delivery-outbox operations, consent-gated social actions, guild-scoped relationship lifecycle transitions, atomic work-reward upgrades, virtual company portfolios and revenue, virtual property portfolios and income collection, and non-convertible virtual mining-rig purchases, electricity payments, and asset production. |

`economy.bank.v1` definitions implement `deposit` and `withdraw` through
`command-execute` using the bounded `bank_action` field and positive integer
`amount`. Wallet and bank balances, the transaction history entry, and the
idempotency receipt commit atomically in the same guild-scoped account. A
profile read returns both balances consistently. Legacy account records without
a bank balance are interpreted as having zero in the bank. Retries with the
same key and payload return the original committed balances; changed payloads
are rejected.

`economy.mining-rig.v1` definitions provide `rig` actions `status`, `build`,
`power`, and `collect`. Purchase and electricity costs are NekoCoins recorded
in the wallet ledger. Produced units use a separately stored, guild-scoped
virtual asset balance and history; they cannot be converted into NekoCoins or
real cryptocurrency. A rig has a single 24-hour paid production cycle. Power
cannot be paid twice for an active cycle, collection before readiness fails,
and elapsed cycles do not accumulate. The rig retains the asset identifier
and economic terms from its purchase, so later definition edits cannot change
its already-owned asset or silently alter its price. Same-key retries return
the durable original result; concurrent repeated collection can only credit
once. This is a fixed simulation, not mining hardware or a real wallet.

The application namespace is checked against the principal policy; Discord
guild and user identifiers are separate fields and remain strings. Economy
records are isolated by both the authenticated application identity and the
authorized namespace, as are ordinary key-value records. A repeated daily
claim with the same idempotency key returns its original committed result; a
different key during cooldown is rejected. For the legacy `economy-daily`
operation, reward and cooldown are configured by `NEKODB_DAILY_REWARD` and
`NEKODB_DAILY_COOLDOWN` (defaults: 100 and 24 hours). For `command-execute`, the
stored versioned definition controls those values. Weekly and work rewards use
separate per-kind, per-guild, per-user rolling cooldown records and fixed
integer amounts from their definitions; weekly defaults are not implicit, and
operators set the cooldown explicitly. Only application/admin
principals explicitly granted these
operations can claim or transfer; read-only/controller roles may be granted
the balance read but cannot mutate wallets. Transfers require distinct users,
reject insufficient funds and overflow, and cannot cross guild boundaries.
Replaying a transfer with the same idempotency key returns the original result;
reusing that key for a different transfer is rejected.

The `economy.slots.v1` command kind configures a bounded three-reel Neko Coins
game using `max_bet`, `cooldown_ms`, and weighted `slot_symbols`. Each symbol
has an operator-defined gross payout multiplier in basis points; only three
matching symbols pay, and non-matches lose the wager. A spin atomically debits
the wager, credits any gross payout, writes its wallet ledger entry, records
the result and cooldown, and stores an idempotency receipt. An exact replay
returns the original symbols and balance without generating a new spin;
reusing the key with a different wager is rejected. This operation has no
real-money or external cryptocurrency functionality.

The `economy.coinflip.v1` command kind enables a guild-scoped Neko Coins wager.
Its definition contains a positive `max_bet` and `cooldown_ms`; execution
supplies `item_id` as `heads` or `tails`, a positive `amount`, and an
idempotency key. NekoDB selects either outcome with `crypto/rand`. A correct
guess receives a gross payout of twice the wager; an incorrect guess loses the
wager. The wallet update, cooldown, result, ledger entry, and idempotency receipt
are committed atomically. Exact retries return the stored result without a
second wallet mutation; changing the choice or bet with the same key is
rejected. This is a virtual game only and has no real-money or wallet function.

The `economy.rockpaperscissors.v1` command kind uses the same bounded
`max_bet` and `cooldown_ms` controls. The request supplies `item_id` as
`rock`, `paper`, or `scissors`, a positive `amount`, and an idempotency key.
NekoDB chooses its move with `crypto/rand`. A win pays twice the wager gross,
a tie refunds the wager, and a loss pays nothing. The wallet update, cooldown,
recorded moves, ledger row, and retry receipt are one atomic storage
transaction. The persisted result makes duplicate interaction delivery
replay-safe without drawing again. This is a virtual game and never uses real
money or external assets.

The `economy.opencrates.v1` command opens one to ten configured inventory
crates per request. Definitions identify the crate item and contain at most 32
unique weighted rewards, each granting a bounded positive item count. The
total weight is at most 65,535 and the crate cannot reward itself. NekoDB
checks the user's guild-scoped inventory, selects rewards with `crypto/rand`,
and atomically consumes the crates, grants all selected items, records the
result and cooldown, and persists an idempotency receipt. An identical retry
returns the stored rewards without consuming inventory again; reuse of the
same key with a different quantity is rejected. No wallet coins are created
or debited by this operation.

The `economy.fishing.v1`, `economy.mining.v1`, and `economy.crime.v1` command kinds accept between
1 and 32 configured outcomes. Each outcome has a unique bounded ID, a safe
display name, a positive integer NekoCoin amount, and a positive relative weight;
the total weight is at most 65,535. NekoDB selects an outcome with
`crypto/rand`, then atomically commits the selected outcome, wallet credit,
rolling per-kind cooldown, history, and idempotency receipt. A retry returns
the original committed outcome even if the command definition is later
updated. These activities have independent cooldowns. `economy.crime.v1` is a
virtual, configured random reward: it does not target or debit another member
and has no penalty outcome. It has no real-money conversion.

The `economy.rob.v1` command kind accepts a guild member as `recipient_id`.
Its stored definition sets `cooldown_ms`, `rob_success_bps` (1..10,000), and
`rob_max_amount`. NekoDB chooses the result with `crypto/rand` and atomically
records the attempt and cooldown. A successful attempt transfers at most the
target's current wallet balance and configured cap; a failed attempt changes
no wallet balance. Either result is durable and idempotent. Only successful
transfers append the paired wallet-ledger entries. Robbery is a fictional
NekoCoin mechanic, has no real-world value, and cannot create negative balances.

The `economy.stockmarket.v1` command kind provides a guild-isolated virtual
share market. Administrators configure 1–16 assets with a stable ID, display
name, initial/minimum/maximum NekoCoin price, and maximum daily movement from
0 through 2,000 basis points. The first quote creates the asset at its configured
initial price without a same-day movement. On later UTC dates, the first quote
or trade moves the previous stored price by a uniformly selected integer amount
in the configured positive or negative range, then clamps the result to the
configured bounds. Prices use integer arithmetic; a missed UTC day is not
replayed or compounded later. Market ticks, idempotency receipts, and any trade commit in
one storage transaction. `quote` and `portfolio` return guild-scoped views;
`buy` and `sell` accept 1 through 1,000,000,000 shares. Trades atomically update
the wallet, share position, ledger, and replay receipt. Wallet-history entries
include the virtual asset ID and share count alongside each NekoCoin delta.
An asset may configure a daily dividend rate from 0 through 1,000 basis points
(at most 10%). The `dividend` action credits a member once per UTC day based on
their current shares and the current virtual asset prices; payout arithmetic
uses integer NekoCoins and truncates fractional coins. Market ticks, idempotency
receipts, wallet changes, and trade or dividend ledger entries commit atomically.
Retrying the same action returns its original result, while reusing the key with
a different action or payload is rejected. A separate dividend request after
the daily payout is rejected. This is a fictional simulation using NekoCoins;
it does not represent securities or cash.

The separate `economy.crypto.v1` command kind provides 1–16 guild-scoped
virtual token assets with a stable ID, safe display name, and fixed positive
exchange rate in whole NekoCoins. `crypto_action` is `market`, `wallet`, `buy`,
or `sell`; `buy` and `sell` use `item_id` and `quantity` for the asset and whole
token units. A trade updates the NekoCoin wallet, token holding, ledger, and
durable idempotency receipt in one transaction. Each member can hold up to 16
configured token types and at most 1,000,000,000 units of each. The exchange
rate remains fixed until an operator publishes a new version; changing that
rate also changes the redemption value of existing holdings, so it requires
operator review. The feature has no real-money conversion, blockchain,
external price feed, or external wallet. Its product limits and example JSON
are documented in [`virtual-crypto.md`](virtual-crypto.md).

The `economy.company.v1` command kind uses a positive configured founding cost
and a fixed positive daily NekoCoin revenue, each bounded at 1,000,000,000.
Each guild member can found one company in that guild. The first collection is
available immediately; subsequent collections require 24 hours after the
previous collection. Missed intervals do not accumulate. `company_action` is
`status`, `found`, `rename`, `collect`, or `upgrade`; founding and renaming
supply a bounded UTF-8 `company_name`. Renaming changes only the owner's
guild-scoped company record and history; it does not change the wallet or add
a fictional money movement to the NekoCoin ledger. An unchanged name is
rejected. Upgrade configuration is either absent or includes a bounded
base cost, nonnegative linear cost step, positive daily revenue increment, and
maximum level from 1 through 50. Upgrade cost is `base + current_level × step`.
The server stores the company's daily revenue and level, and each upgrade
atomically charges the owner, increments that stored revenue and level, and
records a `company-upgrade` ledger entry. Company data, wallet changes, ledger
entries, history, and idempotency receipts are committed atomically. These are
virtual role-play amounts, not real businesses or investments.

A command definition may instead use a bounded `company_assets` catalog of up
to 16 distinct virtual company types; it cannot mix catalog and legacy fixed
terms. Portfolio requests use `company_action` `catalog`, `status`, `found`,
`rename`, `collect`, or `upgrade`. `company_id` selects a configured type for
all but `catalog`; read-only `status` may omit it to list the portfolio.
Founding, renaming, collecting, and upgrading require an idempotency key and
commit atomically. A member can own one company per configured type. Founding
cost, revenue, and upgrade terms are stored with each company and remain fixed
when a later command-definition version changes catalog prices. Removing a
type that still has owned records fails closed. Portfolio records use a
separate keyspace; the old one-company records are preserved and are not
automatically migrated. See [`company-portfolios.md`](company-portfolios.md).
If the requesting member has a legacy single-company record, portfolio access
fails with `COMPANY_LEGACY_CONFLICT` until an explicit migration is provided.

The `economy.property.v1` command kind supports the original fixed property
fields and an optional bounded `property_assets` catalog (up to 16 types).
Each catalog entry has a stable lowercase ID, display name, purchase cost, and
fixed daily NekoCoin income, with each amount bounded at 1,000,000,000. When
both the old fixed fields and the catalog are configured, requests without a
`property_id` keep using the original single-property record. The request's
`property_id` selects a catalog item. `property_action` `catalog` lists all
catalog types; `status` with a `property_id` inspects one; `buy` and `collect`
require a `property_id`. A member can own one of each
catalog type per guild. Purchases record their timestamps and debit the wallet
atomically. Each owned type's first income collection is available
immediately, then once per 24 hours; missed periods do not accumulate.
Property state, wallet changes, ledger entries, history, and idempotency
receipts commit in one transaction. Catalog records use separate versioned
keys; old single-property records are preserved and are not implicitly
migrated into the catalog. A catalog update does not reprice owned assets:
their purchase price and daily income are retained in the durable asset record.
These are game assets only; they have no
real-world title, cash value, or transfer path.

Sorted-set operations derive their persistent identity from the authenticated
application certificate, authorized namespace, guild ID, and set key. Clients
cannot select another application's storage scope. `sorted-set-read` supports
`score`, `members`, and `range`; range bounds are inclusive, optional, and
limited to at most 256 returned entries. Over-limit ranges fail rather than
silently truncate. `sorted-set-write` supports `add` and `remove`; it returns a
durable receipt and stable `set_changed` result for retries with the same
idempotency key. The server scopes this identity to the authenticated
application, namespace, and guild, so the same key can be used independently
in another scope. Reusing it for a different operation or payload within one
scope is rejected. `read-only` and `controller` principals may use only the explicitly
granted read operation, never writes. Scores are signed 64-bit integers and
remain lossless on the wire.

Counter operations derive their storage identity from the authenticated
application certificate, authorized namespace, guild ID, and counter key.
`counter-write` accepts positive, zero, or negative signed 64-bit deltas and
fails without consuming the idempotency key on overflow. The committed result
is returned unchanged when the same key and delta are retried, even if later
increments have occurred; reusing a key with a changed delta is rejected.
It also accepts a conditional write using all three fields
`expected_counter`, `expected_counter_exists`, and `counter_value` instead of
`amount`. The existence bit distinguishes a missing counter from an explicit
zero; an absent expected value must be zero. A stale expected state returns
`COUNTER_CONFLICT` without committing or consuming the idempotency key, so the
caller may reread and retry with the same key. A committed CAS replay returns
its original value; changed payloads under the same key are rejected. The
conditional write is one storage transaction, so it remains safe across
concurrent clients connected to the same NekoDB process.
Idempotency identity is scoped independently by application, namespace, and
guild. `read-only` and `controller` principals may read counters only when the
specific operation and namespace are granted. The protocol exposes this
primitive, but it does not make an Economy ledger or a Tori command by itself.

The `economy.purchase.v1` command uses a bounded, versioned catalog of at most
64 products. Each product may set `stock_limit` from 1 through
1,000,000,000; omitted or zero means unlimited. Limited-stock counters are
per guild and item, and begin counting purchases when the limited-stock
definition is first used. Reducing a limit below the already sold count leaves
the item sold out until refunds reduce that count or a later definition raises
the limit. A product may optionally include `pricing: {"step": 2, "floor": 10,
"ceiling": 100}`. This requires positive limited stock, a nonzero signed step,
and `floor <= price <= ceiling`; the current price is `clamp(price + step *
prior_sales, floor, ceiling)`. Dynamic bounds and steps are capped to keep
arithmetic bounded. Positive steps increase prices as stock sells; negative
steps decrease them. A read-only catalog execution returns the current price,
configured limit, and remaining count from one consistent store view. That view is informational;
the purchase transaction is authoritative if another user buys at the same
time.

A purchase recomputes the current price from the transaction's stock counter,
then debits the wallet, checks and decrements limited stock, increments
the guild-scoped item quantity, records history, and stores its idempotency receipt
in one transaction. Replaying the same item and key returns the original
receipt; using that key for a different item is rejected. Product names use a
restricted plain-text character set to prevent mentions and markup injection.
The purchase reference is the original purchase idempotency key and is returned
with the receipt. `economy.refund.v1` accepts that reference only for the same
guild, application namespace, and user. It atomically credits the original
price, decrements one matching inventory unit, and records refund history,
idempotency receipt, and a permanent one-refund marker. Replaying the same
refund key returns its original result; a different key cannot refund the same
purchase again. Refunding a limited-stock purchase also returns one unit to
its guild stock counter in that transaction. A reference is not a bearer credential: callers are still
scoped by their authenticated application identity and the supplied guild/user.
Refunds are not available through the legacy `economy-purchase` operation.
The `economy.marketplace.v1` command is a separate guild-scoped player market.
Register `market` with one to 64 canonical products containing only safe item
IDs and display names; client requests cannot supply or override item names.
`marketplace_action` supports `browse`, `list`, `buy`, and `cancel`. Browse
accepts an optional `marketplace_cursor` and returns at most eight offers from
the command engine. List accepts a configured `item_id`, positive `quantity`
(at most 10,000), positive per-item `amount`, and an idempotency key. It moves
owned, unequipped copies into escrow atomically. Buy accepts a `listing_id`,
quantity, and idempotency key; buyer debit, seller credit, item transfer,
remaining-offer update, both wallet ledger entries, and the durable result are
one transaction. Cancel is seller-only and returns remaining escrow atomically.
Offers cannot cross guild boundaries, members cannot buy their own offer, and
the per-guild active-offer limit is 500. Mutations use durable receipts;
reusing a key with a changed payload is rejected. The official Go client
exposes `ExecuteMarketplace` and does not retry writes automatically. See
[`marketplace.md`](marketplace.md) for the definition and full behavior.

The `economy.inventory.v1` command reads a consistent, sorted inventory with
at most 64 distinct item IDs. Reaching that bound fails closed; entries are
never silently truncated. Purchases and inventory are isolated by application,
namespace, guild, and user.

The `boutique.wardrobe.v1` definition contains a bounded allowlist of cosmetic
item IDs, display names, and slots. A read returns at most 16 equipped slots
from one consistent view. Equipping requires the item to exist in the current
definition and the user's inventory in the same application namespace and
guild; inventory quantity is not consumed. Clearing a slot uses an empty
`item_id`. The slot state, audit history, and idempotency receipt commit in one
WAL transaction. Replays return the original result, while reusing the key for
a different slot or item is rejected. The definition does not grant authority
to equip items owned in another guild or by another user.

A refund that would remove a member's last owned copy of an equipped item is
rejected with `ITEM_EQUIPPED`. Clearing the slot and submitting the refund with
a new idempotency key permits the operation.

Preset operations use `preset_action` (`list`, `save`, `apply`, or `delete`)
and a bounded lowercase `preset_name`. Each guild member can retain up to ten
presets, each containing at most 16 slots. Applying validates each saved item
against the current allowlist and inventory, then replaces all equipped slots
atomically. Mutating preset operations require an idempotency key; a replay
returns the original structured result. Empty list responses are encoded as
`wardrobe_presets: []`.

The `moderation.case.v1` definition accepts a typed action, target ID, optional
reason, timeout duration, and a `purge_limit` from 1 to 100 for purge cases.
For purge, `target_id` is the channel ID; NekoDB stores the requested limit,
not a claim about how many messages Discord ultimately removed. The legacy invocation records an already
confirmed outcome. New callers can use `moderation_phase: "begin"` to reserve
a durable `pending` case before an external action, then use
`moderation_phase: "complete"` with `moderation_outcome` set to `succeeded`,
`failed`, or `unknown`. A pending case is idempotent and must not authorize
repeating an external action. Final outcomes cannot be changed; an ambiguous
result remains `unknown` until a separately authorized reconciliation
review is recorded. `moderation_phase: "reconcile"` appends one
evidence-based moderator review to a pending or unknown case. It requires a
positive `moderation_case_number`, `moderation_outcome` of `succeeded` or
`failed`, and a non-empty reason containing the review evidence. The original
execution `status` is preserved; the response and history separately expose
`resolution_outcome`, `resolved_by`, `resolution_note`, and `resolved_at`.
The append is idempotent, cannot be replaced by a different review, and never
performs or retries a Discord action. Applications must require a private,
freshly authorized moderator workflow before sending this operation. NekoDB
does not validate Discord role hierarchy or execute Discord REST calls. Case numbering is monotone within the application,
namespace, and guild. Case data, counter, and idempotency receipt commit
atomically. The same request key returns the original case; reuse with changed
case data or outcome is rejected. Timeouts must be positive, millisecond-aligned,
and no longer than 28 days; other action types cannot carry a duration. Reasons
are limited to 512 bytes.

`moderation-automod` supports `get-config`, `set-config`, `record-detection`,
and `history`. Configuration is isolated by authenticated application,
namespace, and Discord guild. Policies are disabled until an application
administrator explicitly enables them; each configuration update carries an
expected version and a separate idempotency key. The only supported rules are
`mention-burst` (threshold 3–10), `repeated-message` (threshold 2–10 and a
1-second to 10-minute window), and `invite-link` (threshold 1). NekoDB stores
no message bodies or content digests. A detection record contains only guild,
channel, user and message IDs, rule ID, timestamp, and a server-assigned
ordinal. Per-guild history is a fixed ring of at most 1,000 records; reads are
bounded to 20. Event idempotency receipts expire after 30 days and require a
verified checkpoint-v3 store. An older store fails this write with
`UPGRADE_REQUIRED`; it must be upgraded through the documented verified
checkpoint process. Read-only and controller roles remain denied even if a
policy lists this operation. This operation records detections only and never
authorizes or performs Discord moderation actions. A replay remains a no-op
while its receipt is live. If the bounded history ring has since evicted the
original event, the replay response has no history ordinal.

The `economy.experience.v1` definition awards one fixed integer XP amount and
enforces a per-user rolling cooldown of at least 60 seconds in each guild. The
award, updated total, history entry, and idempotency result commit atomically.
Replaying an event key returns its original result; a different key during
cooldown is rejected. Levels start at 1 and follow
`level = 1 + floor(sqrt(total_xp / 100))`; the next level begins at
`100 * current_level²` XP. Profiles read XP and level consistently with the
wallet and daily streak.

The `economy.prestige.v1` definition configures `prestige_required_level`
(2 through 1,000,000). `command-execute` uses `prestige_action: "claim"` and
requires an idempotency key. A claim is accepted only when the member's global
guild XP reaches the configured level, then atomically resets that XP to zero,
increments the guild-scoped prestige count, and writes history plus a durable
receipt. A replay returns the original result. It never credits NekoCoins or
changes the separate career-progress records. The existing XP-award cooldown
timestamp remains in place across a prestige reset.

An `economy.purchase.v1` definition also serves a read-only catalog view when
executed without an item ID or idempotency key. The returned products are
sorted by stable item ID and come from the exact versioned definition used to
charge purchases; catalog reads do not write to the store.

Purchase products may optionally set `category: "nails"` and a `nail_design`
object. The versioned object requires one to four hexadecimal colors, an
allowlisted shape, length, finish, rarity, a bounded plain-text design label,
and an optional season. Unknown categories, incomplete metadata, invalid
colors, and unsupported enum values are rejected during command registration.
The read-only catalog returns the same metadata; purchase accounting remains
the existing atomic wallet, inventory, stock, history, and idempotency path.

A product may also include `preview_url`, an HTTPS URL of at most 512 bytes.
Credentials, query parameters, fragments, nonstandard ports, whitespace, and
Discord mention syntax are rejected. NekoDB validates its syntax but does not
check reachability or whether the host is public, and never fetches the URL.
The link is returned as presentation metadata by the read-only catalog;
operators must configure only public, non-secret links because catalog readers
can see this value.

A purchase definition may optionally set `rotation` with an `interval_ms`
between one hour and seven days and a `count` between one and thirty. Its
products become the candidate pool; each product may set `rotation_weight`
between 1 and 1000 (omitted or zero means weight 1). NekoDB selects without
replacement using a stable hash of the application, namespace, guild, command
version, and fixed UTC period. The same definition therefore returns the same
catalog after process restarts without a local rotation timer or per-guild
timer state. A new definition version intentionally starts a new selection.
Calendar collection filtering happens before rotation. The catalog result
remains sorted by item ID.

For rotated products with limited stock, the guild-scoped stock counter is
bound to the rotation generation. A new period starts with fresh stock. The
counter reuses the existing per-guild/per-item slot, avoiding an unbounded
stock-key history. Purchase receipts retain their original generation and
resolve idempotent retries after a period boundary. Refunding an older
generation credits the original purchase and inventory but does not add stock
to the currently active rotation. Non-rotating definitions retain existing
stock behavior.

The read-only `boutique.calendar.v1` command evaluates a versioned Fashion
Calendar definition. It requires an IANA time zone and configured day, evening,
and night windows; optional recurring seasons use explicit inclusive month/day
ranges. Events are explicit ISO dates and optional region tags, so movable or
regional holidays are maintained as data instead of guessed by code. Bounded
per-guild overrides can select a time zone, region, and default collection;
rules can also be scoped to a guild and match season, local weekday, time
segment, and/or an explicitly configured event. The highest priority matching
rule wins, with collection ID as a stable tie-break. The result is recomputed
from the current instant, so restarts do not reset or shift a rotation timer.
A purchase definition may name one calendar command and assign selected
products to collection IDs. The catalog then exposes only unscoped products
and products in the guild's active collection. A new purchase of an inactive
collection item is rejected; an already committed idempotent retry still
returns its original receipt after the collection changes. Availability uses
the active versioned calendar definition but does not mutate catalog data.

Command definitions are stored separately for each application identity and
namespace. Only `admin` principals with the explicit `command-register`
operation, an authorized namespace, and a matching `command_targets` allowlist
entry can write a target application's definitions. Application clients can
execute definitions only with an explicit `command-execute` grant. Definitions
contain no scripts or expression language; only the compiled command kinds
above can run. Definition versions must increase for changes. Registration
retries for the same application, namespace, name, version, and content are
idempotent; changing content at an existing version is rejected. Mutating
execution receipts preserve the definition version that committed, including
when a later version is installed. Operators must provision definitions with
an authorized admin client before enabling the corresponding user-facing
command; the application certificate cannot register them.
The offline `nekodb-admin command` utility accepts a strict JSON catalog file
through `--products-file` (maximum 8 KiB) for purchase definitions.

The `persona.response.v1` command kind serves bounded, data-only response pools.
An execution supplies `response_context` and may supply `response_locale` as a
short BCP-47-style language tag. The engine selects an exact locale first, then
the language-only variant, then the untagged default pool. If none exists, the
request fails closed. The protocol request ID is the stable selection key, so
retries of the same request, locale, and definition version return the same
weighted choice.
Each definition permits at most 16 variants, with a maximum of 320 UTF-8 bytes
per response. Weights are positive and total at most 65,535 per context and
locale.
Control characters, Discord mention syntax, `@everyone`, and `@here` are
rejected. Responses contain no executable templates or interpolation. An
authorized admin can publish a higher definition version and clients receive
the new pool without a client rebuild. The response is read-only and does not
persist user content or personal response history.
The offline `nekodb-admin command` accepts these variants through
`--responses-file` (strict JSON, maximum 8 KiB); operators must stop the
database before registration and increase the definition version when changing
the pool. The application identity can execute the named command only if its
certificate policy grants `command-execute` for that namespace.

Storage keys are scoped by both certificate identity and namespace. Two
applications granted the same namespace still have separate key spaces.
Mutation retries with the same application, namespace, and idempotency key
return the existing receipt only when the semantic request digest matches.
Timeouts are never automatically retried by the Go client.
If an optimistic transaction detects that a key or scanned page changed before
commit, the server returns `TRANSACTION_CONFLICT`; no transaction was
committed. A caller may retry the same logical request with the same
idempotency key, subject to the operation's current business rules. This is
distinct from `COMMIT_UNKNOWN`, where the caller must first resolve the stored
receipt or reopen the database before deciding what happened.

The server detects the earlier unscoped economy key layout at startup and
refuses service with `ErrLegacyEconomyRequiresMigration`. It does not guess
which application or namespace owns those balances. A future migration must
explicitly map each legacy economy dataset to its intended identity and
namespace before this server version can open that store.

## Wallet transaction history

The `economy-history` operation returns a bounded newest-first page of a
single `(application identity, namespace, guild, user)` wallet ledger. The
request reuses the opaque `key` field for a continuation cursor and `limit`
for a page size from 1 through 19. The response contains signed wallet and
bank deltas, resulting balances, transaction kind, timestamp, and an opaque
transaction digest; it does not return the idempotency key or a raw storage
key. Cursors are bound to the exact guild/user wallet and rejected for other
wallets. Grant `economy-history` explicitly to each principal that needs this
read operation. The result is private to that wallet; the server does not
authorize Discord visibility, which remains the caller's responsibility.

## Wallet ledger reconciliation

The `economy-reconcile` operation verifies one wallet's complete ledger from a
consistent store view. It checks contiguous sequences, unique entry IDs, the
wallet and bank balance chain, and the current account. The operation is
read-only and returns only the wallet's guild/user IDs, entry count, and
consistency result; it does not return transaction references or repair data.
Unknown legacy baselines, inconsistent history, corruption, and ledgers above
100,000 entries fail closed. Because the audit scans and holds the complete
bounded ledger in memory, grant this operation only to principals that need it.
The per-application request rate limit also applies.
An unverified result uses `INCONSISTENT`, `UNKNOWN_BASELINE`, or
`LIMIT_EXCEEDED`; operational failures use `UNAVAILABLE`. The response carries
aggregate wallet identity and entry count where available, but never ledger
references.

Daily rewards, reward claims, purchases, refunds, transfers, wallet/bank
moves, and administrator adjustments write their ledger record in the same WAL transaction as the balances,
existing operation history, and idempotency receipt. A transfer records one
entry for each wallet in that single commit. Replaying a mutation does not add
another ledger entry. XP-only changes do not create a currency entry. The
ledger is additive: records created before this feature are not backfilled,
and the pre-existing operation-specific history remains intact. Storage use
increases by one bounded record per affected wallet and one sequence counter
per wallet; reaching existing store limits fails the entire transaction.

## Authorization

Principal policy is configured in-process and denies by default. A principal
must explicitly list namespaces and operations. Roles are `admin`,
`application`, `controller`, and `read-only`; `controller` and `read-only`
roles cannot write even if `put` or `delete` appears in their operation list.
`economy-adjust` additionally requires the `admin` role, an explicit operation
grant, an operator actor ID, a nonempty bounded reason, and a stable
idempotency key. Tori's application identity is not permitted to use this
operation; operator corrections should use a separately protected admin
credential and must not put secrets or sensitive personal data in the reason.
An `admin` role is not an automatic wildcard: every namespace and operation is
still explicitly listed. Rate limits are per authenticated application, with
a bounded token bucket and connection cap.

The `metrics` operation is process-local and aggregate-only. It reports
completed request and command counts with accumulated durations, accepted and
active connections, the durable store sequence, current and maximum storage
and WAL bytes, successful and failed compaction attempts with accumulated
duration and the last successful compaction time, serialized transaction
commit attempts and failures with accumulated duration and the last successful
commit time, uptime, Go heap allocation and system bytes, goroutine count, and
GC count. Transaction commit counters include idempotent replays that reach the
serialized commit path; invalid requests rejected earlier are not counted.
Transaction and compaction metrics reset when the process reopens the store;
they are not persisted. It has no per-principal or per-namespace labels. The
metrics request is recorded after its response, so it does not appear in its
own snapshot. These counters are not a durable audit log or a latency
histogram. `controller` and `read-only` principals may call it only when
explicitly granted.

## Certificate lifecycle and remaining boundaries

Client certificate serial numbers can be placed on the configured revocation
list. An embedding process can call `Server.ReloadTLS` with a complete server
certificate/key pair, client CA bundle, and replacement serial list. The method
validates the complete replacement before atomically publishing it; an invalid
pair, CA bundle, or serial list leaves the prior policy active. New TLS
handshakes use one immutable configuration generation, so they cannot observe
a mixed certificate/CA/revocation state. Publishing a serial revocation also
closes active connections authenticated with that serial. Active client chains
are revalidated against the replacement CA bundle, so retiring a CA closes
sessions authenticated only by that CA. A handshake racing with replacement is
checked against the new trust and revocation state before its first request.
An in-flight operation may have an unknown outcome when the connection closes;
clients must resolve it with the original idempotency key.
Certificate, private-key, and CA files are opened as bounded regular files
without following final-component symlinks or Windows reparse points. Their
respective PEM limits are 64 KiB, 64 KiB, and 1 MiB.
Client CA bundles are limited to 128 CA roots, and the client certificate is
checked for current validity, client-auth EKU, and a valid application URI SAN
before it is installed. Server revocation lists are capped at 10,000 serials.

For CA rollover, first load an overlap bundle containing old and new roots,
issue and deploy replacement client certificates, then load a bundle containing
only the new root and revoke any remaining old client serials. Server
certificate rollover can use the same staged-file approach. The official Go
client's `ReloadTLS` validates and swaps the server trust roots and client
identity, then closes idle connections from the old generation. In-flight
requests may complete on their original authenticated connection; that
connection is not reused afterwards. If identity rotation races with a new
connection setup, the client returns `ErrTLSIdentityChanged` before writing a
request, and it never retries automatically.

On non-Windows systems, the standalone daemon handles `SIGHUP` by reloading
the bounded principal policy from `NEKODB_PRINCIPALS_FILE`, followed by the
configured server certificate/key, client CA bundle, and client revocation
policy. Each candidate is validated before its corresponding state is
replaced. An invalid principal policy leaves the previous authorization map
active; an invalid TLS candidate leaves the previous TLS generation active.
The principal change applies to the next request, including requests on an
already established TLS connection. A request already dispatched with its
previous policy snapshot may finish under that snapshot. Revocation serials can come from either
`NEKODB_REVOKED_CLIENT_SERIALS` (comma-separated) or
`NEKODB_REVOKED_CLIENT_SERIALS_FILE` (absolute path to a bounded, newline-
separated file); configuring both is rejected. Replace certificate and policy
files atomically before signaling. On Windows, restart the daemon to apply
policy and TLS file changes. This is not an automated certificate
issuance, zero-downtime, or production-readiness claim. The client must
independently call its `ReloadTLS` method to trust a changed server CA or use a
replacement client identity.

The server library, daemon entry point, and multi-architecture container build
definition exist, but there is no TLS certificate provisioning tool, persistent
policy store, audit stream, or backup/restore network operation. Protocol and
store recovery fuzz targets exist, but sustained fuzz campaigns have not been
run. The daemon
defaults to loopback; non-loopback binding requires
explicit configuration opt-in and still requires valid mTLS certificates.
The daemon's configured lifecycle is exercised in a local integration test
with synthetic keys/certificates and a temporary store. Neko-Tori has a
vendored protocol client and an automated loopback mTLS integration test; no
live Discord runtime or production database is part of those tests.

Hash, set, and list protocol operations use the same application-certificate,
namespace, guild, and key scoping rule as counters and sorted sets. Writes require
their own explicit operation grants; configuration examples do not grant these
operations automatically. Read-only and controller roles can use only the
corresponding explicitly granted read operations. Mutations require a stable
idempotency key distinct from the request correlation ID. Hash field values and
list items remain bounded by the typed storage APIs (64 KiB); set membership is
bounded to 256 members. List reads return one indexed item at a time, avoiding an
unbounded list response. Hash-wide enumeration is intentionally not exposed.
These additive operations use the existing protocol-v1 frame and do not change
the persistent data format.

Collection mutation responses use the operation-neutral `changed` field and
return the durable `receipt`; list length responses use `list_length` rather
than overloading the signed counter response. Set membership reads use
`set_exists`, and list/hash item reads use `found` with `value` where applicable.

## Voluntary cosmetic transformations

The `persona.transformation.v1` command kind stores an application-scoped,
guild-scoped cosmetic choice for the invoking member. Its versioned definition
contains up to 32 allowlisted variants with a display name and bounded ear,
tail, and outfit identifiers. `transformation_action` accepts `set`, `profile`,
or `restore`; `preset_name` selects a configured variant for `set`, and the
request idempotency key makes the mutation safe to replay. A selected look
expires after one hour. Reads report expired looks as inactive without a
background write. Restore deletes the active state and stores its receipt in a
single transaction. The database does not modify Discord roles, nicknames, or
account profile fields, and this command contains no target-member field.

## Consent-gated social interactions

The `social.interaction.v1` definition is named `social` and configures a
guild-scoped actor cooldown from one second to 24 hours. `social_action` accepts
`opt-in`, `opt-out`, `hug`, `boop`, `compliment`, or `highfive`. Consent is off
by default; opt-in/out always changes only the invoking member's own preference
for that application, namespace, and guild. A social action requires both
members to have opted in and rejects self-interactions. The actor cooldown,
idempotency receipt, and result are committed atomically. Reusing an
idempotency key with changed action data is rejected. A duplicate consent
request reports the current stored consent and update time without reapplying
the original setting. Consent receipts remain permanent: expiring them without
a protocol-level stale-request rejection guarantee could let an old opt-in be
reapplied after opt-out. The feature stores no message text or queryable
interaction timeline. Relationship lifecycle is a separate command kind.
See [`social-interactions.md`](social-interactions.md) for capacity and
Discord-side validation boundaries.

## Guild-scoped relationship lifecycle

The `social.relationship.v1` command definition is named `relationship`.
`relationship_action` accepts `get`, `propose`, `accept`, `decline`, `cancel`,
or `divorce`. `get` returns only the caller's current pending or accepted
relationship and requires no idempotency key. A proposal supplies the target in
`recipient_id`; the caller must verify that the target is currently a member of
the guild before submitting it. The database never calls Discord. The target
must accept the proposal before it becomes active. Only the recipient may
accept or decline, only the proposer may cancel, and either participant may
divorce an accepted relationship. Each member can have at most one active
relationship per guild.

Each mutation requires a stable idempotency key. State, both participants'
guild-scoped references, and the durable result receipt are written in one
transaction. Replays return the original result, while a changed request under
the same key is rejected. Declined, cancelled, and divorced relationships are
removed from the current-state records; permanent receipts retain enough result
data for safe retries, but there is no queryable relationship history. This
feature does not affect the economy. It is an additive protocol-v1 field and
does not change the encrypted storage format.

## Modmail session lifecycle

The `modmail.session.v1` command kind stores only a guild/member session state,
generation, assignment, timestamps, and a bounded 32-event action tail. The
`modmail_action` request field accepts `receive`, `get`, `assign`, `release`,
`close`, or `reopen`; `recipient_id` identifies the member whose session is
addressed. `receive` requires the member as both actor and recipient. Mutations
require a durable idempotency key; `get` does not. Sessions are updated through
the same atomic transaction and commit protocol as other NekoDB commands, so
concurrent moderator assignments are serialized. A changed payload under the
same action key is rejected. Responses use the typed `modmail_session` object
and do not contain message bodies or attachment URLs. This is an additive
protocol-v1 field and does not alter the storage format. See
[`modmail-sessions.md`](modmail-sessions.md) for provisioning and lifecycle
semantics.

## Modmail transcript

The separately provisioned `modmail.transcript.v1` command accepts
`modmail_action` values `append`, `read`, and `prune`. Its request fields are
`modmail_message_id`, `modmail_direction`, `modmail_content`,
`modmail_generation`, and `modmail_cursor`; `limit` is bounded to 32 for the
command, with reads further capped at eight and pruning capped at 256 in the
storage engine. Responses use `command_result.modmail_transcript` containing
entries, a cursor, and a continuation flag; prune also returns
`command_result.transcript_pruned`.

The command definition's `transcript_retention_ms` is limited to 24 hours
through 365 days. Records are isolated by application/namespace, guild, member,
and session generation, and include the Discord message ID for idempotency.
Bodies are limited to 12 KiB and stored through the encrypted WAL. Attachments
are not included. A read caller must be authorized by its application before
the request; NekoDB enforces that the reader is not the member, while Discord
role checks remain the bot's responsibility. Discord message delivery and
transcript storage cannot be committed atomically, so callers must handle
uncertain outcomes without resending delivered messages. See
[`modmail-sessions.md`](modmail-sessions.md) for the retention and recovery
limits.

## Modmail delivery outbox

The separately registered `modmail-outbox` command uses kind
`modmail.delivery.v1`. It is available only to the authenticated application
with `command-execute` access and an explicit definition in that application's
namespace. The bot must opt in before sending private message bodies to this
operation: the encrypted store retains pending content for the definition's
`delivery_retention_ms` period, bounded to 24 hours through 365 days. Omitting
the field preserves the 30-day default. Changing the policy requires a higher
definition version.

`enqueue` accepts `modmail_delivery` containing the guild, Discord source
message, member, username, timestamp, bounded text, and up to ten HTTPS
attachment links. The top-level guild and user must match the payload's guild
and member. Reusing a source message ID with changed content is rejected.
Pending messages are bounded to 256 per guild and all retained delivery records
to 512 per guild; text is limited to 8 KiB and
attachment links are metadata only (NekoDB never fetches them). Outbox writes
use bounded idempotency receipts with the same configured retention and
therefore require checkpoint-v3.
Legacy stores fail closed until upgraded offline.

`get` reads one exact guild/message ID for the owning authenticated application;
it returns the retained state and receipt without exposing an outbox listing.
The caller must validate the returned state before deciding whether to repair
secondary metadata, report uncertainty, or stop.

`claim` uses a fresh opaque `modmail_claim_id` and returns the oldest pending
message with a two-minute lease. Reusing the same claim ID recovers the same
claim; callers must generate unique claim IDs and must not run simultaneous
Discord sends for one claim. `delivered` records the destination and Discord
message IDs atomically and erases text and attachment links. `unknown` records
an ambiguous send and prevents automatic redelivery. `release` is allowed only
when the caller knows no Discord post occurred. `recover` converts expired
leases to `unknown`; it never requeues an outcome that could already have been
posted. `prune` removes expired records in bounded pages. These actions do not
provide exactly-once delivery: the Discord API and NekoDB cannot participate in
one atomic transaction.

Responses use `command_result.modmail_delivery` for a retained item or claim
and `command_result.modmail_affected` for bounded recovery/pruning counts. Do not
expose claimed payloads through public commands or logs. See
[`modmail-delivery-outbox.md`](modmail-delivery-outbox.md) for the operational
contract.

## Suggestion delivery outbox

The separately registered `suggestion-outbox` command uses kind
`suggestion.delivery.v1`. It is application/namespace scoped and requires an
explicitly enabled command definition. `suggestion_delivery` contains the
guild, stable Discord interaction ID, submitting user, configured destination,
and bounded suggestion text. The top-level guild and user must match the
payload. NekoDB stores text only in its authenticated encrypted store and never
posts to Discord.

The definition's `delivery_retention_ms` is bounded from 24 hours to 30 days,
with a seven-day default. Each guild is limited to 128 pending and 256 total
retained records. Text is limited to 1,500 Unicode code points and 6 KiB.
Receipt TTL requires checkpoint-v3; legacy stores reject the operation until
they are upgraded and verified offline. Repeating the same interaction and
payload is idempotent even when retry timestamps vary; a changed payload under
the same interaction ID is rejected.

`claim` leases the oldest pending suggestion for two minutes. `delivered`
stores the Discord message ID and clears text atomically. `release` is only for
a conclusively unsent request. `unknown` and recovered expired claims cannot be
automatically redelivered. `prune` removes expired records in bounded pages.
Responses use `command_result.suggestion_delivery` and
`command_result.suggestion_affected`. The outbox records durable intent and
conservative delivery state; it cannot guarantee exactly-once posting because
Discord and NekoDB do not share a transaction coordinator. See
[`suggestion-delivery-outbox.md`](suggestion-delivery-outbox.md).

## Scheduled reminders

The separately registered `reminder` command uses kind
`utility.reminder.v1`. It stores one guild-scoped reminder per Discord
interaction identity and supports `create`, `list`, and owner-only `cancel`
actions, plus worker-only `claim`, `delivered`, `unknown`, `release`, `recover`,
and `prune` actions. The command is application and namespace scoped, and its
storage key additionally includes the guild and member IDs.

Creation accepts `reminder_id`, `reminder_text`, and an absolute UTC
`reminder_due_at`. The caller must reuse the same ID and exact payload when
resolving an uncertain request. A changed payload for the same ID is rejected.
Text is limited to 500 UTF-8 bytes, due times must be at least one minute and
no more than 365 days ahead, and each member is limited to 32 pending and 64
retained reminders. Records and retry receipts expire after 30 days from the
scheduled time. Creation, cancellation, claiming, completion, uncertainty, and
release are persisted atomically. Bounded TTL receipts require a checkpoint-v3
store; older storage formats fail closed until upgraded using the existing
offline checkpoint process.

Workers call `claim` with a fresh opaque `reminder_claim_id`. The lease lasts
two minutes, and reusing that claim ID recovers the same active claim. After a
successful Discord send, `delivered` records completion and erases the body.
If the send outcome is ambiguous, `unknown` preserves the body for diagnosis
but prevents automatic retry. `release` is permitted only when the caller can
prove that no send occurred. Expired claims are converted to `unknown`; they
are never automatically redelivered. This reduces duplicate messages but
cannot guarantee exactly-once delivery across Discord and NekoDB. `prune` and
`recover` operate in bounded pages. Do not expose worker actions or reminder
bodies through public commands or logs.

Responses use `command_result.reminder` for a single record,
`command_result.reminders` for bounded owner history, and
`command_result.reminder_affected` for maintenance counts. The command
definition must be provisioned by a trusted operator; the application
certificate needs `command-execute` but must not receive `command-register`.

## Career progression

The `economy.career.v1` command defines at most three guild-scoped career
tracks, with at most eight practice actions per track. Each action configures
positive career XP, a non-negative NekoCoin reward, and an independent
cooldown of 1 minute to 365 days. Selection switching has a separate bounded
cooldown. Career XP uses the documented level formula from global XP, but
career totals remain separate from global profile XP. A practice operation
atomically records career XP, the wallet credit, the wallet ledger entry when
the reward is non-zero, the cooldown, and its idempotency receipt. Selection
and practice mutations require a stable idempotency key. State is isolated by
application, namespace, guild, and Discord user. `command-execute` carries
`career_action` (`profile`, `select`, or `practice`), plus `career_code` or
`career_activity` as required. Responses use typed career profile and result
objects; cooldown durations are represented in milliseconds. An action may
specify `required_level` (1 through 1,000,000; omitted/zero defaults to 1).
Profiles return the effective threshold, and attempts below it fail with
`CAREER_ACTION_LOCKED` without committing. This is a bounded per-action level
gate. An action may additionally set `required_item_id`; the member must own
and equip that item in the same guild. Profiles report whether the item is
equipped and the action is unlocked. Both checks occur inside the practice
transaction. An action may also carry up to eight `prerequisites`, each with a
`career_code` and `action_code` reference. All references must exist in the
same definition and the combined graph must be acyclic. A prerequisite is met
after that action has been completed at least once by the same member in the
same guild; its completion survives career switching. Profiles return the
configured prerequisites, missing references, and a `prerequisites_met`
boolean. NekoDB enforces these predicates in the same serializable practice
transaction that records the reward, so a failed gate writes no progress or
receipt. Cross-server progression and legacy-specific level rewards are not
included.
