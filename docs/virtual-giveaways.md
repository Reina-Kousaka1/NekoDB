# Virtual giveaways

NekoDB supports the opt-in `economy.giveaway.v1` command definition for
guild-scoped NekoCoin prize drawings. It is an internal virtual-currency
feature; it has no real-money, payment, or cryptocurrency integration.

An enabled definition sets `giveaway_max_reward` (1 through 1,000,000,000
NekoCoins). A `create` action validates the title and prize, debits the
creator's wallet, and credits the guild's giveaway escrow in one durable
transaction. The creator must already have sufficient wallet funds.

Members enter with `enter`. Each member can enter once, and the participant
list is bounded at 5,000 per giveaway. Entries are stored in sorted order and
the guild can have at most 50 active giveaways. A creator may `end` or `cancel`
an open giveaway. `end` uses `crypto/rand` to choose uniformly among the
stored participants and atomically transfers the escrowed prize to that
winner. If nobody entered, ending returns the prize to the creator. `cancel`
also refunds the prize. Only the creator can end or cancel; the Discord
application must separately enforce any desired moderator policy for creating
giveaways.

Mutations require a stable idempotency key and persist a request fingerprint
with the state change and ledger entries. Replaying a request returns its
original outcome; reusing the key with a different payload is rejected.
Concurrent entries and closure are serialized by the storage transaction,
so an entry is either included before closure or rejected after closure.

The protocol result intentionally omits participant IDs. Read-only `list` and
`status` operations return the title, prize, state, participant count, and
winner ID when completed. A completed giveaway is terminal. There is no
automatic schedule or deadline: the creator must close it explicitly.

This operation is implemented in the NekoDB command engine and protocol. A
client must register an enabled command definition and request the
`command-execute` operation. It should render titles and user IDs safely and
must not claim a Discord announcement was sent unless Discord confirms it.
