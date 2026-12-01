# Consent-gated social interactions

NekoDB exposes one compiled `social.interaction.v1` command definition named
`social`. Its `social_cooldown_ms` must be between one second and 24 hours. The
protocol action is one of `opt-in`, `opt-out`, `hug`, `boop`, `compliment`, or
`highfive`; no user-defined executable behavior is accepted.

Consent is off by default and scoped to the authenticated application,
namespace, guild, and member. Each member can change only their own preference.
An interaction is committed only while both the actor and recipient have opted
in. The same-guild actor cooldown and interaction idempotency receipt are
checked and written atomically. A retry with the same idempotency key and
payload is marked duplicate; for consent changes its response reports the
member's current consent and update time without applying the old request
again. A changed payload is rejected. Interactions between a member and
themselves are rejected.

The encrypted store retains the current consent state, the actor's latest
cooldown timestamp, and durable idempotency/result records. It does not store
message content, relationship status, or a queryable interaction timeline.
These records consume the store's existing bounded WAL, key, and permanent
receipt capacity; this operation does not have a separate retention/pruning
policy. Permanent transaction receipts prevent an old opt-in request from
being applied again after a later opt-out. A bounded receipt expiry would need
a protocol-level stale-request rejection guarantee before it could safely
replace this behavior. If a store limit is reached, the transaction fails
closed. A moderator or bot must check actual guild membership and present the
result to Discord; NekoDB does not contact Discord or decide whether a member
is still in a guild.

The separate `social.relationship.v1` command supports a guild-scoped,
consent-based relationship lifecycle: propose, accept, decline, cancel, and
divorce, plus a private current-state read. Only the recipient may accept or
decline, only the proposer may cancel, and either participant may end an
accepted relationship. Each participant can have at most one active
relationship per guild. Both participant references and the transition are
written atomically. Mutations require stable idempotency keys; reusing a key
with a changed payload is rejected. Ended relationships are removed from the
current-state index, while durable receipts retain the original result for
retries. This is not a queryable relationship-history feature and has no
real-money or balance effect.

Deployments must provision the `social` and `relationship` definitions and
grant the application `command-execute` for the namespace. Clients must verify
current Discord guild membership before proposing; NekoDB does not contact
Discord. See the protocol-v1 command table for request and response fields.
