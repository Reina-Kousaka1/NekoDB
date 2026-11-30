# Guild-scoped career progression

NekoDB provides a typed `economy.career.v1` command for three bounded career
tracks. The selection, XP, practice cooldowns, idempotency receipts, wallet
credits, and ledger entries are isolated by application, namespace, guild, and
Discord user. Practice commits XP and any Ribbon reward in one storage
transaction. Career XP is separate from global XP and uses the same level
formula. Reusing an idempotency key with the same action replays its committed
result; using that key for a different payload is rejected. The feature uses
virtual currency only and does not implement legacy unlock trees or cross-server
progression.

Career actions may set `required_level` (from 1 through 1,000,000). An omitted
or zero value means level 1 for compatibility. NekoDB includes each action's
threshold in the profile and rejects locked actions before any wallet, XP,
cooldown, ledger, or receipt write. Unlock checks and successful practice use
the same serializable transaction, so concurrent level updates cannot bypass
the threshold.

This supports bounded level-gated activities; it is not a general prerequisite
graph or a port of the legacy career unlock tree.

The network contract and field definitions are documented in
[`network-protocol-v1.md`](network-protocol-v1.md#career-progression).
