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

The network contract and field definitions are documented in
[`network-protocol-v1.md`](network-protocol-v1.md#career-progression).
