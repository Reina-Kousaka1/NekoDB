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
or zero value means level 1 for compatibility. An action may also require a
`required_item_id` to be owned and currently equipped in this guild. Actions
may additionally list up to eight `prerequisites`, each naming a completed
`career_code` and `action_code`. References must resolve within the same
versioned definition, cannot point to the action itself, and the complete graph
must be acyclic.

NekoDB returns missing prerequisites in the career profile and rejects locked
actions before any wallet, XP, cooldown, ledger, or receipt write. The level,
equipment, and prerequisite checks share the serializable practice transaction;
progress in another career cannot be observed half-committed or bypassed by
concurrent requests. A prerequisite means the referenced action has completed
at least once in that guild and member's career history. Switching careers
does not erase completion records.

These are bounded data-only progression rules, not a complete port of the
legacy career system. There is no arbitrary script or expression evaluation.

The network contract and field definitions are documented in
[`network-protocol-v1.md`](network-protocol-v1.md#career-progression).
