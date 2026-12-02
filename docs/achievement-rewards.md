# Durable achievement rewards

`economy.achievements.v1` stores a bounded set (1–16) of guild-scoped
milestones. Each rule has a stable lowercase ID, safe display name, positive
NekoCoin reward, and at least one threshold among XP, daily streak, wallet
balance, or the existing `ExperienceLevel` profile level. All configured
thresholds on one rule must be met. Rule definitions are operator-managed and
their version is included in each claim's idempotency fingerprint.

The protocol command is `achievements` with:

- `achievement_action: "list"` for a read-only status view.
- `achievement_action: "claim"`, `achievement_id`, and `idempotency_key` for a
  one-time reward claim.

Claim marker, wallet balance, ledger row, and durable operation receipt are
committed in one NekoDB transaction. An exact retry returns the prior receipt;
a different request for a previously claimed rule returns
`ACHIEVEMENT_CLAIMED`. The guild and user are part of every state key. A
concurrent claim can only credit once. Overflow, invalid definitions, locked
rules, and corrupt state fail closed.

Neko-Tori's sample definition uses four demonstration rules and is disabled by
default. Its rewards and thresholds are examples that operators must review;
the bot principal should receive only `command-execute`, never
`command-register`. The corresponding Neko-Tori adapter documentation is in
that repository's `docs/achievement-rewards.md`.

Achievement claims are virtual NekoCoins only. They do not modify XP, streaks,
cooldowns, real-money balances, or external payment systems.
