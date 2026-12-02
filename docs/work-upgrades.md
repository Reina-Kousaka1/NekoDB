# Guild-scoped work upgrades

An optional `economy.upgrade.v1` command definition named `upgrade` provides
`upgrade_action: "status"` and `upgrade_action: "buy"` through the existing
`command-execute` protocol operation. The definition configures a positive
base cost, a nonnegative cost step, a bounded maximum level, and the per-level
work reward bonus in basis points. It is application/namespace scoped like
other command definitions; balances and levels are isolated by guild and user.

Buying level `L+1` costs `base_cost + L * cost_step`. A successful purchase
atomically debits the wallet, stores the new level, appends the wallet ledger
entry and purchase history, and records the idempotency receipt. The request's
idempotency key is mandatory. Reusing the same key returns the saved result;
reusing it with a different effective configuration is rejected as an
idempotency conflict.

When a valid `upgrade` definition is enabled, future `work` claims read the
level in the same storage transaction as their wallet credit and cooldown.
The payout is `floor(base_reward * (10000 + level * bonus_bps) / 10000)` using
checked integer arithmetic. The bonus applies only to new claims. Disabled or
missing upgrade definitions leave existing work rewards unchanged.

The engine limits levels to 10, each level's bonus to 1,000 basis points, and
the per-level purchase cost to 1,000,000,000 units. The configured maximum
combined bonus is therefore at most 100%. Values exceeding these bounds fail
closed. `status` is read-only and requires no idempotency key; `buy` is
durably idempotent and participates in the existing economy ledger and
reconciliation checks.
