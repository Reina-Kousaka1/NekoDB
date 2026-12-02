# Guild-scoped company portfolios

`economy.company.v1` can use either the existing single-company fields or a
bounded `company_assets` catalog. The two configurations are mutually
exclusive. Legacy single-company records remain in their original keyspace;
enabling a portfolio does not migrate or reinterpret them.

A catalog contains 1–16 distinct definitions. Each definition sets an `id`, a
display `name`, a founding cost, fixed daily virtual-wallet revenue, and
optional upgrade terms. IDs follow the lowercase economy asset format. Founding
names are user supplied and bounded to 48 Unicode characters.

## Operations

The authenticated `command-execute` request for command `firma` accepts:

- `company_action: "catalog"` to list all configured types and ownership.
- `company_action: "status"` to list all types, or one type with `company_id`.
- `company_action: "found"` with `company_id`, `company_name`, and an
  `idempotency_key`.
- `company_action: "rename"` with `company_id`, `company_name`, and an
  `idempotency_key`.
- `company_action: "collect"` or `"upgrade"` with `company_id` and an
  `idempotency_key`.

Founding debits the wallet; collecting credits the configured daily revenue at
most once every 24 hours; upgrades debit the recorded next-level price and
raise daily revenue by the recorded per-level increment. All amounts are
fictional NekoCoins. Each mutation, affected company, wallet, ledger entry when
the wallet changes, history result, and durable idempotency receipt is committed
in one store transaction. Repeating an idempotency key with the same operation
returns its stored result; changing the operation payload under that key fails.

The catalog definition and its version are validated on every request. Terms
for a founded company (founding cost, revenue, and upgrade schedule) are stored
with the record, so changing the catalog cannot reprice owned companies.
Definitions must continue to include every owned company type; removing one
fails closed rather than hiding or deleting its data. A member can own at most
one company of each configured type and up to 16 types in a guild. Guilds and
application namespaces are isolated by the existing NekoDB economy scope.

Each member's sorted company IDs are maintained in an encrypted owner index in
the same atomic commit as the company record, wallet, ledger, history, and
receipt. Reads and later mutations use exact-key lookups rather than scanning
the entire company keyspace. For records written by the earlier portfolio
implementation without an index, the first access rebuilds the bounded index
from the existing keyspace; the first subsequent mutation publishes it
atomically. Invalid indexes or missing indexed records fail closed as corrupt
state.

This feature does not implement company sales, transfers between owners, or
automatic payouts. Existing single-company operations are unchanged and are
not automatically migrated. The command definition remains disabled until an
operator registers and enables a reviewed catalog.

Members with an existing legacy single-company record receive
`COMPANY_LEGACY_CONFLICT` for portfolio reads and mutations. This deliberate
fail-closed boundary avoids hiding the old company or allowing parallel legacy
and portfolio assets; an explicit, reviewed migration is required first.
