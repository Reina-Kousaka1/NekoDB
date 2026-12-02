# Atomic virtual loans

NekoDB exposes virtual loans through typed command definitions of kind
`economy.loan.v1`. The feature is unavailable until an operator provisions an
enabled definition with a positive `loan_limit` and `loan_interest_bps` no
greater than 10,000. The definition version is persisted with each successful
loan operation so that changed terms are reviewable.

One outstanding debt is allowed per guild member. Borrowing credits the wallet
by the principal and increases debt by principal plus a one-time fee:

```text
fee = ceil(principal * loan_interest_bps / 10,000)
```

Interest does not compound. Repayment reduces wallet and debt by the same
amount. Repayment may be partial, cannot exceed the debt, and each individual
operation is bounded by the configured principal limit.

The account change, durable idempotency receipt, transaction-history record,
and wallet-ledger entry are committed in one storage transaction. Repeating an
identical idempotency key and payload returns the original receipt; a different
payload with the same key is rejected. Unknown commit outcomes must be resolved
by reading current status and retrying only with the original key.

The sample Neko-Tori command bundle keeps loans disabled and provides example
terms only. Loan records contain virtual currency and have no payment or
real-cryptocurrency integration.
