# Economy wallet reconciliation

NekoDB can verify a single guild wallet's complete per-wallet ledger against
the stored wallet and bank balances. The audit reads the account, sequence
counter, and all ledger pages from one consistent in-memory store view. It
checks that sequences run contiguously from 1 through the persisted counter,
entry IDs are unique for that wallet, balances never become negative when
walking backward, adjacent entries form a continuous balance chain, and the
newest ledger values equal the stored account.

The audit is read-only. It does not repair account state, synthesize ledger
entries, or infer missing history. A nonzero account without a ledger sequence
is reported as an unknown legacy baseline. Corrupt or incomplete ledger data,
balance mismatches, and wallets above the 100,000-entry audit bound fail closed.
The bound is deliberate; the command does not report partial data as a clean
reconciliation.

Run the command only while the database process is stopped:

```sh
nekodb-admin reconcile \
  --store /path/to/nekodb.wal \
  --guild 123456789012345678 \
  --user 234567890123456789 \
  --application nekotori \
  --namespace primary
```

`--application` and `--namespace` must either both be supplied or both be
omitted. Supply the same application and namespace values used to create the
scoped economy records. Omitting both selects the original unscoped economy
layout. The master key is read from `NEKODB_MASTER_KEY_FILE`; it is not accepted
as a command-line argument. A successful result reports the number of verified
ledger entries and `consistent=true`. Failures return a nonzero exit and do not
modify the store.

This verifies internal consistency of the ledger data that exists. It is not
an independent proof against an attacker able to rewrite the entire local
store, and it cannot reconstruct transactions predating ledger recording.
