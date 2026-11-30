# Offline economy portability

`nekodb-admin economy-export` creates a compact, encrypted, standalone backup
of the **entire NekoDB store**. `nekodb-admin economy-import` restores that
artifact to a new store path. The artifact is intentionally not a selective
economy-only dump: balances, ledgers, command state, and idempotency receipts
share one transactional store, so exporting only a subset could break atomic
replay guarantees or leave references behind.

Both commands are offline maintenance operations. Stop the NekoDB daemon and
all other writers first. The export source must already exist and be a regular
file. The output artifact is published without replacing an existing path and
is reopened and verified before success is reported. The import target must be
new; a failed or repeated import never overwrites an occupied target. Keep the
artifact and master key in access-controlled locations, preferably on separate
storage from the active database.

The same 32-byte master key is read from `NEKODB_MASTER_KEY_FILE` for both
operations. It is not accepted on the command line or printed. The compact
artifact preserves the complete recovered state and durable storage receipts,
but omits superseded WAL frames. It does not migrate from a different database
format, merge stores, select one guild, or prove the correctness of every
economy ledger. Use `nekodb-admin reconcile` for a bounded per-wallet ledger
check after import. Do not use this workflow to move a single guild out of a
shared store.

Example, after stopping the service and creating the destination directories:

```sh
nekodb-admin economy-export \
  --source /var/lib/nekodb/nekodb.wal \
  --output /secure-backups/nekodb-economy.nekobak

nekodb-admin verify --backup /secure-backups/nekodb-economy.nekobak

# Restore to a new, empty path; never point this at the active store.
nekodb-admin economy-import \
  --backup /secure-backups/nekodb-economy.nekobak \
  --target /var/lib/nekodb-restored/nekodb.wal
```

`TestOfflineEconomyExportImportPreservesLedgerAndIdempotencyWithoutSource`
uses synthetic daily and transfer operations, removes the original store file
from its source path, imports the artifact, and verifies balances, duplicate
request behavior, and refusal to replace an occupied target. The general
standalone backup tests cover corruption and authentication failures. These
process-level tests do not establish recovery from power loss or media failure.
