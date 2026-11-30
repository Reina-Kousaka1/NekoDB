# Storage key IDs and keyring API

NekoDB storage format v4 records a bounded key ID in the authenticated store
header. Compact checkpoint format v5 carries the same field. The key ID is
visible metadata, not a secret; the full fixed-width field and its length are
covered by the header HMAC and by checkpoint frame authentication. Key IDs are
limited to 64 ASCII letters, digits, dots, underscores, and hyphens.

`storage.NewKeyring(activeID, keys, legacyID)` copies at most 64 configured
32-byte keys. `OpenWithKeyring` and `OpenReadOnlyWithKeyring` select the key
named by a v4/v5 header. Legacy v1-v3 stores contain no key ID and are opened
only when an explicit `legacyID` selects their key. The keyring does not probe
all configured keys against an old header. A missing ID fails closed.

New stores opened with `OpenWithKeyring` use the active key ID. Their regular
WAL encryption, authenticated header, idempotency receipts, and recovery use
the selected key. `CreateCheckpoint` and active `Compact` preserve an existing
key ID. `CreateCheckpointWithKeyIDs` can publish a verified compact generation
under a separately supplied key and ID; it does not replace the source. Keep
both key generations available until the destination has been opened and
verified by the intended runtime.

This is a storage-library capability, not yet a complete service-managed key
rotation. The daemon and admin CLI still use `NEKODB_MASTER_KEY_FILE`; they do
not load a multi-key directory or perform automated key activation. Operators
must not point a daemon at a v4 store unless its configured key is the key
identified in that store. A future service integration must load keys from
protected files, bind configured IDs to them, preserve backup/recovery access,
and test restart behavior before operational use.

Key IDs do not prevent a complete local rollback of a store and its keyring.
An independently protected trust anchor is still required for that threat.
The in-memory keyring copies key bytes; callers remain responsible for clearing
any key buffers they receive from `KeyForID` and for protecting the process
memory and key files.
