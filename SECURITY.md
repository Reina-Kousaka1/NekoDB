# Security notes

- Never commit database files, keys, certificates, bot tokens, or `.env` files.
- Storage requires a 32-byte master key separately; the daemon reads raw key
  bytes from a separately mounted file and clears its input buffer after
  opening the store.
- The development listener requires TLS 1.3, mTLS, a configured client CA,
  application URI SAN identity, explicit operation and namespace grants, and
  bounded connection/rate limits. There is no plaintext or bearer-token
  fallback.
- Client certificate serial revocation is configured at process start. Live
  certificate/policy reload and automated rotation are not implemented.
- Derived keys remain in process memory. Go does not promise secure
  zeroization of cryptographic library state.
- The encrypted WAL fails closed on corruption and has no repair mode.
- The WAL uses a cross-process OS lock on Windows and Unix. Do not rely on its
  behavior over unvalidated network filesystems. Full-WAL encrypted standalone
  backups and restore are implemented, but compact snapshots, retention,
  compaction, and master-key rotation are not. Do not use production data with
  this development version.
- AES-GCM and HKDF come from Go's standard cryptography packages; NekoDB does
  not implement cryptographic primitives.

Treat this as an early development component, not a production database.
