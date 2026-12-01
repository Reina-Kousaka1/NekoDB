# Security notes

- Never commit database files, keys, certificates, bot tokens, or `.env` files.
- Storage requires a 32-byte master key separately; the daemon reads raw key
  bytes from a separately mounted file and clears its input buffer after
  opening the store. Master, CA private, and TLS private key files must have
  restricted permissions: Unix group/other bits must be clear; Windows
  requires a protected DACL granting access only to the service account.
- The development listener requires TLS 1.3, mTLS, a configured client CA,
  application URI SAN identity, explicit operation and namespace grants, and
  bounded connection/rate limits. There is no plaintext or bearer-token
  fallback.
- On non-Windows systems, the daemon can reload its validated principal policy,
  server certificate/key, client CA bundle, and client revocation list after
  `SIGHUP`; Windows requires a controlled restart. Policy changes apply to the
  next request on existing connections; requests already dispatched with an
  earlier policy snapshot may finish. TLS revocation is enforced at new
  handshakes; established connections are not forcibly retired. This does not
  automate certificate issuance.
- Derived keys remain in process memory. Go does not promise secure
  zeroization of cryptographic library state.
- The encrypted WAL fails closed on corruption and has no repair mode.
- The WAL uses a cross-process OS lock on Windows and Unix. Do not rely on its
  behavior over unvalidated network filesystems. Full-WAL and compact encrypted
  standalone backups, verified backup generations with bounded retention,
  offline compact/rekey copies, and gated active compaction are implemented.
  Compact copies do not preserve superseded raw WAL frames; active WAL pruning
  and automated master-key rotation are not implemented. Do not use production
  data with this development version.
- AES-GCM and HKDF come from Go's standard cryptography packages; NekoDB does
  not implement cryptographic primitives.

Treat this as an early development component, not a production database.
