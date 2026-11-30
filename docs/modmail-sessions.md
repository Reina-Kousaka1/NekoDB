# Modmail session command

NekoDB provides a typed `modmail.session.v1` command for durable lifecycle
metadata. It stores guild/member IDs, generation, open/closed state, moderator
assignment, timestamps, and a bounded tail of 32 action records. Message text,
attachment URLs, and transcripts are never stored by this command.

Private message bodies can be retained separately by the opt-in
`modmail.transcript.v1` command. This is a distinct command definition and key
space; enabling session metadata does not enable transcript storage.

## Provisioning and authorization

An operator provisions a versioned command definition named `modmail` in the
bot application's namespace, with kind `modmail.session.v1` and `enabled: true`.
Provisioning uses the existing `command-register` operation and its explicit
`command_targets` allowlist. The bot principal needs the existing
`command-execute` grant. Do not grant command registration to the bot, and do
not grant controller or read-only principals access to command execution.

## Actions

- `receive`: called with the member as actor and member. Opens a session, or
  starts a new generation when a closed session receives a new DM.
- `get`: reads one guild/member session; it has no idempotency key and exposes
  only lifecycle metadata.
- `assign`: atomically assigns an open session to one moderator. A competing
  assignment fails with `INVALID_TRANSITION`.
- `release`: the assigned moderator releases their assignment.
- `close`: closes an open session.
- `reopen`: an authorized caller opens a new generation from a closed session.

Mutating calls require a separate durable idempotency key. Replaying an
identical action is safe; reusing its key with a different actor or payload is
rejected. NekoDB serializes transitions through the existing atomic storage
transaction mechanism, including across processes. The session itself retains
only the latest 32 action records; the storage engine's existing durable
idempotency receipt limit still applies. Once that global receipt capacity is
reached, writes fail closed according to the normal storage limits.

The one current session per guild/member is metadata only, not a ticket,
thread, transcript, or exactly-once Discord delivery mechanism. Discord send
and NekoDB commit cannot be one atomic transaction; callers must retain their
existing pending/uncertain delivery handling.

Closing a session clears its moderator assignment in the same transaction.
Reopening or receiving a new message starts an unassigned generation.

## Optional encrypted transcript

Provision a separate command definition named `modmail-transcript` with kind
`modmail.transcript.v1`, `enabled: true`, and `transcript_retention_ms` between
24 hours and 365 days. Only the application principal that already has
`command-execute` access should receive this definition. The bot must still
enforce staff authorization before requesting reads; the database rejects
self-reads but cannot determine Discord roles.

`append` records a delivered member message or staff reply, keyed by guild,
member, session generation, and Discord message ID. Its idempotency key should
remain the Discord message ID across retries. Appends require an existing open
session in the same generation. Changed content under the same message identity
is rejected. The transcript uses NekoDB's encrypted storage and atomic
idempotent transactions. The caller should append only after the corresponding
Discord delivery is known to have succeeded; Discord delivery and the database
write are not one distributed transaction, so an interrupted outcome can leave
an already-delivered message without a transcript record.

`read` returns at most eight entries and uses an opaque bounded cursor. It
requires a staff identity distinct from the member, but authorization against
Discord roles remains the bot's responsibility. `prune` removes expired entries
in bounded pages of at most 256 records and requires a fresh idempotency key per
page. Reads hide expired records even before pruning. Appending to a session
also reaps its expired entries. Each session generation is limited to 128
entries, and each message body is limited to 12 KiB. Attachment URLs are not
stored by this command.

Transcript retention is logical until expired records are pruned. The encrypted
WAL, backups, or older snapshots may continue to contain historical ciphertext
until their own verified retention/compaction process removes it. Do not treat
pruning as secure erasure from all storage generations.

Protocol-v1 clients use `modmail_action` values `append`, `read`, and `prune`
with the typed transcript fields. The result is `modmail_transcript` plus the
bounded `transcript_pruned` count for prune calls. See
[`network-protocol-v1.md`](network-protocol-v1.md) for the wire fields.
