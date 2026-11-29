# Modmail session command

NekoDB provides a typed `modmail.session.v1` command for durable lifecycle
metadata. It stores guild/member IDs, generation, open/closed state, moderator
assignment, timestamps, and a bounded tail of 32 action records. Message text,
attachment URLs, and transcripts are never stored by this command.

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
