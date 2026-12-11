#!/usr/bin/env bash
# Synthetic data only. Run seed and restore on separate disposable hosts.
set -euo pipefail
umask 077
mode=${1:?seed or restore}
transport=${2:?absolute path to the transport directory}
[[ "$transport" = /* ]]
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
go build -mod=readonly -o "$work/admin" ./cmd/nekodb-admin
go build -mod=readonly -o "$work/fixture" ./integration/restorefixture
unset NEKODB_MASTER_KEY_FILE NEKODB_LEGACY_KEY_ID
export NEKODB_KEYRING_DIRECTORY="$work/keys"
export NEKODB_ACTIVE_KEY_ID=active-2
case "$mode" in
  seed)
    mkdir -- "$transport"
    mkdir "$work/backups"
    "$work/fixture" seed "$work" > "$transport/expected.json"
    "$work/admin" keyring-backup-set --store "$work/original.wal" --directory "$work/backups"
    backups=("$work"/backups/nekodb-gen-*.nekobak)
    [[ ${#backups[@]} == 1 && -f "${backups[0]}" ]]
    install -m 0600 "${backups[0]}" "$transport/backup.nekobak"
    install -m 0600 "$work/keys/archive-1.key" "$transport/archive-1.key"
    install -m 0600 "$work/keys/active-2.key" "$transport/active-2.key"
    ;;
  restore)
    # Copy only the allowlisted files; the original WAL is not transported.
    mkdir "$work/incoming" "$work/keys" "$work/wrong" "$work/new-only"
    for file in backup.nekobak expected.json; do
      install -m 0600 "$transport/$file" "$work/incoming/$file"
    done
    install -m 0600 "$transport/active-2.key" "$work/keys/active-2.key"
    backup="$work/incoming/backup.nekobak"
    restore() { "$work/admin" keyring-restore --backup "$backup" --target "$1"; }
    refuse_restore() {
      local target=$1 expected=$2
      if restore "$target" >"$work/refusal.log" 2>&1; then
        echo 'unexpected restore success' >&2
        exit 1
      fi
      grep -F "$expected" "$work/refusal.log"
      [[ ! -e "$target" && ! -e "$target.lock" ]]
    }
    refuse_restore "$work/missing.wal" 'backup key ID is not present'
    install -m 0600 "$work/keys/active-2.key" "$work/wrong/active-2.key"
    install -m 0600 "$work/keys/active-2.key" "$work/wrong/archive-1.key"
    NEKODB_KEYRING_DIRECTORY="$work/wrong" refuse_restore "$work/wrong.wal" 'authenticated backup verification or restore failed'
    install -m 0600 "$transport/archive-1.key" "$work/keys/archive-1.key"
    restore "$work/restored.wal" | grep -F 'key_id=archive-1 sequence=4'
    "$work/fixture" verify "$work" > "$work/actual.json"
    cmp "$work/incoming/expected.json" "$work/actual.json"
    "$work/admin" keyring-check --store "$work/restored.wal" | grep -F 'key_id=archive-1 sequence=4'
    "$work/admin" keyring-rekey --source "$work/restored.wal" --output "$work/rekeyed.wal" --new-key-file "$work/keys/active-2.key" --new-key-id active-2
    install -m 0600 "$work/keys/active-2.key" "$work/new-only/active-2.key"
    "$work/fixture" verify-rekey "$work" > "$work/rekeyed.json"
    cmp "$work/incoming/expected.json" "$work/rekeyed.json"
    NEKODB_KEYRING_DIRECTORY="$work/new-only" "$work/admin" keyring-check --store "$work/rekeyed.wal" | grep -F 'key_id=active-2 sequence=4'
    NEKODB_KEYRING_DIRECTORY="$work/new-only" refuse_restore "$work/old-backup.wal" 'backup key ID is not present'
    mkdir "$work/new-backups" "$work/new-restore"
    NEKODB_KEYRING_DIRECTORY="$work/new-only" "$work/admin" keyring-backup-set --store "$work/rekeyed.wal" --directory "$work/new-backups"
    backups=("$work"/new-backups/nekodb-gen-*.nekobak)
    [[ ${#backups[@]} == 1 && -f "${backups[0]}" ]]
    NEKODB_KEYRING_DIRECTORY="$work/new-only" "$work/admin" keyring-restore --backup "${backups[0]}" --target "$work/new-restore/rekeyed.wal" |
      grep -F 'key_id=active-2 sequence=4'
    # Verify the newly restored bytes using only the replacement key.
    mkdir "$work/new-restore/new-only"
    install -m 0600 "$work/new-only/active-2.key" "$work/new-restore/new-only/active-2.key"
    "$work/fixture" verify-rekey "$work/new-restore" > "$work/restored-new.json"
    cmp "$work/incoming/expected.json" "$work/restored-new.json"
    echo 'Restore and replacement-key-only drill passed.'
    ;;
  *) exit 2 ;;
esac
