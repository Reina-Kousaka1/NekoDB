// Command nekodb-admin provides offline backup, verification, and restore
// operations. It never starts a network listener.
package main

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/command"
	"github.com/Reina-Kousaka1/NekoDB/document"
	"github.com/Reina-Kousaka1/NekoDB/economy"
	"github.com/Reina-Kousaka1/NekoDB/internal/keyconfig"
	"github.com/Reina-Kousaka1/NekoDB/internal/pki"
	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	if out == nil || len(args) == 0 {
		return errors.New("usage: nekodb-admin <pki-ca|pki-server|pki-client|keygen|keyring-check|keyring-backup-set|keyring-backup-status|keyring-restore|keyring-rekey|keyring-rotate|stats|verify-store|reconcile|economy-export|economy-import|backup|backup-set|backup-status|verify|restore|checkpoint|compact|compact-active|rekey|rebuild-indexes|command|command-bundle> [options]")
	}
	if args[0] == "pki-ca" {
		return runPKICA(args[1:], out)
	}
	if args[0] == "pki-server" {
		return runPKIServer(args[1:], out)
	}
	if args[0] == "pki-client" {
		return runPKIClient(args[1:], out)
	}
	if args[0] == "keygen" {
		return runKeygen(args[1:], out)
	}
	if args[0] == "keyring-check" {
		return runKeyringCheck(args[1:], out)
	}
	if args[0] == "keyring-backup-set" {
		return runKeyringBackupSet(args[1:], out)
	}
	if args[0] == "keyring-backup-status" {
		return runKeyringBackupStatus(args[1:], out)
	}
	if args[0] == "keyring-restore" {
		return runKeyringRestore(args[1:], out)
	}
	if args[0] == "keyring-rekey" {
		return runKeyringRekey(args[1:], out)
	}
	if args[0] == "keyring-rotate" {
		return runKeyringRotate(args[1:], out)
	}
	key, err := readMasterKey(os.Getenv("NEKODB_MASTER_KEY_FILE"))
	if err != nil {
		return errors.New("a valid 32-byte NEKODB_MASTER_KEY_FILE is required")
	}
	defer clear(key)

	switch args[0] {
	case "stats":
		flags := flag.NewFlagSet("stats", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		storePath := flags.String("store", "", "existing stopped NekoDB store file")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *storePath == "" {
			return errors.New("usage: nekodb-admin stats --store <stopped-store>")
		}
		info, err := os.Lstat(*storePath)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("stats target must be an existing regular store file")
		}
		store, err := storage.Open(*storePath, key)
		if err != nil {
			return errors.New("unable to open stopped NekoDB store for statistics")
		}
		stats, statsErr := store.Stats()
		closeErr := store.Close()
		if statsErr != nil || closeErr != nil {
			return errors.New("unable to read or close NekoDB store statistics")
		}
		availableSpace := "unknown"
		if available, known := storage.FilesystemAvailableBytes(filepath.Dir(*storePath)); known {
			availableSpace = strconv.FormatUint(available, 10)
		}
		_, err = fmt.Fprintf(out, "Store stats: sequence=%d live_keys=%d/%d receipts=%d/%d base_bytes=%d wal_bytes=%d storage_bytes=%d/%d filesystem_available_bytes=%s ready=%t\n",
			stats.Sequence, stats.LiveKeys, stats.MaxLiveKeys, stats.Receipts, stats.MaxReceipts,
			stats.BaseBytes, stats.WALBytes, stats.StorageBytes, stats.MaxStorageBytes, availableSpace, stats.Ready)
		return err
	case "verify-store":
		flags := flag.NewFlagSet("verify-store", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		storePath := flags.String("store", "", "existing stopped NekoDB store file")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *storePath == "" {
			return errors.New("usage: nekodb-admin verify-store --store <stopped-store>")
		}
		info, err := os.Lstat(*storePath)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("integrity target must be an existing regular store file")
		}
		store, err := storage.OpenReadOnly(*storePath, key)
		if err != nil {
			return offlineVerificationError(err)
		}
		indexes, verifyErr := document.VerifyAllIndexes(store)
		stats, statsErr := store.Stats()
		closeErr := store.Close()
		if verifyErr != nil || statsErr != nil || closeErr != nil {
			return errors.New("store or declared document indexes failed integrity verification")
		}
		_, err = fmt.Fprintf(out, "Store integrity verified: sequence=%d keys=%d receipts=%d collections=%d documents=%d secondary_indexes=%d unique_indexes=%d range_indexes=%d storage_bytes=%d\n",
			stats.Sequence, stats.LiveKeys, stats.Receipts, indexes.Collections, indexes.Documents,
			indexes.SecondaryEntries, indexes.UniqueEntries, indexes.RangeEntries, stats.StorageBytes)
		return err
	case "reconcile":
		flags := flag.NewFlagSet("reconcile", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		storePath := flags.String("store", "", "existing stopped NekoDB WAL path")
		guildID := flags.String("guild", "", "Discord guild ID")
		userID := flags.String("user", "", "Discord user ID")
		applicationID := flags.String("application", "", "application identity for scoped data")
		namespace := flags.String("namespace", "", "application namespace for scoped data")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *storePath == "" || *guildID == "" || *userID == "" ||
			((*applicationID == "") != (*namespace == "")) {
			return errors.New("usage: nekodb-admin reconcile --store <stopped-wal> --guild <id> --user <id> [--application <id> --namespace <name>]")
		}
		info, err := os.Lstat(*storePath)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("reconcile target must be an existing regular store file")
		}
		store, err := storage.Open(*storePath, key)
		if err != nil {
			return errors.New("unable to open stopped NekoDB store for economy reconciliation")
		}
		scope := ""
		if *applicationID != "" {
			scope = *applicationID + "\x00" + *namespace
		}
		auditor, err := economy.NewAuditor(store, scope)
		if err != nil {
			_ = store.Close()
			return errors.New("unable to initialize economy reconciliation")
		}
		report, reconcileErr := auditor.ReconcileWallet(*guildID, *userID)
		closeErr := store.Close()
		if reconcileErr != nil {
			return errors.New("economy reconciliation failed; inspect the store and ledger before further writes")
		}
		if closeErr != nil {
			return errors.New("economy reconciliation succeeded but the stopped store did not close cleanly")
		}
		_, err = fmt.Fprintf(out, "Economy wallet reconciled: entries=%d consistent=%t\n", report.LedgerEntries, report.Consistent)
		return err
	case "economy-export":
		flags := flag.NewFlagSet("economy-export", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		source := flags.String("source", "", "closed NekoDB store containing the economy")
		destination := flags.String("output", "", "new encrypted full-store export artifact")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *source == "" || *destination == "" {
			return errors.New("usage: nekodb-admin economy-export --source <stopped-store> --output <new-artifact>")
		}
		info, err := os.Lstat(*source)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("economy export source must be an existing regular store file")
		}
		store, err := storage.Open(*source, key)
		if err != nil {
			return errors.New("unable to open stopped store for economy export")
		}
		exported, exportErr := store.CreateCompactBackup(*destination, key)
		closeErr := store.Close()
		if exportErr != nil {
			return errors.New("economy export failed; the source store was retained")
		}
		if closeErr != nil {
			return errors.New("economy export was published but the source store did not close cleanly")
		}
		verified, err := verifyStandalone(*destination, key)
		if err != nil || verified.BackupID != exported.BackupID || verified.Sequence != exported.Sequence {
			return errors.New("published economy export did not verify")
		}
		_, err = fmt.Fprintf(out, "Encrypted full-store economy export verified: id=%s sequence=%d bytes=%d\n",
			exported.BackupID, exported.Sequence, exported.PayloadBytes)
		return err
	case "economy-import":
		flags := flag.NewFlagSet("economy-import", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		backupPath := flags.String("backup", "", "standalone encrypted full-store economy export")
		destination := flags.String("target", "", "new restore store path")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *backupPath == "" || *destination == "" {
			return errors.New("usage: nekodb-admin economy-import --backup <artifact> --target <new-store>")
		}
		info, err := storage.RestoreBackup(*backupPath, *destination, key)
		if err != nil {
			return errors.New("economy import did not report success; inspect the new target before retrying")
		}
		_, err = fmt.Fprintf(out, "Encrypted full-store economy import verified: id=%s sequence=%d bytes=%d\n",
			info.BackupID, info.Sequence, info.PayloadBytes)
		return err
	case "backup":
		flags := flag.NewFlagSet("backup", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		source := flags.String("source", "", "closed NekoDB WAL file")
		destination := flags.String("output", "", "new backup artifact path")
		compact := flags.Bool("compact", false, "store a verified compact checkpoint payload instead of the complete raw WAL")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *source == "" || *destination == "" {
			return errors.New("usage: nekodb-admin backup --source <wal> --output <new-backup> [--compact]")
		}
		info, err := os.Stat(*source)
		if err != nil || !info.Mode().IsRegular() {
			return errors.New("source store is missing or not a regular file")
		}
		store, err := storage.Open(*source, key)
		if err != nil {
			return errors.New("unable to open source store")
		}
		var backup storage.BackupInfo
		var backupErr error
		if *compact {
			backup, backupErr = store.CreateCompactBackup(*destination, key)
		} else {
			backup, backupErr = store.CreateBackup(*destination, key)
		}
		closeErr := store.Close()
		if backupErr != nil {
			return fmt.Errorf("backup creation failed: %w", backupErr)
		}
		if closeErr != nil {
			return fmt.Errorf("backup source close failed: %w", closeErr)
		}
		verified, err := verifyStandalone(*destination, key)
		if err != nil || verified.BackupID != backup.BackupID || verified.Sequence != backup.Sequence {
			return errors.New("published backup did not verify")
		}
		mode := "full-wal"
		if *compact {
			mode = "compact"
		}
		_, err = fmt.Fprintf(out, "Backup verified: id=%s sequence=%d mode=%s bytes=%d\n", backup.BackupID, backup.Sequence, mode, backup.PayloadBytes)
		return err
	case "backup-set":
		flags := flag.NewFlagSet("backup-set", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		source := flags.String("source", "", "closed NekoDB store file")
		directory := flags.String("directory", "", "existing trusted directory for backup generations")
		retain := flags.Int("retain", 2, "number of verified generations to retain (2-32)")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *source == "" || *directory == "" ||
			*retain < 2 || *retain > 32 {
			return errors.New("usage: nekodb-admin backup-set --source <stopped-store> --directory <backup-directory> [--retain 2-32]")
		}
		info, err := os.Lstat(*source)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("source store is missing or not a regular file")
		}
		store, err := storage.Open(*source, key)
		if err != nil {
			return errors.New("unable to open stopped source store")
		}
		set, createErr := store.CreateBackupGeneration(*directory, key, *retain)
		closeErr := store.Close()
		if createErr != nil {
			return fmt.Errorf("backup generation failed: %w", createErr)
		}
		if closeErr != nil {
			return errors.New("backup generation was published but source store close failed")
		}
		_, err = fmt.Fprintf(out, "Backup generation verified: id=%s sequence=%d retained=%d removed=%d bytes=%d\n",
			set.Created.BackupID, set.Created.Sequence, set.GenerationCount, set.Removed, set.TotalBytes)
		return err
	case "backup-status":
		flags := flag.NewFlagSet("backup-status", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		directory := flags.String("directory", "", "existing managed backup directory")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *directory == "" {
			return errors.New("usage: nekodb-admin backup-status --directory <backup-directory>")
		}
		status, err := storage.InspectBackupSet(*directory, key)
		if err != nil {
			return errors.New("backup set could not be fully verified")
		}
		if status.GenerationCount == 0 {
			_, err = fmt.Fprintln(out, "Backup set verified: generations=0 total_bytes=0 sequence_range=empty")
			return err
		}
		_, err = fmt.Fprintf(out, "Backup set verified: generations=%d oldest_sequence=%d newest_sequence=%d total_bytes=%d\n",
			status.GenerationCount, status.OldestSequence, status.NewestSequence, status.TotalBytes)
		return err
	case "verify":
		flags := flag.NewFlagSet("verify", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		path := flags.String("backup", "", "backup artifact path")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *path == "" {
			return errors.New("usage: nekodb-admin verify --backup <artifact>")
		}
		verified, err := verifyStandalone(*path, key)
		if err != nil {
			return errors.New("backup verification failed")
		}
		_, err = fmt.Fprintf(out, "Backup verified: id=%s sequence=%d bytes=%d\n", verified.BackupID, verified.Sequence, verified.PayloadBytes)
		return err
	case "restore":
		flags := flag.NewFlagSet("restore", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		backupPath := flags.String("backup", "", "verified backup artifact path")
		destination := flags.String("target", "", "new restore WAL path")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *backupPath == "" || *destination == "" {
			return errors.New("usage: nekodb-admin restore --backup <artifact> --target <new-wal>")
		}
		info, err := storage.RestoreBackup(*backupPath, *destination, key)
		if err != nil {
			return errors.New("restore failed; destination was not published")
		}
		_, err = fmt.Fprintf(out, "Restore verified: id=%s sequence=%d bytes=%d\n", info.BackupID, info.Sequence, info.PayloadBytes)
		return err
	case "checkpoint", "compact":
		flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		source := flags.String("source", "", "closed NekoDB store file")
		destination := flags.String("output", "", "new compact store generation path")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *source == "" || *destination == "" {
			return fmt.Errorf("usage: nekodb-admin %s --source <store> --output <new-generation>", args[0])
		}
		info, err := os.Lstat(*source)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("source store is missing or not a regular file")
		}
		store, err := storage.Open(*source, key)
		if err != nil {
			return errors.New("unable to open source store; ensure it is stopped and healthy")
		}
		checkpoint, checkpointErr := store.CreateCheckpoint(*destination, key)
		closeErr := store.Close()
		if checkpointErr != nil {
			return fmt.Errorf("checkpoint creation failed: %w", checkpointErr)
		}
		if closeErr != nil {
			return fmt.Errorf("checkpoint source close failed: %w", closeErr)
		}
		verified, err := storage.Open(*destination, key)
		if err != nil {
			return errors.New("published checkpoint did not reopen")
		}
		stats, statsErr := verified.Stats()
		closeVerifiedErr := verified.Close()
		if statsErr != nil || closeVerifiedErr != nil || stats.Sequence != checkpoint.Sequence ||
			stats.LiveKeys != checkpoint.LiveKeys || stats.Receipts != checkpoint.Receipts {
			return errors.New("published checkpoint did not verify")
		}
		label := "Compact generation verified"
		if args[0] == "checkpoint" {
			label = "Checkpoint verified"
		}
		_, err = fmt.Fprintf(out, "%s: id=%s sequence=%d keys=%d receipts=%d bytes=%d source_unchanged=true\n",
			label, checkpoint.CheckpointID, checkpoint.Sequence, checkpoint.LiveKeys, checkpoint.Receipts, checkpoint.PayloadBytes)
		return err
	case "compact-active":
		flags := flag.NewFlagSet("compact-active", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		storePath := flags.String("store", "", "active NekoDB store to compact under its exclusive store lock")
		rollbackBackup := flags.String("rollback-backup", "", "new absolute path for a verified standalone backup of the compacted state")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *storePath == "" || *rollbackBackup == "" || !filepath.IsAbs(*rollbackBackup) {
			return errors.New("usage: nekodb-admin compact-active --store <store> --rollback-backup <absolute-new-backup-path>")
		}
		info, err := os.Lstat(*storePath)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("store is missing or not a regular file")
		}
		store, err := storage.Open(*storePath, key)
		if err != nil {
			return errors.New("unable to open store for compaction; ensure no older NekoDB process is running")
		}
		checkpoint, backup, compactErr := store.CompactWithBackup(key, *rollbackBackup)
		closeErr := store.Close()
		if compactErr != nil {
			if backup.BackupID != "" {
				return fmt.Errorf("active compaction failed after verified rollback backup %s at sequence %d was published: %w",
					backup.BackupID, backup.Sequence, compactErr)
			}
			return fmt.Errorf("active compaction failed: %w", compactErr)
		}
		if closeErr != nil {
			return fmt.Errorf("compacted store close failed: %w", closeErr)
		}
		verified, err := storage.Open(*storePath, key)
		if err != nil {
			return errors.New("compacted active store did not reopen")
		}
		stats, statsErr := verified.Stats()
		closeVerifiedErr := verified.Close()
		if statsErr != nil || closeVerifiedErr != nil || stats.Sequence != checkpoint.Sequence ||
			stats.LiveKeys != checkpoint.LiveKeys || stats.Receipts != checkpoint.Receipts || stats.WALBytes != 0 {
			return errors.New("compacted active store did not verify")
		}
		_, err = fmt.Fprintf(out, "Active store compacted and verified: id=%s sequence=%d keys=%d receipts=%d bytes=%d rollback_backup_id=%s rollback_backup_sequence=%d rollback_backup_payload_bytes=%d\n",
			checkpoint.CheckpointID, checkpoint.Sequence, checkpoint.LiveKeys, checkpoint.Receipts, checkpoint.PayloadBytes,
			backup.BackupID, backup.Sequence, backup.PayloadBytes)
		return err
	case "rebuild-indexes":
		flags := flag.NewFlagSet("rebuild-indexes", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		source := flags.String("source", "", "closed NekoDB store with declared document collections")
		destination := flags.String("output", "", "new verified store generation path")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *source == "" || *destination == "" {
			return errors.New("usage: nekodb-admin rebuild-indexes --source <stopped-store> --output <new-generation>")
		}
		sourcePath, err := filepath.Abs(*source)
		if err != nil {
			return errors.New("invalid source store path")
		}
		destinationPath, err := filepath.Abs(*destination)
		if err != nil || strings.EqualFold(sourcePath, destinationPath) {
			return errors.New("source and output paths must be different")
		}
		sourceInfo, err := os.Lstat(sourcePath)
		if err != nil || !sourceInfo.Mode().IsRegular() || sourceInfo.Mode()&os.ModeSymlink != 0 {
			return errors.New("index rebuild source must be an existing regular store file")
		}
		parent := filepath.Dir(destinationPath)
		parentInfo, err := os.Lstat(parent)
		if err != nil || !parentInfo.IsDir() || parentInfo.Mode()&os.ModeSymlink != 0 {
			return errors.New("index rebuild output parent must be an existing non-symlink directory")
		}
		if _, err := os.Lstat(destinationPath); err == nil || !errors.Is(err, os.ErrNotExist) {
			return errors.New("index rebuild output must be a new path")
		}
		reservation, err := os.CreateTemp(parent, ".nekodb-index-rebuild-*.wal")
		if err != nil {
			return errors.New("unable to reserve an isolated index rebuild workspace")
		}
		candidatePath := reservation.Name()
		if err := reservation.Close(); err != nil {
			_ = os.Remove(candidatePath)
			return errors.New("unable to close the isolated index rebuild workspace")
		}
		if err := os.Remove(candidatePath); err != nil {
			return errors.New("unable to prepare the isolated index rebuild workspace")
		}
		defer func() {
			_ = os.Remove(candidatePath)
			_ = os.Remove(candidatePath + ".lock")
		}()

		original, err := storage.Open(sourcePath, key)
		if err != nil {
			return errors.New("unable to open stopped source store for index rebuild")
		}
		seed, checkpointErr := original.CreateCheckpoint(candidatePath, key)
		closeErr := original.Close()
		if checkpointErr != nil || closeErr != nil {
			return errors.New("unable to create a verified isolated source generation")
		}

		candidate, err := storage.Open(candidatePath, key)
		if err != nil {
			return errors.New("isolated index rebuild generation did not reopen")
		}
		seedStats, statsErr := candidate.Stats()
		if statsErr != nil || seedStats.Sequence != seed.Sequence || seedStats.LiveKeys != seed.LiveKeys || seedStats.Receipts != seed.Receipts {
			_ = candidate.Close()
			return errors.New("isolated source generation failed its initial verification")
		}
		rebuilt, rebuildErr := document.RebuildIndexesOffline(candidate)
		candidateCloseErr := candidate.Close()
		if rebuildErr != nil || candidateCloseErr != nil {
			return errors.New("index rebuild failed; the source remains unchanged and no output was published")
		}

		candidate, err = storage.Open(candidatePath, key)
		if err != nil {
			return errors.New("rebuilt candidate did not reopen")
		}
		catalog, verifyErr := document.VerifyAllIndexes(candidate)
		if verifyErr != nil || catalog.Collections != rebuilt.Collections || catalog.Documents != rebuilt.Documents {
			_ = candidate.Close()
			return errors.New("rebuilt candidate failed complete index verification")
		}
		published, publishErr := candidate.CreateCheckpoint(destinationPath, key)
		candidateCloseErr = candidate.Close()
		if publishErr != nil || candidateCloseErr != nil {
			return errors.New("verified index generation could not be published; inspect the new output path before retrying")
		}
		verified, err := storage.Open(destinationPath, key)
		if err != nil {
			return errors.New("published index generation did not reopen")
		}
		finalCatalog, verifyErr := document.VerifyAllIndexes(verified)
		finalStats, statsErr := verified.Stats()
		finalCloseErr := verified.Close()
		if verifyErr != nil || statsErr != nil || finalCloseErr != nil ||
			finalCatalog.Collections != catalog.Collections || finalCatalog.Documents != catalog.Documents ||
			finalCatalog.SecondaryEntries != catalog.SecondaryEntries || finalCatalog.UniqueEntries != catalog.UniqueEntries ||
			finalCatalog.RangeEntries != catalog.RangeEntries || finalStats.Sequence != published.Sequence ||
			finalStats.LiveKeys != published.LiveKeys || finalStats.Receipts != published.Receipts {
			return errors.New("published index generation failed final verification; preserve it for inspection")
		}
		_, err = fmt.Fprintf(out, "Index rebuild generation verified: id=%s sequence=%d collections=%d documents=%d changed_entries=%d index_entries=%d bytes=%d source_unchanged=true\n",
			published.CheckpointID, published.Sequence, rebuilt.Collections, rebuilt.Documents,
			rebuilt.ChangedEntries, finalCatalog.SecondaryEntries+finalCatalog.UniqueEntries+finalCatalog.RangeEntries,
			published.PayloadBytes)
		return err
	case "rekey":
		flags := flag.NewFlagSet("rekey", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		source := flags.String("source", "", "closed NekoDB store file encrypted with the current key")
		destination := flags.String("output", "", "new compact store path encrypted with the replacement key")
		newKeyPath := flags.String("new-key-file", "", "absolute path to the separately provisioned 32-byte replacement key")
		newKeyID := flags.String("new-key-id", "", "authenticated identifier for the replacement key (optional for legacy checkpoint output)")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *source == "" || *destination == "" ||
			!filepath.IsAbs(*newKeyPath) {
			return errors.New("usage: nekodb-admin rekey --source <closed-store> --output <new-store> --new-key-file <absolute-key-file>")
		}
		replacementKey, err := readMasterKey(*newKeyPath)
		if err != nil || subtle.ConstantTimeCompare(replacementKey, key) == 1 {
			clear(replacementKey)
			return errors.New("replacement key must be a distinct valid 32-byte key file")
		}
		defer clear(replacementKey)
		sourcePath, err := filepath.Abs(*source)
		if err != nil {
			return errors.New("invalid source store path")
		}
		destinationPath, err := filepath.Abs(*destination)
		if err != nil || strings.EqualFold(sourcePath, destinationPath) {
			return errors.New("source and output paths must be different")
		}
		info, err := os.Lstat(sourcePath)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("source store is missing or not a regular file")
		}
		store, err := storage.Open(sourcePath, key)
		if err != nil {
			return errors.New("unable to open source store; ensure it is stopped and healthy")
		}
		checkpoint, checkpointErr := store.CreateCheckpointWithKeyIDs(destinationPath, key, replacementKey, *newKeyID)
		closeErr := store.Close()
		if checkpointErr != nil {
			return fmt.Errorf("rekey checkpoint creation failed: %w", checkpointErr)
		}
		if closeErr != nil {
			return fmt.Errorf("rekey source close failed: %w", closeErr)
		}
		verified, err := storage.Open(destinationPath, replacementKey)
		if err != nil {
			return errors.New("rekey output did not reopen with the replacement key")
		}
		stats, statsErr := verified.Stats()
		closeVerifiedErr := verified.Close()
		if statsErr != nil || closeVerifiedErr != nil || stats.Sequence != checkpoint.Sequence ||
			stats.LiveKeys != checkpoint.LiveKeys || stats.Receipts != checkpoint.Receipts {
			return errors.New("rekey output verification failed")
		}
		_, err = fmt.Fprintf(out, "Rekeyed checkpoint verified: id=%s key_id=%s sequence=%d keys=%d receipts=%d bytes=%d; source retained\n",
			checkpoint.CheckpointID, checkpoint.KeyID, checkpoint.Sequence, checkpoint.LiveKeys, checkpoint.Receipts, checkpoint.PayloadBytes)
		return err
	case "command":
		flags := flag.NewFlagSet("command", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		storePath := flags.String("store", "", "existing NekoDB WAL path (store must be stopped)")
		applicationID := flags.String("application", "", "target application identity")
		namespace := flags.String("namespace", "", "target application namespace")
		name := flags.String("name", "", "command name")
		version := flags.Uint64("version", 0, "positive command definition version")
		kind := flags.String("kind", "", "built-in command kind")
		enabled := flags.Bool("enabled", true, "whether the command may execute")
		dailyReward := flags.Int64("daily-reward", 0, "daily reward amount")
		rewardAmount := flags.Int64("reward-amount", 0, "weekly or work reward amount")
		cooldownMS := flags.Int64("cooldown-ms", 0, "rolling reward cooldown in milliseconds")
		prestigeRequiredLevel := flags.Uint64("prestige-required-level", 0, "minimum level required for a guild-scoped prestige claim")
		productsFile := flags.String("products-file", "", "strict purchase, marketplace, or wardrobe definition JSON (maximum 8 KiB)")
		transformationsFile := flags.String("transformations-file", "", "strict cosmetic transformation variants JSON (maximum 8 KiB)")
		responsesFile := flags.String("responses-file", "", "strict persona response variants JSON (maximum 8 KiB)")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *storePath == "" || *applicationID == "" ||
			*namespace == "" || *name == "" || *version == 0 || *kind == "" {
			return errors.New("usage: nekodb-admin command --store <existing-wal> --application <id> --namespace <name> --name <command> --version <n> --kind <built-in-kind> [--enabled=true] [--daily-reward <n>|--reward-amount <n> --cooldown-ms <n>|--products-file <definition.json>|--transformations-file <variants.json>|--responses-file <variants.json>]")
		}
		products, err := readProducts(*productsFile)
		if err != nil {
			return errors.New("definition product data is missing, invalid, or exceeds the 8 KiB limit")
		}
		transformations, err := readTransformations(*transformationsFile)
		if err != nil {
			return errors.New("transformation data is missing, invalid, or exceeds the 8 KiB limit")
		}
		responses, err := readPersonaResponses(*responsesFile)
		if err != nil {
			return errors.New("persona response data is missing, invalid, or exceeds the 8 KiB limit")
		}
		storeInfo, err := os.Lstat(*storePath)
		if err != nil || !storeInfo.Mode().IsRegular() || storeInfo.Mode()&os.ModeSymlink != 0 {
			return errors.New("command definition target must be an existing regular store file")
		}
		store, err := storage.Open(*storePath, key)
		if err != nil {
			return errors.New("unable to open stopped NekoDB store for command registration")
		}
		engine, err := command.New(store)
		if err != nil {
			_ = store.Close()
			return errors.New("unable to initialize command registry")
		}
		definition := command.Definition{Name: *name, Version: *version, Kind: *kind, Enabled: *enabled,
			DailyReward: *dailyReward, RewardAmount: *rewardAmount, CooldownMS: *cooldownMS, Products: products,
			Transformations: transformations, ResponseVariants: responses, PrestigeRequiredLevel: *prestigeRequiredLevel}
		duplicate, registerErr := engine.PutDefinition(*applicationID, *namespace, definition)
		closeErr := store.Close()
		if registerErr != nil || closeErr != nil {
			return errors.New("command definition registration failed")
		}
		_, err = fmt.Fprintf(out, "Command definition stored: name=%s version=%s duplicate=%t\n", definition.Name, strconv.FormatUint(definition.Version, 10), duplicate)
		return err
	case "command-bundle":
		flags := flag.NewFlagSet("command-bundle", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		storePath := flags.String("store", "", "existing NekoDB WAL path (store must be stopped)")
		applicationID := flags.String("application", "", "target application identity")
		namespace := flags.String("namespace", "", "target application namespace")
		definitionsPath := flags.String("definitions-file", "", "strict JSON array of command definitions (bounded size)")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *storePath == "" || *applicationID == "" ||
			*namespace == "" || *definitionsPath == "" {
			return errors.New("usage: nekodb-admin command-bundle --store <existing-wal> --application <id> --namespace <name> --definitions-file <definitions.json>")
		}
		definitions, err := readCommandDefinitions(*definitionsPath)
		if err != nil {
			return errors.New("command definitions are missing, invalid, or exceed the bundle limits")
		}
		storeInfo, err := os.Lstat(*storePath)
		if err != nil || !storeInfo.Mode().IsRegular() || storeInfo.Mode()&os.ModeSymlink != 0 {
			return errors.New("command bundle target must be an existing regular store file")
		}
		store, err := storage.Open(*storePath, key)
		if err != nil {
			return errors.New("unable to open stopped NekoDB store for command bundle registration")
		}
		engine, err := command.New(store)
		if err != nil {
			_ = store.Close()
			return errors.New("unable to initialize command registry")
		}
		duplicate, registerErr := engine.PutDefinitions(*applicationID, *namespace, definitions)
		closeErr := store.Close()
		if registerErr != nil || closeErr != nil {
			return errors.New("atomic command bundle registration failed")
		}
		_, err = fmt.Fprintf(out, "Command definition bundle stored: definitions=%d duplicate=%t\n", len(definitions), duplicate)
		return err
	default:
		return errors.New("usage: nekodb-admin <keygen|keyring-check|keyring-backup-set|keyring-backup-status|keyring-restore|keyring-rekey|stats|verify-store|reconcile|backup|backup-set|backup-status|verify|restore|checkpoint|compact|compact-active|rekey|rebuild-indexes|command|command-bundle> [options]")
	}
}

func offlineVerificationError(err error) error {
	var tail *storage.IncompleteWALTailError
	switch {
	case errors.As(err, &tail):
		return fmt.Errorf("%w; final record not verified, no data changed; keep the store stopped and preserve the original", err)
	case errors.Is(err, storage.ErrStoreLockMissing):
		return errors.New("store lock file (.lock) is missing; offline verification did not run and created nothing; for a fresh restore, open and close the isolated copy normally before retrying")
	case errors.Is(err, storage.ErrStoreLocked):
		return errors.New("store is locked; stop the server or other store user before running offline verification")
	case errors.Is(err, storage.ErrInvalidKey):
		return errors.New("store authentication failed; check the configured key and store header")
	default:
		return errors.New("store recovery or authenticated integrity verification failed; no data changed")
	}
}

func runKeyringCheck(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("keyring-check", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	storePath := flags.String("store", "", "existing stopped NekoDB store file")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *storePath == "" {
		return errors.New("usage: nekodb-admin keyring-check --store <stopped-store>")
	}
	info, err := os.Lstat(*storePath)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("keyring-check target must be an existing regular store file")
	}
	directory := os.Getenv("NEKODB_KEYRING_DIRECTORY")
	if os.Getenv("NEKODB_MASTER_KEY_FILE") != "" || directory == "" {
		return errors.New("keyring-check requires keyring mode and no single-key file")
	}
	ring, err := keyconfig.Load(directory, os.Getenv("NEKODB_ACTIVE_KEY_ID"), os.Getenv("NEKODB_LEGACY_KEY_ID"))
	if err != nil {
		return errors.New("NekoDB keyring is missing or invalid")
	}
	store, err := storage.OpenReadOnlyWithKeyring(*storePath, ring)
	if err != nil {
		return offlineVerificationError(err)
	}
	indexes, verifyErr := document.VerifyAllIndexes(store)
	stats, statsErr := store.Stats()
	keyID := store.KeyID()
	closeErr := store.Close()
	if verifyErr != nil || statsErr != nil || closeErr != nil {
		return errors.New("store or declared document indexes failed integrity verification")
	}
	_, err = fmt.Fprintf(out, "Keyring store verified: key_id=%s sequence=%d keys=%d receipts=%d collections=%d documents=%d storage_bytes=%d\n",
		keyID, stats.Sequence, stats.LiveKeys, stats.Receipts, indexes.Collections, indexes.Documents, stats.StorageBytes)
	return err
}

func runKeyringBackupSet(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("keyring-backup-set", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	storePath := flags.String("store", "", "stopped NekoDB store file")
	directory := flags.String("directory", "", "existing independent backup directory")
	retain := flags.Int("retain", 2, "number of verified backup generations to retain (2-32)")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *storePath == "" || !filepath.IsAbs(*directory) ||
		*retain < 2 || *retain > 32 {
		return errors.New("usage: nekodb-admin keyring-backup-set --store <stopped-store> --directory <existing-backup-directory> [--retain 2-32]")
	}
	info, err := os.Lstat(*storePath)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("backup source must be an existing regular store file")
	}
	if os.Getenv("NEKODB_MASTER_KEY_FILE") != "" {
		return errors.New("keyring-backup-set requires keyring mode and no single-key file")
	}
	ring, err := keyconfig.Load(os.Getenv("NEKODB_KEYRING_DIRECTORY"), os.Getenv("NEKODB_ACTIVE_KEY_ID"),
		os.Getenv("NEKODB_LEGACY_KEY_ID"))
	if err != nil {
		return errors.New("NekoDB keyring is missing or invalid")
	}
	store, err := storage.OpenWithKeyring(*storePath, ring)
	if err != nil {
		return errors.New("source store could not be opened with the configured keyring")
	}
	keyID := store.KeyID()
	if keyID == "" {
		keyID = os.Getenv("NEKODB_LEGACY_KEY_ID")
	}
	backupKey, keyErr := ring.KeyForID(keyID)
	if keyErr != nil {
		_ = store.Close()
		return errors.New("unable to select the authenticated source key for backup")
	}
	defer clear(backupKey)
	if _, verifyErr := document.VerifyAllIndexes(store); verifyErr != nil {
		_ = store.Close()
		return errors.New("source store document indexes failed integrity verification")
	}
	result, backupErr := store.CreateBackupGenerationWithKeyring(*directory, backupKey, ring,
		os.Getenv("NEKODB_LEGACY_KEY_ID"), *retain)
	closeErr := store.Close()
	if backupErr != nil || closeErr != nil {
		return errors.New("verified backup generation could not be completed; inspect the backup directory before retrying")
	}
	_, err = fmt.Fprintf(out, "Keyring backup generation verified: backup_id=%s key_id=%s sequence=%d generations=%d retained_bytes=%d removed=%d\n",
		result.Created.BackupID, keyID, result.Created.Sequence, result.GenerationCount, result.TotalBytes, result.Removed)
	return err
}

func runKeyringBackupStatus(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("keyring-backup-status", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	directory := flags.String("directory", "", "existing managed backup directory")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *directory == "" {
		return errors.New("usage: nekodb-admin keyring-backup-status --directory <backup-directory>")
	}
	if os.Getenv("NEKODB_MASTER_KEY_FILE") != "" {
		return errors.New("keyring-backup-status requires keyring mode and no single-key file")
	}
	ring, err := keyconfig.Load(os.Getenv("NEKODB_KEYRING_DIRECTORY"), os.Getenv("NEKODB_ACTIVE_KEY_ID"),
		os.Getenv("NEKODB_LEGACY_KEY_ID"))
	if err != nil {
		return errors.New("NekoDB keyring is missing or invalid")
	}
	status, err := storage.InspectBackupSetWithKeyring(*directory, ring, os.Getenv("NEKODB_LEGACY_KEY_ID"))
	if err != nil {
		return errors.New("backup set could not be fully verified with the configured keyring")
	}
	if status.GenerationCount == 0 {
		_, err = fmt.Fprintln(out, "Keyring backup set verified: generations=0 total_bytes=0 sequence_range=empty")
		return err
	}
	_, err = fmt.Fprintf(out, "Keyring backup set verified: generations=%d oldest_sequence=%d newest_sequence=%d total_bytes=%d\n",
		status.GenerationCount, status.OldestSequence, status.NewestSequence, status.TotalBytes)
	return err
}

func runKeyringRestore(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("keyring-restore", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	backupPath := flags.String("backup", "", "authenticated standalone NekoDB backup")
	target := flags.String("target", "", "new restore store path; it must not already exist")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *backupPath == "" || *target == "" {
		return errors.New("usage: nekodb-admin keyring-restore --backup <artifact> --target <new-store-path>")
	}
	if os.Getenv("NEKODB_MASTER_KEY_FILE") != "" {
		return errors.New("keyring-restore requires keyring mode and no single-key file")
	}
	ring, err := keyconfig.Load(os.Getenv("NEKODB_KEYRING_DIRECTORY"), os.Getenv("NEKODB_ACTIVE_KEY_ID"),
		os.Getenv("NEKODB_LEGACY_KEY_ID"))
	if err != nil {
		return errors.New("NekoDB keyring is missing or invalid")
	}
	keyID, err := storage.BackupKeyID(*backupPath)
	if err != nil {
		return errors.New("backup format or embedded store header is invalid")
	}
	if keyID == "" {
		keyID = os.Getenv("NEKODB_LEGACY_KEY_ID")
	}
	key, err := ring.KeyForID(keyID)
	if err != nil {
		return errors.New("backup key ID is not present in the configured keyring")
	}
	defer clear(key)
	info, err := storage.RestoreBackup(*backupPath, *target, key)
	if err != nil {
		return errors.New("authenticated backup verification or restore failed; inspect the target before retrying")
	}
	_, err = fmt.Fprintf(out, "Keyring restore verified: backup_id=%s key_id=%s sequence=%d payload_bytes=%d\n",
		info.BackupID, keyID, info.Sequence, info.PayloadBytes)
	return err
}

func runKeyringRekey(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("keyring-rekey", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	source := flags.String("source", "", "stopped NekoDB store encrypted with a configured keyring key")
	destination := flags.String("output", "", "new compact store path encrypted with the replacement key")
	newKeyPath := flags.String("new-key-file", "", "absolute path to the separately provisioned 32-byte replacement key")
	newKeyID := flags.String("new-key-id", "", "authenticated identifier for the replacement key")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *source == "" || *destination == "" ||
		!filepath.IsAbs(*newKeyPath) || *newKeyID == "" {
		return errors.New("usage: nekodb-admin keyring-rekey --source <stopped-store> --output <new-store> --new-key-file <absolute-key-file> --new-key-id <id>")
	}
	if os.Getenv("NEKODB_MASTER_KEY_FILE") != "" {
		return errors.New("keyring-rekey requires keyring mode and no single-key file")
	}
	ring, err := keyconfig.Load(os.Getenv("NEKODB_KEYRING_DIRECTORY"), os.Getenv("NEKODB_ACTIVE_KEY_ID"),
		os.Getenv("NEKODB_LEGACY_KEY_ID"))
	if err != nil {
		return errors.New("NekoDB keyring is missing or invalid")
	}
	sourcePath, err := filepath.Abs(*source)
	if err != nil {
		return errors.New("invalid source store path")
	}
	destinationPath, err := filepath.Abs(*destination)
	if err != nil || strings.EqualFold(sourcePath, destinationPath) {
		return errors.New("source and output paths must be different")
	}
	info, err := os.Lstat(sourcePath)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("source store is missing or not a regular file")
	}
	replacementKey, err := readMasterKey(*newKeyPath)
	if err != nil {
		return errors.New("replacement key file is missing or invalid")
	}
	defer clear(replacementKey)
	destinationKey, err := ring.KeyForID(*newKeyID)
	if err != nil || subtle.ConstantTimeCompare(destinationKey, replacementKey) != 1 {
		clear(destinationKey)
		return errors.New("replacement key ID must already map to the supplied key in the configured keyring")
	}
	defer clear(destinationKey)
	store, err := storage.OpenWithKeyring(sourcePath, ring)
	if err != nil {
		return errors.New("unable to open source store with the configured keyring; ensure it is stopped and healthy")
	}
	sourceKeyID := store.KeyID()
	if sourceKeyID == "" {
		sourceKeyID = os.Getenv("NEKODB_LEGACY_KEY_ID")
	}
	sourceKey, err := ring.KeyForID(sourceKeyID)
	if err != nil || subtle.ConstantTimeCompare(sourceKey, replacementKey) == 1 {
		clear(sourceKey)
		_ = store.Close()
		return errors.New("replacement key must be distinct and source key must be present in the configured keyring")
	}
	defer clear(sourceKey)
	sourceIndexes, err := document.VerifyAllIndexes(store)
	if err != nil {
		_ = store.Close()
		return errors.New("source store document indexes failed integrity verification")
	}
	checkpoint, checkpointErr := store.CreateCheckpointWithKeyIDs(destinationPath, sourceKey, replacementKey, *newKeyID)
	closeErr := store.Close()
	if checkpointErr != nil || closeErr != nil {
		return errors.New("keyring rekey generation could not be created safely; preserve the source and inspect the output path")
	}
	verified, err := storage.OpenWithKeyring(destinationPath, ring)
	if err != nil {
		return errors.New("published rekey generation did not reopen with the replacement key; preserve it for inspection")
	}
	indexes, indexErr := document.VerifyAllIndexes(verified)
	stats, statsErr := verified.Stats()
	verifiedKeyID := verified.KeyID()
	verifiedCloseErr := verified.Close()
	if indexErr != nil || statsErr != nil || verifiedCloseErr != nil || verifiedKeyID != *newKeyID ||
		stats.Sequence != checkpoint.Sequence || stats.LiveKeys != checkpoint.LiveKeys || stats.Receipts != checkpoint.Receipts ||
		indexes != sourceIndexes {
		return errors.New("published rekey generation failed final verification; preserve it and the original source")
	}
	_, err = fmt.Fprintf(out, "Keyring rekey generation verified: id=%s source_key_id=%s key_id=%s sequence=%d keys=%d receipts=%d bytes=%d; source retained\n",
		checkpoint.CheckpointID, sourceKeyID, verifiedKeyID, checkpoint.Sequence, checkpoint.LiveKeys, checkpoint.Receipts, checkpoint.PayloadBytes)
	return err
}

func runKeyringRotate(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("keyring-rotate", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	storePath := flags.String("store", "", "stopped NekoDB store to rotate in place")
	newKeyID := flags.String("new-key-id", "", "pre-provisioned replacement key ID")
	backupPath := flags.String("rollback-backup", "", "new absolute path for a verified rollback backup using the old key")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *storePath == "" || *newKeyID == "" || !filepath.IsAbs(*backupPath) {
		return errors.New("usage: nekodb-admin keyring-rotate --store <stopped-store> --new-key-id <pre-provisioned-id> --rollback-backup <absolute-new-backup-path>")
	}
	if os.Getenv("NEKODB_MASTER_KEY_FILE") != "" {
		return errors.New("keyring-rotate requires keyring mode and no single-key file")
	}
	ring, err := keyconfig.Load(os.Getenv("NEKODB_KEYRING_DIRECTORY"), os.Getenv("NEKODB_ACTIVE_KEY_ID"),
		os.Getenv("NEKODB_LEGACY_KEY_ID"))
	if err != nil {
		return errors.New("NekoDB keyring is missing or invalid")
	}
	storeAbs, err := filepath.Abs(*storePath)
	if err != nil {
		return errors.New("invalid store path")
	}
	info, err := os.Lstat(storeAbs)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("keyring-rotate target must be an existing regular store file")
	}
	store, err := storage.OpenWithKeyring(storeAbs, ring)
	if err != nil {
		return errors.New("unable to open stopped store with its authenticated key ID; ensure the service is stopped and healthy")
	}
	sourceKeyID := store.KeyID()
	if sourceKeyID == "" {
		sourceKeyID = os.Getenv("NEKODB_LEGACY_KEY_ID")
	}
	sourceKey, sourceKeyErr := ring.KeyForID(sourceKeyID)
	newKey, newKeyErr := ring.KeyForID(*newKeyID)
	if sourceKeyErr != nil || newKeyErr != nil || sourceKeyID == *newKeyID ||
		subtle.ConstantTimeCompare(sourceKey, newKey) == 1 {
		clear(sourceKey)
		clear(newKey)
		_ = store.Close()
		return errors.New("replacement key ID must identify a distinct key already provisioned in the keyring")
	}
	defer clear(sourceKey)
	defer clear(newKey)
	sourceIndexes, err := document.VerifyAllIndexes(store)
	if err != nil {
		_ = store.Close()
		return errors.New("source store document indexes failed integrity verification")
	}
	rotation, rotateErr := store.RotateKey(sourceKey, newKey, *newKeyID, *backupPath)
	if rotateErr != nil {
		_ = store.Close()
		return errors.New("key rotation did not complete cleanly; preserve the rollback backup and inspect the active store before retrying")
	}
	indexes, indexErr := document.VerifyAllIndexes(store)
	stats, statsErr := store.Stats()
	if indexErr != nil || statsErr != nil || indexes != sourceIndexes || stats.Sequence != rotation.Checkpoint.Sequence ||
		stats.LiveKeys != rotation.Checkpoint.LiveKeys || stats.Receipts != rotation.Checkpoint.Receipts || store.KeyID() != *newKeyID {
		_ = store.Close()
		return errors.New("rotated store failed post-publication verification; preserve the rollback backup and inspect the active file")
	}
	if err := store.Close(); err != nil {
		return errors.New("rotated store verified but did not close cleanly; preserve both keys and the rollback backup")
	}
	reopened, err := storage.OpenWithKeyring(storeAbs, ring)
	if err != nil {
		return errors.New("rotated store failed verification after close and reopen; preserve the rollback backup")
	}
	reopenedIndexes, reopenIndexErr := document.VerifyAllIndexes(reopened)
	reopenedStats, reopenStatsErr := reopened.Stats()
	reopenCloseErr := reopened.Close()
	if reopenIndexErr != nil || reopenStatsErr != nil || reopenCloseErr != nil || reopenedIndexes != sourceIndexes ||
		reopenedStats.Sequence != rotation.Checkpoint.Sequence || reopenedStats.LiveKeys != rotation.Checkpoint.LiveKeys ||
		reopenedStats.Receipts != rotation.Checkpoint.Receipts {
		return errors.New("rotated store did not pass final reopen verification; preserve the rollback backup")
	}
	rollbackBackup, err := storage.VerifyBackup(*backupPath, sourceKey)
	if err != nil || rollbackBackup.BackupID != rotation.Backup.BackupID || rollbackBackup.DatabaseID != rotation.Backup.DatabaseID ||
		rollbackBackup.Sequence != rotation.Checkpoint.Sequence {
		return errors.New("rollback backup failed final verification; preserve the source key and inspect the backup")
	}
	_, err = fmt.Fprintf(out, "Keyring rotation verified: checkpoint_id=%s source_key_id=%s key_id=%s sequence=%d keys=%d receipts=%d rollback_backup_id=%s rollback_backup_bytes=%d; old key and backup retained\n",
		rotation.Checkpoint.CheckpointID, sourceKeyID, *newKeyID, rotation.Checkpoint.Sequence,
		rotation.Checkpoint.LiveKeys, rotation.Checkpoint.Receipts, rollbackBackup.BackupID, rollbackBackup.PayloadBytes)
	return err
}

func runKeygen(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("keygen", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	output := flags.String("output", "", "absolute path for a new 32-byte master key file")
	if flags.Parse(args) != nil || flags.NArg() != 0 || !filepath.IsAbs(*output) {
		return errors.New("usage: nekodb-admin keygen --output <absolute-new-key-file>")
	}
	key := make([]byte, 32)
	defer clear(key)
	if _, err := rand.Read(key); err != nil {
		return errors.New("unable to generate a master key from the operating system random source")
	}
	if err := securefile.WritePrivateNew(*output, key); err != nil {
		if errors.Is(err, securefile.ErrPublicationUnknown) {
			return errors.New("master key publication durability is unknown; inspect the destination before retrying")
		}
		if errors.Is(err, securefile.ErrDestinationExists) {
			return errors.New("master key destination already exists; it was not changed")
		}
		return errors.New("unable to create a private master key file")
	}
	_, err := fmt.Fprintln(out, "Generated a new 32-byte master key file; store it securely outside the repository.")
	return err
}

func runPKICA(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("pki-ca", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	certificate := flags.String("certificate", "", "absolute path for a new CA certificate PEM file")
	privateKey := flags.String("private-key", "", "absolute path for a new CA private key PEM file")
	if flags.Parse(args) != nil || flags.NArg() != 0 || !filepath.IsAbs(*certificate) || !filepath.IsAbs(*privateKey) {
		return errors.New("usage: nekodb-admin pki-ca --certificate <absolute-new-ca.pem> --private-key <absolute-new-ca-key.pem>")
	}
	info, err := pki.GenerateAuthority(*certificate, *privateKey, time.Now())
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "Generated an offline ECDSA P-256 CA: serial=%s not_after=%s; protect its private key and keep it outside the running service\n",
		info.Serial, info.NotAfter.UTC().Format(time.RFC3339))
	return err
}

func runPKIServer(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("pki-server", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	caCertificate := flags.String("ca-certificate", "", "CA certificate PEM file")
	caPrivateKey := flags.String("ca-private-key", "", "offline CA private key PEM file")
	dnsName := flags.String("dns-name", "", "DNS SAN used by NekoDB clients")
	certificate := flags.String("certificate", "", "absolute path for a new server certificate PEM file")
	privateKey := flags.String("private-key", "", "absolute path for a new server private key PEM file")
	validFor := flags.Duration("valid-for", 90*24*time.Hour, "leaf certificate validity from 1h through 397d, for example 2160h")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *caCertificate == "" || *caPrivateKey == "" || *dnsName == "" ||
		!filepath.IsAbs(*certificate) || !filepath.IsAbs(*privateKey) {
		return errors.New("usage: nekodb-admin pki-server --ca-certificate <ca.pem> --ca-private-key <ca-key.pem> --dns-name <dns-name> --certificate <absolute-new-cert.pem> --private-key <absolute-new-key.pem> [--valid-for 2160h]")
	}
	info, err := pki.IssueServer(*caCertificate, *caPrivateKey, *dnsName, *certificate, *privateKey, *validFor, time.Now())
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "Issued NekoDB TLS server certificate: dns=%s serial=%s not_after=%s\n",
		info.Identity, info.Serial, info.NotAfter.UTC().Format(time.RFC3339))
	return err
}

func runPKIClient(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("pki-client", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	caCertificate := flags.String("ca-certificate", "", "CA certificate PEM file")
	caPrivateKey := flags.String("ca-private-key", "", "offline CA private key PEM file")
	applicationID := flags.String("application", "", "NekoDB application identity")
	certificate := flags.String("certificate", "", "absolute path for a new client certificate PEM file")
	privateKey := flags.String("private-key", "", "absolute path for a new client private key PEM file")
	validFor := flags.Duration("valid-for", 90*24*time.Hour, "leaf certificate validity from 1h through 397d, for example 2160h")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *caCertificate == "" || *caPrivateKey == "" || *applicationID == "" ||
		!filepath.IsAbs(*certificate) || !filepath.IsAbs(*privateKey) {
		return errors.New("usage: nekodb-admin pki-client --ca-certificate <ca.pem> --ca-private-key <ca-key.pem> --application <id> --certificate <absolute-new-cert.pem> --private-key <absolute-new-key.pem> [--valid-for 2160h]")
	}
	info, err := pki.IssueClient(*caCertificate, *caPrivateKey, *applicationID, *certificate, *privateKey, *validFor, time.Now())
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "Issued NekoDB TLS client certificate: identity=%s serial=%s not_after=%s\n",
		info.Identity, info.Serial, info.NotAfter.UTC().Format(time.RFC3339))
	return err
}

func readTransformations(path string) ([]command.TransformationVariant, error) {
	if path == "" {
		return nil, nil
	}
	data, err := securefile.ReadBounded(path, 8<<10)
	if err != nil || len(data) == 0 {
		return nil, errors.New("unable to read transformation variants")
	}
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	var variants []command.TransformationVariant
	if decoder.Decode(&variants) != nil || decoder.Decode(new(any)) != io.EOF || len(variants) == 0 {
		return nil, errors.New("invalid transformation variant JSON")
	}
	return variants, nil
}

func readPersonaResponses(path string) ([]command.PersonaResponseVariant, error) {
	if path == "" {
		return nil, nil
	}
	data, err := securefile.ReadBounded(path, 8<<10)
	if err != nil || len(data) == 0 {
		return nil, errors.New("unable to read persona responses")
	}
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	var variants []command.PersonaResponseVariant
	if decoder.Decode(&variants) != nil || decoder.Decode(new(any)) != io.EOF || len(variants) == 0 {
		return nil, errors.New("invalid persona response JSON")
	}
	return variants, nil
}

func readProducts(path string) ([]command.Product, error) {
	if path == "" {
		return nil, nil
	}
	data, err := securefile.ReadBounded(path, 8<<10)
	if err != nil || len(data) == 0 {
		return nil, errors.New("unable to read product catalog file")
	}
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	var products []command.Product
	if decoder.Decode(&products) != nil || decoder.Decode(new(any)) != io.EOF || len(products) == 0 {
		return nil, errors.New("invalid product catalog JSON")
	}
	return products, nil
}

func readCommandDefinitions(path string) ([]command.Definition, error) {
	data, err := securefile.ReadBounded(path, command.MaxDefinitionBundleBytes)
	if err != nil || len(data) == 0 {
		return nil, errors.New("unable to read command definitions")
	}
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	var definitions []command.Definition
	if decoder.Decode(&definitions) != nil || decoder.Decode(new(any)) != io.EOF || len(definitions) == 0 ||
		len(definitions) > command.MaxDefinitionBundleCount {
		return nil, errors.New("invalid command definition bundle JSON")
	}
	return definitions, nil
}

func readMasterKey(path string) ([]byte, error) {
	if path == "" {
		return nil, errors.New("missing key path")
	}
	key, err := securefile.ReadPrivate(path, 32)
	if err != nil || len(key) != 32 {
		clear(key)
		return nil, errors.New("invalid key file")
	}
	return key, nil
}

func verifyStandalone(path string, key []byte) (storage.BackupInfo, error) {
	temporary, err := os.MkdirTemp("", "nekodb-verify-")
	if err != nil {
		return storage.BackupInfo{}, err
	}
	info, restoreErr := storage.RestoreBackup(path, filepath.Join(temporary, "verified.wal"), key)
	cleanupErr := os.RemoveAll(temporary)
	if restoreErr != nil {
		return storage.BackupInfo{}, restoreErr
	}
	if cleanupErr != nil {
		return storage.BackupInfo{}, cleanupErr
	}
	return info, nil
}
