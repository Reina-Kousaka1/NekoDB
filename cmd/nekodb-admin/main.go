// Command nekodb-admin provides offline backup, verification, and restore
// operations. It never starts a network listener.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/Reina-Kousaka1/NekoDB/command"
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
		return errors.New("usage: nekodb-admin <backup|verify|restore|checkpoint|command> [options]")
	}
	key, err := readMasterKey(os.Getenv("NEKODB_MASTER_KEY_FILE"))
	if err != nil {
		return errors.New("a valid 32-byte NEKODB_MASTER_KEY_FILE is required")
	}
	defer clear(key)

	switch args[0] {
	case "backup":
		flags := flag.NewFlagSet("backup", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		source := flags.String("source", "", "closed NekoDB WAL file")
		destination := flags.String("output", "", "new backup artifact path")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *source == "" || *destination == "" {
			return errors.New("usage: nekodb-admin backup --source <wal> --output <new-backup>")
		}
		info, err := os.Stat(*source)
		if err != nil || !info.Mode().IsRegular() {
			return errors.New("source store is missing or not a regular file")
		}
		store, err := storage.Open(*source, key)
		if err != nil {
			return errors.New("unable to open source store")
		}
		backup, backupErr := store.CreateBackup(*destination, key)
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
		_, err = fmt.Fprintf(out, "Backup verified: id=%s sequence=%d bytes=%d\n", backup.BackupID, backup.Sequence, backup.PayloadBytes)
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
	case "checkpoint":
		flags := flag.NewFlagSet("checkpoint", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		source := flags.String("source", "", "closed NekoDB store file")
		destination := flags.String("output", "", "new compact checkpoint store path")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *source == "" || *destination == "" {
			return errors.New("usage: nekodb-admin checkpoint --source <store> --output <new-checkpoint>")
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
		_, err = fmt.Fprintf(out, "Checkpoint verified: id=%s sequence=%d keys=%d receipts=%d bytes=%d\n",
			checkpoint.CheckpointID, checkpoint.Sequence, checkpoint.LiveKeys, checkpoint.Receipts, checkpoint.PayloadBytes)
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
		productsFile := flags.String("products-file", "", "JSON catalog file for economy.purchase.v1 (maximum 8 KiB)")
		if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *storePath == "" || *applicationID == "" ||
			*namespace == "" || *name == "" || *version == 0 || *kind == "" {
			return errors.New("usage: nekodb-admin command --store <existing-wal> --application <id> --namespace <name> --name <command> --version <n> --kind <economy.daily.v1|economy.weekly.v1|economy.work.v1|economy.experience.v1|economy.balance.v1|economy.profile.v1|economy.purchase.v1|economy.inventory.v1|economy.refund.v1|economy.transfer.v1> [--enabled=true] [--daily-reward <n>|--reward-amount <n> --cooldown-ms <n>|--products-file <catalog.json>]")
		}
		products, err := readProducts(*productsFile)
		if err != nil {
			return errors.New("purchase catalog is missing, invalid, or exceeds the 8 KiB limit")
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
			DailyReward: *dailyReward, RewardAmount: *rewardAmount, CooldownMS: *cooldownMS, Products: products}
		duplicate, registerErr := engine.PutDefinition(*applicationID, *namespace, definition)
		closeErr := store.Close()
		if registerErr != nil || closeErr != nil {
			return errors.New("command definition registration failed")
		}
		_, err = fmt.Fprintf(out, "Command definition stored: name=%s version=%s duplicate=%t\n", definition.Name, strconv.FormatUint(definition.Version, 10), duplicate)
		return err
	default:
		return errors.New("usage: nekodb-admin <backup|verify|restore|checkpoint|command> [options]")
	}
}

func readProducts(path string) ([]command.Product, error) {
	if path == "" {
		return nil, nil
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() <= 0 || info.Size() > 8<<10 {
		return nil, errors.New("invalid product catalog file")
	}
	data, err := os.ReadFile(path)
	if err != nil || len(data) > 8<<10 {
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

func readMasterKey(path string) ([]byte, error) {
	if path == "" {
		return nil, errors.New("missing key path")
	}
	key, err := os.ReadFile(path)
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
