package main

import (
	"context"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
)

func main() {
	stage := flag.String("stage", "", "stage a reference datadir in a new, empty test directory")
	mdbxCopy := flag.String("mdbx-copy", "mdbx_copy", "path to the MDBX copy tool")
	flag.Parse()
	if *stage != "" {
		if flag.NArg() != 1 {
			fmt.Fprintln(os.Stderr, "staging needs one reference production")
			os.Exit(1)
		}
		if err := stageDatadir(filepath.Join(flag.Arg(0), "datadir"), *stage, *mdbxCopy); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	ctx := context.Background()
	for _, production := range flag.Args() {
		chaindata := filepath.Join(production, "datadir", "chaindata")
		if _, err := os.Stat(filepath.Join(chaindata, "mdbx.dat")); err != nil {
			continue
		}
		resolved, err := filepath.EvalSymlinks(production)
		if err != nil {
			fmt.Printf("%s: %v\n", filepath.Base(production), err)
			continue
		}
		fmt.Printf("%s -> %s: ", filepath.Base(production), filepath.Base(resolved))
		if err := inspect(ctx, chaindata); err != nil {
			fmt.Printf("%v\n", err)
		}
	}
}

func inspect(ctx context.Context, path string) error {
	db, err := mdbx.New(dbcfg.ChainDB, log.New()).Path(path).Accede(true).Readonly(true).
		WithTableCfg(func(cfg kv.TableCfg) kv.TableCfg {
			return kv.TableCfg{
				kv.DatabaseInfo:      cfg[kv.DatabaseInfo],
				kv.SyncStageProgress: cfg[kv.SyncStageProgress],
				kv.HeaderCanonical:   cfg[kv.HeaderCanonical],
				kv.ConfigTable:       cfg[kv.ConfigTable],
			}
		}).Open(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	return db.View(ctx, func(tx kv.Tx) error {
		major, minor, patch, stamped, err := rawdb.ReadDBSchemaVersion(tx)
		if err != nil {
			return err
		}
		progress, err := stages.GetStageProgress(tx, stages.Execution)
		if err != nil {
			return err
		}
		history, _, err := rawdb.ReadDBCommitmentHistoryEnabled(tx)
		if err != nil {
			return err
		}
		genesis, err := rawdb.ReadCanonicalHash(tx, 0)
		if err != nil {
			return err
		}
		config, err := rawdb.ReadChainConfig(tx, genesis)
		if err != nil {
			return err
		}
		if config == nil {
			return fmt.Errorf("missing chain configuration")
		}
		fmt.Printf("schema=%d.%d.%d stamped=%t chain=%v block=%d commitment-history=%t\n", major, minor, patch, stamped, config.ChainID, progress, history)
		return nil
	})
}

func stageDatadir(source, dest, mdbxCopy string) error {
	if err := os.MkdirAll(dest, 0o755); err != nil {
		return err
	}
	for _, subdir := range []string{"chaindata", "migrations"} {
		src := filepath.Join(source, subdir)
		if _, err := os.Stat(filepath.Join(src, "mdbx.dat")); os.IsNotExist(err) && subdir == "migrations" {
			continue
		}
		dst := filepath.Join(dest, subdir)
		if err := os.Mkdir(dst, 0o755); err != nil {
			return err
		}
		cmd := exec.Command(mdbxCopy, "-c", src, filepath.Join(dst, "mdbx.dat"))
		if output, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("copy %s: %w: %s", subdir, err, output)
		}
	}

	root := filepath.Join(source, "snapshots")
	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dest, rel)
		if entry.IsDir() {
			return os.Mkdir(target, 0o755)
		}
		if strings.HasSuffix(entry.Name(), ".toml") {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			return os.WriteFile(target, data, 0o644)
		}
		return os.Symlink(path, target)
	})
}
