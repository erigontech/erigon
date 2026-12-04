package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
)

func main() {
	ctx := context.Background()
	for _, production := range os.Args[1:] {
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
