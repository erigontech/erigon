// Copyright 2024 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package commands

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/erigontech/mdbx-go/mdbx"
	"github.com/erigontech/secp256k1"
	"github.com/felixge/fgprof"
	"github.com/spf13/cobra"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/fromdb"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/backup"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/migrations"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/blockio"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/state/stats"
	"github.com/erigontech/erigon/execution/blockreplay"
	"github.com/erigontech/erigon/execution/builder/buildercfg"
	"github.com/erigontech/erigon/execution/cache"
	chain2 "github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/execfinality"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/rawdbreset"
	"github.com/erigontech/erigon/execution/stagedsync/stageloop"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/node/debug"
	"github.com/erigontech/erigon/node/eth"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/ethconfig/features"
	"github.com/erigontech/erigon/node/logging"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/node/rulesconfig"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/p2p/sentry"
	"github.com/erigontech/erigon/p2p/sentry/sentry_multi_client"
)

// makeStageCmd creates a cobra command that opens the DB, runs stageFn, and handles errors.
// Set applyMigrations=false for read-only commands. Set timeit=true to log elapsed time.
// Set debugVerbosity=true to force log verbosity to "debug" before SetupCobra.
func makeStageCmd(use string, stageFn func(kv.TemporalRwDB, context.Context, log.Logger) error, applyMigrations, timeit, debugVerbosity, executes bool) *cobra.Command {
	return &cobra.Command{
		Use:          use,
		Short:        "",
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if debugVerbosity {
				// The flag name and value are hardcoded and known to be valid, so this cannot fail.
				_ = cmd.Flags().Set(logging.LogConsoleVerbosityFlag.Name, "debug")
			}
			logger, ctx := debug.SetupCobra(cmd, "integration"), cmd.Context()
			ownCommitmentStopFile = executes
			db, err := openDB(ctx, dbCfg(dbcfg.ChainDB, chaindata), applyMigrations, logger)
			if err != nil {
				return fmt.Errorf("opening DB: %w", err)
			}
			defer db.Close()
			if timeit {
				defer func(t time.Time) { logger.Info("total", "took", time.Since(t)) }(time.Now())
			}
			ctx, cancel := context.WithCancel(cmd.Context())
			defer cancel()
			go kv.CollectTableSizesPeriodically(ctx, db, dbcfg.ChainDB, logger)
			return stageFn(db, ctx, logger)
		},
	}
}

var (
	cmdStageSnapshots   = makeStageCmd("stage_snapshots", stageSnapshots, true, false, false, false)
	cmdStageHeaders     = makeStageCmd("stage_headers", stageHeaders, true, false, false, false)
	cmdStageBodies      = makeStageCmd("stage_bodies", stageBodies, true, false, false, false)
	cmdStageSenders     = makeStageCmd("stage_senders", stageSenders, true, false, false, false)
	cmdStageExec        = resetWithoutChaindata(makeStageCmd("stage_exec", stageExec, true, true, false, true))
	cmdStageExecReplay  = makeStageCmd("stage_exec_replay", stageExecReplay, true, true, false, true)
	cmdCaptureBlock     = makeStageCmd("capture_block", captureBlock, false, true, false, false)
	cmdStageCustomTrace = makeStageCmd("stage_custom_trace", stageCustomTrace, true, true, false, false)
	cmdStageTxLookup    = makeStageCmd("stage_tx_lookup", stageTxLookup, true, false, false, false)
	cmdPrintStages      = makeStageCmd("print_stages", printAllStages, false, false, true, false)
)

var cmdAlloc = &cobra.Command{
	Use:          "alloc",
	Example:      "integration allocates and holds 1Gb (or given size)",
	Args:         cobra.ExactArgs(1),
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		// The flag name and value are hardcoded and known to be valid, so this cannot fail.
		_ = cmd.Flags().Set(logging.LogConsoleVerbosityFlag.Name, "debug")
		v, err := datasize.ParseString(args[0])
		if err != nil {
			return err
		}
		n := make([]byte, v.Bytes())
		_ = common.Sleep(cmd.Context(), 265*24*time.Hour)
		_ = n
		return nil
	},
}

var cmdPrintTableSizes = &cobra.Command{
	Use:          "print_table_sizes",
	Short:        "",
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger, ctx := debug.SetupCobra(cmd, "integration"), cmd.Context()
		db, err := openDB(ctx, dbCfg(dbcfg.ChainDB, chaindata), false, logger)
		if err != nil {
			return fmt.Errorf("opening DB: %w", err)
		}
		defer db.Close()

		tableSizes, err := kv.CollectTableSizes(cmd.Context(), db)
		if err != nil {
			return fmt.Errorf("error while collecting table sizes: %w", err)
		}

		var sb strings.Builder
		sb.WriteString("Table")
		sb.WriteRune(',')
		sb.WriteString("Size")
		sb.WriteRune('\n')
		for _, t := range tableSizes {
			sb.WriteString(t.Name)
			sb.WriteRune(',')
			sb.WriteString(common.ByteCount(t.Size))
			sb.WriteRune('\n')
		}

		if outputCsvFile == "" {
			logger.Info("table sizes", "csv", sb.String())
			return nil
		}

		f, err := os.Create(outputCsvFile)
		if err != nil {
			return fmt.Errorf("issue creating file %s: %w", outputCsvFile, err)
		}

		_, err = f.WriteString(sb.String())
		if err != nil {
			return fmt.Errorf("issue writing output to file %s: %w", outputCsvFile, err)
		}

		logger.Info("wrote table sizes to csv output file", "file", outputCsvFile)
		return nil
	},
}

var cmdPrintMigrations = &cobra.Command{
	Use:          "print_migrations",
	Short:        "",
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := debug.SetupCobra(cmd, "integration")
		dirs := datadir.New(datadirCli)
		migrationsDB, err := migrations.OpenMigrationsDB(dirs.Migrations, logger)
		if err != nil {
			return fmt.Errorf("opening migrations DB: %w", err)
		}
		defer migrationsDB.Close()
		return printAppliedMigrations(migrationsDB, cmd.Context(), logger)
	},
}

var cmdRemoveMigration = &cobra.Command{
	Use:          "remove_migration",
	Short:        "",
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := debug.SetupCobra(cmd, "integration")
		dirs := datadir.New(datadirCli)
		migrationsDB, err := migrations.OpenMigrationsDB(dirs.Migrations, logger)
		if err != nil {
			return fmt.Errorf("opening migrations DB: %w", err)
		}
		defer migrationsDB.Close()
		return removeMigration(migrationsDB, cmd.Context())
	},
}

var cmdRunMigrations = &cobra.Command{
	Use:          "run_migrations",
	Short:        "",
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := debug.SetupCobra(cmd, "integration")
		if isDefaultChaindata(chaindata, datadirCli) {
			if err := backup.ApplyMigrations(cmd.Context(), datadir.New(datadirCli), logger); err != nil {
				return fmt.Errorf("apply migrations: %w", err)
			}
		}
		if err := runMigrationsForDB(dbcfg.ChainDB, chaindata, logger); err != nil {
			return fmt.Errorf("opening DB: %w", err)
		}

		// Migrations must be applied also to the consensus DB because ConsensusTables contain also ChaindataTables
		// (see kv/tables.go).
		consensus := strings.Replace(chaindata, "chaindata", "aura", 1)
		if exists, err := dir.Exist(consensus); err == nil && exists {
			if err := runMigrationsForDB(dbcfg.ConsensusDB, consensus, logger); err != nil {
				return fmt.Errorf("opening DB: %w", err)
			}
		}
		return nil
	},
}

func runMigrationsForDB(label kv.Label, path string, logger log.Logger) error {
	logger.Info("Opening DB", "label", label, "path", path)
	cfg := dbCfg(label, path).RemoveFlags(mdbx.Accede).Exclusive(true)
	if err := checkExistingDB(cfg); err != nil {
		return err
	}
	db, err := openRawDB(context.Background(), cfg, true, logger)
	if err != nil {
		return err
	}
	db.Close()
	return nil
}

func init() {
	withConfig(cmdPrintStages)
	withDataDir(cmdPrintStages)
	rootCmd.AddCommand(cmdPrintStages)

	rootCmd.AddCommand(cmdAlloc)

	withDataDir(cmdPrintTableSizes)
	withOutputCsvFile(cmdPrintTableSizes)
	rootCmd.AddCommand(cmdPrintTableSizes)

	// Snapshots: no Unwind, so withStageBase doesn't fit
	withConfig(cmdStageSnapshots)
	withDataDir(cmdStageSnapshots)
	withChain(cmdStageSnapshots)
	withChaosMonkey(cmdStageSnapshots)
	withReset(cmdStageSnapshots)
	rootCmd.AddCommand(cmdStageSnapshots)

	withStageBase(cmdStageHeaders)
	withIntegrityChecks(cmdStageHeaders)
	withReset(cmdStageHeaders)
	rootCmd.AddCommand(cmdStageHeaders)

	withStageBase(cmdStageBodies)
	withReset(cmdStageBodies)
	rootCmd.AddCommand(cmdStageBodies)

	withStageBase(cmdStageSenders)
	withIntegrityChecks(cmdStageSenders)
	withReset(cmdStageSenders)
	withBlock(cmdStageSenders)
	rootCmd.AddCommand(cmdStageSenders)

	withStageBase(cmdCaptureBlock)
	withBlock(cmdCaptureBlock)
	rootCmd.AddCommand(cmdCaptureBlock)

	withStageBase(cmdStageExec)
	withReset(cmdStageExec)
	withBlock(cmdStageExec)
	withLimit(cmdStageExec)
	withTraceFlags(cmdStageExec)
	withChainTipMode(cmdStageExec)
	withErigondbDomainStepsInFrozenFile(cmdStageExec)
	withExperimentalCommitment(cmdStageExec)
	rootCmd.AddCommand(cmdStageExec)

	withStageBase(cmdStageExecReplay)
	withBlock(cmdStageExecReplay)
	rootCmd.AddCommand(cmdStageExecReplay)

	withStageBase(cmdStageCustomTrace)
	withReset(cmdStageCustomTrace)
	withBlock(cmdStageCustomTrace)
	withTraceFlags(cmdStageCustomTrace)
	withDomain(cmdStageCustomTrace)
	withErigondbDomainStepsInFrozenFile(cmdStageCustomTrace)
	cmdStageCustomTrace.PreRunE = func(cmd *cobra.Command, args []string) error {
		db, err := openRawDB(cmd.Context(), dbCfg(dbcfg.ChainDB, chaindata), true, log.Root())
		if err != nil {
			return fmt.Errorf("opening DB: %w", err)
		}
		defer db.Close()
		return enableReceiptsForRCache(cmd.Context(), db, strings.Split(domain, ","), os.Stdin, os.Stdout)
	}
	rootCmd.AddCommand(cmdStageCustomTrace)

	withStageBase(cmdStageTxLookup)
	withReset(cmdStageTxLookup)
	withBlock(cmdStageTxLookup)
	rootCmd.AddCommand(cmdStageTxLookup)

	withConfig(cmdPrintMigrations)
	withDataDir(cmdPrintMigrations)
	rootCmd.AddCommand(cmdPrintMigrations)

	withConfig(cmdRemoveMigration)
	withDataDir(cmdRemoveMigration)
	withMigration(cmdRemoveMigration)
	withChain(cmdRemoveMigration)
	rootCmd.AddCommand(cmdRemoveMigration)

	withConfig(cmdRunMigrations)
	withDataDir(cmdRunMigrations)
	withChain(cmdRunMigrations)
	rootCmd.AddCommand(cmdRunMigrations)
}

func stageSnapshots(db kv.TemporalRwDB, ctx context.Context, logger log.Logger) error {
	br, bw := blocksIO(db, logger)

	tx, err := db.BeginTemporalRw(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if reset {
		if err := stages.SaveStageProgress(tx, stages.Snapshots, 0); err != nil {
			return fmt.Errorf("saving Snapshots progress failed: %w", err)
		}
	}
	dirs := datadir.New(datadirCli)
	if err := rawdbreset.ResetBlocks(db, tx, br, bw, dirs, logger); err != nil {
		return fmt.Errorf("resetting blocks: %w", err)
	}
	domains, err := execctx.NewSharedDomains(ctx, tx, logger)
	if err != nil {
		return err
	}
	defer domains.Close()
	_, blockNum, err := domains.SeekCommitment(ctx, tx)
	if err != nil {
		return err
	}

	// stagedsync.SpawnStageSnapshots(s, ctx, rwTx, logger)
	progress, err := stages.GetStageProgress(tx, stages.Snapshots)
	if err != nil {
		return fmt.Errorf("re-read Snapshots progress: %w", err)
	}

	if blockNum > progress {
		if err := stages.SaveStageProgress(tx, stages.Execution, blockNum); err != nil {
			return fmt.Errorf("saving Snapshots progress failed: %w", err)
		}
		progress, err = stages.GetStageProgress(tx, stages.Snapshots)
		if err != nil {
			return fmt.Errorf("re-read Snapshots progress: %w", err)
		}
	}
	logger.Info("Progress", "snapshots", progress)
	return tx.Commit()
}

func stageHeaders(db kv.TemporalRwDB, ctx context.Context, logger log.Logger) error {
	dirs := datadir.New(datadirCli)
	br, bw := blocksIO(db, logger)

	if integritySlow {
		log.Info("[integrity] no gaps in canonical headers")
		if err := integrity.NoGapsInCanonicalHeaders(ctx, db, br, true); err != nil {
			return err
		}
		return nil
	}

	if !(unwind > 0 || reset) {
		return errors.New("this command only works with --unwind or --reset options")
	}

	return db.Update(ctx, func(tx kv.RwTx) error {
		if reset {
			if err := rawdbreset.ResetBlocks(db, tx, br, bw, dirs, logger); err != nil {
				return err
			}
			return nil
		}

		progress, err := stages.GetStageProgress(tx, stages.Headers)
		if err != nil {
			return fmt.Errorf("read Bodies progress: %w", err)
		}
		var unwindTo uint64
		if unwind > progress {
			unwindTo = 1 // keep genesis
		} else {
			unwindTo = uint64(max(1, int(progress)-int(unwind)))
		}

		if err = stages.SaveStageProgress(tx, stages.Headers, unwindTo); err != nil {
			return fmt.Errorf("saving Headers progress failed: %w", err)
		}
		progress, err = stages.GetStageProgress(tx, stages.Headers)
		if err != nil {
			return fmt.Errorf("re-read Headers progress: %w", err)
		}
		{ // hard-unwind stage_body also
			if err := rawdb.TruncateBlocks(ctx, tx, progress+1); err != nil {
				return err
			}
			progressBodies, err := stages.GetStageProgress(tx, stages.Bodies)
			if err != nil {
				return fmt.Errorf("read Bodies progress: %w", err)
			}
			if progress < progressBodies {
				if err = stages.SaveStageProgress(tx, stages.Bodies, progress); err != nil {
					return fmt.Errorf("saving Bodies progress failed: %w", err)
				}
			}
		}
		// remove all canonical markers from this point
		if err := rawdb.TruncateCanonicalHash(tx, progress+1, false /* markChainAsBad */); err != nil {
			return err
		}
		if err := rawdb.TruncateTd(tx, progress+1); err != nil {
			return err
		}
		hash, ok, err := br.CanonicalHash(ctx, tx, progress-1)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("canonical hash not found: %d", progress-1)
		}
		if err := rawdb.WriteHeadHeaderHash(tx, hash); err != nil {
			return err
		}

		logger.Info("Progress", "headers", progress)
		return nil
	})
}

func stageBodies(db kv.TemporalRwDB, ctx context.Context, logger log.Logger) error {
	br, bw := blocksIO(db, logger)
	dirs := datadir.New(datadirCli)

	if reset {
		return db.Update(ctx, func(tx kv.RwTx) error {
			return rawdbreset.ResetBlocks(db, tx, br, bw, dirs, logger)
		})
	}
	if unwind == 0 {
		return errors.New("this command only works with --unwind or --reset options")
	}

	_, clean, engine, _, sync := newSync(ctx, db, nil /* miningConfig */, logger)
	defer clean()
	defer engine.Close()

	if err := db.Update(ctx, func(tx kv.RwTx) error {
		s := stage(sync, tx, stages.Bodies)

		if unwind > s.BlockNumber {
			return errors.New("cannot unwind past 0")
		}

		u := sync.NewUnwindState(stages.Bodies, s.BlockNumber-unwind, s.BlockNumber, true, false)
		cfg := stagedsync.StageBodiesCfg(br, bw)
		if err := stagedsync.UnwindBodiesStage(u, tx, cfg); err != nil {
			return err
		}

		progress, err := stages.GetStageProgress(tx, stages.Bodies)
		if err != nil {
			return fmt.Errorf("re-read Bodies progress: %w", err)
		}
		logger.Info("Progress", "bodies", progress)
		return nil
	}); err != nil {
		return err
	}
	return nil
}

func stageSenders(db kv.TemporalRwDB, ctx context.Context, logger log.Logger) error {
	tmpdir := datadir.New(datadirCli).Tmp
	chainConfig := fromdb.ChainConfig(db)
	_, clean, engine, _, sync := newSync(ctx, db, nil /* miningConfig */, logger)
	defer clean()
	defer engine.Close()

	must(sync.SetCurrentStage(stages.Senders))

	br, _ := blocksIO(db, logger)
	if reset {
		return rawdbreset.ResetSenders(ctx, db)
	}

	tx, err := db.BeginRw(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if integritySlow {
		return checkSenders(ctx, tx, br, chainConfig, block, logger)
	}

	s := stage(sync, tx, stages.Senders)
	logger.Info("Stage", "name", s.ID, "progress", s.BlockNumber)

	cfg := stagedsync.StageSendersCfg(chainConfig, false /* badBlockHalt */, tmpdir, br, exec.NewBlockReadAheader())
	switch {
	case unwind > 0:
		if unwind > s.BlockNumber {
			return errors.New("cannot unwind past 0")
		}

		u := sync.NewUnwindState(stages.Senders, s.BlockNumber-unwind, s.BlockNumber, true, false)
		if err := stagedsync.UnwindSendersStage(u, tx, cfg); err != nil {
			return err
		}
	default:
		if err := stagedsync.SpawnRecoverSendersStage(cfg, s, sync, tx, block, ctx, logger); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// startExecProfiling starts CPU, mutex, and fgprof (whole-run wall-clock) profiling
// for the duration of the caller's stage_exec run, and returns a func that stops them
// and flushes cpu/heap/mutex/fgprof profiles to dirs.Tmp. The caller must defer it.
func startExecProfiling(dirs datadir.Dirs, logger log.Logger) func() {
	// --pprof.cpuprofile may already own a CPU profile; stopping one we did not
	// start would close it out from under its owner.
	cpuFile := filepath.Join(dirs.Tmp, "stage_exec_cpu.pprof")
	cpuStarted := true
	if err := debug.Handler.StartCPUProfile(cpuFile); err != nil {
		logger.Warn("[stage_exec] failed to start CPU profile", "err", err)
		cpuStarted = false
	}

	prevMutexRate := runtime.SetMutexProfileFraction(1)

	fgprofFile, err := os.Create(filepath.Join(dirs.Tmp, "stage_exec_fgprof.pprof"))
	if err != nil {
		logger.Warn("[stage_exec] failed to create fgprof file", "err", err)
	}
	var stopFgprof func() error
	if fgprofFile != nil {
		stopFgprof = fgprof.Start(fgprofFile, fgprof.FormatPprof)
	}

	return func() {
		if cpuStarted {
			if err := debug.Handler.StopCPUProfile(); err != nil {
				logger.Warn("[stage_exec] failed to stop CPU profile", "err", err)
			}
		}
		if err := debug.Handler.WriteMemProfile(filepath.Join(dirs.Tmp, "stage_exec_heap.pprof")); err != nil {
			logger.Warn("[stage_exec] failed to write heap profile", "err", err)
		}
		if err := debug.Handler.WriteMutexProfile(filepath.Join(dirs.Tmp, "stage_exec_mutex.pprof")); err != nil {
			logger.Warn("[stage_exec] failed to write mutex profile", "err", err)
		}
		runtime.SetMutexProfileFraction(prevMutexRate)
		if stopFgprof != nil {
			if err := stopFgprof(); err != nil {
				logger.Warn("[stage_exec] failed to write fgprof profile", "err", err)
			}
		}
		if fgprofFile != nil {
			fgprofFile.Close()
		}
	}
}

// resolveExecTarget resolves stage_exec's target block from --block and --limit
// against current progress. --block defaults to the Senders progress, --limit
// caps how far past the Execution progress the run may go, and neither may take
// the target past what Senders has produced. hasWork is false when the target is
// already reached.
func resolveExecTarget(block, limit, execProgress, sendersProgress uint64) (target uint64, hasWork bool) {
	target = block
	if target == 0 {
		target = sendersProgress
	}
	if limit > 0 {
		to := sendersProgress
		if execProgress < sendersProgress {
			if remaining := sendersProgress - execProgress; limit < remaining {
				to = execProgress + limit
			}
		}
		if to < target {
			target = to
		}
	}
	return target, !(target > 0 && target <= execProgress)
}

// resetWithoutChaindata lets `stage_exec --reset` run on a datadir without a DB in its
// own chaindata: there is no execution state to reset, so it only clears the
// pending-reset marker that a commitment convert left. An integration tool never
// creates a DB, and the node starts a new one.
func resetWithoutChaindata(cmd *cobra.Command) *cobra.Command {
	runE := cmd.RunE
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		if reset && isDefaultChaindata(chaindata, datadirCli) {
			exists, err := dir.FileExist(filepath.Join(chaindata, "mdbx.dat"))
			if err != nil {
				return err
			}
			if !exists {
				logger := debug.SetupCobra(cmd, "integration")
				logger.Info("[stage_exec] no chaindata: nothing to reset")
				return dbstate.CompleteExecReset(datadir.Open(datadirCli), logger)
			}
		}
		clearsCommitmentState = reset
		defer func() { clearsCommitmentState = false }()
		return runE(cmd, args)
	}
	return cmd
}

func resetExec(ctx context.Context, db kv.TemporalRwDB, dirs datadir.Dirs, logger log.Logger) error {
	if err := rawdbreset.ResetExec(ctx, db); err != nil {
		return err
	}
	return dbstate.CompleteExecReset(dirs, logger)
}

func checkSenders(ctx context.Context, tx kv.Tx, br dbservices.FullBlockReader, chainConfig *chain2.Config, fromBlock uint64, logger log.Logger) (err error) {
	secp256k1.ContextForThread(1)
	wrongSenders := 0
	defer func() {
		if wrongSenders > 0 {
			err = errors.Join(err, fmt.Errorf("%d wrong senders", wrongSenders))
		}
	}()
	for i := fromBlock; ; i++ {
		if err := common.Stopped(ctx.Done()); err != nil {
			return err
		}
		h, err := br.HeaderByNumber(ctx, tx, i)
		if err != nil {
			return err
		}
		if h == nil {
			break
		}
		withoutSenders, senders, err := br.BlockWithSenders(ctx, tx, h.Hash(), h.Number.Uint64())
		if err != nil {
			return err
		}
		if withoutSenders == nil {
			return fmt.Errorf("missing block body at block %d", i)
		}
		withoutSenders.Body().SendersFromTxs() // remove senders info from txs
		txs := withoutSenders.Transactions()
		if txs.Len() != len(senders) {
			return fmt.Errorf("not equal amount of senders: block %d, db %d, expect %d", i, len(senders), txs.Len())
		}
		if txs.Len() == 0 {
			continue
		}
		signer := types.MakeSigner(chainConfig, i, h.Time)
		for j := 0; j < txs.Len(); j++ {
			from, err := signer.Sender(txs[j])
			if err != nil {
				return err
			}
			fromValue := from.Value()
			if !bytes.Equal(fromValue[:], senders[j][:]) {
				logger.Error("wrong sender", "block", i, "tx", j, "db", fmt.Sprintf("%x", senders[j]), "expect", fmt.Sprintf("%x", from))
				wrongSenders++
			}
		}
		if i%10 == 0 {
			logger.Info("checked", "block", i)
		}
	}
	return nil
}

func stageExec(db kv.TemporalRwDB, ctx context.Context, logger log.Logger) error {
	dirs := datadir.New(datadirCli)

	_, clean, engine, vmConfig, sync := newSync(ctx, db, nil /* miningConfig */, logger)
	defer clean()
	defer engine.Close()
	must(sync.SetCurrentStage(stages.Execution))
	if reset {
		return resetExec(ctx, db, dirs, logger)
	}
	if err := checkCommitmentTrieMatchesFiles(); err != nil {
		return err
	}

	if txtrace {
		// Activate tracing and writing into json files for each transaction
		vmConfig.Tracer = &tracing.Hooks{}
	}

	var batchSize datasize.ByteSize
	must(batchSize.UnmarshalText([]byte(batchSizeStr)))

	var s *stagedsync.StageState
	_ = db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		s = stage(sync, tx, stages.Execution)
		return nil
	})
	if chainTipMode {
		s.CurrentSyncCycle.IsFirstCycle = false
		s.CurrentSyncCycle.IsInitialCycle = false
	}

	logger.Info("Stage", "name", s.ID, "progress", s.BlockNumber)
	chainConfig, pm := fromdb.ChainConfig(db), fromdb.PruneMode(db)

	genesis := readGenesis(chain)
	br, _ := blocksIO(db, logger)

	notifications := shards.NewNotifications(nil)
	cfg := stagedsync.StageExecuteBlocksCfg(db, pm, batchSize, chainConfig, engine, vmConfig, notifications,
		/*stateStream=*/ false,
		/*badBlockHalt=*/ true,
		dirs, br, genesis, syncCfg, exec.NewBlockReadAheader())

	if unwind > 0 {
		if err := validateStageExecUnwind(s.BlockNumber, unwind); err != nil {
			return err
		}
		if err := db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
			minUnwindableBlockNum, _, err := rawtemporaldb.CanUnwindBeforeBlockNum(s.BlockNumber-unwind, tx)
			if err != nil {
				return err
			}
			unwind = s.BlockNumber - minUnwindableBlockNum
			return nil
		}); err != nil {
			return err
		}
	}

	tx, err := db.BeginTemporalRw(ctx) //nolint
	if err != nil {
		return err
	}

	defer func() {
		if tx != nil {
			tx.Rollback()
		}
	}()

	if unwind > 0 {
		u := sync.NewUnwindState(stages.Execution, s.BlockNumber-unwind, s.BlockNumber, true, false)
		doms, err := execctx.NewSharedDomains(ctx, tx, logger)
		if err != nil {
			return err
		}
		defer doms.Close()
		if err := stagedsync.UnwindExecutionStage(u, s, doms, tx, ctx, cfg, logger); err != nil {
			return err
		}
		if err := doms.Flush(ctx, tx); err != nil {
			return err
		}
		err = tx.Commit()
		tx = nil
		return err
	}

	var sendersProgress, execProgress uint64

	if execProgress, err = stages.GetStageProgress(tx, stages.Execution); err != nil {
		return err
	}
	if execProgress == 0 { // then fallback to how much data we have in stat_snapshots
		doms, err := execctx.NewSharedDomains(ctx, tx, log.New())
		if err != nil {
			if doms != nil {
				doms.Close()
			}
			return err
		}
		_, execProgress, err = doms.SeekCommitment(ctx, tx)
		doms.Close()
		if err != nil {
			return err
		}
	}
	if sendersProgress, err = stages.GetStageProgress(tx, stages.Senders); err != nil {
		return err
	}

	var hasWork bool
	block, hasWork = resolveExecTarget(block, limit, execProgress, sendersProgress)
	if !hasWork {
		logger.Info("stage_exec: target block already reached, nothing to do",
			"block", block, "stage.progress", execProgress)
		tx.Rollback()
		tx = nil
		return nil
	}

	defer startExecProfiling(dirs, logger)()
	temporalDB := db.(*temporal.DB)
	agg := temporalDB.Agg().(*dbstate.Aggregator)

	// Both modes run each batch in its own rwtx + SharedDomains (execBlocksBatch),
	// then collate+prune (which also kicks background file building). Release the
	// read tx first — MDBX allows one writer.
	tx.Rollback()
	tx = nil

	var execStateCache *cache.StateCache
	if dbg.UseStateCache {
		execStateCache = cache.NewDefaultStateCache()
	}

	collateAndPrune := func() error {
		_, _, err := temporalDB.CollateAndPrune(ctx, func(tx kv.TemporalRwTx) (uint64, error) {
			retireToBlock, err := execfinality.Resolve(tx, sync.Cfg().MaxReorgDepth, s.CurrentSyncCycle.IsInitialCycle, execfinality.WithoutFinalisedBlock())
			if err != nil {
				return 0, err
			}
			pruneStage, err := sync.PruneStageState(stages.Execution, s.BlockNumber, tx, s.CurrentSyncCycle.IsInitialCycle)
			if err != nil {
				return 0, err
			}
			pruneStage.RetireToBlock = retireToBlock
			if err := stagedsync.PruneExecutionStage(ctx, pruneStage, tx, cfg, 0, logger); err != nil {
				return 0, err
			}
			return execfinality.CollateToTxNum(ctx, tx, br.TxnumReader(), retireToBlock)
		})
		return err
	}

	if chainTipMode {
		// Inclusive of block: execBlocksBatch's argument is the target to reach,
		// so starting at execProgress would re-target a block already executed
		// and stopping below block would never execute the last one.
		for bn := execProgress + 1; bn <= block; bn++ {
			if _, err := execBlocksBatch(ctx, db, sync, cfg, bn, false, execStateCache, logger); err != nil {
				return err
			}
			if err := collateAndPrune(); err != nil {
				return err
			}
		}
		return nil
	}

	blockSnapBuildSema := semaphore.NewWeighted(int64(runtime.NumCPU()))
	agg.SetSnapshotBuildSema(blockSnapBuildSema)
	if err := agg.SetDomainStepsInFrozenFile(erigondbDomainStepsInFrozenFile); err != nil {
		return err
	}
	agg.PresetOfflineExecution()
	agg.PeriodicalyPrintProcessSet(ctx)
	agg.LockWorkersEditing()

	for {
		execProgress, err = execBlocksBatch(ctx, db, sync, cfg, block, true, execStateCache, logger)
		if err != nil {
			return err
		}
		if err := collateAndPrune(); err != nil {
			return err
		}
		if execProgress >= block {
			break
		}
	}
	return nil
}

func validateStageExecUnwind(progress, unwind uint64) error {
	if unwind > progress {
		return fmt.Errorf("cannot unwind %d blocks from execution progress %d", unwind, progress)
	}
	return nil
}

// execBlocksBatch runs one stage_exec batch in its own rwtx and SharedDomains:
// exec up to toBlock (or the batch limit), then doms.Commit. Commit (not Flush)
// refreshes the aggregator BranchCache to match committed state — a stale cache
// makes the next batch compute a wrong trie root — and commits the tx. A fresh
// SharedDomains per call avoids reusing a committed (spent) one. Pruning and
// file-building are the caller's job (agg.CollateAndPrune). Returns the Execution
// stage progress after the batch.
func execBlocksBatch(ctx context.Context, db kv.TemporalRwDB, st *stagedsync.Sync, cfg stagedsync.ExecuteBlockCfg, toBlock uint64, initialCycle bool, stateCache *cache.StateCache, logger log.Logger) (uint64, error) {
	tx, err := db.BeginTemporalRw(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	doms, err := execctx.NewSharedDomains(ctx, tx, logger)
	if err != nil {
		return 0, err
	}
	defer doms.Close()
	doms.SetInMemHistoryReads(false)
	doms.SetStateCache(stateCache)
	execctx.GuardAggregatorForCache(db, stateCache)

	s, err := st.StageState(stages.Execution, tx, initialCycle, false)
	if err != nil {
		return 0, err
	}

	if err := stagedsync.SpawnExecuteBlocksStage(s, st, doms, tx, toBlock, ctx, cfg, logger); err != nil {
		if !stagedsync.IsOnlyLoopExhausted(err) {
			return 0, err
		}
	}
	progress, err := stages.GetStageProgress(tx, stages.Execution)
	if err != nil {
		return 0, err
	}
	if err := doms.Commit(ctx, tx); err != nil {
		return 0, err
	}
	return progress, nil
}

// captureBlock writes a self-contained exec-witness fixture (inputs + the
// block's authoritative post-state outputs) for --block, for offline replay
// and profiling. Read-only against the node.
func captureBlock(db kv.TemporalRwDB, ctx context.Context, logger log.Logger) error {
	if block == 0 {
		return fmt.Errorf("capture_block requires --block=<n>")
	}
	dirs := datadir.New(datadirCli)
	_, clean, engine, _, _ := newSync(ctx, db, nil /* miningConfig */, logger)
	defer clean()
	defer engine.Close()

	chainConfig := fromdb.ChainConfig(db)
	blockReader, _ := blocksIO(db, logger)

	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	fx, err := blockreplay.Capture(ctx, tx, blockReader, chainConfig, engine, block, logger)
	if err != nil {
		return err
	}

	out := filepath.Join(dirs.DataDir, fmt.Sprintf("block-%d.gob", block))
	if err := fx.Save(out); err != nil {
		return err
	}
	logger.Info("[capture_block] fixture written", "block", block, "path", out,
		"accounts", len(fx.Accounts), "storageAccts", len(fx.Storage), "code", len(fx.Code),
		"outAccounts", len(fx.Outputs.Accounts), "outStorage", len(fx.Outputs.Storage))
	return nil
}

// stageExecReplay re-executes historic blocks using conflict-free parallel workers.
// Each worker reads independently from committed history (HistoryReaderV3) with no
// shared state and no conflicts. Unlike stage_exec, this does not advance state —
// it only replays execution for measurement, testing, or side-effect generation.
func stageExecReplay(db kv.TemporalRwDB, ctx context.Context, logger log.Logger) error {
	dirs := datadir.New(datadirCli)
	_, clean, engine, _, sync := newSync(ctx, db, nil /* miningConfig */, logger)
	defer clean()
	must(sync.SetCurrentStage(stages.Execution))

	chainConfig := fromdb.ChainConfig(db)
	genesis := readGenesis(chain)
	blockReader, _ := blocksIO(db, logger)

	var execProgress uint64
	if err := db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		var err error
		execProgress, err = stages.GetStageProgress(tx, stages.Execution)
		return err
	}); err != nil {
		return err
	}

	toBlock := execProgress
	if block > 0 && block < toBlock {
		toBlock = block
	}

	execArgs := &exec.ExecArgs{
		ChainDB:     db,
		BlockReader: blockReader,
		ChainConfig: chainConfig,
		Dirs:        dirs,
		Engine:      engine,
		Genesis:     genesis,
		Workers:     syncCfg.ExecWorkerCount,
	}

	logger.Info("[stage_exec_replay] starting conflict-free parallel replay",
		"from", 0, "to", toBlock, "workers", execArgs.Workers)

	startTime := time.Now()
	var lastBlockNum uint64

	consumer := exec.TraceConsumerFunc(
		func(br *exec.BlockResult, result *exec.TxResult, tx kv.TemporalTx) error {
			if result.Err != nil {
				return result.Err
			}
			txTask := result.TxTask
			lastBlockNum = txTask.BlockNumber()
			return nil
		},
	)

	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := exec.CustomTraceMapReduce(ctx, 0, toBlock, consumer, tx, execArgs, logger); err != nil {
		return err
	}

	elapsed := time.Since(startTime)
	blkPerSec := float64(lastBlockNum) / elapsed.Seconds()
	logger.Info("[stage_exec_replay] finished",
		"blocks", lastBlockNum, "elapsed", elapsed, "blk/s", fmt.Sprintf("%.1f", blkPerSec))

	return nil
}

// The persisted-receipts flag selects the rcache schema when the temporal DB opens,
// so it must be enabled before that open, not by the stage itself.
func enableReceiptsForRCache(ctx context.Context, db kv.RwDB, domains []string, in io.Reader, out io.Writer) error {
	if !stagedsync.NewProduce(domains).RCacheDomain {
		return nil
	}
	return db.Update(ctx, func(tx kv.RwTx) error {
		enabled, err := kvcfg.PersistReceipts.Enabled(tx)
		if err != nil || enabled {
			return err
		}
		fmt.Fprint(out, "rcache is currently disabled in this datadir, enable it (--prune.include-receipts)? (y/n): ")
		answer, _ := bufio.NewReader(in).ReadString('\n')
		answer = strings.ToLower(strings.TrimSpace(answer))
		if answer != "y" && answer != "yes" {
			return errors.New("aborted: producing rcache needs --prune.include-receipts enabled in the datadir")
		}
		return kvcfg.PersistReceipts.ForceWrite(tx, true)
	})
}

func stageCustomTrace(db kv.TemporalRwDB, ctx context.Context, logger log.Logger) error {
	dirs := datadir.New(datadirCli)
	br, clean, engine, vmConfig, sync := newSync(ctx, db, nil /* miningConfig */, logger)
	defer clean()
	defer engine.Close()
	must(sync.SetCurrentStage(stages.Execution))

	chainConfig := fromdb.ChainConfig(db)
	genesis := readGenesis(chain)
	blockReader, _ := blocksIO(db, logger)

	cfg := stagedsync.StageCustomTraceCfg(strings.Split(domain, ","), db, dirs, blockReader, chainConfig, engine, genesis, syncCfg)
	if reset {
		if err := stagedsync.StageCustomTraceReset(ctx, db, cfg.Produce); err != nil {
			return err
		}
		//if err := rawdbreset.Reset(ctx, db, stages.CustomTrace); err != nil {
		//	return err
		//}
		return nil
	}

	if txtrace {
		// Activate tracing and writing into json files for each transaction
		vmConfig.Tracer = &tracing.Hooks{}
	}

	var batchSize datasize.ByteSize
	must(batchSize.UnmarshalText([]byte(batchSizeStr)))

	agg := db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	defer br.(*freezeblocks.BlockRetire).MadvNormal().DisableReadAhead()
	//defer agg.MadvNormal().DisableReadAhead()

	blockSnapBuildSema := semaphore.NewWeighted(int64(runtime.NumCPU()))
	agg.SetSnapshotBuildSema(blockSnapBuildSema)
	if err := agg.SetDomainStepsInFrozenFile(erigondbDomainStepsInFrozenFile); err != nil {
		return err
	}
	agg.PresetOfflineExecution()
	agg.PeriodicalyPrintProcessSet(ctx)

	err := stagedsync.SpawnCustomTrace(cfg, ctx, logger)
	if err != nil {
		return err
	}

	return nil
}

func stageTxLookup(db kv.TemporalRwDB, ctx context.Context, logger log.Logger) error {
	dirs, pm := datadir.New(datadirCli), fromdb.PruneMode(db)
	_, clean, engine, _, sync := newSync(ctx, db, nil /* miningConfig */, logger)
	defer clean()
	defer engine.Close()

	must(sync.SetCurrentStage(stages.TxLookup))
	if reset {
		return db.Update(ctx, rawdbreset.ResetTxLookup)
	}
	tx, err := db.BeginRw(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	s := stage(sync, tx, stages.TxLookup)
	logger.Info("Stage", "name", s.ID, "progress", s.BlockNumber)

	br, _ := blocksIO(db, logger)
	cfg := stagedsync.StageTxLookupCfg(pm, dirs.Tmp, br)
	switch {
	case unwind > 0:
		if unwind > s.BlockNumber {
			return errors.New("cannot unwind past 0")
		}

		u := sync.NewUnwindState(stages.TxLookup, s.BlockNumber-unwind, s.BlockNumber, true, false)
		err = stagedsync.UnwindTxLookup(u, s, tx, cfg, ctx, logger)
		if err != nil {
			return err
		}
	default:
		err = stagedsync.SpawnTxLookup(s, tx, block, cfg, ctx, logger)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func printAllStages(db kv.TemporalRwDB, ctx context.Context, logger log.Logger) error {
	sn, _, _ := allSnapshots(ctx, db, logger) // ignore error here to get some stat.
	defer sn.Close()
	return db.ViewTemporal(ctx, func(tx kv.TemporalTx) error { return printStages(tx, sn) })
}

func printAppliedMigrations(migrationsDB kv.RwDB, ctx context.Context, logger log.Logger) error {
	return migrationsDB.View(ctx, func(tx kv.Tx) error {
		applied, err := migrations.AppliedMigrations(tx, false /* withPayload */)
		if err != nil {
			return err
		}
		appliedStrs := make([]string, len(applied))
		i := 0
		for k := range applied {
			appliedStrs[i] = k
			i++
		}
		slices.Sort(appliedStrs)
		logger.Info("Applied", "migrations", strings.Join(appliedStrs, " "))
		return nil
	})
}

func removeMigration(migrationsDB kv.RwDB, ctx context.Context) error {
	return migrationsDB.Update(ctx, func(tx kv.RwTx) error {
		return tx.Delete(kv.Migrations, []byte(migration))
	})
}

var (
	openSnapshotOnce             sync.Once
	_allSnapshotsSingleton       *blocksnapshots.RoSnapshots
	_allCaplinSnapshotsSingleton *freezeblocks.CaplinSnapshots
)

func newTemporalDB(ctx context.Context, db kv.RwDB, logger log.Logger) (kv.TemporalRwDB, error) {
	var err error
	if syncCfg, err = features.EnableSyncCfg(db, syncCfg); err != nil {
		return nil, err
	}
	dirs := datadir.New(datadirCli)
	if err := dbstate.MatchCommitmentSchemaToFiles(dirs); err != nil {
		return nil, err
	}
	if err := dbstate.CheckSnapshotFileVersions(dirs); err != nil {
		return nil, err
	}
	chainConfig := fromdb.ChainConfig(db)
	snapCfg := ethconfig.NewSnapCfg(true, true, true, chainConfig.ChainName)
	_allSnapshotsSingleton = blocksnapshots.NewRoSnapshots(snapCfg, dirs.Snap, logger)
	erigonDBSettings, err := dbstate.ResolveErigonDBSettings(dirs, logger, false)
	if err != nil {
		return nil, err
	}
	aggOpts := dbstate.New(dirs).Logger(logger).WithErigonDBSettings(erigonDBSettings)
	if ownCommitmentStopFile {
		aggOpts = aggOpts.OwnCommitmentStopFile()
	}
	if reset || (commitmentRebuildOpen && statecfg.ExperimentalCommitmentV3) {
		aggOpts = aggOpts.SkipFilesDBGapCheck()
	}
	// A staged rebuild output holds the source's state files and no commitment,
	// and is opened against the source's DB. Neither the commitment alignment nor
	// a files-vs-DB comparison across two datadirs says anything here.
	if rebuildOutputDatadir != "" {
		aggOpts = aggOpts.SkipFilesDBGapCheck().SkipPBinStateDBCheck().DisableInterDomainDeps()
	}
	agg := aggOpts.MustOpen(ctx)
	agg.SetProduceMod(snapCfg.ProduceE3)
	return temporal.New(db, agg, _allSnapshotsSingleton)
}

func checkCommitmentTrieMatchesFiles() error {
	if err := dbstate.CheckExecResetDone(datadir.New(datadirCli)); err != nil {
		return err
	}
	cfg := statecfg.Schema.CommitmentDomain
	if cfg.CommitmentV3Records != statecfg.ExperimentalCommitmentV3 {
		if statecfg.ExperimentalCommitmentV3 {
			return errors.New("commitment v3 is enabled, but the datadir holds legacy commitment: convert it with `integration commitment convert --v3` first, or set ERIGON_COMMITMENT_V3=false to keep the legacy trie")
		}
		return errors.New("commitment domain files are v3 and ERIGON_COMMITMENT_V3 is off; set ERIGON_COMMITMENT_V3=true")
	}
	if (cfg.Hist.FileVersion.DataV.Current.Major >= 3) != cfg.CommitmentV3Records {
		if cfg.CommitmentV3Records {
			return errors.New("commitment domain files are v3 and history files are legacy; roll the conversion back with `integration commitment convert --restore`")
		}
		return errors.New("commitment history files are v3 and domain files are legacy; finish the conversion with `integration commitment convert --v3 --no-history` or roll it back with `integration commitment convert --restore`")
	}
	return nil
}

func allSnapshots(ctx context.Context, db kv.TemporalRwDB, logger log.Logger) (*blocksnapshots.RoSnapshots, *freezeblocks.CaplinSnapshots, error) {
	var err error
	openSnapshotOnce.Do(func() {
		dirs := datadir.New(datadirCli)
		chainConfig := fromdb.ChainConfig(db)
		snapCfg := ethconfig.NewSnapCfg(true, true, true, chainConfig.ChainName)
		g := &errgroup.Group{}
		g.Go(func() error {
			_allSnapshotsSingleton.OptimisticalyOpenFolder()
			return nil
		})
		g.Go(func() error {
			if err := db.OpenStateSnapshots(ctx); err != nil {
				return fmt.Errorf("state snapshots: %w", err)
			}
			return nil
		})
		g.Go(func() error {
			chainConfig := fromdb.ChainConfig(db)
			var beaconConfig *clparams.BeaconChainConfig
			_, beaconConfig, _, err = clparams.GetConfigsByNetworkName(chainConfig.ChainName)
			if err == nil {
				_allCaplinSnapshotsSingleton = freezeblocks.NewCaplinSnapshots(snapCfg, beaconConfig, dirs, logger)
				if err = _allCaplinSnapshotsSingleton.OpenFolder(); err != nil {
					return fmt.Errorf("caplin snapshots: %w", err)
				}
				_allCaplinSnapshotsSingleton.LogStat("caplin")
			}
			return nil
		})
		if err = g.Wait(); err != nil {
			return
		}
		_allSnapshotsSingleton.LogStat("blocks")
	})
	if err != nil {
		log.Error("[snapshots] failed to open", "err", err)
		return nil, nil, err
	}
	return _allSnapshotsSingleton, _allCaplinSnapshotsSingleton, nil
}

// logSnapshotStats needs a temporal tx: resolving txNum to block reads block files,
// which only a tx pinning a block-files view may do.
func logSnapshotStats(ctx context.Context, db kv.TemporalRoDB, blockSnaps *blocksnapshots.RoSnapshots, logger log.Logger) {
	txNums := freezeblocks.NewBlockReader(blockSnaps).TxnumReader()
	_ = db.View(ctx, func(tx kv.Tx) error {
		stats.LogStats(dbstate.AggTx(tx), tx, logger, func(endTxNumMinimax uint64) (uint64, error) {
			histBlockNumProgress, _, err := txNums.FindBlockNum(ctx, tx, endTxNumMinimax)
			if err != nil {
				return histBlockNumProgress, fmt.Errorf("findBlockNum(%d) fails: %w", endTxNumMinimax, err)
			}
			return histBlockNumProgress, nil
		})
		return nil
	})
}

var (
	openBlockReaderOnce   sync.Once
	_blockReaderSingleton dbservices.FullBlockReader
	_blockWriterSingleton *blockio.BlockWriter
)

func blocksIO(db kv.TemporalRwDB, logger log.Logger) (dbservices.FullBlockReader, *blockio.BlockWriter) {
	openBlockReaderOnce.Do(func() {
		sn, _, err := allSnapshots(context.Background(), db, logger)
		if err != nil {
			panic(err)
		}
		_blockReaderSingleton = freezeblocks.NewBlockReader(sn)
		_blockWriterSingleton = blockio.NewBlockWriter()
	})
	return _blockReaderSingleton, _blockWriterSingleton
}

func newSync(ctx context.Context, db kv.TemporalRwDB, builderConfig *buildercfg.BuilderConfig, logger log.Logger) (
	dbservices.BlockRetire, func(), rules.Engine, *vm.Config, *stagedsync.Sync,
) {
	dirs, pm := datadir.New(datadirCli), fromdb.PruneMode(db)

	vmConfig := &vm.Config{}

	genesis := readGenesis(chain)
	chainConfig, genesisBlock, genesisErr := genesiswrite.CommitGenesisBlock(db, genesis, chain, dirs, logger)
	var compatErr *chain2.ConfigCompatError
	if genesisErr != nil && !errors.As(genesisErr, &compatErr) {
		panic(genesisErr)
	}
	if compatErr != nil {
		logger.Warn("Incompatible chain config, continuing on the rejected one", "err", compatErr)
	}
	//logger.Info("Initialised chain configuration", "config", chainConfig)

	var batchSize datasize.ByteSize
	must(batchSize.UnmarshalText([]byte(batchSizeStr)))

	cfg := ethconfig.Defaults
	if chainTipMode {
		syncCfg.LoopBlockLimit = 1
		syncCfg.AlwaysGenerateChangesets = true
	}

	if !dbg.BatchCommitments {
		syncCfg.AlwaysGenerateChangesets = true
	}

	cfg.Sync = syncCfg

	cfg.Prune = pm
	cfg.BatchSize = batchSize
	cfg.TxPool.Disable = true
	cfg.Genesis = genesis
	if builderConfig != nil {
		cfg.Builder = *builderConfig
	}
	cfg.Dirs = dirs
	blockSnapBuildSema := semaphore.NewWeighted(int64(dbg.BuildSnapshotAllowance))
	blockReader, blockWriter, allSn, _, err := eth.SetUpBlockReader(ctx, db, dirs, &cfg, chainConfig, logger, blockSnapBuildSema)
	if err != nil {
		panic(err)
	}
	cfg.Snapshot = allSn.Cfg()
	engine := initRulesEngine(ctx, chainConfig, cfg.Dirs.DataDir, db, logger)

	statusDataProvider := sentry.NewStatusDataProvider(
		db,
		chainConfig,
		genesisBlock,
		chainConfig.ChainID.Uint64(),
		logger,
		blockReader,
	)

	sentryControlServer, err := sentry_multi_client.NewMultiClient(
		dirs,
		db,
		chainConfig,
		engine,
		nil,
		blockReader,
		statusDataProvider,
		false,
		logger,
	)
	if err != nil {
		panic(err)
	}
	notifications := shards.NewNotifications(nil)
	blockRetire := freezeblocks.NewBlockRetire(ctx, estimate.CompressSnapshot.Workers(), dirs, blockReader, blockWriter, db, chainConfig, &cfg, notifications.Events, blockSnapBuildSema, logger)
	stageList := stageloop.NewDefaultStages(context.Background(), db, &cfg, sentryControlServer, notifications, nil, blockReader, blockRetire, nil, nil, exec.NewBlockReadAheader(), nil)
	sync := stagedsync.New(cfg.Sync, stageList, stagedsync.DefaultUnwindOrder, stagedsync.DefaultPruneOrder, logger, stages.ModeApplyingBlocks)
	return blockRetire, blockRetire.Close, engine, vmConfig, sync
}

func progress(tx kv.Getter, stage stages.SyncStage) uint64 {
	res, err := stages.GetStageProgress(tx, stage)
	if err != nil {
		panic(err)
	}
	return res
}

func stage(st *stagedsync.Sync, tx kv.Tx, stage stages.SyncStage) *stagedsync.StageState {
	res, err := st.StageState(stage, tx, true, false)
	if err != nil {
		panic(err)
	}
	return res
}

func initRulesEngine(ctx context.Context, cc *chain2.Config, dir string, db kv.RwDB, logger log.Logger) rules.Engine {
	config := ethconfig.Defaults
	var rulesConfig any
	switch {
	case cc.Aura != nil:
		rulesConfig = &config.Aura
	default:
		rulesConfig = &config.Ethash
	}
	return rulesconfig.CreateRulesEngine(ctx, &nodecfg.Config{Dirs: datadir.New(dir)}, cc, rulesConfig,
		false /* noVerify */, db.ReadOnly(), logger)
}

func readGenesis(chain string) *types.Genesis {
	spec, err := chainspec.ChainSpecByName(chain)
	if err != nil || spec.Genesis == nil {
		panic(fmt.Errorf("genesis is nil. probably you passed wrong --chain: %w", err))
	}
	return spec.Genesis()
}
