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

package app

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/c2h5oh/datasize"
	"github.com/gofrs/flock"
	"github.com/urfave/cli/v3"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	dir2 "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/disk"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/compress"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/datastruct/btindex"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/downloader/webseeds"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/fromdb"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/blockio"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/caplinsnapschema"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/state/stats"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/diagnostics/mem"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/execfinality"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/verify"
	"github.com/erigontech/erigon/node/debug"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/ethconfig/features"
	"github.com/erigontech/erigon/node/logging"
	"github.com/erigontech/erigon/node/rulesconfig"
)

// unlockDatadir releases a datadir flock acquired via MustFlock, logging
// rather than failing the command if the release itself errors.
func unlockDatadir(logger log.Logger, l *flock.Flock) {
	if err := l.Unlock(); err != nil {
		logger.Error("failed to unlock datadir", "err", err)
	}
}

func joinFlags(lists ...[]cli.Flag) (res []cli.Flag) {
	lists = append(lists, debug.Flags, logging.Flags, utils.MetricFlags)
	for _, list := range lists {
		res = append(res, list...)
	}
	return res
}

// This needs to run *after* subcommand arguments are parsed, in case they alter root flags like data dir.
func commonBeforeSnapshotCommand(ctx context.Context, cliCtx *cli.Command) (context.Context, error) {
	go mem.LogMemStats(ctx, log.New())
	go disk.UpdateDiskStats(ctx, log.New())
	_, err := debug.SetupSimple(ctx, cliCtx, true /* rootLogger */)
	if err != nil {
		return ctx, err
	}
	return ctx, nil
}

func init() {
	// Inject commonBeforeSnapshotCommand into all snapshot subcommands Before handlers.
	for _, cmd := range snapshotCommand.Commands {
		oldBefore := cmd.Before
		cmd.Before = func(ctx context.Context, cliCtx *cli.Command) (context.Context, error) {
			ctx, err := commonBeforeSnapshotCommand(ctx, cliCtx)
			if err != nil {
				return ctx, fmt.Errorf("common before snapshot subcommand: %w", err)
			}
			if oldBefore == nil {
				return ctx, nil
			}
			return oldBefore(ctx, cliCtx)
		}
	}
}

var snapshotCommand = cli.Command{
	Name:    "snapshots",
	Aliases: []string{"seg", "snapshot", "segments", "segment"},
	Usage:   `Managing historical data segments (partitions)`,
	Commands: []*cli.Command{
		{
			Name: "ls",
			Action: func(ctx context.Context, c *cli.Command) error {
				dirs := datadir.New(c.String(utils.DataDirFlag.Name))
				return doLS(ctx, c, dirs)
			},
			Usage: "List all files with their words count",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
			}),
		},
		{
			Name:  "du",
			Usage: "Report snapshot disk usage by category with estimated sizes per node type",
			Action: func(ctx context.Context, c *cli.Command) error {
				dirs := datadir.Open(c.String(utils.DataDirFlag.Name))
				if _, err := os.Stat(dirs.DataDir); os.IsNotExist(err) {
					return fmt.Errorf("datadir does not exist: %s", dirs.DataDir)
				}
				return doDU(ctx, c, dirs)
			},
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.BoolFlag{Name: "json", Usage: "Output in JSON format"},
				&cli.BoolFlag{Name: "v", Aliases: []string{"verbose"}, Usage: "Show per-domain/per-type subcategory breakdown"},
			}),
		},
		&exportPreimagesCommand,
		{
			Name:    "accessor",
			Aliases: []string{"index"},
			Action: func(ctx context.Context, c *cli.Command) error {
				dirs, l, err := datadir.New(c.String(utils.DataDirFlag.Name)).MustFlock()
				if err != nil {
					return err
				}
				defer unlockDatadir(log.Root(), l)

				return doIndicesCommand(ctx, c, dirs)
			},
			Usage: "Create all missed indices for snapshots. It also removing unsupported versions of existing indices and re-build them",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&SnapshotRebuildFlag,
			}),
		},
		{
			Name: "retire",
			Action: func(ctx context.Context, c *cli.Command) error {
				dirs, l, err := datadir.New(c.String(utils.DataDirFlag.Name)).MustFlock()
				if err != nil {
					return err
				}
				defer unlockDatadir(log.Root(), l)

				return doRetireCommand(ctx, c, dirs)
			},
			Usage: "create snapshots from the specified block number",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&utils.ErigondbDomainStepsInFrozenFileFlag,
			}),
		},
		{
			Name: "era-import",
			Action: func(ctx context.Context, c *cli.Command) error {
				dirs, l, err := datadir.New(c.String(utils.DataDirFlag.Name)).MustFlock()
				if err != nil {
					return err
				}
				defer unlockDatadir(log.Root(), l)

				return doEraImport(ctx, c, dirs)
			},
			Usage: "build block segments, the receipt cache and the log indexes from era1 archive files",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&utils.ChainFlag,
				&cli.StringFlag{Name: "era.dir", Usage: "directory holding the archive files; they continue where the segments already built leave off", Required: true},
			}),
		},
		{
			Name: "unmerge",
			Action: func(ctx context.Context, c *cli.Command) error {
				dirs, l, err := datadir.New(c.String(utils.DataDirFlag.Name)).MustFlock()
				if err != nil {
					return err
				}
				defer unlockDatadir(log.Root(), l)

				return doUnmerge(ctx, c, dirs)
			},
			Usage: "unmerge a particular snapshot file (to 1 step files).",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&SnapshotFileFlag,
			}),
		},
		{
			Name: "remove_overlaps",
			Action: func(ctx context.Context, c *cli.Command) error {
				dirs, l, err := datadir.New(c.String(utils.DataDirFlag.Name)).MustFlock()
				if err != nil {
					return err
				}
				defer unlockDatadir(log.Root(), l)

				return doRemoveOverlap(ctx, c, dirs)
			},
			Usage: "remove overlaps from e3 files",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
			}),
		},
		{
			Name:   "uncompress",
			Action: doUncompress,
			Usage:  "erigon seg uncompress a.seg | erigon seg compress b.seg",
			Flags:  joinFlags([]cli.Flag{}),
		},
		{
			Name:   "compress",
			Action: doCompress,
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.StringFlag{Name: "from"},
			}),
		},
		{
			Name:   "decompress-speed",
			Action: doDecompressSpeed,
			Flags:  joinFlags([]cli.Flag{&utils.DataDirFlag}),
		},
		{
			Name:   "bt-search",
			Action: doBtSearch,
			Flags: joinFlags([]cli.Flag{
				&cli.StringFlag{Name: "src", Required: true, TakesFile: true},
				&cli.StringFlag{Name: "key", Required: true},
			}),
			Description: "Search for a key in a btree index",
		},
		{
			Name:    "rm-all-state-snapshots",
			Aliases: []string{"rm-all-state"},
			Action: func(ctx context.Context, cliCtx *cli.Command) error {
				dirs, l, err := datadir.New(cliCtx.String(utils.DataDirFlag.Name)).MustFlock()
				if err != nil {
					return err
				}
				defer unlockDatadir(log.Root(), l)

				err = dir2.DeleteFiles(dirs.SnapIdx, dirs.SnapHistory, dirs.SnapDomain, dirs.SnapAccessors)
				if err != nil {
					return err
				}

				fmt.Printf("\n\nRun `integration stage_exec --reset` before restarting Erigon to prune execution remnants from DB to avoid gap between snapshots and DB.\n")
				return nil
			},
			Flags: joinFlags([]cli.Flag{&utils.DataDirFlag}),
		},
		{
			Name:  "reset-to-old-ver-format",
			Usage: "change all the snapshots to 3.0 file format",
			Action: func(ctx context.Context, cliCtx *cli.Command) error {
				dirs, l, err := datadir.New(cliCtx.String(utils.DataDirFlag.Name)).MustFlock()
				if err != nil {
					return err
				}
				defer unlockDatadir(log.Root(), l)
				return dirs.RenameNewVersions()
			},
			Flags: joinFlags([]cli.Flag{&utils.DataDirFlag}),
		},
		{
			Name:  "update-to-new-ver-format",
			Usage: "change all the snapshots to 3.1 file ver format",
			Action: func(ctx context.Context, cliCtx *cli.Command) error {
				dirs, l, err := datadir.New(cliCtx.String(utils.DataDirFlag.Name)).MustFlock()
				if err != nil {
					return err
				}
				defer unlockDatadir(log.Root(), l)
				return dirs.RenameOldVersions(true)
			},
			Flags: joinFlags([]cli.Flag{&utils.DataDirFlag}),
		},
		{
			Name:   "reset",
			Usage:  "Reset state to resumable initial sync",
			Action: resetCliAction,
			// Something to alter snapcfg.snapshotGitBranch would go here, or should you set the
			// environment variable? Followup: It would not go here, as it could modify behaviour in
			// parent commands.
			Flags: []cli.Flag{
				&utils.DataDirFlag,
				&dryRunFlag,
				&removeLocalFlag,
				&PreverifiedFlag,
			},
		},
		{
			Name:   "adopt",
			Usage:  "Cut over snapshot batches staged by --snapshot.adoption-policy=stage|warn (run against a stopped node)",
			Action: adoptCliAction,
			Flags: []cli.Flag{
				&utils.DataDirFlag,
				&dryRunFlag,
			},
		},
		{
			Name:    "rm-state-snapshots",
			Aliases: []string{"rm-state-segments", "rm-state"},
			Action:  doRmStateSnapshots,
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.StringFlag{Name: "step", Usage: "step range to remove: 'from-to' (e.g. 5-10), or 'from+' (e.g. 5+) for everything from step N to the latest"},
				&cli.BoolFlag{Name: "recentStep", Aliases: []string{"latest", "latestStep", "recent"}, Usage: "remove minimal possible recent/latest files: and Domain and History. Useful when have 1 corrupted recent file"},
				&cli.BoolFlag{Name: "dry-run"},
				&cli.StringSliceFlag{Name: "domain"},
				&cli.BoolFlag{Name: "only-history", Aliases: []string{"history"}, Usage: "remove only history files (SnapHistory+SnapIdx), not domain data"},
			},
			),
		},
		{
			Name:    "rm-blocks",
			Aliases: []string{"rm-block-snapshots", "rm-block-segments"},
			Usage:   "Remove the latest block snapshot files (headers/bodies/transactions and their indexes) from <datadir>/snapshots",
			Action:  doRmBlockSnapshots,
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.BoolFlag{Name: "dry-run"},
			}),
		},
		{
			Name: "rollback-snapshots-to-block",
			Description: "Rollback the node back to a given block by deleting chaindata and all corresponding " +
				"snapshots that contain data related to the given block and blocks after it. It deletes block " +
				"related seg files and also state files that contain data of its first tx num and later." +
				"It is useful for shadowforks, recovering broken nodes or chains, and/or for doing experiments that " +
				"involve replaying certain blocks.",
			Action: func(ctx context.Context, cliCtx *cli.Command) error {
				logger := log.Root()
				block := cliCtx.Uint64("block")
				prompt := cliCtx.Bool("prompt")
				dataDir := cliCtx.String(utils.DataDirFlag.Name)
				err := doRollbackSnapshotsToBlock(ctx, block, prompt, dataDir, logger)
				if err != nil {
					logger.Error(err.Error())
					return err
				}
				return nil
			},
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.Uint64Flag{Name: "block", Required: true},
				&cli.BoolFlag{Name: "prompt", Value: true},
			}),
		},
		{
			Name:   "diff",
			Action: doDiff,
			Flags: joinFlags([]cli.Flag{
				&cli.StringFlag{Name: "src", Required: true, TakesFile: true},
				&cli.StringFlag{Name: "dst", Required: true, TakesFile: true},
			}),
		},
		{
			Name:   "txnum",
			Action: doBlkTxNum,
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.Int64Flag{Name: "block", Value: -1},
				&cli.Int64Flag{Name: "txnum", Value: -1},
			}),
		},
		{
			Name:   "meta",
			Action: doMeta,
			Flags:  joinFlags([]cli.Flag{}),
		},
		{
			Name:   "debug",
			Action: doDebugKey,
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.StringFlag{Name: "key", Required: true},
				&cli.StringFlag{Name: "domain", Required: true},
			}),
		},
		{
			Name:   "squeeze",
			Action: doSqueeze,
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.StringFlag{Name: "type", Required: true, Aliases: []string{"domain"}},
			}),
		},
		{
			Name: "integrity",
			Action: func(ctx context.Context, cliCtx *cli.Command) error {
				_, l, err := datadir.New(cliCtx.String(utils.DataDirFlag.Name)).MustFlock()
				if err != nil {
					return err
				}
				defer unlockDatadir(log.Root(), l)
				if err := doIntegrity(ctx, cliCtx); err != nil {
					log.Error("[integrity]", "err", err)
					return err
				}
				log.Info("[integrity] snapshots are publishable")
				return nil
			},
			Description: "run slow validation of files. use --check to run multiple/single",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.StringFlag{Name: "check", Usage: fmt.Sprintf("comma separated list from: %s", integrity.AllChecks)},
				&cli.StringFlag{Name: "skip-check", Usage: fmt.Sprintf("comma separated list from: %s, plus %s", integrity.FastChecks, integrity.TorrentPieces)},
				&cli.BoolFlag{Name: "failFast", Value: true, Usage: "stop after the 1st problem, or WARN and keep checking (a torrent piece-hash mismatch still fails the run)"},
				&cli.Uint64Flag{Name: "fromStep", Value: 0, Usage: "skip files before given step"},
				&cli.StringFlag{Name: "file-integrity-cache", Usage: "path to integrity check cache file (speeds up repeated runs)"},
				&cli.Int64Flag{Name: "seed", Usage: "random seed for sampling (auto-generated if not set)"},
				&cli.Float64Flag{Name: "sample", Usage: "fraction of items to check via pseudo-random sampling (0.0-1.0)", Value: 0.01},
				&cli.DurationFlag{Name: "integrity.budget", Value: 0, Usage: "total wall-clock budget for the run; each check gets (remaining / remaining_checks). 0 (default) means no limit"},
			}),
		},
		{
			Name: "check-consistency",
			Action: func(_ context.Context, cliCtx *cli.Command) error {
				logger := log.Root()
				n, err := doCheckConsistency(cliCtx, logger)
				if err != nil {
					log.Error("[check-consistency] failure", "err", err)
					return err
				}
				if n > 0 {
					log.Warn("[check-consistency] violations found", "count", n)
					return fmt.Errorf("%d consistency violations (see log above)", n)
				}
				log.Info("[check-consistency] snapshot directory is consistent")
				return nil
			},
			Description: "scan the snapshots directory and report accessor/sidecar inconsistencies (orphan .torrent, orphan accessor, missing accessor). Pure disk check; does not open MDBX or aggregator.",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.IntFlag{Name: "max-report", Value: 100, Usage: "cap per-category report lines (0 = no cap)"},
			}),
		},
		{
			Name: "check-commitment-hist-at-blk",
			Action: func(ctx context.Context, cliCtx *cli.Command) error {
				logger := log.Root()
				err := doCheckCommitmentHistAtBlk(ctx, cliCtx, logger)
				if err != nil {
					log.Error("[check-commitment-hist-at-blk] failure", "err", err)
					return err
				}
				log.Info("[check-commitment-hist-at-blk] success")
				return nil
			},
			Description: "check if our historical commitment data matches the state root at a given block",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.Uint64Flag{Name: "block", Usage: "block number to verify", Required: true},
			}),
		},
		{
			Name: "check-commitment-hist-at-blk-range",
			Action: func(ctx context.Context, cliCtx *cli.Command) error {
				logger := log.Root()
				err := doCheckStateRootByHistory(ctx, cliCtx, logger)
				if err != nil {
					log.Error("[check-commitment-hist-at-blk-range] failure", "err", err)
					return err
				}
				log.Info("[check-commitment-hist-at-blk-range] success")
				return nil
			},
			Description: "verify block state roots against commitment history snapshots for a given [from,to) block range (no block re-execution)",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.Uint64Flag{Name: "from", Usage: "block number from which to start verifying (default: 0)"},
				&cli.Uint64Flag{Name: "to", Usage: "block number up to which to verify (exclusive); defaults to latest block with state"},
				&cli.Int64Flag{Name: "seed", Usage: "random seed for block sampling (auto-generated if not set)"},
				&cli.Float64Flag{Name: "sample", Usage: "fraction of blocks to check via pseudo-random sampling (0.0-1.0)", Value: 1.0},
			}),
		},
		{
			Name: "check-rcache-root-at-blk",
			Action: func(ctx context.Context, cliCtx *cli.Command) error {
				logger := log.Root()
				err := doCheckRCacheRootAtBlk(ctx, cliCtx, logger)
				if err != nil {
					log.Error("[check-rcache-root-at-blk] failure", "err", err)
					return err
				}
				log.Info("[check-rcache-root-at-blk] success")
				return nil
			},
			Description: "verify the receipt root at a given block by reconstructing receipts from RCache and comparing against the block header",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.Uint64Flag{Name: "block", Usage: "block number to verify", Required: true},
				&cli.BoolFlag{Name: "failFast", Value: true, Usage: "stop on first mismatch (otherwise log and continue)"},
			}),
		},
		{
			Name: "check-rcache-root-at-blk-range",
			Action: func(ctx context.Context, cliCtx *cli.Command) error {
				logger := log.Root()
				err := doCheckRCacheRootAtBlkRange(ctx, cliCtx, logger)
				if err != nil {
					log.Error("[check-rcache-root-at-blk-range] failure", "err", err)
					return err
				}
				log.Info("[check-rcache-root-at-blk-range] success")
				return nil
			},
			Description: "verify receipt roots against RCache for a given [from,to) block range with optional sampling",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.Uint64Flag{Name: "from", Usage: "block number from which to start verifying (default: 0)"},
				&cli.Uint64Flag{Name: "to", Usage: "block number up to which to verify (exclusive); defaults to RCache domain tip"},
				&cli.Int64Flag{Name: "seed", Usage: "random seed for block sampling (auto-generated if not set)"},
				&cli.Float64Flag{Name: "sample", Usage: "fraction of blocks to check via pseudo-random sampling (0.0-1.0)", Value: 1.0},
				&cli.BoolFlag{Name: "failFast", Value: true, Usage: "stop on first mismatch (otherwise log and continue)"},
			}),
		},
		{
			Name:        "verify-state",
			Description: "verify correspondence between state snapshots (accounts, storage) and commitment snapshots",
			Action: func(ctx context.Context, cliCtx *cli.Command) error {
				logger := log.Root()
				err := doVerifyState(ctx, cliCtx, logger)
				if err != nil {
					log.Error("[verify-state] failure", "err", err)
					return err
				}
				log.Info("[verify-state] success")
				return nil
			},
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.Uint64Flag{Name: "from-step", Value: 0, Usage: "skip files before given step"},
				&cli.BoolFlag{Name: "failFast", Value: true, Usage: "stop after first problem or print WARN and continue"},
			}),
		},
		{
			Name:        "verify-history",
			Description: "verify history snapshots by re-executing blocks and comparing state changes",
			Action: func(ctx context.Context, cliCtx *cli.Command) error {
				logger := log.Root()
				err := doVerifyHistory(ctx, cliCtx, logger)
				if err != nil {
					log.Error("[verify-history] failure", "err", err)
					return err
				}
				log.Info("[verify-history] success")
				return nil
			},
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.Uint64Flag{Name: "from-step", Value: 0, Usage: "skip files before given step"},
				&cli.BoolFlag{Name: "failFast", Value: true, Usage: "stop after first problem or print WARN and continue"},
				&cli.IntFlag{Name: "workers", Value: 0, Usage: "number of parallel workers (0 = NumCPU/2)"},
			}),
		},
		{
			Name: "publishable",
			Action: func(ctx context.Context, cliCtx *cli.Command) error {
				dirs := datadir.New(cliCtx.String(utils.DataDirFlag.Name))
				if err := doPublishable(dirs, nil); err != nil {
					log.Error("[publishable]", "err", err)
					return err
				}
				log.Info("[publishable] snapshots are publishable")
				return nil
			},
			Description: "Check if snapshot is publishable by a webseed client",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
			}),
		},
		{
			Name:        "clearIndexing",
			Action:      doClearIndexing,
			Description: "Clear all indexing data",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
			}),
		},
		{
			Name:        "compareIdx",
			Action:      doCompareIdx,
			Description: "compares to accessors (recsplit) files",
			Flags: joinFlags([]cli.Flag{
				&cli.StringFlag{Name: "first", Required: true, TakesFile: true},
				&cli.StringFlag{Name: "second", Required: true, TakesFile: true},
				&cli.BoolFlag{Name: "skip-size-check", Required: false, Value: false},
			}),
		},
		{
			Name:        "step-rebase",
			Action:      stepRebase,
			Description: "Rebase snapshots step size",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.Uint64Flag{Name: "new-step-size", Required: true, DefaultText: strconv.FormatUint(config3.DefaultStepSize, 10)},
				&cli.BoolFlag{Name: "keep-blocks", Usage: "keep chaindata and reset only execution state in it, so already-downloaded blocks can be re-executed, instead of deleting the whole DB"},
			}),
		},
		{
			Name:        "info",
			Action:      segInfo,
			Description: "Show misc information about a segment file",
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&cli.StringFlag{Name: "file", Required: true, TakesFile: true},
				&cli.StringFlag{Name: "compress", Required: true, Usage: "Values compression type: all,none,keys,values"},
			}),
		},
		{
			Name:        "domain",
			Description: "Domain related subcommands",
			Commands: []*cli.Command{
				{
					Name:   "stat",
					Action: domainStat,
					Usage:  "Calculate statistics for a domain",
					Flags: joinFlags([]cli.Flag{
						&utils.DataDirFlag,
						&cli.UintFlag{Name: "domain", Required: true},
					}),
				},
			},
		},
		{
			Name: "preverified",
			Action: func(ctx context.Context, cliCtx *cli.Command) (err error) {
				var dataDir string
				// Don't use the default, it must be set to apply.
				if cliCtx.IsSet(utils.DataDirFlag.Name) {
					dataDir = cliCtx.String(utils.DataDirFlag.Name)
				}
				var targetChain g.Option[string]
				// Don't use the default, it must be set to apply.
				if cliCtx.IsSet(VerifyChainFlag.Name) {
					targetChain.Set(cliCtx.String(VerifyChainFlag.Name))
				}
				return webseeds.Verify(
					ctx,
					cliCtx.String(PreverifiedFlag.Name),
					dataDir,
					cliCtx.Int(ConcurrencyFlag.Name),
					targetChain,
				)
			},
			Flags: []cli.Flag{
				&PreverifiedFlag,
				&VerifyChainFlag,
				&ConcurrencyFlag,
			},
		},
		{
			Name:   "delegate",
			Usage:  "Issue a snapshotauth delegation UCAN to a target ENR",
			Action: doSnapshotDelegate,
			Flags: []cli.Flag{
				&delegateTargetENRFlag,
				&delegateSignerKeyFlag,
				&delegateCapabilitiesFlag,
				&delegateExpiresFlag,
				&delegateDepthFlag,
				&delegateOutputFlag,
				&delegateParentFlag,
				&delegateJSONFlag,
			},
		},
		{
			Name:   "genesis",
			Usage:  "Pin canonical genesis v0 into the datadir (snapDir/canonical.v0.toml)",
			Action: doSnapshotGenesis,
			Flags: joinFlags([]cli.Flag{
				&utils.DataDirFlag,
				&utils.ChainFlag,
				&genesisLocationFlag,
				&PreverifiedFlag,
			}),
		},
	},
}

var (
	SnapshotRebuildFlag = cli.BoolFlag{
		Name:  "rebuild",
		Usage: "Force rebuild",
	}
	SnapshotFileFlag = cli.StringFlag{
		Name:  "file",
		Usage: "Snapshot file",
	}
)

// checkCommitmentFileHasRoot checks if a commitment file contains state root key
func checkCommitmentFileHasRoot(filePath string) (hasState, broken bool, label string, err error) {
	const stateKey = "state"
	_, fileName := filepath.Split(filePath)

	// First try with recsplit index (.kvi files)
	derivedKvi := strings.Replace(filePath, ".kv", ".kvi", 1)
	fPathMask, err := version.ReplaceVersionWithMask(derivedKvi)
	if err != nil {
		return false, false, "", err
	}
	kvi, _, ok, err := version.FindFilesWithVersionsByPattern(fPathMask)
	if err != nil {
		return false, false, "", err
	}
	if ok {
		_, err := os.Stat(kvi)
		if err != nil {
			return false, false, "", err
		}
		idx, err := recsplit.OpenIndex(kvi)
		if err != nil {
			return false, false, "", err
		}
		defer idx.Close()

		rd := idx.Reader()
		defer rd.Close()
		if rd.Empty() {
			log.Warn("[dbg] allow files deletion because accessor broken", "accessor", idx.FileName())
			return false, true, "", nil
		}

		_, found := rd.Lookup([]byte(stateKey))
		if found {
			return true, false, "Unwindable", nil
		} else {
			_ = fileName // was: "skipping file because it doesn't have state key"
			return true, false, "", nil
		}
	} else {
		log.Warn("[dbg] not found files for", "pattern", fPathMask)
	}

	// If recsplit index not found, try btree index (.bt files)
	derivedBt := strings.Replace(filePath, ".kv", ".bt", 1)
	fPathMask, err = version.ReplaceVersionWithMask(derivedBt)
	if err != nil {
		return true, false, "", nil
	}
	bt, _, ok, err := version.FindFilesWithVersionsByPattern(fPathMask)
	if err != nil {
		return true, false, "", nil
	}
	if !ok {
		log.Warn("[dbg] no accessor found, assuming file may have state", "file", filePath)
		return true, false, "", nil
	}
	rd, bti, err := btindex.OpenBtreeIndexAndDataFile(bt, filePath, statecfg.Schema.CommitmentDomain.Compression, false)
	if err != nil {
		return false, false, "", err
	}
	defer rd.Close()
	defer bti.Close()

	getter := seg.NewReader(rd.MakeGetter(), statecfg.Schema.CommitmentDomain.Compression)
	c, err := bti.Seek(getter, []byte(stateKey))
	if err != nil {
		return false, false, "", err
	}
	defer c.Close()

	if bytes.Equal(c.Key(), []byte(stateKey)) {
		return true, false, "Not Unwindable (*)", nil
	}
	return false, false, "", nil
}

type DeleteStateSnapshotsArgs struct {
	Dirs                   datadir.Dirs
	RemoveLatest           bool
	PromptUserBeforeDelete bool
	DryRun                 bool
	StepRange              string
	OnlyDomain             bool
	OnlyHistory            bool
	DomainNames            []string
}

// parseStepRange parses a --step value of "from-to" (e.g. "5-10") or "from+"
// (e.g. "5+"), where "+" means from the given step to maxAvailableStep.
func parseStepRange(stepRange string, maxAvailableStep uint64) (from, to uint64, err error) {
	if prefix, ok := strings.CutSuffix(stepRange, "+"); ok {
		from, err = strconv.ParseUint(prefix, 10, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("step expected in format from-to or N+, got %s", stepRange)
		}
		return from, maxAvailableStep, nil
	}
	fromS, toS, ok := strings.Cut(stepRange, "-")
	if !ok {
		return 0, 0, fmt.Errorf("step expected in format from-to or N+, got %s", stepRange)
	}
	from, err = strconv.ParseUint(fromS, 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("step expected in format from-to or N+, got %s", stepRange)
	}
	to, err = strconv.ParseUint(toS, 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("step expected in format from-to or N+, got %s", stepRange)
	}
	return from, to, nil
}

func DeleteStateSnapshots(args DeleteStateSnapshotsArgs) error {
	dirs := args.Dirs
	removeLatest := args.RemoveLatest
	promptUserBeforeDelete := args.PromptUserBeforeDelete
	dryRun := args.DryRun
	stepRange := args.StepRange
	domainNames := args.DomainNames

	_maxFrom := uint64(0)
	_maxTo := uint64(0)
	files := make([]snaptype.FileInfo, 0)
	commitmentFilesWithState := make([]struct {
		file  snaptype.FileInfo
		label string
	}, 0)

	// Step 1: Collect and parse all candidate state files
	candidateFiles := make([]struct {
		fileInfo snaptype.FileInfo
		dirPath  string
		filePath string
	}, 0)

	scanDirs := []string{dirs.SnapIdx, dirs.SnapHistory, dirs.SnapDomain, dirs.SnapAccessors}
	if args.OnlyDomain {
		scanDirs = []string{dirs.SnapDomain}
	} else if args.OnlyHistory {
		scanDirs = []string{dirs.SnapHistory, dirs.SnapIdx, dirs.SnapAccessors}
	}
	for _, dirPath := range scanDirs {
		filePaths, err := dir2.ListFiles(dirPath)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return err
		}
		for _, filePath := range filePaths {
			_, fName := filepath.Split(filePath)
			res, isStateFile, ok := snaptype.ParseFileName(dirPath, fName)
			if !ok || !isStateFile {
				fmt.Printf("skipping %s\n", filePath)
				continue
			}
			if res.From == 0 && res.To == 0 { // parse steps from file name
				parts := strings.Split(fName, ".")
				if len(parts) == 3 || len(parts) == 4 {
					fsteps := strings.Split(parts[1], "-")
					res.From, err = strconv.ParseUint(fsteps[0], 10, 64)
					if err != nil {
						return err
					}
					res.To, err = strconv.ParseUint(fsteps[1], 10, 64)
					if err != nil {
						return err
					}
				}
			}
			candidateFiles = append(candidateFiles, struct {
				fileInfo snaptype.FileInfo
				dirPath  string
				filePath string
			}{res, dirPath, filePath})
		}
	}

	// Step 2: Process each candidate file (already parsed)
	doesRmCommitment := len(domainNames) == 0 || slices.Contains(domainNames, kv.CommitmentDomain.String())
	var snapDir string
	for i := range candidateFiles {
		candidate := &candidateFiles[i]
		res := candidate.fileInfo

		// check that commitment file has state in it
		// When domains are "compacted", we want to keep latest commitment file with state key in it
		if doesRmCommitment && strings.Contains(filepath.Base(res.Path), "commitment") && strings.HasSuffix(res.Path, ".kv") {
			if snapDir == "" {
				snapDir = dirs.DataDir
			}
			hasState, broken, label, err := checkCommitmentFileHasRoot(res.Path)
			if err != nil {
				return err
			}
			if hasState || broken {
				commitmentFilesWithState = append(commitmentFilesWithState, struct {
					file  snaptype.FileInfo
					label string
				}{res, label})
			}
		}

		files = append(files, res)
		if removeLatest {
			_maxFrom = max(_maxFrom, res.From)
			_maxTo = max(_maxTo, res.To)
		}
	}

	toRemove := make(map[string]snaptype.FileInfo)
	if len(domainNames) > 0 {
		_maxFrom = 0
		_maxTo = 0
		domainFiles := make([]snaptype.FileInfo, 0, len(files))
		for _, domainName := range domainNames {
			_, err := kv.String2InvertedIdx(domainName)
			if err != nil {
				_, err = kv.String2Domain(domainName)
				if err != nil {
					return err
				}
			}
			for i := range files {
				res := &files[i]
				if !strings.Contains(res.Name(), domainName) {
					continue
				}
				if removeLatest {
					_maxFrom = max(_maxFrom, res.From)
					_maxTo = max(_maxTo, res.To)
				}
				domainFiles = append(domainFiles, *res)
			}
		}
		files = domainFiles
	}
	if stepRange != "" || removeLatest {
		var minS, maxS uint64
		if stepRange != "" {
			var maxAvailableStep uint64
			for i := range files {
				res := &files[i]
				maxAvailableStep = max(maxAvailableStep, res.To)
			}
			var err error
			minS, maxS, err = parseStepRange(stepRange, maxAvailableStep)
			if err != nil {
				return err
			}
			removeLatest = false // --step has higher priority
		}

		promptExit := func(s string) (exitNow bool) {
			if !promptUserBeforeDelete {
				return false
			}

		AllowPruneSteps:
			fmt.Printf("\n%s", s)
			var ans uint8
			_, err := fmt.Scanf("%d\n", &ans)
			if err != nil {
				fmt.Printf("err: %v\n", err)
				return true
			}
			switch ans {
			case 1:
				return false
			case 4:
				return true
			default:
				fmt.Printf("invalid input: %d; Just a number 1 or 4 expected.\n", ans)
				goto AllowPruneSteps
			}
		}

		if removeLatest {
			minS, maxS = _maxFrom, math.MaxUint64
		}

		removeAll := false
		if minS == maxS {
			q := "remove ALL snapshot files?\n\t1) RemoveFile\n\t4) NONONO (Exit)\n (pick number): "
			if promptExit(q) {
				os.Exit(0)
			}
			minS, maxS = 0, math.MaxUint64
			removeAll = true
		}

		// Pre-compute files to remove
		for i := range files {
			res := &files[i]
			if res.From >= minS && res.To <= maxS {
				toRemove[res.Path] = *res
			} else if removeLatest && res.To == _maxTo {
				toRemove[res.Path] = *res
			}
		}

		// Second pass: remove any file whose step range is a strict subset of a file
		// already marked for removal, but only within the same domain type.
		// This handles orphaned sub-range files that were constituents of a merged
		// file (e.g., accounts.192-208 is a subset of accounts.192-224).
		// Cross-domain matching is prevented so that, e.g., removing commitment.192-224
		// does not cascade to accounts.192-208 which may be the only copy of that data.
		//
		// A single pass suffices because interval subset containment is transitive:
		// if C ⊂ B and B ⊂ A, then C ⊂ A. Since A (the originally-marked file) is
		// already in toRemove, C will match against A directly without needing B as
		// an intermediate step.
		for i := range files {
			res := &files[i]
			if _, alreadyMarked := toRemove[res.Path]; alreadyMarked {
				continue
			}
			for path := range toRemove {
				marked := toRemove[path]
				if res.TypeString == marked.TypeString &&
					res.From >= marked.From && res.To <= marked.To &&
					(res.From != marked.From || res.To != marked.To) {
					toRemove[res.Path] = *res
					break
				}
			}
		}

		// Estimate total deletion size via noop stat pass
		var removeSize uint64
		for path := range toRemove {
			res := toRemove[path]
			if info, err := os.Stat(res.Path); err == nil {
				removeSize += uint64(info.Size())
			}
		}

		if !removeAll {
			// Print header with datadir and step range
			if snapDir != "" {
				fmt.Printf("\nDatadir: %s\n", snapDir)
			}
			if removeLatest {
				fmt.Printf("Step range: latest (stepFrom>=%d)\n", _maxFrom)
			} else {
				fmt.Printf("Step range: [%d, %d)\n", minS, maxS)
			}

			// Display commitment files with KEEP/REMOVE markers, sizes, and labels
			hasStateTrie := 0
			fmt.Println()
			for i := range commitmentFilesWithState {
				cf := &commitmentFilesWithState[i]
				var sizeStr string
				if info, err := os.Stat(cf.file.Path); err == nil {
					sizeStr = common.ByteCount(uint64(info.Size()))
				} else {
					sizeStr = "unknown"
				}

				_, isRemoved := toRemove[cf.file.Path]
				action := "KEEP  "
				if isRemoved {
					action = "REMOVE"
				} else {
					hasStateTrie++
				}
				labelStr := ""
				if cf.label != "" {
					labelStr = "  " + cf.label
				}
				fmt.Printf("  %s %s  (%s)%s\n", action, filepath.Base(cf.file.Path), sizeStr, labelStr)
			}
			if hasStateTrie == 0 && len(commitmentFilesWithState) > 0 {
				fmt.Printf("\nthis will remove ALL commitment files with state trie\n")
				q := "Do that anyway?\n\t1) RemoveFile\n\t4) NONONO (Exit)\n (pick number): "
				if promptExit(q) {
					os.Exit(0)
				}
			}

			// Prompt with file count and estimated deletion size
			q := fmt.Sprintf("\nremove %d files (~%s)?\n1) RemoveFile\n4) Exit\n (pick number): ",
				len(toRemove), common.ByteCount(removeSize))
			if promptExit(q) {
				os.Exit(0)
			}
		}
	} else {
		for i := range files {
			res := &files[i]
			toRemove[res.Path] = *res
		}
	}

	var removed uint64
	for path := range toRemove {
		res := toRemove[path]
		if dryRun {
			fmt.Printf("[dry-run] rm %s\n", res.Path)
			fmt.Printf("[dry-run] rm %s\n", res.Path+".torrent")
			continue
		}
		if err := dir2.RemoveFile(res.Path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if err := dir2.RemoveFile(res.Path + ".torrent"); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		removed++
	}
	fmt.Printf("removed %d state snapshot segments files\n", removed)

	// Unconditionally remove .tmp files from all snapshot directories.
	// These are artifacts from incomplete/cancelled operations and should always be cleaned up.
	var removedTmp uint64
	for _, dirPath := range []string{dirs.Snap, dirs.SnapIdx, dirs.SnapHistory, dirs.SnapDomain, dirs.SnapAccessors, dirs.SnapCaplin} {
		tmpFiles, err := snaptype.TmpFiles(dirPath)
		if err != nil {
			return err
		}
		for _, tmpFile := range tmpFiles {
			if dryRun {
				fmt.Printf("[dry-run] rm %s\n", tmpFile)
				removedTmp++
				continue
			}
			if err := dir2.RemoveFile(tmpFile); err != nil {
				if !errors.Is(err, fs.ErrNotExist) {
					return err
				}
			}
			removedTmp++
		}
	}
	if removedTmp > 0 {
		fmt.Printf("removed %d .tmp files\n", removedTmp)
	}

	fmt.Printf("\n\nBefore restarting Erigon, run one of:\n  - `integration stage_custom_trace --reset` if deleted domains are handled by stage_custom_trace\n  - `integration stage_exec --reset` otherwise\nThis prunes DB remnants to avoid gaps between snapshots and DB.\n")
	return nil
}

func doRmStateSnapshots(ctx context.Context, cliCtx *cli.Command) error {
	dirs, l, err := datadir.New(cliCtx.String(utils.DataDirFlag.Name)).MustFlock()
	if err != nil {
		return err
	}
	defer unlockDatadir(log.Root(), l)

	removeLatest := cliCtx.Bool("latest")
	stepRange := cliCtx.String("step")
	domainNames := cliCtx.StringSlice("domain")
	dryRun := cliCtx.Bool("dry-run")
	onlyHistory := cliCtx.Bool("only-history")
	promptUser := true // CLI should always prompt the user
	return DeleteStateSnapshots(DeleteStateSnapshotsArgs{
		Dirs:                   dirs,
		RemoveLatest:           removeLatest,
		PromptUserBeforeDelete: promptUser,
		DryRun:                 dryRun,
		StepRange:              stepRange,
		DomainNames:            domainNames,
		OnlyHistory:            onlyHistory,
	})
}

type DeleteBlockSnapshotsArgs struct {
	Dirs                   datadir.Dirs
	PromptUserBeforeDelete bool
	DryRun                 bool
}

// promptRemoveFiles displays a "remove N files (~size)?" prompt and returns
// true if the user confirmed deletion (1), false if they chose to exit (4).
// On scan error or EOF the user is treated as having declined.
func promptRemoveFiles(count, totalBytes uint64) bool {
AllowPruneSteps:
	fmt.Printf("\nremove %d files (~%s)?\n1) RemoveFile\n4) Exit\n (pick number): ",
		count, common.ByteCount(totalBytes))
	var ans uint8
	if _, err := fmt.Scanf("%d\n", &ans); err != nil {
		fmt.Printf("err: %v\n", err)
		return false
	}
	switch ans {
	case 1:
		return true
	case 4:
		return false
	default:
		fmt.Printf("invalid input: %d; Just a number 1 or 4 expected.\n", ans)
		goto AllowPruneSteps
	}
}

// DeleteBlockSnapshots removes the latest (highest-From) block snapshot range
// from dirs.Snap. It walks .seg / .idx files, parses them with snaptype.ParseFileName
// (which already understands composite type strings like "transactions-to-block"),
// then deletes the matching primary files, any companion .torrent / .torrent<suffix>
// partials, and unconditionally sweeps .tmp artifacts in dirs.Snap.
func DeleteBlockSnapshots(args DeleteBlockSnapshotsArgs) error {
	dirs := args.Dirs

	filePaths, err := dir2.ListFiles(dirs.Snap)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			fmt.Printf("snapshot directory does not exist: %s\n", dirs.Snap)
			return nil
		}
		return err
	}

	allFiles := make([]snaptype.FileInfo, 0, len(filePaths))
	var maxFrom uint64
	for _, p := range filePaths {
		_, name := filepath.Split(p)
		ext := filepath.Ext(name)
		// Only consider primary block snapshot artifacts. Companion .torrent /
		// .torrent<suffix> files are handled below via glob; .tmp files are
		// swept unconditionally at the end.
		if ext != ".seg" && ext != ".idx" {
			continue
		}
		res, isStateFile, ok := snaptype.ParseFileName(dirs.Snap, name)
		if !ok || isStateFile {
			continue
		}
		// Skip salt-* files which ParseFileName also accepts.
		if res.TypeString == "salt" {
			continue
		}
		allFiles = append(allFiles, res)
		if res.From > maxFrom {
			maxFrom = res.From
		}
	}

	if len(allFiles) == 0 {
		fmt.Printf("no block snapshot files found in %s\n", dirs.Snap)
		return sweepTmpFilesInSnapDir(dirs.Snap, args.DryRun)
	}

	toRemove := make([]snaptype.FileInfo, 0)
	var maxTo, removeSize uint64
	for i := range allFiles {
		f := &allFiles[i]
		if f.From != maxFrom {
			continue
		}
		toRemove = append(toRemove, *f)
		if f.To > maxTo {
			maxTo = f.To
		}
		info, err := os.Stat(f.Path)
		if err != nil {
			fmt.Printf("warn: stat %s: %v\n", f.Path, err)
			continue
		}
		removeSize += uint64(info.Size())
	}

	// Sort by (From desc, To desc, name asc) for display: newest ranges first.
	slices.SortFunc(allFiles, func(a, b snaptype.FileInfo) int {
		if a.From != b.From {
			return cmp.Compare(b.From, a.From)
		}
		if a.To != b.To {
			return cmp.Compare(b.To, a.To)
		}
		return cmp.Compare(a.Name(), b.Name())
	})

	fmt.Printf("\nDatadir: %s\n", dirs.DataDir)
	fmt.Printf("Latest block range: [%d, %d)\n\n", maxFrom, maxTo)

	// Show files at the latest From plus a bit of older context for orientation.
	shown := 0
	const contextLines = 12
	for i := range allFiles {
		f := &allFiles[i]
		atMax := f.From == maxFrom
		if !atMax && shown >= contextLines {
			break
		}
		var sizeStr string
		if info, err := os.Stat(f.Path); err == nil {
			sizeStr = common.ByteCount(uint64(info.Size()))
		} else {
			sizeStr = "unknown"
		}
		action := "KEEP  "
		if atMax {
			action = "REMOVE"
		}
		fmt.Printf("  %s %s  (%s)\n", action, f.Name(), sizeStr)
		shown++
	}

	if args.PromptUserBeforeDelete {
		if !promptRemoveFiles(uint64(len(toRemove)), removeSize) {
			return nil
		}
	}

	var removed uint64
	for i := range toRemove {
		f := &toRemove[i]
		// Catch both ".torrent" and partial ".torrent<suffix>" companions
		// (see snaptype.IsTorrentPartial).
		torrentArtifacts, err := filepath.Glob(f.Path + ".torrent*")
		if err != nil {
			return err
		}
		if args.DryRun {
			fmt.Printf("[dry-run] rm %s\n", f.Path)
			for _, t := range torrentArtifacts {
				fmt.Printf("[dry-run] rm %s\n", t)
			}
			continue
		}
		if err := dir2.RemoveFile(f.Path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		for _, t := range torrentArtifacts {
			if err := dir2.RemoveFile(t); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
		removed++
	}
	if args.DryRun {
		fmt.Printf("[dry-run] would remove %d block snapshot files (~%s)\n", len(toRemove), common.ByteCount(removeSize))
	} else {
		fmt.Printf("removed %d block snapshot files\n", removed)
	}

	return sweepTmpFilesInSnapDir(dirs.Snap, args.DryRun)
}

// sweepTmpFilesInSnapDir removes (or, in dry-run mode, lists) all .tmp artifacts
// in the given snapshot directory. Mirrors the unconditional sweep that
// DeleteStateSnapshots performs across state snapshot directories.
func sweepTmpFilesInSnapDir(snapDir string, dryRun bool) error {
	tmpFiles, err := snaptype.TmpFiles(snapDir)
	if err != nil {
		return err
	}
	if len(tmpFiles) == 0 {
		return nil
	}
	for _, tf := range tmpFiles {
		if dryRun {
			fmt.Printf("[dry-run] rm %s\n", tf)
			continue
		}
		if err := dir2.RemoveFile(tf); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	if dryRun {
		fmt.Printf("[dry-run] would remove %d .tmp files\n", len(tmpFiles))
	} else {
		fmt.Printf("removed %d .tmp files\n", len(tmpFiles))
	}
	return nil
}

func doRmBlockSnapshots(ctx context.Context, cliCtx *cli.Command) error {
	dirs, l, err := datadir.New(cliCtx.String(utils.DataDirFlag.Name)).MustFlock()
	if err != nil {
		return err
	}
	defer unlockDatadir(log.Root(), l)

	return DeleteBlockSnapshots(DeleteBlockSnapshotsArgs{
		Dirs:                   dirs,
		PromptUserBeforeDelete: true,
		DryRun:                 cliCtx.Bool("dry-run"),
	})
}

func doRollbackSnapshotsToBlock(ctx context.Context, blockNum uint64, prompt bool, dataDir string, logger log.Logger) error {
	dirs, l, err := datadir.New(dataDir).MustFlock()
	if err != nil {
		return err
	}
	defer unlockDatadir(logger, l)
	chainDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer chainDB.Close()
	chainConfig := fromdb.ChainConfig(chainDB)
	cfg := ethconfig.NewSnapCfg(false, true, true, chainConfig.ChainName)
	res, clean, err := openSnaps(ctx, cfg, dirs, chainDB, logger)
	br := res.BlockRetire
	if err != nil {
		return err
	}
	defer clean()
	db := res.TemporalDB
	defer db.Close()
	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	reader, _ := br.IO()
	txNumReader := reader.TxnumReader()
	toTxNum, err := txNumReader.Min(ctx, tx, blockNum)
	if err != nil {
		return err
	}
	toStep := toTxNum / tx.Debug().StepSize()
	var toDelete []string
	for _, dirPath := range []string{dirs.Snap, dirs.SnapIdx, dirs.SnapHistory, dirs.SnapDomain, dirs.SnapAccessors} {
		filePaths, err := dir2.ListFiles(dirPath)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return err
		}
		for _, filePath := range filePaths {
			parsed, isState, ok := snaptype.ParseFileName("", filePath)
			if !ok {
				continue
			}
			if (isState && parsed.To > toStep) || (!isState && parsed.To > blockNum) {
				logger.Info("adding for deletion", "file", parsed.Path)
				toDelete = append(toDelete, parsed.Path)
			}
		}
	}
	logger.Info("about to delete chaindata and mentioned snapshot files", "toBlock", blockNum, "toTxNum", toTxNum, "toStep", toStep)
	if prompt {
		scanner := bufio.NewScanner(os.Stdin)
		fmt.Print("confirm above? (y/n): ")
		scanner.Scan()
		response := strings.ToLower(strings.TrimSpace(scanner.Text()))
		if response != "y" {
			logger.Info("rollback aborted")
			return nil
		}
	}
	err = dir2.RemoveAll(dirs.Chaindata)
	if err != nil {
		return err
	}
	for _, filePath := range toDelete {
		err = dir2.RemoveFile(filePath)
		if err != nil {
			return err
		}
	}
	logger.Info("rollback completed - deleted chaindata and files", "deletedFiles", toDelete)
	return nil
}

func doBtSearch(ctx context.Context, cliCtx *cli.Command) error {
	_, l, err := datadir.New(cliCtx.String(utils.DataDirFlag.Name)).MustFlock()
	if err != nil {
		return err
	}
	defer unlockDatadir(log.Root(), l)
	logger := log.Root()

	srcF := cliCtx.String("src")
	dataFilePath := strings.TrimRight(srcF, ".bt") + ".kv"

	runtime.GC()
	var m runtime.MemStats
	dbg.ReadMemStats(&m)
	logger.Info("before open", "alloc", common.ByteCount(m.Alloc), "sys", common.ByteCount(m.Sys))
	compress := seg.CompressKeys | seg.CompressVals
	kv, idx, err := btindex.OpenBtreeIndexAndDataFile(srcF, dataFilePath, compress, false)
	if err != nil {
		return err
	}
	defer idx.Close()
	defer kv.Close()

	runtime.GC()
	dbg.ReadMemStats(&m)
	logger.Info("after open", "alloc", common.ByteCount(m.Alloc), "sys", common.ByteCount(m.Sys))

	seek := common.FromHex(cliCtx.String("key"))

	getter := seg.NewReader(kv.MakeGetter(), compress)

	cur, err := idx.Seek(getter, seek)
	if err != nil {
		return err
	}
	defer cur.Close()
	if cur != nil {
		fmt.Printf("seek: %x, -> %x, %x\n", seek, cur.Key(), cur.Value())
	} else {
		fmt.Printf("seek: %x, -> nil\n", seek)
	}
	//var a = accounts.Account{}
	//accounts.DeserialiseV3(&a, cur.Value())
	//fmt.Printf("a: nonce=%d\n", a.Nonce)
	return nil
}

func doDebugKey(ctx context.Context, cliCtx *cli.Command) error {
	logger := log.Root()
	key := common.FromHex(cliCtx.String("key"))
	var domain kv.Domain
	var idx kv.InvertedIdx
	ds := cliCtx.String("domain")
	switch ds {
	case "accounts":
		domain, idx = kv.AccountsDomain, kv.AccountsHistoryIdx
	case "storage":
		domain, idx = kv.StorageDomain, kv.StorageHistoryIdx
	case "code":
		domain, idx = kv.CodeDomain, kv.CodeHistoryIdx
	case "commitment":
		domain, idx = kv.CommitmentDomain, kv.CommitmentHistoryIdx
	case "receipt":
		domain, idx = kv.ReceiptDomain, kv.ReceiptHistoryIdx
	case "rcache":
		domain, idx = kv.RCacheDomain, kv.RCacheHistoryIdx
	default:
		panic(ds)
	}
	_ = idx

	dirs := datadir.New(cliCtx.String(utils.DataDirFlag.Name))
	chainDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer chainDB.Close()

	chainConfig := fromdb.ChainConfig(chainDB)
	cfg := ethconfig.NewSnapCfg(false, true, true, chainConfig.ChainName)

	res, clean, err := openSnaps(ctx, cfg, dirs, chainDB, logger)
	agg := res.Aggregator
	if err != nil {
		return err
	}
	defer clean()

	view := agg.BeginFilesRo()
	defer view.Close()
	if err := view.IntegrityKey(domain, key); err != nil {
		return err
	}
	if err := view.IntegrityInvertedIndexKey(domain, key); err != nil {
		return err
	}
	return nil
}

func doIntegrity(ctx context.Context, cliCtx *cli.Command) (retErr error) {
	logger := log.Root()

	checkStr := cliCtx.String("check")
	var requestedChecks []integrity.Check
	if len(checkStr) > 0 {
		for split := range strings.SplitSeq(checkStr, ",") {
			requestedChecks = append(requestedChecks, integrity.Check(split))
		}

		for _, check := range requestedChecks {
			if slices.Contains(integrity.AllChecks, check) {
				continue
			}

			return fmt.Errorf("requested check %s not found", check)
		}
	} else {
		requestedChecks = integrity.FastChecks
	}

	skipSet := map[integrity.Check]struct{}{}
	if skipChecks := cliCtx.String("skip-check"); len(skipChecks) > 0 {
		for skipCheck := range strings.SplitSeq(skipChecks, ",") {
			skipSet[integrity.Check(skipCheck)] = struct{}{}
		}
		var finalChecks []integrity.Check
		for _, chk := range requestedChecks {
			if _, skip := skipSet[chk]; skip {
				logger.Info("[integrity] skipping check", "check", chk)
				continue
			}
			finalChecks = append(finalChecks, chk)
		}

		requestedChecks = finalChecks
	}

	if len(requestedChecks) == 0 {
		logger.Warn("[integrity] no checks to run (all filtered out)")
		return nil
	}

	failFast := cliCtx.Bool("failFast")
	fromStep := cliCtx.Uint64("fromStep")

	var cache *integrity.IntegrityCache
	// A torrent-verification failure must survive whatever the checks below return,
	// including an early error or a cancellation on their way out.
	var torrentVerifyErr error
	defer func() {
		if torrentVerifyErr != nil {
			retErr = errors.Join(torrentVerifyErr, retErr)
		}
	}()
	if cachePath := cliCtx.String("file-integrity-cache"); cachePath != "" {
		var err error
		cache, err = integrity.LoadIntegrityCache(cachePath)
		if err != nil {
			return err
		}
		defer func() {
			if err := cache.Save(); err != nil {
				logger.Warn("[integrity] failed to save cache", "err", err)
			}
		}()

		// When using cache, verify torrent piece hashes first (unless skipped)
		if _, skip := skipSet[integrity.TorrentPieces]; !skip {
			dirs := datadir.New(cliCtx.String(utils.DataDirFlag.Name))
			logger.Info("[integrity] verifying torrent piece hashes before integrity checks")
			if err := integrity.VerifyTorrentFiles(ctx, dirs.Snap, failFast, logger); err != nil {
				err = fmt.Errorf("torrent verification failed: %w", err)
				if failFast {
					return err
				}
				// failFast=false means "warn and keep checking", so the run still has to
				// produce its check results; the error is reported at the end instead.
				logger.Warn("[integrity] continuing after torrent verification failure", "err", err)
				torrentVerifyErr = err
			}
		}
	}

	var seed int64
	if cliCtx.IsSet("seed") {
		seed = cliCtx.Int64("seed")
	} else {
		seed = time.Now().UnixNano()
	}
	sampleRatio := cliCtx.Float64("sample")
	if err := integrity.ValidateSampleRatio(sampleRatio); err != nil {
		return err
	}
	sc, err := integrity.NewSamplerCfg(seed, sampleRatio)
	if err != nil {
		return err
	}

	logger.Info("[integrity] starting", "seed", sc.Seed, "sampleRatio", sc.SampleRatio, "checks", requestedChecks)

	dirs := datadir.New(cliCtx.String(utils.DataDirFlag.Name))
	chainDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer chainDB.Close()

	chainConfig := fromdb.ChainConfig(chainDB)
	cfg := ethconfig.NewSnapCfg(false, true, true, chainConfig.ChainName)

	res, clean, err := openSnaps(ctx, cfg, dirs, chainDB, logger)
	blockRetire := res.BlockRetire
	if err != nil {
		return err
	}
	defer clean()

	defer blockRetire.MadvNormal().DisableReadAhead()

	blockReader, _ := blockRetire.IO()
	db := res.TemporalDB
	defer db.Debug().EnableReadAhead().DisableReadAhead()
	defer db.Close()

	var commitmentHistoryEnabled bool
	if err := chainDB.View(ctx, func(tx kv.Tx) error {
		var err error
		commitmentHistoryEnabled, _, err = rawdb.ReadDBCommitmentHistoryEnabled(tx)
		return err
	}); err != nil {
		return fmt.Errorf("failed to read CommitmentHistory config: %w", err)
	}

	runCheck := func(ctx context.Context, chk integrity.Check) error {
		switch chk {
		case integrity.BlocksTxnID:
			return db.View(ctx, func(tx kv.Tx) error {
				return blockReader.(*freezeblocks.BlockReader).IntegrityTxnID(ctx, tx, failFast)
			})
		case integrity.HeaderNoGaps:
			return integrity.NoGapsInCanonicalHeaders(ctx, db, blockReader, failFast)
		case integrity.Blocks:
			return integrity.SnapBlocksRead(ctx, db, blockReader, 0, 0, failFast)
		case integrity.InvertedIndex:
			return integrity.E3EfFiles(ctx, db, failFast, fromStep)
		case integrity.HistoryNoSystemTxs:
			return integrity.HistoryCheckNoSystemTxs(ctx, db, blockReader)
		case integrity.StateProgress:
			return integrity.CheckStateProgress(ctx, db, blockReader, failFast)
		case integrity.Publishable:
			return doPublishable(dirs, chainDB)
		case integrity.CaplinStateRoots:
			return integrity.CheckCaplinStateRoots(ctx, dirs, failFast, logger)
		case integrity.CaplinBlobSidecars:
			return integrity.CheckCaplinBlobSidecars(ctx, res.CaplinIndexDB, res.CaplinSnaps, res.BeaconConfig, failFast, logger)
		case integrity.ReceiptsNoDups:
			return integrity.CheckReceiptsNoDups(ctx, sc, db, blockReader, failFast)
		case integrity.RCacheNoDups:
			return integrity.CheckRCacheNoDups(ctx, sc, db, blockReader, failFast)
		case integrity.ReceiptRootIntegrity:
			return integrity.CheckReceiptRootIntegrity(ctx, sc, db, blockReader, chainConfig, failFast, logger)
		case integrity.CommitmentRoot:
			return integrity.CheckCommitmentRoot(ctx, db, blockReader, failFast, logger)
		case integrity.CommitmentKvi:
			scCopy := sc
			scCopy.SampleRatio = 0 // Sudeep will try to speedup it different way: by use `cache`
			return integrity.CheckCommitmentKvi(ctx, scCopy, db, cache, failFast, logger)
		case integrity.CommitmentKvDeref:
			return integrity.CheckCommitmentKvDeref(ctx, db, cache, failFast, logger)
		case integrity.CommitmentHistVal:
			if !commitmentHistoryEnabled {
				logger.Info("[integrity] CommitmentHistVal skipped because commitment history is not enabled on this datadir")
				return nil
			}
			scCopy := sc
			scCopy.SampleRatio /= 100 // it's very slow check
			return integrity.CheckCommitmentHistVal(ctx, scCopy, db, blockReader, failFast, logger)
		case integrity.StateRootVerifyByHistory:
			if !commitmentHistoryEnabled {
				logger.Info("[integrity] StateRootVerifyByHistory skipped because commitment history is not enabled on this datadir")
				return nil
			}
			to, err := stateFilesProgress(ctx, db, blockReader.TxnumReader())
			if err != nil {
				return err
			}
			scCopy := sc
			scCopy.SampleRatio /= 100 // it's very slow check
			return integrity.CheckCommitmentHistAtBlkRange(ctx, scCopy, db, blockReader, 1, to+1, logger)
		case integrity.StateVerify:
			return integrity.CheckStateVerify(ctx, db, failFast, fromStep, logger)
		case integrity.TorrentPieces:
			// Already run as a pre-pass when --file-integrity-cache enabled it.
			if cache == nil {
				return integrity.VerifyTorrentFiles(ctx, dirs.Snap, failFast, logger)
			}
			return nil
		default:
			return fmt.Errorf("unknown check: %s", chk)
		}
	}

	var deadline time.Time
	if budget := cliCtx.Duration("integrity.budget"); budget > 0 {
		requestedChecks = integrity.SortChecksByCost(requestedChecks)
		deadline = time.Now().Add(budget)
		logger.Info("[integrity] budget", "total", budget, "perCheck", budget/time.Duration(len(requestedChecks)))
	}

	for i, chk := range requestedChecks {
		if err := ctx.Err(); err != nil {
			return err
		}

		checkCtx := ctx
		var cancel context.CancelFunc
		if !deadline.IsZero() {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				logger.Info("[integrity] budget exhausted, skipping remaining", "skipped", len(requestedChecks)-i)
				break
			}
			slice := remaining / time.Duration(len(requestedChecks)-i)
			checkCtx, cancel = context.WithTimeout(ctx, slice)
		}

		logger.Info("[integrity] starting", "check", chk)
		start := time.Now()
		err := runCheck(checkCtx, chk)
		elapsed := time.Since(start)
		if cancel != nil {
			cancel()
		}

		if err == nil {
			logger.Info("[integrity] done", "check", chk, "elapsed", elapsed)
			continue
		}
		if parentErr := ctx.Err(); parentErr != nil {
			return parentErr
		}
		if errors.Is(err, context.DeadlineExceeded) {
			logger.Info("[integrity] budget exhausted, moving on", "check", chk, "elapsed", elapsed)
			continue
		}
		return fmt.Errorf("%s: %w", chk, err)
	}

	return nil
}

// stateFilesProgress returns the latest block fully covered by state-history files.
// Commitment-history checks reconstruct from files only, so they must not run past file coverage.
func stateFilesProgress(ctx context.Context, db kv.TemporalRoDB, txNumsReader rawdbv3.TxNumsReader) (uint64, error) {
	roTx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return 0, err
	}
	defer roTx.Rollback()
	aggMax := state.AggTx(roTx).EndTxNumNoCommitment()
	if aggMax == 0 {
		return 0, nil
	}
	blockNum, err := findBlockNumByTxNum(ctx, roTx, txNumsReader, aggMax)
	if err != nil {
		return 0, err
	}
	if blockNum > 0 {
		blockNum-- // FindBlockNum returns the block *containing* aggMax, but the per-block check needs the entire block covered
	}
	return blockNum, nil
}

func findBlockNumByTxNum(ctx context.Context, tx kv.Tx, txNumsReader rawdbv3.TxNumsReader, txNum uint64) (uint64, error) {
	blockNum, ok, err := txNumsReader.FindBlockNum(ctx, tx, txNum)
	if err != nil {
		return 0, fmt.Errorf("find block num for tx num %d: %w", txNum, err)
	}
	if ok {
		return blockNum, nil
	}

	firstBlockNum, firstTxNum, err := txNumsReader.First(tx)
	if err != nil {
		return 0, fmt.Errorf("find block num for tx num %d: not found; read txnum index lower bound: %w", txNum, err)
	}
	lastBlockNum, lastTxNum, err := txNumsReader.Last(tx)
	if err != nil {
		return 0, fmt.Errorf("find block num for tx num %d: not found; read txnum index upper bound: %w", txNum, err)
	}
	return 0, fmt.Errorf(
		"find block num for tx num %d: not found (txnum index bounds: first block=%d txnum=%d, last block=%d txnum=%d)",
		txNum, firstBlockNum, firstTxNum, lastBlockNum, lastTxNum,
	)
}

// doCheckConsistency walks the snapshots directory and reports orphan
// sidecars, orphan accessors, and primaries missing an index accessor.
// Pure disk scan — does not open MDBX or the aggregator.
//
// Invariants checked:
//
//	I1: every X.torrent has a matching X on disk (else: orphan .torrent).
//	I2: every accessor (.kvi/.bt/.kvei/.vi/.efi/.idx) has a matching
//	    primary (.kv/.v/.ef/.seg) at the same (name, from-to) — else:
//	    orphan accessor.
//	I3: every state-domain primary .kv has at least one index accessor
//	    (.bt or .kvi) at the same range — else: missing accessor.
//
// Returns the total violation count. Non-fatal warnings are logged;
// only true consistency violations count toward the return.
func doCheckConsistency(cliCtx *cli.Command, logger log.Logger) (int, error) {
	dirs := datadir.New(cliCtx.String(utils.DataDirFlag.Name))
	maxReport := cliCtx.Int("max-report")

	type fileKey struct {
		// stateShape: v<VER>-<name>.<from>-<to>.<ext>
		// blockShape: v<VER>-<from>-<to>-<name>.<ext>
		shape    string // "state" or "block"
		name     string // domain name ("accounts", "commitment", ...) OR block name ("headers", "bodies", ...)
		fromStep uint64
		toStep   uint64
	}

	stateRe := regexp.MustCompile(`^v\d+\.\d+-([a-z]+)\.(\d+)-(\d+)\.([a-z]+)$`)
	blockRe := regexp.MustCompile(`^v\d+\.\d+-(\d+)-(\d+)-([a-z-]+)\.([a-z]+)$`)

	// primaries[key] = filename of the primary (relative to snapDir)
	// accessors[key][ext] = filename of the accessor
	primaries := make(map[fileKey]string)
	accessors := make(map[fileKey]map[string]string)
	seen := make(map[string]bool) // relative path -> exists

	primaryExts := map[string]bool{"kv": true, "v": true, "ef": true, "seg": true}
	// accessorFor[accessorExt] = expected primary extension
	accessorFor := map[string]string{
		"kvi": "kv", "bt": "kv", "kvei": "kv",
		"vi":  "v",
		"efi": "ef",
		"idx": "seg",
	}

	if err := filepath.WalkDir(dirs.Snap, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, relErr := filepath.Rel(dirs.Snap, path)
		if relErr != nil {
			return relErr
		}
		seen[rel] = true

		base := d.Name()
		nameNoTorrent := strings.TrimSuffix(base, ".torrent")
		if m := stateRe.FindStringSubmatch(nameNoTorrent); m != nil {
			from, _ := strconv.ParseUint(m[2], 10, 64)
			to, _ := strconv.ParseUint(m[3], 10, 64)
			ext := m[4]
			// The .torrent suffix itself is handled by I1 via seen[]; only
			// register the underlying file's role.
			if base == nameNoTorrent {
				key := fileKey{"state", m[1], from, to}
				if primaryExts[ext] {
					primaries[key] = rel
				} else if _, ok := accessorFor[ext]; ok {
					if accessors[key] == nil {
						accessors[key] = map[string]string{}
					}
					accessors[key][ext] = rel
				}
			}
			return nil
		}
		if m := blockRe.FindStringSubmatch(nameNoTorrent); m != nil {
			from, _ := strconv.ParseUint(m[1], 10, 64)
			to, _ := strconv.ParseUint(m[2], 10, 64)
			name := m[3]
			ext := m[4]
			// Compound accessor names: `transactions-to-block.idx` is a
			// SECOND accessor for `transactions.seg` (tx-offset → block
			// number lookup, alongside the primary tx-hash → offset .idx).
			// Normalise the name for accessor lookups so it groups with
			// the transactions primary; treat the suffix as the accessor's
			// role tag.
			accExt := ext
			if strings.HasSuffix(name, "-to-block") && ext == "idx" {
				name = strings.TrimSuffix(name, "-to-block")
				accExt = "to-block-idx"
				accessorFor[accExt] = "seg" // register on first sight
			}
			if base == nameNoTorrent {
				key := fileKey{"block", name, from, to}
				if primaryExts[ext] {
					primaries[key] = rel
				} else if _, ok := accessorFor[accExt]; ok {
					if accessors[key] == nil {
						accessors[key] = map[string]string{}
					}
					accessors[key][accExt] = rel
				}
			}
			return nil
		}
		// Meta / unclassified files (chain.toml, chain.v2.*.ucan, erigondb.toml, ...):
		// no accessor invariant, but their .torrent must still not orphan (I1).
		return nil
	}); err != nil {
		return 0, fmt.Errorf("walk %s: %w", dirs.Snap, err)
	}

	violations := 0
	report := func(category, msg string) {
		violations++
		if maxReport == 0 || violations <= maxReport {
			logger.Warn("[check-consistency] "+category, "detail", msg)
		}
	}

	// I1: orphan .torrent
	for rel := range seen {
		if !strings.HasSuffix(rel, ".torrent") {
			continue
		}
		primary := strings.TrimSuffix(rel, ".torrent")
		if !seen[primary] {
			report("orphan-torrent", rel+" (no matching "+filepath.Base(primary)+")")
		}
	}

	// I2: orphan accessor
	for key, exts := range accessors {
		for ext, accFile := range exts {
			primaryExt := accessorFor[ext]
			if _, hasPrimary := primaries[key]; !hasPrimary {
				report("orphan-accessor", fmt.Sprintf("%s (no matching .%s primary at %s/%d-%d)", accFile, primaryExt, key.name, key.fromStep, key.toStep))
			}
		}
	}

	// I3: primary .kv missing an index accessor
	for key, primaryFile := range primaries {
		if key.shape != "state" {
			continue
		}
		if !strings.HasSuffix(primaryFile, ".kv") {
			continue
		}
		exts := accessors[key]
		if _, hasBT := exts["bt"]; hasBT {
			continue
		}
		if _, hasKVI := exts["kvi"]; hasKVI {
			continue
		}
		report("missing-accessor", primaryFile+" has no .bt or .kvi index")
	}

	logger.Info("[check-consistency] scan complete",
		"snap_dir", dirs.Snap,
		"files_total", len(seen),
		"primaries", len(primaries),
		"accessor_groups", len(accessors),
		"violations", violations,
	)
	return violations, nil
}

func doCheckCommitmentHistAtBlk(ctx context.Context, cliCtx *cli.Command, logger log.Logger) error {
	dirs := datadir.New(cliCtx.String(utils.DataDirFlag.Name))
	chainDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer chainDB.Close()
	chainConfig := fromdb.ChainConfig(chainDB)
	cfg := ethconfig.NewSnapCfg(false /*keepBlocks*/, true /*produceE2*/, true /*produceE3*/, chainConfig.ChainName)
	res, clean, err := openSnaps(ctx, cfg, dirs, chainDB, logger)
	blockRetire := res.BlockRetire
	if err != nil {
		return err
	}
	defer clean()
	defer blockRetire.MadvNormal().DisableReadAhead()
	db := res.TemporalDB
	defer db.Debug().EnableReadAhead().DisableReadAhead()
	defer db.Close()
	blockReader, _ := blockRetire.IO()
	blockNum := cliCtx.Uint64("block")
	if err = integrity.CheckCommitmentHistAtBlk(ctx, db, blockReader, blockNum, log.LvlInfo, logger); err != nil {
		return fmt.Errorf("checkCommitmentHistAtBlk: %d, %w", blockNum, err)
	}
	return nil
}

func doCheckStateRootByHistory(ctx context.Context, cliCtx *cli.Command, logger log.Logger) error {
	dirs := datadir.New(cliCtx.String(utils.DataDirFlag.Name))
	chainDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer chainDB.Close()
	chainConfig := fromdb.ChainConfig(chainDB)
	cfg := ethconfig.NewSnapCfg(false /*keepBlocks*/, true /*produceE2*/, true /*produceE3*/, chainConfig.ChainName)
	res, clean, err := openSnaps(ctx, cfg, dirs, chainDB, logger)
	blockRetire := res.BlockRetire
	if err != nil {
		return err
	}
	defer clean()
	db := res.TemporalDB
	defer db.Close()
	blockReader, _ := blockRetire.IO()
	from := cliCtx.Uint64("from")
	to := cliCtx.Uint64("to")
	if !cliCtx.IsSet("to") {
		latestBlock, err := stateFilesProgress(ctx, db, blockReader.TxnumReader())
		if err != nil {
			return err
		}
		to = latestBlock + 1 // exclusive upper bound
		logger.Info("[check-commitment-hist-at-blk-range] auto-detected --to", "to", to)
	}
	var seed int64
	if cliCtx.IsSet("seed") {
		seed = cliCtx.Int64("seed")
	} else {
		seed = time.Now().UnixNano()
	}
	sampleRatio := cliCtx.Float64("sample")
	sc, err := integrity.NewSamplerCfg(seed, sampleRatio)
	if err != nil {
		return err
	}
	logger.Info("[check-commitment-hist-at-blk-range] sampling config", "seed", sc.Seed, "sampleRatio", sc.SampleRatio)
	return integrity.CheckCommitmentHistAtBlkRange(ctx, sc, db, blockReader, from, to, logger)
}

func doCheckRCacheRootAtBlk(ctx context.Context, cliCtx *cli.Command, logger log.Logger) error {
	dirs := datadir.New(cliCtx.String(utils.DataDirFlag.Name))
	chainDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer chainDB.Close()
	chainConfig := fromdb.ChainConfig(chainDB)
	cfg := ethconfig.NewSnapCfg(false /*keepBlocks*/, true /*produceE2*/, true /*produceE3*/, chainConfig.ChainName)
	res, clean, err := openSnaps(ctx, cfg, dirs, chainDB, logger)
	if err != nil {
		return err
	}
	defer clean()
	blockRetire := res.BlockRetire
	defer blockRetire.MadvNormal().DisableReadAhead()
	db := res.TemporalDB
	defer db.Debug().EnableReadAhead().DisableReadAhead()
	defer db.Close()
	blockReader, _ := blockRetire.IO()
	blockNum := cliCtx.Uint64("block")
	failFast := cliCtx.Bool("failFast")
	if err := integrity.CheckRCacheRootAtBlk(ctx, db, blockReader, chainConfig, blockNum, failFast, logger); err != nil {
		return fmt.Errorf("checkRCacheRootAtBlk: %d, %w", blockNum, err)
	}
	return nil
}

func doCheckRCacheRootAtBlkRange(ctx context.Context, cliCtx *cli.Command, logger log.Logger) error {
	dirs := datadir.New(cliCtx.String(utils.DataDirFlag.Name))
	chainDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer chainDB.Close()
	chainConfig := fromdb.ChainConfig(chainDB)
	cfg := ethconfig.NewSnapCfg(false /*keepBlocks*/, true /*produceE2*/, true /*produceE3*/, chainConfig.ChainName)
	res, clean, err := openSnaps(ctx, cfg, dirs, chainDB, logger)
	if err != nil {
		return err
	}
	defer clean()
	blockRetire := res.BlockRetire
	defer blockRetire.MadvNormal().DisableReadAhead()
	db := res.TemporalDB
	defer db.Debug().EnableReadAhead().DisableReadAhead()
	defer db.Close()
	blockReader, _ := blockRetire.IO()

	from := cliCtx.Uint64("from")
	to := cliCtx.Uint64("to")
	if !cliCtx.IsSet("to") {
		tx, err := db.BeginTemporalRo(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		rcacheDomainProgress := tx.Debug().DomainProgress(kv.RCacheDomain)
		rcacheTip, ok, err := blockReader.TxnumReader().FindBlockNum(ctx, tx, rcacheDomainProgress)
		tx.Rollback()
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("findBlockNum(%d) not found", rcacheDomainProgress)
		}
		to = rcacheTip + 1 // exclusive upper bound
		logger.Info("[check-rcache-root-at-blk-range] auto-detected --to", "to", to)
	}
	var seed int64
	if cliCtx.IsSet("seed") {
		seed = cliCtx.Int64("seed")
	} else {
		seed = time.Now().UnixNano()
	}
	sampleRatio := cliCtx.Float64("sample")
	sc, err := integrity.NewSamplerCfg(seed, sampleRatio)
	if err != nil {
		return err
	}
	failFast := cliCtx.Bool("failFast")
	logger.Info("[check-rcache-root-at-blk-range] sampling config", "seed", sc.Seed, "sampleRatio", sc.SampleRatio)
	return integrity.CheckRCacheRootAtBlkRange(ctx, sc, db, blockReader, chainConfig, from, to, failFast, logger)
}

func doVerifyState(ctx context.Context, cliCtx *cli.Command, logger log.Logger) error {
	dirs := datadir.New(cliCtx.String(utils.DataDirFlag.Name))

	// Open MDBX without Accede so it creates the DB if needed (memState-only setups have no chaindata).
	limiterB := semaphore.NewWeighted(threadsLimit)
	chainDB := mdbx.New(dbcfg.ChainDB, logger).Path(dirs.Chaindata).RoTxsLimiter(limiterB).MustOpen()
	defer chainDB.Close()

	agg := openAgg(ctx, dirs, chainDB, logger)
	defer agg.Close()
	db, err := temporal.New(chainDB, agg, nil)
	if err != nil {
		return err
	}
	defer db.Debug().EnableReadAhead().DisableReadAhead()
	defer db.Close()
	failFast := cliCtx.Bool("failFast")
	fromStep := cliCtx.Uint64("from-step")
	return integrity.CheckStateVerify(ctx, db, failFast, fromStep, logger)
}

func doVerifyHistory(ctx context.Context, cliCtx *cli.Command, logger log.Logger) error {
	dirs := datadir.New(cliCtx.String(utils.DataDirFlag.Name))

	limiterB := semaphore.NewWeighted(threadsLimit)
	chainDB := mdbx.New(dbcfg.ChainDB, logger).Path(dirs.Chaindata).RoTxsLimiter(limiterB).MustOpen()
	defer chainDB.Close()

	chainConfig := fromdb.ChainConfig(chainDB)

	cfg := ethconfig.NewSnapCfg(false, true, true, chainConfig.ChainName)
	snaps, clean, err := openSnaps(ctx, cfg, dirs, chainDB, logger)
	if err != nil {
		return fmt.Errorf("verify-history: open snaps: %w", err)
	}
	defer clean()

	blockReader := freezeblocks.NewBlockReader(snaps.BlockSnaps)

	db := snaps.TemporalDB
	defer db.Close()

	engine := rulesconfig.CreateRulesEngineBareBones(ctx, chainConfig, logger)

	failFast := cliCtx.Bool("failFast")
	fromStep := cliCtx.Uint64("from-step")
	workers := cliCtx.Int("workers")
	if workers <= 0 {
		workers = max(runtime.NumCPU()/2, 1)
	}

	verifier := verify.NewHistoryVerifier(blockReader, chainConfig, engine, workers, logger)

	// Iterate domain files to find history ranges to verify.
	// We use AccountsDomain files as the canonical list of step ranges,
	// but verify all domains (accounts, storage, code) for each range.
	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stepSize := tx.Debug().StepSize()
	aggTx := state.AggTx(tx)
	files := aggTx.Files(kv.AccountsDomain)

	// Collect file ranges to verify.
	type fileRange struct {
		step       uint64
		startTxNum uint64
		endTxNum   uint64
	}
	var ranges []fileRange
	for _, file := range files {
		if !strings.HasSuffix(file.Fullpath(), ".kv") {
			continue
		}
		startTxNum := file.StartRootNum()
		fileStep := startTxNum / stepSize
		if fileStep < fromStep {
			continue
		}
		// Skip base file — it covers the full history from genesis.
		if startTxNum == 0 {
			continue
		}
		ranges = append(ranges, fileRange{
			step:       fileStep,
			startTxNum: startTxNum,
			endTxNum:   file.EndRootNum(),
		})
	}

	logger.Info("[verify-history] starting verification",
		"files", len(ranges), "workers", workers)

	var integrityErr error
	for _, r := range ranges {
		logger.Info("[verify-history] verifying file range",
			"step", r.step, "startTxNum", r.startTxNum, "endTxNum", r.endTxNum)

		err := verifier(ctx, db, r.startTxNum, r.endTxNum)
		if err != nil {
			if failFast {
				return err
			}
			logger.Warn("[verify-history] file failed", "step", r.step, "err", err)
			integrityErr = err
		}
	}
	return integrityErr
}

func checkIfCaplinSnapshotsPublishable(dirs datadir.Dirs, emptyOk bool) error {
	stateSnapTypes := snapshotsync.MakeCaplinStateSnapshotsTypes(nil)
	caplinSchema := caplinsnapschema.NewCaplinSchema(dirs, 1000, stateSnapTypes)

	//to := int64(-1)
	for _, snapt := range snaptype.CaplinSnapshotTypes {
		_, _, err := CheckFilesForSchema(caplinSchema.Get(snapt.Enum()), CheckFilesParams{
			checkLastFileTo: -1,
			emptyOk:         emptyOk,
			doesntStartAt0:  snapt.Enum() == snaptype.BlobSidecars.Enum(),
		})
		if err != nil {
			return err
		}
		// if empty {
		// 	continue
		// }

		// to = int64(uto)
	}

	to := int64(-1)
	for table := range stateSnapTypes.KeyValueGetters {
		uto, empty, err := CheckFilesForSchema(caplinSchema.GetState(table), CheckFilesParams{
			checkLastFileTo: to,
			emptyOk:         emptyOk,
		})
		if err != nil {
			return err
		}
		if !empty {
			to = int64(uto)
		}
	}

	return nil

}

func checkIfBlockSnapshotsPublishable(snapDir string) error {
	if err := checkNoDuplicateFileVersions(snapDir); err != nil {
		return err
	}

	var sum uint64
	var maxTo uint64
	verMap := map[string]map[string]version.Versions{
		"headers": {
			"seg": snaptype2.Headers.Versions(),
			"idx": snaptype2.Headers.Indexes()[0].Version,
		},
		"transactions": {
			"seg": snaptype2.Transactions.Versions(),
			"idx": snaptype2.Transactions.Indexes()[0].Version,
		},
		"bodies": {
			"seg": snaptype2.Bodies.Versions(),
			"idx": snaptype2.Bodies.Indexes()[0].Version,
		},
		"transactions-to-block": {
			"idx": snaptype2.Transactions.Indexes()[1].Version,
		},
	}
	// Check block sanity
	if err := filepath.WalkDir(snapDir, func(path string, info fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) { //it's ok if some file get removed during walk
				return nil
			}
			return err
		}
		if info.IsDir() {
			return nil
		}

		// Skip CL files
		if !strings.Contains(info.Name(), "headers") || !strings.HasSuffix(info.Name(), ".seg") {
			return nil
		}
		// Do the range check
		res, _, ok := snaptype.ParseFileName(snapDir, info.Name())
		if !ok {
			return nil
		}
		sum += res.To - res.From
		headerSegName := info.Name()
		headerSegVer := res.Version

		if !verMap["headers"]["seg"].Supports(headerSegVer) {
			return fmt.Errorf("expected version %s, filename: %s", verMap["headers"]["seg"].Current.String(), info.Name())
		}
		// check that all files exist
		for _, snapType := range []string{"headers", "transactions", "bodies"} {
			segName := strings.Replace(headerSegName, "headers", snapType, 1)
			segVer := verMap[snapType]["seg"].Current
			segName = strings.Replace(segName, headerSegVer.String(), segVer.String(), 1)
			segNameMasked, err := version.ReplaceVersionWithMask(segName)
			if err != nil {
				return err
			}
			segName, ver, ok, err := version.FindFilesWithVersionsByPattern(filepath.Join(snapDir, segNameMasked))
			if err != nil {
				return fmt.Errorf("finding %s: %w", segNameMasked, err)
			}
			if !ok {
				return fmt.Errorf("missing file-%s", segNameMasked)
			}
			if !verMap[snapType]["seg"].Supports(ver) {
				return fmt.Errorf("expected version %s, filename: %s", verMap[snapType]["seg"].Current.String(), segName)
			}
			// check that the index file exist
			idxName := strings.Replace(segName, ".seg", ".idx", 1)
			idxNameMasked, err := version.ReplaceVersionWithMask(idxName)
			if err != nil {
				return err
			}
			if err := version.CheckIsThereFileWithSupportedVersion(idxNameMasked, verMap[snapType]["idx"].MinSupported); err != nil {
				return fmt.Errorf("index file %s: %w", idxName, err)
			}
			if snapType == "transactions" {
				// check that the tx index file exist
				txIdxName := strings.Replace(segName, "transactions.seg", "transactions-to-block.idx", 1)
				txIdxNameMasked, err := version.ReplaceVersionWithMask(txIdxName)
				if err != nil {
					return err
				}
				if err := version.CheckIsThereFileWithSupportedVersion(txIdxNameMasked, verMap["transactions-to-block"]["idx"].MinSupported); err != nil {
					return fmt.Errorf("index file %s: %w", txIdxName, err)
				}
			}
		}

		maxTo = max(maxTo, res.To)
		return nil
	}); err != nil {
		return err
	}
	if err := doBlockSnapshotsRangeCheck(snapDir, ".seg", "headers"); err != nil {
		return err
	}
	if err := doBlockSnapshotsRangeCheck(snapDir, ".seg", "bodies"); err != nil {
		return err
	}
	if err := doBlockSnapshotsRangeCheck(snapDir, ".seg", "transactions"); err != nil {
		return err
	}
	if err := doBlockSnapshotsRangeCheck(snapDir, ".idx", "headers"); err != nil {
		return err
	}
	if err := doBlockSnapshotsRangeCheck(snapDir, ".idx", "bodies"); err != nil {
		return err
	}
	if err := doBlockSnapshotsRangeCheck(snapDir, ".idx", "transactions"); err != nil {
		return fmt.Errorf("failed to check transactions idx: %w", err)
	}
	if err := doBlockSnapshotsRangeCheck(snapDir, ".idx", "transactions-to-block"); err != nil {
		return fmt.Errorf("failed to check transactions-to-block idx: %w", err)
	}
	if sum != maxTo {
		return fmt.Errorf("sum %d != maxTo %d", sum, maxTo)
	}
	// Iterate over all fies in snapDir
	return nil
}

func checkIfStateSnapshotsPublishable(dirs datadir.Dirs, chainDB kv.RoDB) error {
	// Read feature flags from DB
	if chainDB == nil {
		chainDB = dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
		defer chainDB.Close()
	}

	var persistReceiptCache, commitmentHistory bool
	if err := chainDB.View(context.Background(), func(tx kv.Tx) error {
		var err error
		persistReceiptCache, err = kvcfg.PersistReceipts.Enabled(tx)
		if err != nil {
			return fmt.Errorf("failed to read PersistReceipts config: %w", err)
		}
		commitmentHistory, _, err = rawdb.ReadDBCommitmentHistoryEnabled(tx)
		if err != nil {
			return fmt.Errorf("failed to read CommitmentHistory config: %w", err)
		}
		return nil
	}); err != nil {
		return err
	}
	if !persistReceiptCache {
		log.Warn("[integrity] This installation doesn't persist receipts cache; ignoring .rcache checks")
	}
	if !commitmentHistory {
		log.Warn("[integrity] This installation doesn't persist commitment history; ignoring commitment history checks")
	}

	return checkStateSnapshotFiles(dirs, persistReceiptCache, commitmentHistory)
}

var (
	ErrSnapParseFilename   = errors.New("unparseable snapshot filename")
	ErrSnapNoAccountFiles  = errors.New("no account snapshot files found")
	ErrSnapGapAtStart      = errors.New("gap at start of snapshot range")
	ErrSnapOverlap         = errors.New("overlapping snapshot ranges")
	ErrSnapGap             = errors.New("gap in snapshot ranges")
	ErrSnapMissingFile     = errors.New("missing snapshot file")
	ErrSnapMaxStepMismatch = errors.New("max step mismatch across directories")

	ErrSnapDuplicateVersions = errors.New("same snapshot range published under multiple versions")
)

// checkNoDuplicateFileVersions rejects publishing the same file twice under different
// versions (e.g. v1.0-code.0-32.vi next to v1.1-code.0-32.vi): readers pick the highest
// version, so the lower one is dead weight in the torrent and its hash mapping is ambiguous.
// Subdirectories are skipped, so callers pass each snapshot directory they own.
func checkNoDuplicateFileVersions(dirPaths ...string) error {
	for _, dirPath := range dirPaths {
		groups, err := version.GroupByMaskedName(filepath.Join(dirPath, "*"))
		if err != nil {
			return err
		}
		for _, g := range groups {
			if len(g) < 2 {
				continue
			}
			if !snaptype.IsSeedableExtension(g[0].Name) && !strings.HasSuffix(g[0].Name, ".torrent") {
				continue // not an erigon snapshot file
			}
			return fmt.Errorf("%w: %s and %s in %s", ErrSnapDuplicateVersions, g[0].Name, g[1].Name, dirPath)
		}
	}
	return nil
}

func checkStateSnapshotFiles(dirs datadir.Dirs, persistReceiptCache, commitmentHistory bool) error {
	if err := checkNoDuplicateFileVersions(dirs.SnapDomain, dirs.SnapHistory, dirs.SnapIdx, dirs.SnapAccessors); err != nil {
		return err
	}

	var maxStepDomain uint64 // across all files in SnapDomain
	var accFiles []snaptype.FileInfo

	if err := filepath.WalkDir(dirs.SnapDomain, func(path string, info fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) { //it's ok if some file get removed during walk
				return nil
			}
			return err
		}
		if info.IsDir() {
			return nil
		}
		if filepath.Ext(info.Name()) == ".tmp" {
			return nil
		}

		res, _, ok := snaptype.ParseFileName(dirs.SnapDomain, info.Name())
		if !ok {
			return fmt.Errorf("%w: %s", ErrSnapParseFilename, info.Name())
		}
		maxStepDomain = max(maxStepDomain, res.To)

		if !strings.HasSuffix(info.Name(), ".kv") || !strings.Contains(info.Name(), "accounts") {
			return nil
		}

		accFiles = append(accFiles, res)
		return nil
	}); err != nil {
		return err
	}

	slices.SortFunc(accFiles, func(a, b snaptype.FileInfo) int {
		if a.From != b.From {
			return cmp.Compare(a.From, b.From)
		}
		return cmp.Compare(a.To, b.To)
	})
	if len(accFiles) == 0 {
		return fmt.Errorf("%w (.kv) in %s", ErrSnapNoAccountFiles, dirs.SnapDomain)
	}
	if accFiles[0].From != 0 {
		return fmt.Errorf("%w: state snaps start at (%d-%d), snaptype: accounts", ErrSnapGapAtStart, accFiles[0].From, accFiles[0].To)
	}

	prevFrom, prevTo := accFiles[0].From, accFiles[0].To
	for i := 1; i < len(accFiles); i++ {
		res := accFiles[i]
		if prevFrom == res.From {
			return fmt.Errorf("%w: %s possibly overlapped by %s (maybe run remove_overlaps)", ErrSnapOverlap, accFiles[i-1].Path, res.Path)
		}
		if res.From < prevTo {
			return fmt.Errorf("%w: between %s and %s", ErrSnapOverlap, res.Path, accFiles[i-1].Path)
		}
		if res.From > prevTo {
			return fmt.Errorf("%w: between %s and %s", ErrSnapGap, accFiles[i-1].Path, res.Path)
		}
		prevFrom, prevTo = res.From, res.To
	}

	for i := range accFiles {
		res := &accFiles[i]
		// do a range check over all snapshots types (sanitizes domain and history folder)
		accName, err := version.ReplaceVersionWithMask(res.Name())
		if err != nil {
			return fmt.Errorf("%w: failed to replace version in %s: %w", ErrSnapParseFilename, res.Name(), err)
		}
		for snapType := range kv.DomainLen {
			// skip rcache check if this datadir doesn't produce it
			if snapType == kv.RCacheDomain && !persistReceiptCache {
				continue
			}

			schemaVersionMinSup := statecfg.Schema.GetDomainCfg(snapType).GetVersions().Domain.DataKV.MinSupported
			expectedFileName := strings.Replace(accName, "accounts", snapType.String(), 1)
			if err = version.CheckIsThereFileWithSupportedVersion(filepath.Join(dirs.SnapDomain, expectedFileName), schemaVersionMinSup); err != nil {
				return fmt.Errorf("%w: %s at %s: %w", ErrSnapMissingFile, expectedFileName, filepath.Join(dirs.SnapDomain, expectedFileName), err)
			}

			// check that the index file exist
			if statecfg.Schema.GetDomainCfg(snapType).Accessors.Has(statecfg.AccessorBTree) {
				schemaVersionMinSup = statecfg.Schema.GetDomainCfg(snapType).GetVersions().Domain.AccessorBT.MinSupported
				fileName := strings.Replace(expectedFileName, ".kv", ".bt", 1)
				err := version.CheckIsThereFileWithSupportedVersion(filepath.Join(dirs.SnapDomain, fileName), schemaVersionMinSup)
				if err != nil {
					return fmt.Errorf("%w: %s at %s: %w", ErrSnapMissingFile, expectedFileName, filepath.Join(dirs.SnapDomain, fileName), err)
				}
			}
			if statecfg.Schema.GetDomainCfg(snapType).Accessors.Has(statecfg.AccessorExistence) {
				schemaVersionMinSup = statecfg.Schema.GetDomainCfg(snapType).GetVersions().Domain.AccessorKVEI.MinSupported
				fileName := strings.Replace(expectedFileName, ".kv", ".kvei", 1)
				err := version.CheckIsThereFileWithSupportedVersion(filepath.Join(dirs.SnapDomain, fileName), schemaVersionMinSup)
				if err != nil {
					return fmt.Errorf("%w: %s at %s: %w", ErrSnapMissingFile, expectedFileName, filepath.Join(dirs.SnapDomain, fileName), err)
				}
			}
			if statecfg.Schema.GetDomainCfg(snapType).Accessors.Has(statecfg.AccessorHashMap) {
				schemaVersionMinSup = statecfg.Schema.GetDomainCfg(snapType).GetVersions().Domain.AccessorKVI.MinSupported
				fileName := strings.Replace(expectedFileName, ".kv", ".kvi", 1)
				err := version.CheckIsThereFileWithSupportedVersion(filepath.Join(dirs.SnapDomain, fileName), schemaVersionMinSup)
				if err != nil {
					return fmt.Errorf("%w: %s at %s: %w", ErrSnapMissingFile, expectedFileName, filepath.Join(dirs.SnapDomain, fileName), err)
				}
			}
		}
	}

	if maxStepDomain != accFiles[len(accFiles)-1].To {
		return fmt.Errorf("%w: accounts domain max step (=%d) differs from SnapDomain files max step (=%d)", ErrSnapMaxStepMismatch, accFiles[len(accFiles)-1].To, maxStepDomain)
	}

	var maxStepII uint64 // across all files in SnapIdx
	accFiles = accFiles[:0]

	if err := filepath.WalkDir(dirs.SnapIdx, func(path string, info fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) { //it's ok if some file get removed during walk
				return nil
			}
			return err
		}
		if info.IsDir() {
			return nil
		}
		if filepath.Ext(info.Name()) == ".tmp" {
			return nil
		}

		res, _, ok := snaptype.ParseFileName(dirs.SnapIdx, info.Name())
		if !ok {
			return fmt.Errorf("%w: %s", ErrSnapParseFilename, info.Name())
		}

		maxStepII = max(maxStepII, res.To)

		if !strings.HasSuffix(info.Name(), ".ef") || !strings.Contains(info.Name(), "accounts") {
			return nil
		}

		accFiles = append(accFiles, res)

		return nil
	}); err != nil {
		return err
	}

	slices.SortFunc(accFiles, func(a, b snaptype.FileInfo) int {
		if a.From != b.From {
			return cmp.Compare(a.From, b.From)
		}
		return cmp.Compare(a.To, b.To)
	})
	if len(accFiles) == 0 {
		return fmt.Errorf("%w (.ef) in %s", ErrSnapNoAccountFiles, dirs.SnapIdx)
	}
	if accFiles[0].From != 0 {
		return fmt.Errorf("%w: state ef snaps start at (%d-%d), snaptype: accounts", ErrSnapGapAtStart, accFiles[0].From, accFiles[0].To)
	}

	prevFrom, prevTo = accFiles[0].From, accFiles[0].To
	for i := 1; i < len(accFiles); i++ {
		res := accFiles[i]
		if prevFrom == res.From {
			return fmt.Errorf("%w: %s possibly overlapped by %s (maybe run remove_overlaps)", ErrSnapOverlap, accFiles[i-1].Path, res.Path)
		}
		if res.From < prevTo {
			return fmt.Errorf("%w: between %s and %s", ErrSnapOverlap, res.Path, accFiles[i-1].Path)
		}
		if res.From > prevTo {
			return fmt.Errorf("%w: between %s and %s", ErrSnapGap, accFiles[i-1].Path, res.Path)
		}

		prevFrom, prevTo = res.From, res.To
	}

	viTypes := []string{"accounts", "storage", "code", "receipt"}
	iiTypes := []string{"accounts", "storage", "code", "receipt", "logtopics", "logaddrs", "tracesfrom", "tracesto"}
	if persistReceiptCache {
		viTypes = append(viTypes, "rcache")
		iiTypes = append(iiTypes, "rcache")
	}
	if commitmentHistory {
		viTypes = append(viTypes, "commitment")
		iiTypes = append(iiTypes, "commitment")
	}
	for i := range accFiles {
		res := &accFiles[i]
		accName, err := version.ReplaceVersionWithMask(res.Name())
		if err != nil {
			return fmt.Errorf("%w: failed to replace version in %s: %w", ErrSnapParseFilename, res.Name(), err)
		}
		// do a range check over all snapshots types (sanitizes domain and history folder)
		for _, snapType := range iiTypes {
			versioned, err := statecfg.Schema.GetVersioned(snapType)
			if err != nil {
				return err
			}

			schemaVersionMinSup := versioned.GetVersions().II.DataEF.MinSupported
			expectedFileName := strings.Replace(accName, "accounts", snapType, 1)
			if err = version.CheckIsThereFileWithSupportedVersion(filepath.Join(dirs.SnapIdx, expectedFileName), schemaVersionMinSup); err != nil {
				return fmt.Errorf("%w: %s at %s: %w", ErrSnapMissingFile, expectedFileName, filepath.Join(dirs.SnapIdx, expectedFileName), err)
			}
			// Check accessors
			schemaVersionMinSup = versioned.GetVersions().II.AccessorEFI.MinSupported
			fileName := strings.Replace(expectedFileName, ".ef", ".efi", 1)
			if err = version.CheckIsThereFileWithSupportedVersion(filepath.Join(dirs.SnapAccessors, fileName), schemaVersionMinSup); err != nil {
				return fmt.Errorf("%w: %s at %s: %w", ErrSnapMissingFile, fileName, filepath.Join(dirs.SnapAccessors, fileName), err)
			}
			if !slices.Contains(viTypes, snapType) {
				continue
			}
			schemaVersionMinSup = versioned.GetVersions().Hist.AccessorVI.MinSupported
			fileName = strings.Replace(expectedFileName, ".ef", ".vi", 1)
			if err = version.CheckIsThereFileWithSupportedVersion(filepath.Join(dirs.SnapAccessors, fileName), schemaVersionMinSup); err != nil {
				return fmt.Errorf("%w: %s at %s: %w", ErrSnapMissingFile, fileName, filepath.Join(dirs.SnapAccessors, fileName), err)
			}
			schemaVersionMinSup = versioned.GetVersions().Hist.DataV.MinSupported
			// check that .v
			fileName = strings.Replace(expectedFileName, ".ef", ".v", 1)
			if err = version.CheckIsThereFileWithSupportedVersion(filepath.Join(dirs.SnapHistory, fileName), schemaVersionMinSup); err != nil {
				return fmt.Errorf("%w: %s at %s: %w", ErrSnapMissingFile, fileName, filepath.Join(dirs.SnapHistory, fileName), err)
			}
		}
	}

	if maxStepDomain != accFiles[len(accFiles)-1].To {
		return fmt.Errorf("%w: accounts domain max step (=%d) differs from SnapIdx files max step (=%d)", ErrSnapMaxStepMismatch, accFiles[len(accFiles)-1].To, maxStepDomain)
	}
	return nil
}

func doBlockSnapshotsRangeCheck(snapDir string, suffix string, snapType string) error {
	type interval struct {
		from  uint64
		to    uint64
		fName string
	}

	intervals := []interval{}
	if err := filepath.WalkDir(snapDir, func(path string, info fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) { //it's ok if some file get removed during walk
				return nil
			}
			return err
		}
		if info.IsDir() {
			return nil
		}
		if !strings.HasSuffix(info.Name(), suffix) || !strings.Contains(info.Name(), snapType+".") {
			return nil
		}
		res, _, ok := snaptype.ParseFileName(snapDir, info.Name())
		if !ok {
			return nil
		}
		intervals = append(intervals, interval{from: res.From, to: res.To, fName: info.Name()})
		return nil
	}); err != nil {
		return err
	}
	slices.SortFunc(intervals, func(a, b interval) int {
		return cmp.Compare(a.from, b.from)
	})
	if len(intervals) == 0 {
		return fmt.Errorf("no snapshot files found in %s for type: %s", snapDir, snapType)
	}
	if intervals[0].from != 0 {
		return fmt.Errorf("gap at start: snapshots start at (%d-%d). snaptype: %s. files: %s", intervals[0].from, intervals[0].to, snapType, intervals[0].fName)
	}
	// Check that there are no overlaps
	for i := 1; i < len(intervals); i++ {
		if intervals[i].from < intervals[i-1].to {
			return fmt.Errorf("overlap between (%d-%d) and (%d-%d). snaptype: %s. files: %s %s", intervals[i-1].from, intervals[i-1].to, intervals[i].from, intervals[i].to, snapType, intervals[i-1].fName, intervals[i].fName)
		}
	}
	// Check that there are no gaps
	for i := 1; i < len(intervals); i++ {
		if intervals[i].from != intervals[i-1].to {
			return fmt.Errorf("gap between (%d-%d) and (%d-%d). snaptype: %s. files: %s %s", intervals[i-1].from, intervals[i-1].to, intervals[i].from, intervals[i].to, snapType, intervals[i-1].fName, intervals[i].fName)
		}
	}

	return nil

}

func doPublishable(dat datadir.Dirs, chainDB kv.RoDB) error {
	// Check block snapshots sanity
	if err := checkIfBlockSnapshotsPublishable(dat.Snap); err != nil {
		return err
	}
	// Iterate over all fies in dat.Snap
	if err := checkIfStateSnapshotsPublishable(dat, chainDB); err != nil {
		return err
	}
	if err := checkIfCaplinSnapshotsPublishable(dat, true); err != nil {
		return err
	}
	// check if salt-state.txt and salt-blocks.txt exist
	exists, err := dir2.FileExist(filepath.Join(dat.Snap, "salt-state.txt"))
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("missing file %s", filepath.Join(dat.Snap, "salt-state.txt"))
	}

	exists, err = dir2.FileExist(filepath.Join(dat.Snap, "salt-blocks.txt"))
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("missing file %s", filepath.Join(dat.Snap, "salt-blocks.txt"))
	}
	log.Info("All snapshots are publishable")
	return nil
}

func doClearIndexing(ctx context.Context, cliCtx *cli.Command) error {
	dat, l, err := datadir.New(cliCtx.String(utils.DataDirFlag.Name)).MustFlock()
	if err != nil {
		return err
	}
	defer unlockDatadir(log.Root(), l)
	accessorsDir := dat.SnapAccessors
	domainDir := dat.SnapDomain
	snapDir := dat.Snap

	// Delete accessorsDir
	if err := dir2.RemoveAll(accessorsDir); err != nil {
		return fmt.Errorf("failed to delete accessorsDir: %w", err)
	}

	// Delete all files in domainDir with extensions .bt and .bt.torrent
	if err := deleteFilesWithExtensions(domainDir, []string{".bt", ".bt.torrent", ".kvei", ".kvei.torrent", ".kvi", ".kvi.torrent"}); err != nil {
		return fmt.Errorf("failed to delete files in domainDir: %w", err)
	}

	// Delete all files in snapDir with extensions .idx and .idx.torrent
	if err := deleteFilesWithExtensions(snapDir, []string{".idx", ".idx.torrent"}); err != nil {
		return fmt.Errorf("failed to delete files in snapDir: %w", err)
	}

	// remove salt-state.txt and salt-blocks.txt
	for _, name := range []string{"salt-state.txt", "salt-state.txt.torrent", "salt-blocks.txt", "salt-blocks.txt.torrent"} {
		if err := dir2.RemoveFile(filepath.Join(snapDir, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("failed to remove %s: %w", name, err)
		}
	}

	return nil
}

func deleteFilesWithExtensions(dir string, extensions []string) error {
	return filepath.WalkDir(dir, func(path string, info fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) { //it's ok if some file get removed during walk
				return nil
			}
			return err
		}
		if info.IsDir() {
			return nil
		}

		// Check file extensions and delete matching files
		for _, ext := range extensions {
			if strings.HasSuffix(info.Name(), ext) {
				if err := dir2.RemoveFile(path); err != nil {
					return err
				}
			}
		}

		return nil
	})
}

func doBlkTxNum(ctx context.Context, cliCtx *cli.Command) error {
	logger := log.Root()
	defer logger.Info("Done")

	dirs := datadir.New(cliCtx.String(utils.DataDirFlag.Name))
	blkNumber := cliCtx.Int64("block")
	txNum := cliCtx.Int64("txnum")

	if blkNumber < 0 && txNum < 0 {
		return errors.New("provide atleast one positive value -- either block or txnum")
	}
	if blkNumber >= 0 && txNum >= 0 {
		return errors.New("both block and txnum can't be provided")
	}

	chainDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer chainDB.Close()
	chainConfig := fromdb.ChainConfig(chainDB)
	cfg := ethconfig.NewSnapCfg(false, true, true, chainConfig.ChainName)

	res, clean, err := openSnaps(ctx, cfg, dirs, chainDB, logger)
	br := res.BlockRetire
	if err != nil {
		return err
	}
	defer clean()

	db := res.TemporalDB
	defer db.Close()

	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	reader, _ := br.IO()
	txNumReader := reader.TxnumReader()

	if blkNumber >= 0 {
		min, err := txNumReader.Min(ctx, tx, uint64(blkNumber))
		if err != nil {
			return err
		}
		max, err := txNumReader.Max(ctx, tx, uint64(blkNumber))
		if err != nil {
			return err
		}
		stepSize := tx.Debug().StepSize()
		minStep := min / stepSize
		maxStep := max / stepSize
		logger.Info("out", "block", blkNumber, "min_txnum", min, "max_txnum", max, "min_step", minStep, "max_step", maxStep)
	} else {
		blk, ok, err := txNumReader.FindBlockNum(ctx, tx, uint64(txNum))
		if err != nil {
			return err
		}
		if !ok {
			blk2, txNum2, err := txNumReader.Last(tx)
			if err != nil {
				return err
			}
			logger.Info("didn't find block for txNum", "txNum", txNum, "maxBlock", blk2, "maxTxNum", txNum2)
		}
		logger.Info("out", "txNum", txNum, "block", blk)
	}
	return nil
}

func doDiff(ctx context.Context, cliCtx *cli.Command) error {
	log.Info("starting")
	defer log.Info("Done")
	srcF, dstF := cliCtx.String("src"), cliCtx.String("dst")
	src, err := seg.NewDecompressor(srcF)
	if err != nil {
		return err
	}
	defer src.Close()
	dst, err := seg.NewDecompressor(dstF)
	if err != nil {
		return err
	}
	defer dst.Close()

	defer src.MadvSequential().DisableReadAhead()
	defer dst.MadvSequential().DisableReadAhead()

	i := 0
	srcG, dstG := src.MakeGetter(), dst.MakeGetter()
	var srcBuf, dstBuf []byte
	for srcG.HasNext() {
		i++
		srcBuf, _ = srcG.Next(srcBuf[:0])
		dstBuf, _ = dstG.Next(dstBuf[:0])

		if !bytes.Equal(srcBuf, dstBuf) {
			log.Error(fmt.Sprintf("found difference: %d, %x, %x\n", i, srcBuf, dstBuf))
			return nil
		}
	}
	return nil
}

func doMeta(ctx context.Context, cliCtx *cli.Command) error {
	args := cliCtx.Args()
	if args.Len() < 1 {
		return errors.New("expecting file path as a first argument")
	}
	fname := args.First()
	if strings.HasSuffix(fname, ".seg") || strings.HasSuffix(fname, ".kv") || strings.HasSuffix(fname, ".v") || strings.HasSuffix(fname, ".ef") {
		src, err := seg.NewDecompressor(fname)
		if err != nil {
			panic(err)
		}
		defer src.Close()
		var keysSize, valsSize datasize.ByteSize
		g := src.MakeGetter()
		for g.HasNext() {
			k, _ := g.Next(nil)
			keysSize += datasize.ByteSize(len(k))
			if g.HasNext() {
				v, _ := g.Next(nil)
				valsSize += datasize.ByteSize(len(v))
			}
		}
		log.Info("meta", "count", src.Count(), "size", datasize.ByteSize(src.Size()).HR(), "keys_size", keysSize.HR(), "vals_size", valsSize.HR(), "serialized_dict", datasize.ByteSize(src.SerializedDictSize()).HR(), "dict_words", src.DictWords(), "name", src.FileName(), "detected_compression_type", seg.DetectCompressType(src.MakeGetter()))
	} else if before, ok := strings.CutSuffix(fname, ".bt"); ok {
		kvFPath := before + ".kv"
		src, err := seg.NewDecompressor(kvFPath)
		if err != nil {
			panic(err)
		}
		defer src.Close()
		bt, err := btindex.OpenBtreeIndexWithDecompressor(fname, seg.NewReader(src.MakeGetter(), seg.CompressNone))
		if err != nil {
			return err
		}
		defer bt.Close()

		distances, err := bt.Distances()
		if err != nil {
			return err
		}
		for i := range distances {
			distances[i] /= 100_000
		}
		for i := range distances {
			if distances[i] == 0 {
				delete(distances, i)
			}
		}

		log.Info("meta", "distances(*100K)", fmt.Sprintf("%v", distances))
	} else if strings.HasSuffix(fname, ".kvi") || strings.HasSuffix(fname, ".idx") || strings.HasSuffix(fname, ".efi") || strings.HasSuffix(fname, ".vi") {
		idx, err := recsplit.OpenIndex(fname)
		if err != nil {
			panic(err)
		}
		defer idx.Close()
		total, offsets, ef, golombRice, existence, layer1 := idx.Sizes()
		log.Info("meta", "sz_total", total.HR(), "sz_offsets", offsets.HR(), "sz_double_ef", ef.HR(), "sz_golombRice", golombRice.HR(), "sz_existence", existence.HR(), "sz_l1", layer1.HR(), "keys_count", idx.KeyCount(), "leaf_size", idx.LeafSize(), "bucket_size", idx.BucketSize(), "enums", idx.Enums())
	}
	return nil
}

func doDecompressSpeed(ctx context.Context, cliCtx *cli.Command) error {
	logger := log.Root()
	args := cliCtx.Args()
	if args.Len() < 1 {
		return errors.New("expecting file path as a first argument")
	}
	f := args.First()

	decompressor, err := seg.NewDecompressor(f)
	if err != nil {
		return err
	}
	defer decompressor.Close()
	func() {
		//defer decompressor.MadvSequential().DisableReadAhead()

		t := time.Now()
		view, err := decompressor.OpenSequentialView()
		if err != nil {
			panic(err)
		}
		defer view.Close()
		g := view.MakeGetter()
		buf := make([]byte, 0, 16*etl.BufIOSize)
		for g.HasNext() {
			buf, _ = g.Next(buf[:0])
		}
		logger.Info("decompress speed", "took", time.Since(t))
	}()
	func() {
		//defer decompressor.MadvSequential().DisableReadAhead()

		t := time.Now()
		view, err := decompressor.OpenSequentialView()
		if err != nil {
			panic(err)
		}
		defer view.Close()
		g := view.MakeGetter()
		for g.HasNext() {
			_, _ = g.Skip()
		}
		log.Info("decompress skip speed", "took", time.Since(t))
	}()
	return nil
}

// removeAccessorsForRebuild deletes all accessor/index files so the subsequent
// BuildMissed* passes regenerate them from the data files (.seg/.kv/.v/.ef).
func removeAccessorsForRebuild(dirs datadir.Dirs, logger log.Logger) error {
	targets := []struct {
		dir  string
		exts []string
	}{
		{dirs.Snap, []string{".idx"}},
		{dirs.SnapCaplin, []string{".idx"}},
		{dirs.SnapAccessors, []string{".vi", ".efi"}},
		{dirs.SnapDomain, []string{".kvi", ".bt", ".kvei"}},
	}
	remove := func(fPath string) error {
		if err := dir2.RemoveFile(fPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("rebuild: remove %s: %w", fPath, err)
		}
		logger.Info("[rebuild] removed accessor", "file", filepath.Base(fPath))
		return nil
	}
	for _, t := range targets {
		files, err := dir2.ListFiles(t.dir, t.exts...)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}
		for _, fPath := range files {
			if err := remove(fPath); err != nil {
				return err
			}
		}
		torrents, err := dir2.ListFiles(t.dir, ".torrent")
		if err != nil {
			return err
		}
		for _, fPath := range torrents {
			base := strings.TrimSuffix(fPath, ".torrent")
			if !slices.ContainsFunc(t.exts, func(ext string) bool { return strings.HasSuffix(base, ext) }) {
				continue
			}
			if err := remove(fPath); err != nil {
				return err
			}
		}
	}
	return nil
}

func doIndicesCommand(ctx context.Context, cliCtx *cli.Command, dirs datadir.Dirs) error {
	logger := log.Root()
	defer logger.Info("Done")

	rebuild := cliCtx.Bool(SnapshotRebuildFlag.Name)
	chainDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer chainDB.Close()

	if rebuild {
		if err := removeAccessorsForRebuild(dirs, logger); err != nil {
			return err
		}
	}

	if err := freezeblocks.RemoveIncompatibleIndices(dirs); err != nil {
		return err
	}

	chainConfig := fromdb.ChainConfig(chainDB)
	cfg := ethconfig.NewSnapCfg(false, true, true, chainConfig.ChainName)

	res, clean, err := openSnaps(ctx, cfg, dirs, chainDB, logger)
	caplinSnaps, caplinStateSnaps, br, agg := res.CaplinSnaps, res.CaplinStateSnaps, res.BlockRetire, res.Aggregator
	if err != nil {
		return err
	}
	defer clean()
	agg.PresetOfflineMerge()

	if err := caplinStateSnaps.BuildMissingIndices(ctx, logger); err != nil {
		return err
	}
	if err := br.BuildMissedIndicesIfNeed(ctx, "Indexing", nil); err != nil {
		return err
	}
	if err := caplinSnaps.BuildMissingIndices(ctx, logger); err != nil {
		return err
	}

	temporalDb := res.TemporalDB

	err = temporalDb.BuildMissedAccessors(ctx, estimate.IndexSnapshot.Workers())
	if err != nil {
		return err
	}

	return nil
}
func doLS(ctx context.Context, cliCtx *cli.Command, dirs datadir.Dirs) error {
	return lsDatadir(ctx, dirs, log.Root())
}

func lsDatadir(ctx context.Context, dirs datadir.Dirs, logger log.Logger) error {
	defer logger.Info("Done")

	chainDB, chainName := tryOpenChaindata(ctx, dirs, logger)
	if chainDB != nil {
		defer chainDB.Close()
	}

	cfg := ethconfig.NewSnapCfg(false, true, true, chainName)

	blockSnaps := blocksnapshots.NewRoSnapshots(cfg, dirs.Snap, logger)
	if err := blockSnaps.OpenFolder(); err != nil {
		return err
	}
	defer blockSnaps.Close()
	blockSnaps.Ls()

	if agg, err := tryOpenAgg(ctx, dirs, chainDB, logger); err == nil {
		defer agg.Close()
		agg.LS()
	} else {
		logger.Info("state aggregator unavailable, skipping", "reason", err)
	}

	if chainName != "" {
		if _, beaconConfig, _, err := clparams.GetConfigsByNetworkName(chainName); err == nil {
			caplinSnaps := freezeblocks.NewCaplinSnapshots(cfg, beaconConfig, dirs, logger)
			if err := caplinSnaps.OpenFolder(); err == nil {
				defer caplinSnaps.Close()
				caplinSnaps.LS()
			}
		}
	}

	return nil
}

func tryOpenChaindata(ctx context.Context, dirs datadir.Dirs, logger log.Logger) (kv.RwDB, string) {
	if _, err := os.Stat(dirs.Chaindata); err != nil {
		logger.Info("chaindata unavailable, using filesystem-only listing", "reason", err)
		return nil, ""
	}
	db, err := dbCfg(dbcfg.ChainDB, dirs.Chaindata).Open(ctx)
	if err != nil {
		logger.Info("chaindata unavailable, using filesystem-only listing", "reason", err)
		return nil, ""
	}
	return db, fromdb.ChainConfig(db).ChainName
}

type OpenSnapsResult struct {
	BlockSnaps       *blocksnapshots.RoSnapshots
	CaplinSnaps      *freezeblocks.CaplinSnapshots
	CaplinStateSnaps *snapshotsync.CaplinStateSnapshots
	CaplinIndexDB    kv.RwDB
	BeaconConfig     *clparams.BeaconChainConfig
	BlockRetire      *freezeblocks.BlockRetire
	Aggregator       *state.Aggregator
	// TemporalDB wraps the caller's chainDB with BlockSnaps, so its txs pin a
	// block-files view. Block reads panic on a tx from the bare chainDB.
	TemporalDB *temporal.DB
}

func openSnaps(ctx context.Context, cfg ethconfig.BlocksFreezing, dirs datadir.Dirs, chainDB kv.RwDB, logger log.Logger) (
	res OpenSnapsResult,
	clean func(),
	err error,
) {
	defer func() {
		if err != nil && res.CaplinIndexDB != nil {
			res.CaplinIndexDB.Close()
		}
	}()
	if _, err = features.EnableSyncCfg(chainDB, ethconfig.Sync{}); err != nil {
		return
	}

	chainConfig := fromdb.ChainConfig(chainDB)

	// Most commands here run without the datadir lock, possibly beside a node, so they must not convert.
	var unconverted bool
	if unconverted, err = freezeblocks.EpochMigrationPending(ctx, chainDB, dirs, chainConfig); err != nil {
		return
	}
	if unconverted {
		err = fmt.Errorf("datadir %s has block segments still to convert to epoch: start erigon once (or run `erigon seg retire --datadir=%s`) to convert them",
			dirs.DataDir, dirs.DataDir)
		return
	}

	res.BlockSnaps = blocksnapshots.NewRoSnapshots(cfg, dirs.Snap, logger)
	if err = res.BlockSnaps.OpenFolder(); err != nil {
		return
	}
	res.BlockSnaps.LogStat("block")

	var beaconConfig *clparams.BeaconChainConfig
	_, beaconConfig, _, err = clparams.GetConfigsByNetworkName(chainConfig.ChainName)
	if err == nil {
		res.BeaconConfig = beaconConfig
		res.CaplinSnaps = freezeblocks.NewCaplinSnapshots(cfg, beaconConfig, dirs, logger)
		if err = res.CaplinSnaps.OpenFolder(); err != nil {
			return
		}
		res.CaplinSnaps.LogStat("caplin")

		indexDB, err := caplin1.OpenCaplinIndexDb(ctx, dirs.CaplinIndexing)
		if err != nil {
			return res, nil, err
		}
		res.CaplinIndexDB = indexDB

		snTypes := snapshotsync.MakeCaplinStateSnapshotsTypes(indexDB)
		blkFreezeCfg := ethconfig.BlocksFreezing{ChainName: beaconConfig.ConfigName}
		res.CaplinStateSnaps = snapshotsync.NewCaplinStateSnapshots(blkFreezeCfg, beaconConfig, dirs, snTypes, logger)
		if err := res.CaplinStateSnaps.OpenFolder(); err != nil {
			return res, nil, err
		}
		res.CaplinStateSnaps.LogStat("caplin-state")
	}

	blockReader := freezeblocks.NewBlockReader(res.BlockSnaps)
	blockWriter := blockio.NewBlockWriter()
	blockSnapBuildSema := semaphore.NewWeighted(int64(dbg.BuildSnapshotAllowance))

	res.Aggregator = openAgg(ctx, dirs, chainDB, logger)
	res.Aggregator.SetSnapshotBuildSema(blockSnapBuildSema)

	res.TemporalDB, err = temporal.New(chainDB, res.Aggregator, res.BlockSnaps)
	if err != nil {
		return
	}
	res.BlockRetire = freezeblocks.NewBlockRetire(ctx, estimate.CompressSnapshot.Workers(), dirs, blockReader, blockWriter, res.TemporalDB, chainConfig, &ethconfig.Defaults, nil, blockSnapBuildSema, logger)

	clean = func() {
		if res.CaplinIndexDB != nil {
			defer res.CaplinIndexDB.Close()
		}
		defer res.BlockSnaps.Close()
		defer res.CaplinSnaps.Close()
		defer res.CaplinStateSnaps.Close()
		defer res.Aggregator.Close()
		defer res.BlockRetire.Close() // LIFO: drain the retire before agg/snaps close
	}
	err = res.TemporalDB.View(ctx, func(tx kv.Tx) error {
		ac := res.Aggregator.BeginFilesRo()
		defer ac.Close()
		stats.LogStats(ac, tx, logger, func(endTxNumMinimax uint64) (uint64, error) {
			return findBlockNumByTxNum(ctx, tx, blockReader.TxnumReader(), endTxNumMinimax)
		})
		return nil
	})
	if err != nil {
		return
	}

	return
}

func doUncompress(ctx context.Context, cliCtx *cli.Command) error {
	_, l, err := datadir.New(cliCtx.String(utils.DataDirFlag.Name)).MustFlock()
	if err != nil {
		return err
	}
	defer unlockDatadir(log.Root(), l)
	args := cliCtx.Args()
	if args.Len() < 1 {
		return errors.New("expecting file path as a first argument")
	}

	decompressor, err := seg.NewDecompressor(args.First())
	if err != nil {
		return err
	}
	defer decompressor.Close()
	defer decompressor.MadvSequential().DisableReadAhead()

	src, cleanup := seg.Decompressor2bufio(decompressor)
	defer cleanup()

	wr := bufio.NewWriterSize(os.Stdout, int(128*datasize.MB))
	defer wr.Flush()
	_, err = io.Copy(wr, src)
	return err
}

func doCompress(ctx context.Context, cliCtx *cli.Command) error {
	defer func() {
		var m runtime.MemStats
		dbg.ReadMemStats(&m)
		log.Info("done", "alloc", common.ByteCount(m.Alloc), "sys", common.ByteCount(m.Sys))
	}()

	dirs, lck, err := datadir.New(cliCtx.String(utils.DataDirFlag.Name)).MustFlock()
	if err != nil {
		return err
	}
	defer unlockDatadir(log.Root(), lck)

	logger := log.Root()

	args := cliCtx.Args()
	if args.Len() < 1 {
		return errors.New("expecting file path as a first argument")
	}

	dst := args.First()

	src := bufio.NewReaderSize(os.Stdin, int(128*datasize.MB))
	srcF := cliCtx.String("from")
	if srcF != "" {
		decompressor, err := seg.NewDecompressor(srcF)
		if err != nil {
			return err
		}
		defer decompressor.Close()
		defer decompressor.MadvSequential().DisableReadAhead()
		log.Info("[compress] from", "from", srcF)

		var cleanup func()
		src, cleanup = seg.Decompressor2bufio(decompressor)
		defer cleanup()
	}

	compressCfg := seg.DefaultCfg
	compressCfg.Workers = estimate.CompressSnapshot.Workers()
	compressCfg.MinPatternScore = uint64(dbg.EnvInt("MinPatternScore", int(compressCfg.MinPatternScore)))
	compressCfg.MinPatternLen = dbg.EnvInt("MinPatternLen", compressCfg.MinPatternLen)
	compressCfg.MaxPatternLen = dbg.EnvInt("MaxPatternLen", compressCfg.MaxPatternLen)
	compressCfg.SamplingFactor = uint64(dbg.EnvInt("SamplingFactor", int(compressCfg.SamplingFactor)))
	compressCfg.DictReducerSoftLimit = dbg.EnvInt("DictReducerSoftLimit", compressCfg.DictReducerSoftLimit)
	compressCfg.MaxDictPatterns = dbg.EnvInt("MaxDictPatterns", compressCfg.MaxDictPatterns)
	compression := seg.CompressKeys | seg.CompressVals
	if dbg.EnvBool("OnlyKeys", false) {
		compression = seg.CompressKeys
	}
	if dbg.EnvBool("OnlyVals", false) {
		compression = seg.CompressVals
	}
	if dbg.EnvBool("NoCompress", false) {
		compression = seg.CompressNone
	}

	doSnappyEachWord := dbg.EnvBool("SnappyEachWord", false)
	doUnSnappyEachWord := dbg.EnvBool("UnSnappyEachWord", false)

	justPrint := dbg.EnvBool("JustPrint", false)
	concat := dbg.EnvInt("Concat", 0)

	logger.Info("[compress] file", "datadir", dirs.DataDir, "dst", dst, "cfg", compressCfg, "SnappyEachWord", doSnappyEachWord)
	c, err := seg.NewCompressor(ctx, "compress", dst, dirs.Tmp, compressCfg, log.LvlInfo, logger)
	if err != nil {
		return err
	}
	defer c.Close()
	w := seg.NewWriter(c, compression)

	var snappyBuf, unSnappyBuf []byte
	var concatBuf []byte
	concatI := 0

	if err := seg.Bufio2compressor(ctx, src, w, func(word []byte) ([]byte, error) {
		if justPrint {
			fmt.Printf("%x\n\n", word)
			return nil, nil
		}

		concatI++
		if concat > 0 {
			if concatI%concat != 0 {
				concatBuf = append(concatBuf, word...)
				return nil, nil
			}
			word = concatBuf
			concatBuf = concatBuf[:0]
		}

		snappyBuf, word = compress.EncodeZstdIfNeed(snappyBuf[:0], word, doSnappyEachWord)
		var err error
		unSnappyBuf, word, err = compress.DecodeZstdIfNeed(unSnappyBuf[:0], word, doUnSnappyEachWord)
		if err != nil {
			return nil, err
		}
		_, _ = snappyBuf, unSnappyBuf
		return word, nil
	}); err != nil {
		return err
	}
	if err := c.Compress(); err != nil {
		return err
	}

	return nil
}

func doRemoveOverlap(ctx context.Context, cliCtx *cli.Command, dirs datadir.Dirs) error {
	logger := log.Root()
	defer logger.Info("Done")

	db := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer db.Close()
	chainConfig := fromdb.ChainConfig(db)
	cfg := ethconfig.NewSnapCfg(false, true, true, chainConfig.ChainName)

	res, clean, err := openSnaps(ctx, cfg, dirs, db, logger)
	agg := res.Aggregator
	if err != nil {
		return err
	}
	defer clean()

	return agg.RemoveOverlapsAfterMerge(ctx)
}

func doUnmerge(ctx context.Context, cliCtx *cli.Command, dirs datadir.Dirs) error {
	logger := log.Root()
	defer logger.Info("Done")

	sourcefile := cliCtx.String(SnapshotFileFlag.Name)
	sourcefile = filepath.Join(dirs.Snap, sourcefile)

	exists, err := dir2.FileExist(sourcefile)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("file %s does not exist", sourcefile)
	}

	decomp, err := seg.NewDecompressor(sourcefile)
	if err != nil {
		return err
	}
	defer decomp.Close()
	g := decomp.MakeGetter()
	info, _, ok := snaptype.ParseFileName(dirs.Snap, filepath.Base(sourcefile))
	if !ok {
		return fmt.Errorf("parsing error %s", filepath.Base(sourcefile))
	}
	logger.Info("number of elements", "source", sourcefile, "count", decomp.Count())

	blockFrom, blockTo := info.From, info.To

	step := uint64(snaptype.Erigon2MinSegmentSize)
	if info.Epoch {
		step = snaptype.EpochMinSegmentSize
	}
	if segLen := info.To - info.From; step > segLen {
		step = segLen
	}
	var compressor *seg.Compressor
	compresCfg := seg.DefaultCfg
	workers := estimate.CompressSnapshot.Workers()
	compresCfg.Workers = workers
	var word = make([]byte, 0, 4096)

	switch {
	case info.Type.Enum() == snaptype2.Enums.Headers || info.Type.Enum() == snaptype2.Enums.Bodies:
		for g.HasNext() {
			if blockFrom%step == 0 {
				if compressor != nil {
					if err := compressor.Compress(); err != nil {
						return err
					}
					compressor.Close()
				}

				unmerged_fileinfo := info.Type.FileInfo(dirs.Snap, info.Epoch, blockFrom, blockFrom+step)
				compressor, err = seg.NewCompressor(ctx, "unmerge", unmerged_fileinfo.Path, dirs.Tmp, compresCfg, log.LvlTrace, logger)
				if err != nil {
					return err
				}
			}

			word, _ = g.Next(word[:0])
			if err := compressor.AddUncompressedWord(word); err != nil {
				return err
			}
			blockFrom++
		}

		if compressor != nil {
			if err := compressor.Compress(); err != nil {
				return err
			}
			compressor.Close()
		}
	case info.Type.Enum() != snaptype2.Enums.Transactions:
		return fmt.Errorf("unsupported type %s", info.Type.Enum().String())
	default:
		// tx unmerge
		for ; blockFrom < blockTo; blockFrom += step {
			um_fileinfo := snaptype2.Enums.Bodies.Type().FileInfo(dirs.Snap, info.Epoch, blockFrom, blockFrom+step)
			bodiesSegment, err := seg.NewDecompressor(um_fileinfo.Path)
			if err != nil {
				return err
			}

			_, expectedCount, err := snaptype2.TxsAmountBasedOnBodiesSnapshots(bodiesSegment, um_fileinfo.Len()-1)
			bodiesSegment.Close()
			if err != nil {
				return err
			}

			txfileinfo := um_fileinfo.As(snaptype2.Enums.Transactions.Type())
			compressor, err = seg.NewCompressor(ctx, "unmerge", txfileinfo.Path, dirs.Tmp, compresCfg, log.LvlTrace, logger)
			if err != nil {
				return err
			}

			for g.HasNext() && expectedCount > 0 {
				word, _ = g.Next(word[:0])
				if err := compressor.AddUncompressedWord(word); err != nil {
					return err
				}
				expectedCount--
			}

			if expectedCount != 0 {
				return fmt.Errorf("unexpected count %d", expectedCount)
			}

			if err := compressor.Compress(); err != nil {
				return err
			}
			compressor.Close()
		}

		blockTo = blockFrom
	}

	if blockFrom != blockTo {
		return fmt.Errorf("unexpected block range %d-%d", blockFrom, blockTo)
	}

	decomp.Close()
	chainDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer chainDB.Close()
	chainConfig := fromdb.ChainConfig(chainDB)
	cfg := ethconfig.NewSnapCfg(false, true, true, chainConfig.ChainName)
	res, clean, err := openSnaps(ctx, cfg, dirs, chainDB, logger)
	br := res.BlockRetire
	if err != nil {
		return err
	}
	defer clean()

	if err := br.BuildMissedIndicesIfNeed(ctx, "indexing", nil); err != nil {
		return err
	}

	return nil
}

// doEraImport turns a run of era1 archive files into epoch block segments.
func doEraImport(ctx context.Context, cliCtx *cli.Command, dirs datadir.Dirs) error {
	logger := log.Root()
	defer logger.Info("Done")

	spec, err := chainspec.ChainSpecByName(cliCtx.String(utils.ChainFlag.Name))
	if err != nil {
		return err
	}
	chainConfig, genesis := spec.Config, spec.GenesisHash

	// A datadir that is already a node's says which chain it holds, and its own genesis is a better
	// anchor than the one the chain name implies. A bare directory, which is what an operator
	// producing segments without running a node has, carries neither.
	if exists, err := dir2.FileExist(filepath.Join(dirs.Chaindata, "mdbx.dat")); err != nil {
		return err
	} else if exists {
		db := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
		defer db.Close()
		chainConfig = fromdb.ChainConfig(db)
		if cliCtx.IsSet(utils.ChainFlag.Name) && chainConfig.ChainName != spec.Name {
			return fmt.Errorf("--chain is %s but %s holds %s; segments for the two are named alike, so this has to be spelled out", spec.Name, dirs.Chaindata, chainConfig.ChainName)
		}
		if err := db.View(ctx, func(tx kv.Tx) error {
			stored, err := rawdb.ReadCanonicalHash(tx, 0)
			if err == nil && stored != (common.Hash{}) {
				genesis = stored
			}
			return err
		}); err != nil {
			return err
		}
		// Same guard the other paths that write epoch segments use.
		if err := freezeblocks.CheckLegacyDownloadFinished(db, dirs, chainConfig); err != nil {
			return err
		}
	}

	snCfg, known := snapcfg.KnownCfg(chainConfig.ChainName)
	if !known {
		return fmt.Errorf("no snapshot config for chain %q", chainConfig.ChainName)
	}
	eraDir := cliCtx.String("era.dir")
	if err := freezeblocks.ImportEra(ctx, eraDir, dirs, chainConfig, snCfg, genesis, estimate.CompressSnapshot.Workers(), logger); err != nil {
		return err
	}
	return freezeblocks.ImportEraReceipts(ctx, eraDir, dirs, chainConfig, logger)
}

func doRetireCommand(ctx context.Context, cliCtx *cli.Command, dirs datadir.Dirs) error {
	logger := log.Root()
	defer logger.Info("Done")

	db := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
	defer db.Close()
	chainConfig := fromdb.ChainConfig(db)
	cfg := ethconfig.NewSnapCfg(false, true, true, chainConfig.ChainName)

	// The caller holds the datadir lock, so this is the one command here that converts.
	if err := freezeblocks.CheckLegacyDownloadFinished(db, dirs, chainConfig); err != nil {
		return err
	}
	if err := freezeblocks.MigrateDecimalToEpoch(ctx, dirs, db, chainConfig, estimate.CompressSnapshot.Workers(), logger); err != nil {
		return err
	}

	res, clean, err := openSnaps(ctx, cfg, dirs, db, logger)
	caplinSnaps, caplinStateSnaps, br, agg := res.CaplinSnaps, res.CaplinStateSnaps, res.BlockRetire, res.Aggregator
	if err != nil {
		return err
	}
	defer clean()

	//defer br.MadvNormal().DisableReadAhead()
	//defer agg.MadvNormal().DisableReadAhead()

	if err := agg.SetDomainStepsInFrozenFile(cliCtx.String(utils.ErigondbDomainStepsInFrozenFileFlag.Name)); err != nil {
		return err
	}

	blockSnapBuildSema := semaphore.NewWeighted(int64(runtime.NumCPU()))
	agg.SetSnapshotBuildSema(blockSnapBuildSema)

	blockReader, _ := br.IO()

	agg.PresetOfflineMerge()
	agg.PeriodicalyPrintProcessSet(ctx)

	if err := br.BuildMissedIndicesIfNeed(ctx, "retire", nil); err != nil {
		return err
	}
	if err := caplinSnaps.BuildMissingIndices(ctx, logger); err != nil {
		return err
	}

	//agg.LimitRecentHistoryWithoutFiles(0)

	var to, finalisedBlockNum uint64
	if err := db.View(ctx, func(tx kv.Tx) error {
		to, err = stages.GetStageProgress(tx, stages.Senders)
		finalisedBlockNum = rawdb.ReadForkchoiceFinalizedNum(tx)
		return err
	}); err != nil {
		return err
	}

	blocksInSnapshots := blockReader.FrozenBlocks()
	logger.Info("retiring blocks", "from", blocksInSnapshots, "to", to)
	finalityCtx := execfinality.NewContext(to, finalisedBlockNum, ethconfig.Defaults.MaxReorgDepth, false, blockReader.TxnumReader())
	if err := br.BuildFiles(ctx, blocksInSnapshots, finalityCtx, log.LvlInfo, dbservices.NoopSeederClient{}, nil); err != nil {
		return err
	}

	if err := br.RemoveOverlaps(nil); err != nil {
		return err
	}

	if err := caplinStateSnaps.BuildMissingIndices(ctx, logger); err != nil {
		return err
	}
	if err := caplinStateSnaps.RemoveOverlaps(nil); err != nil {
		return err
	}

	logger.Info("pruning blocks")
	deletedBlocks := math.MaxInt // To pass the first iteration
	allDeletedBlocks := 0
	for deletedBlocks > 0 { // prune happens by small steps, so need many runs
		err = db.UpdateNosync(ctx, func(tx kv.RwTx) error {
			if deletedBlocks, err = br.PruneAncientBlocks(tx, 100, time.Hour); err != nil {
				return err
			}
			return nil
		})
		if err != nil {
			return err
		}

		allDeletedBlocks += deletedBlocks
	}

	logger.Info("Pruning has ended", "deletedBlocks", allDeletedBlocks)

	temporalDb := res.TemporalDB
	db = temporalDb

	logger.Info("Work on state history snapshots")
	indexWorkers := estimate.IndexSnapshot.Workers()
	if err := temporalDb.BuildMissedAccessors(ctx, indexWorkers); err != nil {
		return err
	}

	txNumsReader := blockReader.TxnumReader()
	var lastTxNum uint64
	if err := db.Update(ctx, func(tx kv.RwTx) error {
		execProgress, _ := stages.GetStageProgress(tx, stages.Execution)
		lastTxNum, err = txNumsReader.Max(ctx, tx, execProgress)
		return err
	}); err != nil {
		return err
	}

	logger.Info("Build state history snapshots")
	if err := temporalDb.BuildFiles(lastTxNum, finalityCtx); err != nil {
		return err
	}

	logger.Info("Prune state history")
	for hasMoreToPrune := true; hasMoreToPrune; {
		if err := db.Update(ctx, func(tx kv.RwTx) error {
			hasMoreToPrune, err = tx.(kv.TemporalRwTx).PruneSmallBatches(ctx, 30*time.Second)
			return err
		}); err != nil {
			return err
		}
	}

	logger.Info("waiting for background build/merge to drain")
	agg.WaitForFiles()

	if err := agg.MergeLoop(ctx); err != nil {
		return err
	}
	if err := agg.RemoveOverlapsAfterMerge(ctx); err != nil {
		return err
	}

	return nil
}

func doCompareIdx(ctx context.Context, cliCtx *cli.Command) error {
	// doesn't compare exact hashes offset,
	// only sizes, counts, offsets, and ordinal lookups.
	logger := log.Root()

	cmpFn := func(f, s uint64, msg string) {
		if f != s {
			panic(fmt.Sprintf("different %s -- first: %d, second: %d", msg, f, s))
		}
	}

	first := cliCtx.String("first")
	second := cliCtx.String("second")
	doSizeCheck := !cliCtx.Bool("skip-size-check")

	if doSizeCheck {
		fileInfo1, err := os.Stat(first)
		if err != nil {
			return err
		}
		fileInfo2, err := os.Stat(second)
		if err != nil {
			return err
		}
		cmpFn(uint64(fileInfo1.Size()), uint64(fileInfo2.Size()), "file_sizes")
	}

	firstIdx := recsplit.MustOpen(first)
	secondIdx := recsplit.MustOpen(second)
	defer firstIdx.Close()
	defer secondIdx.Close()

	cmpFn(firstIdx.KeyCount(), secondIdx.KeyCount(), "key_count")
	cmpFn(firstIdx.BaseDataID(), secondIdx.BaseDataID(), "base_data_id")

	if doSizeCheck {
		cmpFn(uint64(firstIdx.LeafSize()), uint64(secondIdx.LeafSize()), "leaf_size")
		cmpFn(uint64(firstIdx.BucketSize()), uint64(secondIdx.BucketSize()), "bucket_size")

		total1, offsets1, ef1, golombRice1, existence1, layer11 := firstIdx.Sizes()
		total2, offsets2, ef2, golombRice2, existence2, layer12 := secondIdx.Sizes()
		cmpFn(total1.Bytes(), total2.Bytes(), "total")
		cmpFn(offsets1.Bytes(), offsets2.Bytes(), "offset")
		cmpFn(ef1.Bytes(), ef2.Bytes(), "ef")
		cmpFn(golombRice1.Bytes(), golombRice2.Bytes(), "golombRice")
		cmpFn(existence1.Bytes(), existence2.Bytes(), "existence")
		cmpFn(layer11.Bytes(), layer12.Bytes(), "layer1")
	}

	firstOffsets := firstIdx.ExtractOffsets()
	secondOffsets := secondIdx.ExtractOffsets()

	for k := range firstOffsets {
		_, ok := secondOffsets[k]
		if !ok {
			logger.Error("offset not found in second file")
			return nil
		}
	}

	for k := range secondOffsets {
		_, ok := firstOffsets[k]
		if !ok {
			logger.Error("offset not found in first file")
			return nil
		}
	}

	if firstIdx.Enums() != secondIdx.Enums() {
		logger.Error("enums value don't match", "first", firstIdx.Enums(), "second", secondIdx.Enums())
		return nil
	}

	if firstIdx.Enums() {
		for i := uint64(0); i < firstIdx.KeyCount(); i++ {
			off1, off2 := firstIdx.OrdinalLookup(i), secondIdx.OrdinalLookup(i)
			cmpFn(off1, off2, fmt.Sprintf("offset_ordinal_%d", i))
		}
	}

	logger.Info("two files are identical")
	return nil
}

func dbCfg(label kv.Label, path string) mdbx.MdbxOpts {
	limiterB := semaphore.NewWeighted(threadsLimit)
	return mdbx.New(label, log.New()).Path(path).
		RoTxsLimiter(limiterB).
		Accede(true) // integration tool: open db without creation and without blocking erigon
}

func openAgg(ctx context.Context, dirs datadir.Dirs, chainDB kv.RwDB, logger log.Logger) *state.Aggregator {
	agg, err := tryOpenAgg(ctx, dirs, chainDB, logger)
	if err != nil {
		panic(err)
	}
	return agg
}

func tryOpenAgg(ctx context.Context, dirs datadir.Dirs, chainDB kv.RwDB, logger log.Logger) (*state.Aggregator, error) {
	erigonDBSettings, err := state.ResolveErigonDBSettings(dirs, logger, false)
	if err != nil {
		return nil, err
	}
	agg, err := state.New(dirs).SanityOldNaming().Logger(logger).WithErigonDBSettings(erigonDBSettings).Open(ctx)
	if err != nil {
		return nil, err
	}
	temporalDB, err := temporal.New(chainDB, agg, nil)
	if err != nil {
		agg.Close()
		return nil, err
	}
	if err = temporalDB.OpenStateSnapshots(ctx); err != nil {
		agg.Close()
		return nil, err
	}
	return agg, nil
}

// ── du (disk usage) helpers ─────────────────────────────────────────────

// duCategory constants for file classification.
const (
	duCatDomains    = "domains"
	duCatHistory    = "history"
	duCatInvIdx     = "inverted indices"
	duCatAccessors  = "accessors"
	duCatBlocks     = "block segments"
	duCatCaplin     = "caplin"
	duCatCommitHist = "commitment hist"
	duCatRcache     = "rcache"
	duCatOther      = "other"
)

// threadsLimit is the weight of the MDBX RoTxsLimiter used by integration
// tooling: large enough to never back-pressure interactive commands.
const threadsLimit = 9_000

// duFileInfo holds metadata for a single snapshot file.
type duFileInfo struct {
	Path        string
	Name        string
	Size        int64
	Category    string
	Subcategory string // e.g. "accounts", "storage", "headers", "transactions"
	From        uint64
	To          uint64
	IsState     bool // true for state files (history/idx/domain/accessor), false for block segments
}

// duClassifyFile maps a directory base name and file name to a duCategory.
// dir is the immediate parent directory name (e.g. "domain", "history", "idx", "accessor", "caplin").
func duClassifyFile(dir, name string) string {
	lname := strings.ToLower(name)
	ldir := strings.ToLower(dir)

	// rcache files live in domain/, history/, or idx/
	if strings.Contains(lname, "rcache") {
		return duCatRcache
	}

	// commitment history/idx files
	if (ldir == "history" || ldir == "idx") && strings.Contains(lname, "commitment") {
		return duCatCommitHist
	}

	switch ldir {
	case "domain":
		// All domain/ files (including accessors like .kvi, .kvei, .bt) are classified
		// as domains because domain files are never pruned by the snapshot pruning logic.
		return duCatDomains
	case "history":
		return duCatHistory
	case "idx":
		return duCatInvIdx
	case "accessor":
		return duCatAccessors
	case "caplin":
		return duCatCaplin
	}

	// Files directly under snapshots/ — only known segment extensions are block segments.
	switch {
	case strings.HasSuffix(lname, ".seg"), strings.HasSuffix(lname, ".idx"), strings.HasSuffix(lname, ".dat"):
		if duIsCaplinSegment(lname) {
			return duCatCaplin
		}
		return duCatBlocks
	default:
		return duCatOther
	}
}

// duIsCaplinSegment reports whether a segment in the top-level snapshots dir holds
// consensus-layer data. Caplin writes these alongside the execution block segments,
// but they are retained by the --caplin.*-archive flags rather than --prune.mode.
func duIsCaplinSegment(lname string) bool {
	return strings.Contains(lname, "beaconblocks") ||
		strings.Contains(lname, "blobsidecars") ||
		strings.Contains(lname, "blocksidecars")
}

// duWalkSnapshots walks all snapshot subdirectories and collects file metadata.
func duWalkSnapshots(dirs datadir.Dirs) ([]duFileInfo, error) {
	// Directories to scan and whether they contain state files.
	type scanDir struct {
		path    string
		isState bool
	}
	scanDirs := []scanDir{
		{dirs.SnapDomain, true},
		{dirs.SnapHistory, true},
		{dirs.SnapIdx, true},
		{dirs.SnapAccessors, true},
		{dirs.SnapCaplin, false},
		{dirs.Snap, false}, // top-level snapshots/ for block segments
	}

	var files []duFileInfo

	for _, sd := range scanDirs {
		entries, err := os.ReadDir(sd.path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("reading %s: %w", sd.path, err)
		}

		dirBase := filepath.Base(sd.path)

		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			info, err := e.Info()
			if err != nil {
				continue
			}

			fi := duFileInfo{
				Path:     filepath.Join(sd.path, e.Name()),
				Name:     e.Name(),
				Size:     info.Size(),
				Category: duClassifyFile(dirBase, e.Name()),
				IsState:  sd.isState,
			}

			// Parse range and type from filename using the versioned parser.
			parsed, _, ok := snaptype.ParseFileName(sd.path, e.Name())
			if ok {
				fi.From = parsed.From
				fi.To = parsed.To
				fi.Subcategory = parsed.TypeString
			}

			files = append(files, fi)
		}
	}

	return files, nil
}

// duEstimate holds estimated disk usage for a particular node type (archive/full/minimal).
type duEstimate struct {
	Mode        string `json:"mode"`
	TotalBytes  int64  `json:"total_bytes"`
	Delta       int64  `json:"delta"`
	BlocksDesc  string `json:"blocks_desc"`
	HistoryDesc string `json:"history_desc"`
}

// duIsReceiptRelated returns true for files whose pruning follows receipt
// rules rather than general history rules: rcache, logaddrs, logtopics.
func duIsReceiptRelated(f duFileInfo) bool {
	lname := strings.ToLower(f.Name)
	return f.Category == duCatRcache ||
		strings.Contains(lname, "logaddrs") || strings.Contains(lname, "logtopics")
}

// duIsRcacheDomainFile returns true for rcache files in the domain/ directory.
// Domain files are never pruned by the snapshot pruning logic.
func duIsRcacheDomainFile(f duFileInfo) bool {
	// Normalize path separators to handle both Unix and Windows paths in tests and production.
	normalized := filepath.ToSlash(f.Path)
	return f.Category == duCatRcache && strings.Contains(normalized, "/domain/")
}

// duCaplinBytes sums consensus-layer files, which the per-mode estimates leave out.
func duCaplinBytes(files []duFileInfo) int64 {
	var total int64
	for _, f := range files {
		if f.Category == duCatCaplin {
			total += f.Size
		}
	}
	return total
}

// duComputeEstimates computes estimated sizes for archive/full/blocks/minimal
// modes by summing files that survive each mode's pruning rules.
// maxBlock is the highest block number across all block segment files.
// maxStep is the highest step number across all state files.
func duComputeEstimates(files []duFileInfo, maxBlock, maxStep uint64) []duEstimate {
	fullPruneDistance := uint64(config3.DefaultPruneDistance)
	minimalPruneDistance := uint64(config3.MinimalPruneDistance)

	// State files use step ranges, not block ranges. Convert each block-based
	// prune distance to step units using the observed blocks-per-step ratio.
	// Single division avoids compounding integer truncation.
	stepDistance := func(blockDistance uint64) uint64 {
		if maxStep == 0 || maxBlock == 0 {
			return 0
		}
		return blockDistance * maxStep / maxBlock
	}
	fullStepPruneDistance := stepDistance(fullPruneDistance)
	minimalStepPruneDistance := stepDistance(minimalPruneDistance)

	// isStateHistoryPruned returns true when a state-history file's range is
	// entirely below the step cutoff implied by `windowSteps`.
	isStateHistoryPruned := func(f duFileInfo, windowSteps uint64) bool {
		return windowSteps > 0 && f.To > 0 && maxStep > windowSteps && f.To <= maxStep-windowSteps
	}
	// isTxSegmentPruned returns true when a transactions block segment lies
	// entirely below the block cutoff implied by `windowBlocks`.
	isTxSegmentPruned := func(f duFileInfo, windowBlocks uint64) bool {
		if f.Category != duCatBlocks || f.IsState {
			return false
		}
		if !strings.Contains(strings.ToLower(f.Name), "transactions") {
			return false
		}
		return f.To > 0 && maxBlock > windowBlocks && f.To <= maxBlock-windowBlocks
	}
	// isStateHistoryCategory matches the snapshot categories the pruner
	// applies the state-history step cutoff to.
	isStateHistoryCategory := func(f duFileInfo) bool {
		return f.Category == duCatHistory || f.Category == duCatInvIdx || f.Category == duCatAccessors
	}

	var archiveTotal, fullTotal, blocksTotal, minimalTotal int64

	for _, f := range files {
		// Consensus-layer data is retained by the caplin flags, not --prune.mode. It
		// would add the same amount to every mode, so it is reported on its own line.
		if f.Category == duCatCaplin {
			continue
		}

		archiveTotal += f.Size

		// commitHist is archive-only across non-archive modes — pre-shared
		// gate so we don't repeat it in each mode block below.
		nonArchiveBase := f.Category != duCatCommitHist

		// Full mode: prunes state history, inverted indices, accessors,
		// receipt-related state, and transaction block segments older than
		// fullPruneDistance.
		includeInFull := nonArchiveBase
		if includeInFull && isStateHistoryCategory(f) && f.IsState &&
			!duIsReceiptRelated(f) && isStateHistoryPruned(f, fullStepPruneDistance) {
			includeInFull = false
		}
		if includeInFull && isTxSegmentPruned(f, fullPruneDistance) {
			includeInFull = false
		}
		// Receipt-related state files (rcache hist/idx, logaddrs, logtopics)
		// follow the block-distance prune cutoff (same formula as state
		// history). Domain rcache files are never pruned.
		if includeInFull && duIsReceiptRelated(f) && !duIsRcacheDomainFile(f) && f.IsState {
			if isStateHistoryPruned(f, fullStepPruneDistance) {
				includeInFull = false
			}
		}
		if includeInFull {
			fullTotal += f.Size
		}

		// Blocks mode: keeps all transaction segments (and all receipts —
		// blocksRetentionCutoff returns 0 for KeepAllBlocksPruneMode, so the
		// receipts filter is a no-op) but prunes state history at the same
		// finite History distance as full (DefaultPruneDistance).
		includeInBlocks := nonArchiveBase
		if includeInBlocks && isStateHistoryCategory(f) && f.IsState &&
			!duIsReceiptRelated(f) && isStateHistoryPruned(f, fullStepPruneDistance) {
			includeInBlocks = false
		}
		if includeInBlocks {
			blocksTotal += f.Size
		}

		// Minimal mode: same shape as full but with the smaller
		// MinimalPruneDistance, so it prunes strictly more.
		includeInMinimal := includeInFull
		if includeInMinimal && isStateHistoryCategory(f) && f.IsState &&
			!duIsReceiptRelated(f) && isStateHistoryPruned(f, minimalStepPruneDistance) {
			includeInMinimal = false
		}
		if includeInMinimal && isTxSegmentPruned(f, minimalPruneDistance) {
			includeInMinimal = false
		}
		if includeInMinimal && duIsReceiptRelated(f) && !duIsRcacheDomainFile(f) && f.IsState {
			if isStateHistoryPruned(f, minimalStepPruneDistance) {
				includeInMinimal = false
			}
		}
		if includeInMinimal {
			minimalTotal += f.Size
		}
	}

	fullDesc := fmt.Sprintf("last %s", duFormatNumber(fullPruneDistance))
	minimalDesc := fmt.Sprintf("last %s", duFormatNumber(minimalPruneDistance))
	return []duEstimate{
		{Mode: "archive", TotalBytes: archiveTotal, Delta: 0, BlocksDesc: "all blocks", HistoryDesc: "all history"},
		{Mode: "full", TotalBytes: fullTotal, Delta: fullTotal - archiveTotal, BlocksDesc: fullDesc, HistoryDesc: fullDesc},
		{Mode: "blocks", TotalBytes: blocksTotal, Delta: blocksTotal - archiveTotal, BlocksDesc: "all blocks", HistoryDesc: fullDesc},
		{Mode: "minimal", TotalBytes: minimalTotal, Delta: minimalTotal - archiveTotal, BlocksDesc: minimalDesc, HistoryDesc: minimalDesc},
	}
}

// duDetectNodeType infers the current node mode from which files are present.
// Archive nodes retain all state history from step 0; non-archive modes have
// pruned it, so old state history files are absent. Among non-archive modes:
//   - Blocks mode keeps all transaction segments (from genesis) but prunes
//     state history. Detected by the presence of a tx segment with From=0
//     on a chain past DefaultPruneDistance, where full would have pruned it.
//   - Full prunes both state history and transaction segments older than
//     DefaultPruneDistance.
//   - Minimal does the same but at the smaller MinimalPruneDistance, so it
//     keeps a narrower recent window than full.
//
// On chains between MinimalPruneDistance and DefaultPruneDistance, full and
// blocks look identical on disk (full has not yet pruned tx); the detector
// defaults the ambiguous case to full, the more common mode.
func duDetectNodeType(files []duFileInfo) string {
	hasOldStateHistory := false
	hasGenesisTxSegment := false
	var maxBlock, maxStep uint64

	fullPruneDistance := uint64(config3.DefaultPruneDistance)
	minimalPruneDistance := uint64(config3.MinimalPruneDistance)

	for _, f := range files {
		// Track max ranges for pruning cutoff calculations.
		if f.IsState && f.To > maxStep {
			maxStep = f.To
		}
		if f.Category == duCatBlocks && !f.IsState {
			if f.To > maxBlock {
				maxBlock = f.To
			}
			if f.From == 0 && strings.Contains(strings.ToLower(f.Name), "transactions") {
				hasGenesisTxSegment = true
			}
		}
		// Regular state history files (not commitment hist, not rcache) starting
		// at step 0 indicate archive mode — only archive keeps all history.
		if f.Category == duCatHistory && f.From == 0 && f.To > 0 {
			hasOldStateHistory = true
		}
	}

	// Archive: keeps all state history from step 0. Use the LARGER (full's)
	// step prune distance as the maturity threshold — a chain too young for
	// full to have pruned isn't evidence of archive mode.
	var fullStepPruneDistance uint64
	if maxStep > 0 && maxBlock > 0 {
		fullStepPruneDistance = fullPruneDistance * maxStep / maxBlock
	}
	if hasOldStateHistory && (fullStepPruneDistance == 0 || maxStep > fullStepPruneDistance) {
		return "archive"
	}

	// Blocks mode: tx segments from genesis are present and the chain is past
	// the point where full would have pruned them. Gate on fullPruneDistance —
	// below that, full hasn't started pruning tx yet and a genesis tx segment
	// is not evidence of blocks mode.
	if hasGenesisTxSegment && maxBlock > fullPruneDistance {
		return "blocks"
	}

	// Distinguish full from minimal by looking for transaction segments that
	// minimal would have pruned but full would have kept — i.e., segments
	// below (maxBlock - minimalPruneDistance). Presence of such segments
	// indicates full mode.
	if maxBlock > minimalPruneDistance {
		for _, f := range files {
			if f.Category == duCatBlocks && !f.IsState && strings.Contains(strings.ToLower(f.Name), "transactions") &&
				f.To > 0 && f.To <= maxBlock-minimalPruneDistance {
				return "full"
			}
		}
	}

	return "minimal"
}

// duCategoryStat holds aggregated size and file count for one category.
type duCategoryStat struct {
	Bytes int64 `json:"bytes"`
	Files int   `json:"files"`
}

// duResult aggregates all output data for the du command.
type duResult struct {
	Chain           string                               `json:"chain"`
	ConfiguredMode  string                               `json:"configured_mode,omitempty"` // from DB; empty when DB unavailable
	DetectedMode    string                               `json:"detected_mode"`
	BlockRange      [2]uint64                            `json:"block_range"`
	StepRange       [2]uint64                            `json:"step_range"`
	TotalBytes      int64                                `json:"total_bytes"`
	TotalFiles      int                                  `json:"total_files"`
	Categories      map[string]duCategoryStat            `json:"categories"`
	Subcategories   map[string]map[string]duCategoryStat `json:"subcategories,omitempty"` // category → subcategory → stat
	OtherExtensions []string                             `json:"other_extensions,omitempty"`
	Estimates       []duEstimate                         `json:"estimates"`
	CaplinBytes     int64                                `json:"caplin_bytes"` // excluded from Estimates
}

// duAggregateCategories computes per-category byte totals and file counts.
func duAggregateCategories(files []duFileInfo) map[string]duCategoryStat {
	cats := make(map[string]duCategoryStat)
	for _, f := range files {
		s := cats[f.Category]
		s.Bytes += f.Size
		s.Files++
		cats[f.Category] = s
	}
	return cats
}

// duAggregateSubcategories computes per-subcategory stats within each category.
func duAggregateSubcategories(files []duFileInfo) map[string]map[string]duCategoryStat {
	result := make(map[string]map[string]duCategoryStat)
	for _, f := range files {
		if f.Subcategory == "" {
			continue
		}
		subs, ok := result[f.Category]
		if !ok {
			subs = make(map[string]duCategoryStat)
			result[f.Category] = subs
		}
		s := subs[f.Subcategory]
		s.Bytes += f.Size
		s.Files++
		subs[f.Subcategory] = s
	}
	return result
}

// duOtherExtensions returns a sorted list of unique file extensions in the "other" category.
func duOtherExtensions(files []duFileInfo) []string {
	exts := make(map[string]struct{})
	for _, f := range files {
		if f.Category != duCatOther {
			continue
		}
		ext := filepath.Ext(f.Name)
		if ext == "" {
			ext = f.Name // no extension — use full name
		}
		exts[ext] = struct{}{}
	}
	result := make([]string, 0, len(exts))
	for ext := range exts {
		result = append(result, ext)
	}
	sort.Strings(result)
	return result
}

// duFormatSize formats bytes into a human-readable string (e.g., "420.3GB").
// Wraps common.ByteCount with support for negative values (deltas).
func duFormatSize(b int64) string {
	if b < 0 {
		return "-" + common.ByteCount(uint64(-b))
	}
	return common.ByteCount(uint64(b))
}

// duFormatNumber formats an integer with comma separators (e.g., 21500000 → "21,500,000").
func duFormatNumber(n uint64) string {
	s := strconv.FormatUint(n, 10)
	if len(s) <= 3 {
		return s
	}
	var buf strings.Builder
	rem := len(s) % 3
	if rem > 0 {
		buf.WriteString(s[:rem])
	}
	for i := rem; i < len(s); i += 3 {
		if buf.Len() > 0 {
			buf.WriteByte('.')
		}
		buf.WriteString(s[i : i+3])
	}
	return buf.String()
}

// duFormatHuman writes the human-readable du output to w.
func duFormatHuman(w io.Writer, result duResult, verbose bool) {
	// Header line: show configured mode from DB when available, always show detected.
	modeStr := result.DetectedMode + " (detected)"
	if result.ConfiguredMode != "" {
		modeStr = result.ConfiguredMode
		if result.ConfiguredMode != result.DetectedMode {
			modeStr += fmt.Sprintf(" (files look like %s)", result.DetectedMode)
		}
	}
	fmt.Fprintf(w, "\n%s | %s | blocks 0–%s | steps 0–%s\n",
		result.Chain, modeStr,
		duFormatNumber(result.BlockRange[1]),
		duFormatNumber(result.StepRange[1]))
	fmt.Fprintf(w, "total: %s (%d files)\n\n", duFormatSize(result.TotalBytes), result.TotalFiles)

	// Breakdown table sorted by size descending.
	type catEntry struct {
		name string
		stat duCategoryStat
	}
	entries := make([]catEntry, 0, len(result.Categories))
	for cat, stat := range result.Categories {
		entries = append(entries, catEntry{cat, stat})
	}
	slices.SortFunc(entries, func(a, b catEntry) int {
		if a.stat.Bytes != b.stat.Bytes {
			return cmp.Compare(b.stat.Bytes, a.stat.Bytes)
		}
		return cmp.Compare(a.name, b.name)
	})

	fmt.Fprintln(w, "── Breakdown ──────────────────────────────────────────────────")
	for _, e := range entries {
		pct := float64(0)
		if result.TotalBytes > 0 {
			pct = float64(e.stat.Bytes) / float64(result.TotalBytes) * 100
		}
		fmt.Fprintf(w, "  %-20s %10s %9.1f%%  %5d files\n",
			e.name, duFormatSize(e.stat.Bytes), pct, e.stat.Files)

		// Show "other" extensions on next line.
		if e.name == duCatOther && len(result.OtherExtensions) > 0 {
			fmt.Fprintf(w, "    extensions: %s\n", strings.Join(result.OtherExtensions, ", "))
		}

		// Verbose: show subcategory breakdown within each category.
		if verbose {
			if subs, ok := result.Subcategories[e.name]; ok && len(subs) > 1 {
				subEntries := make([]catEntry, 0, len(subs))
				for sub, stat := range subs {
					subEntries = append(subEntries, catEntry{sub, stat})
				}
				slices.SortFunc(subEntries, func(a, b catEntry) int {
					if a.stat.Bytes != b.stat.Bytes {
						return cmp.Compare(b.stat.Bytes, a.stat.Bytes)
					}
					return cmp.Compare(a.name, b.name)
				})
				for j, sub := range subEntries {
					subPct := float64(0)
					if e.stat.Bytes > 0 {
						subPct = float64(sub.stat.Bytes) / float64(e.stat.Bytes) * 100
					}
					prefix := "  ├─"
					if j == len(subEntries)-1 {
						prefix = "  └─"
					}
					displayName := sub.name
					if displayName == "transactions-to-block" {
						displayName = "txn2block"
					}
					fmt.Fprintf(w, "%s %-16s %10s %9.1f%%  %5d files\n",
						prefix, displayName, duFormatSize(sub.stat.Bytes), subPct, sub.stat.Files)
				}
				fmt.Fprintln(w)
			}
		}
	}

	// Estimates table.
	fmt.Fprintln(w)
	fmt.Fprintln(w, "── Estimated Size by Node Type ────────────────────────────────")
	for _, est := range result.Estimates {
		deltaStr := "—"
		if est.Delta != 0 {
			deltaStr = duFormatSize(est.Delta)
		}
		fmt.Fprintf(w, "  %-13s %10s %10s    %-15s %s\n",
			est.Mode, duFormatSize(est.TotalBytes), deltaStr,
			est.BlocksDesc, est.HistoryDesc)
	}
	if result.CaplinBytes > 0 {
		fmt.Fprintf(w, "\n  caplin %s is on top of every mode above: --prune.mode does not\n"+
			"  govern it, the --caplin.*-archive flags do.\n", duFormatSize(result.CaplinBytes))
	}
}

// duFormatJSON writes the du result as JSON to w.
func duFormatJSON(w io.Writer, result duResult) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(result)
}

// doDU implements the "erigon seg du" subcommand.
func doDU(ctx context.Context, cliCtx *cli.Command, dirs datadir.Dirs) error {
	// Resolve chain name and configured prune mode from chaindata (best-effort).
	// Use recover because both MustOpen and fromdb.ChainConfig can panic
	// (e.g., DB locked by running node, corrupted/empty chaindata).
	chainName := "unknown"
	var configuredMode string // empty when DB is unavailable
	if _, err := os.Stat(dirs.Chaindata); err == nil {
		func() {
			defer func() {
				if r := recover(); r != nil {
					log.Warn("could not read chaindata", "err", r)
				}
			}()
			chainDB := dbCfg(dbcfg.ChainDB, dirs.Chaindata).MustOpen()
			defer chainDB.Close()
			cc := fromdb.ChainConfig(chainDB)
			if cc != nil && cc.ChainName != "" {
				chainName = cc.ChainName
			}
			pm := fromdb.PruneMode(chainDB)
			configuredMode = pm.String()
		}()
	}

	// Walk snapshot files.
	files, err := duWalkSnapshots(dirs)
	if err != nil {
		return fmt.Errorf("walking snapshots: %w", err)
	}

	// Compute ranges.
	var maxBlock, maxStep uint64
	for _, f := range files {
		if f.IsState {
			if f.To > maxStep {
				maxStep = f.To
			}
		} else if f.Category == duCatBlocks {
			if f.To > maxBlock {
				maxBlock = f.To
			}
		}
	}

	// Build result.
	cats := duAggregateCategories(files)
	estimates := duComputeEstimates(files, maxBlock, maxStep)

	var totalBytes int64
	var totalFiles int
	for _, s := range cats {
		totalBytes += s.Bytes
		totalFiles += s.Files
	}

	result := duResult{
		Chain:           chainName,
		ConfiguredMode:  configuredMode,
		DetectedMode:    duDetectNodeType(files),
		BlockRange:      [2]uint64{0, maxBlock},
		StepRange:       [2]uint64{0, maxStep},
		TotalBytes:      totalBytes,
		TotalFiles:      totalFiles,
		Categories:      cats,
		Subcategories:   duAggregateSubcategories(files),
		OtherExtensions: duOtherExtensions(files),
		Estimates:       estimates,
		CaplinBytes:     duCaplinBytes(files),
	}

	verbose := cliCtx.Bool("v")

	// Output.
	if cliCtx.Bool("json") {
		return duFormatJSON(os.Stdout, result)
	}
	duFormatHuman(os.Stdout, result, verbose)
	return nil
}
