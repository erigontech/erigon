// Copyright 2025 The Erigon Authors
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
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/go-echarts/go-echarts/v2/charts"
	"github.com/go-echarts/go-echarts/v2/components"
	"github.com/go-echarts/go-echarts/v2/opts"
	"github.com/go-echarts/go-echarts/v2/types"
	"github.com/spf13/cobra"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/cmd/utils/app"
	"github.com/erigontech/erigon/cmd/utils/flags"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/commitment/nibbles"
	v2 "github.com/erigontech/erigon/execution/commitment/v2"
	"github.com/erigontech/erigon/execution/commitment/v2/branch"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/rawdbreset"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/node/debug"
	"github.com/erigontech/erigon/node/ethconfig"
)

var (
	branchPrefixFlag string
	txnumFlag        uint64
	freezeTrieFlag   string
	verifyAsOf       []uint
	verifyHistory    bool
)

// visualize command flags
var (
	visualizeOutputDir   string
	visualizeConcurrency int
	visualizeTrieVariant string
	visualizeCompression string
	visualizePrintState  bool
	visualizeDepth       int
)

// bench-lookup command flags
var (
	benchSampleSize int
	benchSeed       int64
	benchUseGetAsOf bool
)

// bench-history-lookup command flags
var (
	benchHistoryPrefix    string
	benchHistorySamplePct float64
	benchHistorySeed      int64
)

func init() {
	// commitment branch
	withChain(commitmentBranchCmd)
	withDataDir(commitmentBranchCmd)
	withConfig(commitmentBranchCmd)
	withExperimentalCommitment(commitmentBranchCmd)
	commitmentBranchCmd.Flags().Uint64Var(&txnumFlag, "txnum", 0, "txnum to read as of")
	commitmentBranchCmd.Flags().StringVar(&branchPrefixFlag, "prefix", "", "hex prefix to read (e.g., 'aa', '0a1b')")
	commitmentCmd.AddCommand(commitmentBranchCmd)

	// commitment rebuild
	withChain(cmdCommitmentRebuild)
	withDataDir(cmdCommitmentRebuild)
	withConfig(cmdCommitmentRebuild)
	withReset(cmdCommitmentRebuild)
	withSqueeze(cmdCommitmentRebuild)
	withBlock(cmdCommitmentRebuild)
	withRebuildCommitment(cmdCommitmentRebuild)
	withUnwind(cmdCommitmentRebuild)
	withIntegrityChecks(cmdCommitmentRebuild)
	withChaosMonkey(cmdCommitmentRebuild)
	withYes(cmdCommitmentRebuild)
	withClearCommitment(cmdCommitmentRebuild)
	withResume(cmdCommitmentRebuild)
	withNoHistory(cmdCommitmentRebuild)
	withRebuildOutputDatadir(cmdCommitmentRebuild)
	cmdCommitmentRebuild.Flags().Uint64Var(&rebuildMaxShardSteps, "shard.steps", 0,
		"steps one rebuild shard covers; 0 sizes it from the machine's RAM")
	commitmentCmd.AddCommand(cmdCommitmentRebuild)

	withChain(cmdCommitmentFreeze)
	withDataDir(cmdCommitmentFreeze)
	withConfig(cmdCommitmentFreeze)
	withExperimentalCommitment(cmdCommitmentFreeze)
	cmdCommitmentFreeze.Flags().StringVar(&freezeTrieFlag, "trie", dbstate.TrieVariantHex, "commitment trie to freeze")
	commitmentCmd.AddCommand(cmdCommitmentFreeze)

	// commitment print
	withChain(cmdCommitmentPrint)
	withDataDir(cmdCommitmentPrint)
	withConfig(cmdCommitmentPrint)
	withExperimentalCommitment(cmdCommitmentPrint)
	commitmentCmd.AddCommand(cmdCommitmentPrint)

	// commitment convert
	withChain(cmdCommitmentConvert)
	withDataDir(cmdCommitmentConvert)
	withConfig(cmdCommitmentConvert)
	withExperimentalCommitment(cmdCommitmentConvert)
	withConvertFlags(cmdCommitmentConvert)
	commitmentCmd.AddCommand(cmdCommitmentConvert)

	flags.DirVar(cmdCommitmentVerify.Flags(), &datadirCli, utils.DataDirFlag.Name, "", utils.DataDirFlag.Usage)
	must(cmdCommitmentVerify.MarkFlagDirname(utils.DataDirFlag.Name))
	must(cmdCommitmentVerify.MarkFlagRequired(utils.DataDirFlag.Name))
	cmdCommitmentVerify.Flags().UintSliceVar(&verifyAsOf, "asof", nil, "also fold the records as of these txNums")
	cmdCommitmentVerify.Flags().BoolVar(&verifyHistory, "history", false, "also fold the records just after the first state of every commitment history file")
	commitmentCmd.AddCommand(cmdCommitmentVerify)

	// commitment visualize
	cmdCommitmentVisualize.Flags().StringVar(&visualizeOutputDir, "output", "", "existing directory to store output HTML. By default, same as commitment files")
	cmdCommitmentVisualize.Flags().IntVarP(&visualizeConcurrency, "concurrency", "j", 4, "amount of concurrently processed files")
	cmdCommitmentVisualize.Flags().StringVar(&visualizeTrieVariant, "trie", "hex", "commitment trie variant (hex or parallel)")
	cmdCommitmentVisualize.Flags().StringVar(&visualizeCompression, "compression", "none", "compression type (none, k, v, kv)")
	cmdCommitmentVisualize.Flags().BoolVar(&visualizePrintState, "state", false, "print state of file")
	cmdCommitmentVisualize.Flags().IntVar(&visualizeDepth, "depth", 0, "depth of the prefixes to analyze")
	commitmentCmd.AddCommand(cmdCommitmentVisualize)

	// commitment bench-lookup
	withChain(cmdCommitmentBenchLookup)
	withDataDir(cmdCommitmentBenchLookup)
	withConfig(cmdCommitmentBenchLookup)
	withExperimentalCommitment(cmdCommitmentBenchLookup)
	cmdCommitmentBenchLookup.Flags().IntVar(&benchSampleSize, "sample-size", 10000000, "number of random keys to sample via reservoir sampling")
	cmdCommitmentBenchLookup.Flags().Int64Var(&benchSeed, "seed", 0, "random seed for sampling (0 = use current time)")
	cmdCommitmentBenchLookup.Flags().BoolVar(&benchUseGetAsOf, "use-get-as-of", false, "use GetAsOf(math.MaxUint64) instead of GetLatest() for lookups")
	commitmentCmd.AddCommand(cmdCommitmentBenchLookup)

	// commitment bench-history-lookup
	withChain(cmdCommitmentBenchHistoryLookup)
	withDataDir(cmdCommitmentBenchHistoryLookup)
	withConfig(cmdCommitmentBenchHistoryLookup)
	withExperimentalCommitment(cmdCommitmentBenchHistoryLookup)
	cmdCommitmentBenchHistoryLookup.Flags().StringVar(&benchHistoryPrefix, "prefix", "", "hex-encoded key prefix to look up in commitment domain (empty = root lookup)")
	cmdCommitmentBenchHistoryLookup.Flags().Float64Var(&benchHistorySamplePct, "sample-percentage", 10.0, "percentage of txnums to sample from each history file's range or from MDBX (0-100)")
	cmdCommitmentBenchHistoryLookup.Flags().Int64Var(&benchHistorySeed, "seed", 0, "random seed for sampling (0 = use current time)")
	commitmentCmd.AddCommand(cmdCommitmentBenchHistoryLookup)

	rootCmd.AddCommand(commitmentCmd)
}

var commitmentCmd = &cobra.Command{
	Use:   "commitment",
	Short: "Commitment domain commands",
}

var cmdCommitmentFreeze = &cobra.Command{
	Use:          "freeze",
	Short:        "Freeze a commitment trie at the current state",
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger, ctx := debug.SetupCobra(cmd, "integration"), cmd.Context()
		if freezeTrieFlag != dbstate.TrieVariantHex {
			return fmt.Errorf("only the hex commitment trie can be frozen, not %q", freezeTrieFlag)
		}
		dirs := datadir.New(datadirCli)
		db, err := openDB(ctx, dbCfg(dbcfg.ChainDB, dirs.Chaindata), true, logger)
		if err != nil {
			return fmt.Errorf("opening DB: %w", err)
		}
		defer db.Close()

		tx, err := db.BeginTemporalRo(ctx)
		if err != nil {
			return fmt.Errorf("begin temporal tx: %w", err)
		}
		defer tx.Rollback()
		agg := db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
		txNum, err := stagedsync.FreezeHexCommitment(tx, agg)
		if err != nil {
			return fmt.Errorf("freeze commitment domain: %w", err)
		}
		fmt.Printf("froze %s at txnum %d\n", kv.CommitmentDomain, txNum)
		return nil
	},
}

// integration commitment branch
var commitmentBranchCmd = &cobra.Command{
	Use:   "branch",
	Short: "Read branch data from the commitment domain",
	Long: `Opens the commitment domain from a given datadir and reads the branch data
for the specified prefix. The prefix should be provided as hex nibbles.

Use --txnum to read the state as of a specific txnum  (historical read via GetAsOf).
Without --txnum, reads the latest state.

Examples:
  integration commitment branch --chain=mainnet --datadir ~/data/eth-mainnet --prefix aa
  integration commitment branch --datadir /path/to/datadir --prefix 0a1b
  integration commitment branch --datadir /path/to/datadir --prefix 0a1b --txnum 1000000
  integration commitment branch --datadir /path/to/datadir  # reads root (empty prefix)`,
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger, ctx := debug.SetupCobra(cmd, "integration"), cmd.Context()

		prefix, err := commitment.PrefixStringToNibbles(branchPrefixFlag)
		if err != nil {
			return fmt.Errorf("parsing prefix: %w", err)
		}

		dirs := datadir.New(datadirCli)
		chainDb, err := openDB(ctx, dbCfg(dbcfg.ChainDB, dirs.Chaindata), true, logger)
		if err != nil {
			return fmt.Errorf("opening DB: %w", err)
		}
		defer chainDb.Close()
		if statecfg.Schema.CommitmentDomain.CommitmentV3Records {
			return errors.New("not supported on commitment v3")
		}

		// Start a read-only temporal transaction
		tx, err := chainDb.BeginTemporalRo(ctx)
		if err != nil {
			return fmt.Errorf("beginning temporal tx: %w", err)
		}
		defer tx.Rollback()

		stepSize := tx.Debug().StepSize()
		if txnumFlag > 0 {
			fmt.Printf("(asOfTxNum: %d)\n", txnumFlag)
			reader := commitmentdb.NewHistoryStateReader(tx, txnumFlag)
			if err := readBranch(reader, prefix, stepSize); err != nil {
				return fmt.Errorf("reading branch: %w", err)
			}
		} else {
			// Latest state read
			sd, err := execctx.NewSharedDomains(ctx, tx, logger)
			if err != nil {
				return fmt.Errorf("creating shared domains: %w", err)
			}
			defer sd.Close()
			reader := commitmentdb.NewLatestStateReader(tx, sd, commitmentdb.LatestStateReaderOptions{})
			if err := readBranch(reader, prefix, stepSize); err != nil {
				return fmt.Errorf("reading branch: %w", err)
			}
		}
		return nil
	},
}

func readBranch(stateReader commitmentdb.StateReader, prefix []byte, stepSize uint64,
) error {
	compactKey := nibbles.HexToCompact(prefix)
	val, step, err := stateReader.Read(kv.CommitmentDomain, compactKey, stepSize)
	if err != nil {
		return fmt.Errorf("failed to get branch for prefix %x: %w", prefix, err)
	}

	fmt.Printf("Prefix: 0x%s\n", hex.EncodeToString(prefix))
	fmt.Printf("Step: %d\n", step)

	if len(val) == 0 {
		fmt.Println("Branch data: <empty>")
		return nil
	}

	fmt.Printf("Branch data (hex): %s\n", hex.EncodeToString(val))
	fmt.Printf("Branch data length: %d bytes\n", len(val))

	// Parse and display the branch data in human-readable format
	branchData := branch.BranchData(val)
	fmt.Printf("\nParsed branch data:\n%s\n", v2.BranchDataString(branchData))

	return nil
}

// rebuildOutput is a datadir a rebuild writes into instead of the source, whose
// non-commitment snapshots appear here as hardlinks.
type rebuildOutput struct {
	dirs   datadir.Dirs
	target dbstate.RebuildTarget
	source *dbstate.ErigonDBSettings
}

func refuseRebuildFromSettings(_ dbstate.RebuildTarget, source *dbstate.ErigonDBSettings, sourcePath string) error {
	if source.TrieVariantName() == dbstate.TrieVariantBin || source.TrieVariantName() == dbstate.TrieVariantHexBin {
		return fmt.Errorf("commitment rebuild: source datadir %s uses the bin commitment trie; use commitment convert-pbt", sourcePath)
	}
	return nil
}

func refuseRebuildFromSource(target dbstate.RebuildTarget, src datadir.Dirs) error {
	source, err := dbstate.ReadErigonDBSettings(src)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("commitment rebuild: read source erigondb.toml: %w", err)
	}
	return refuseRebuildFromSettings(target, source, src.DataDir)
}

func stageRebuildOutput(src datadir.Dirs, outPath string, target dbstate.RebuildTarget, resume bool, logger log.Logger) (*rebuildOutput, error) {
	if outPath == "" {
		return nil, errors.New("commitment rebuild: empty output datadir")
	}
	// Nesting either way makes the hardlink walk descend into what it is creating.
	// Checked before datadir.New, which would create that tree inside the source.
	outDataDir := datadir.Open(outPath).DataDir
	if nested, err := pathsOverlap(src.DataDir, outDataDir); err != nil {
		return nil, err
	} else if nested {
		return nil, fmt.Errorf("commitment rebuild: output datadir %s overlaps the source datadir %s", outDataDir, src.DataDir)
	}
	out := datadir.New(outPath)
	if !resume {
		hasFiles, err := datadirHasFiles(out.DataDir)
		if err != nil {
			return nil, err
		}
		if hasFiles {
			return nil, fmt.Errorf("commitment rebuild: output datadir %s is not empty; pass --resume to continue that run or point --output.datadir elsewhere", out.DataDir)
		}
	}

	existing, err := commitmentFilesIn(out.SnapDomain)
	if err != nil {
		return nil, err
	}
	if len(existing) > 0 && !resume {
		return nil, fmt.Errorf("commitment rebuild: %s already holds %d commitment files; pass --resume to continue that run or point --output.datadir elsewhere", out.SnapDomain, len(existing))
	}

	source, err := dbstate.ReadErigonDBSettings(src)
	if err != nil {
		return nil, fmt.Errorf("commitment rebuild: read source erigondb.toml: %w", err)
	}

	o := &rebuildOutput{dirs: out, target: target, source: source}
	if len(existing) > 0 {
		if err := requireKeptFilesMatchTarget(out, o.settings()); err != nil {
			return nil, err
		}
	}
	if resume {
		if err := validateStagedOutput(src, out, o.settings()); err != nil {
			return nil, err
		}
	}

	linked, err := linkSnapshotsExceptCommitment(src.Snap, out.Snap)
	if err != nil {
		return nil, err
	}

	if err := dbstate.WriteErigonDBSettings(out, o.settings()); err != nil {
		return nil, err
	}
	logger.Info("[commitment_rebuild] staged output datadir", "path", out.DataDir,
		"linkedFiles", linked, "keptCommitmentFiles", len(existing))
	return o, nil
}

func datadirHasFiles(root string) (bool, error) {
	var hasFiles bool
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path != root && !entry.IsDir() {
			hasFiles = true
		}
		return nil
	})
	return hasFiles, err
}

func validateStagedOutput(src, out datadir.Dirs, want *dbstate.ErigonDBSettings) error {
	if _, err := os.Stat(out.DataDir); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	return filepath.WalkDir(out.DataDir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(out.DataDir, path)
		if err != nil {
			return err
		}
		snapRel, err := filepath.Rel(out.Snap, path)
		if err != nil {
			return err
		}
		if snapRel == "." || strings.HasPrefix(snapRel, ".."+string(filepath.Separator)) {
			return fmt.Errorf("commitment rebuild: unexpected file outside snapshots: %s", rel)
		}
		if snapRel == dbstate.ERIGONDB_SETTINGS_FILE {
			return nil
		}
		commitmentRel, err := filepath.Rel(out.SnapDomain, path)
		if err != nil {
			return err
		}
		if commitmentRel != "." && !strings.HasPrefix(commitmentRel, ".."+string(filepath.Separator)) && isCommitmentFileName(entry.Name()) {
			return nil
		}
		sourcePath := filepath.Join(src.Snap, snapRel)
		sourceInfo, err := os.Stat(sourcePath)
		if err != nil {
			if os.IsNotExist(err) {
				return fmt.Errorf("commitment rebuild: unexpected file in resumed output: %s", snapRel)
			}
			return err
		}
		outputInfo, err := entry.Info()
		if err != nil {
			return err
		}
		if !os.SameFile(sourceInfo, outputInfo) {
			return fmt.Errorf("commitment rebuild: existing output file %s does not match source; remove it or restart with a clean output datadir", snapRel)
		}
		return nil
	})
}

// requireKeptFilesMatchTarget refuses a --resume run under a scheme other than the
// one the kept commitment files were built with. Staging is about to overwrite the
// toml that describes them, which is the only record of what they are.
func requireKeptFilesMatchTarget(out datadir.Dirs, want *dbstate.ErigonDBSettings) error {
	kept, err := dbstate.ReadErigonDBSettings(out)
	if errors.Is(err, fs.ErrNotExist) {
		kept = &dbstate.ErigonDBSettings{} // no toml: those files read as hex
	} else if err != nil {
		return fmt.Errorf("commitment rebuild: read output erigondb.toml: %w", err)
	}
	if kept.TrieVariantName() == want.TrieVariantName() && kept.TrieHashName() == want.TrieHashName() {
		return nil
	}
	return fmt.Errorf("commitment rebuild: %s holds commitment files built as %s/%s; --resume cannot continue them as %s/%s",
		out.SnapDomain, kept.TrieVariantName(), kept.TrieHashName(), want.TrieVariantName(), want.TrieHashName())
}

func (o *rebuildOutput) settings() *dbstate.ErigonDBSettings {
	refs := o.source.RefsInCommitmentBranches()
	s := &dbstate.ErigonDBSettings{
		StepSize:                       o.source.StepSize,
		StepsInFrozenFile:              o.source.StepsInFrozenFile,
		ReferencesInCommitmentBranches: &refs,
	}
	return s
}

// pathsOverlap reports whether either path is the other or contains it.
func pathsOverlap(a, b string) (bool, error) {
	absA, err := resolvePathForOverlap(a)
	if err != nil {
		return false, err
	}
	absB, err := resolvePathForOverlap(b)
	if err != nil {
		return false, err
	}
	if absA == absB {
		return true, nil
	}
	return strings.HasPrefix(absA, absB+string(filepath.Separator)) ||
		strings.HasPrefix(absB, absA+string(filepath.Separator)), nil
}

func resolvePathForOverlap(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	abs = filepath.Clean(abs)
	var missing []string
	for {
		resolved, err := filepath.EvalSymlinks(abs)
		if err == nil {
			for _, part := range slices.Backward(missing) {
				resolved = filepath.Join(resolved, part)
			}
			return filepath.Clean(resolved), nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(abs)
		if parent == abs {
			return abs, nil
		}
		missing = append(missing, filepath.Base(abs))
		abs = parent
	}
}

func isCommitmentFileName(name string) bool {
	parsed, _, ok := snaptype.ParseFileName("", name)
	return ok && (parsed.TypeString == kv.CommitmentDomain.String() || parsed.TypeString == kv.CommitmentBinDomain.String())
}

func isHexCommitmentFileName(name string) bool {
	parsed, _, ok := snaptype.ParseFileName("", name)
	return ok && parsed.TypeString == kv.CommitmentDomain.String()
}

// commitmentFileSize is one commitment .kv as it ended up on disk.
type commitmentFileSize struct {
	Name     string
	StepFrom uint64
	StepTo   uint64
	Bytes    int64
}

// commitmentFileSizes stats the commitment .kv files a rebuild left in a
// SnapDomain directory, in step order. A directory that was never written is a
// rebuild with nothing to report rather than an error.
func commitmentFileSizes(snapDomain string) ([]commitmentFileSize, error) {
	entries, err := os.ReadDir(snapDomain)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var sizes []commitmentFileSize
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".kv" || !isHexCommitmentFileName(e.Name()) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return nil, err
		}
		f := commitmentFileSize{Name: e.Name(), Bytes: info.Size()}
		if parsed, _, ok := snaptype.ParseFileName(snapDomain, e.Name()); ok {
			f.StepFrom, f.StepTo = parsed.From, parsed.To
		}
		sizes = append(sizes, f)
	}
	slices.SortFunc(sizes, func(a, b commitmentFileSize) int {
		if a.StepFrom != b.StepFrom {
			return cmp.Compare(a.StepFrom, b.StepFrom)
		}
		return cmp.Compare(a.StepTo, b.StepTo)
	})
	return sizes, nil
}

func totalCommitmentBytes(files []commitmentFileSize) int64 {
	var total int64
	for _, f := range files {
		total += f.Bytes
	}
	return total
}

// rebuildReportDir is the SnapDomain the rebuild wrote its commitment files to,
// which for an output run is the staged directory and not the source it read.
func rebuildReportDir(out *rebuildOutput, src datadir.Dirs) string {
	if out != nil {
		return out.dirs.SnapDomain
	}
	return src.SnapDomain
}

// formatRebuildReport lays the rebuild's counts and the sizes on disk out as
// tab-separated tables. Column names are part of the output: the numbers are
// meant to be pasted next to another run's.
func formatRebuildReport(files []commitmentFileSize, report *dbstate.RebuildReport) string {
	var b strings.Builder
	if report != nil {
		fmt.Fprintf(&b, "# commitment_rebuild target=%s\n", report.Target.Variant)
	}

	b.WriteString("# commitment_files\nfile\tstep_from\tstep_to\tbytes\n")
	var stepFrom, stepTo uint64
	for i, f := range files {
		if i == 0 {
			stepFrom = f.StepFrom
		}
		stepTo = max(stepTo, f.StepTo)
		fmt.Fprintf(&b, "%s\t%d\t%d\t%d\n", f.Name, f.StepFrom, f.StepTo, f.Bytes)
	}
	fmt.Fprintf(&b, "total\t%d\t%d\t%d\n", stepFrom, stepTo, totalCommitmentBytes(files))
	if report == nil {
		return b.String()
	}

	b.WriteString("\n# rebuild_ranges\nstep_from\tstep_to\ttxn_from\ttxn_to\tkeys_in_files\tkeys_processed\troot\n")
	for _, r := range report.Ranges {
		fmt.Fprintf(&b, "%d\t%d\t%d\t%d\t%d\t%d\t%x\n", r.StepFrom, r.StepTo, r.TxnFrom, r.TxnTo, r.KeysInFiles, r.KeysProcessed, r.RootHash)
	}

	b.WriteString("\n# rebuild_shards\nrange_step_from\trange_step_to\tstep_from\tstep_to\tkeys\n")
	for _, r := range report.Ranges {
		for _, s := range r.Shards {
			fmt.Fprintf(&b, "%d\t%d\t%d\t%d\t%d\n",
				r.StepFrom, r.StepTo, s.StepFrom, s.StepTo, s.Keys)
		}
	}
	return b.String()
}

func commitmentFilesIn(snapDomain string) ([]string, error) {
	entries, err := os.ReadDir(snapDomain)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var found []string
	for _, e := range entries {
		if !e.IsDir() && isHexCommitmentFileName(e.Name()) {
			found = append(found, e.Name())
		}
	}
	return found, nil
}

// linkSnapshotsExceptCommitment hardlinks srcRoot's tree into dstRoot, leaving out
// the source's commitment files and its erigondb.toml: those are the rebuild's own
// output. Destinations that already exist are kept, which is what makes a --resume
// run reuse the commitment files it produced earlier.
func linkSnapshotsExceptCommitment(srcRoot, dstRoot string) (int, error) {
	return linkSnapshotsExceptCommitmentWithSalt(srcRoot, dstRoot, false)
}

func linkSnapshotsExceptCommitmentWithSalt(srcRoot, dstRoot string, preserveSalt bool) (int, error) {
	linked := 0
	err := filepath.WalkDir(srcRoot, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(srcRoot, p)
		if err != nil {
			return err
		}
		dst := filepath.Join(dstRoot, rel)
		if d.IsDir() {
			if rel == "." {
				return nil
			}
			return os.MkdirAll(dst, 0o755)
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("commitment rebuild: %s is not a regular file; the output can only be staged from a tree the hardlink walk can reproduce", p)
		}
		if isCommitmentFileName(d.Name()) || d.Name() == dbstate.ERIGONDB_SETTINGS_FILE || d.Name() == "pbt-manifest.toml" || d.Name() == dbstate.COMMITMENT_STOP_FILE {
			return nil
		}
		if dstInfo, err := os.Lstat(dst); err == nil {
			if preserveSalt && (d.Name() == "salt-state.txt" || d.Name() == "salt.txt") {
				sourceSalt, readErr := os.ReadFile(p)
				if readErr != nil {
					return readErr
				}
				destinationSalt, readErr := os.ReadFile(dst)
				if readErr != nil {
					return readErr
				}
				if !bytes.Equal(sourceSalt, destinationSalt) {
					return fmt.Errorf("commitment rebuild: existing output file %s differs from source", rel)
				}
				return nil
			}
			srcInfo, err := d.Info()
			if err != nil {
				return err
			}
			if !os.SameFile(srcInfo, dstInfo) {
				return fmt.Errorf("commitment rebuild: existing output file %s does not match source; remove it or restart with a clean output datadir", rel)
			}
			return nil
		} else if !os.IsNotExist(err) {
			return err
		}
		if err := os.Link(p, dst); err != nil {
			return fmt.Errorf("commitment rebuild: hardlink %s: %w (the output datadir must be on the same filesystem as the source)", rel, err)
		}
		linked++
		return nil
	})
	return linked, err
}

// integration commitment rebuild
var cmdCommitmentVerify = &cobra.Command{
	Use:          "verify",
	Short:        "Fold the v3 commitment records to the stored state root, at the latest state and at --asof txNums; fails on orphan records",
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger, ctx := debug.SetupCobra(cmd, "integration"), cmd.Context()
		return commitmentVerify(ctx, logger)
	},
}

func commitmentVerify(ctx context.Context, logger log.Logger) error {
	dirs := datadir.Open(datadirCli)
	if _, _, _, err := utils.SetCommitmentV3FromFiles(dirs); err != nil {
		return err
	}
	if !statecfg.ExperimentalCommitmentV3 {
		return errors.New("verify reads v3 commitment records; run with ERIGON_COMMITMENT_V3=true")
	}
	if salt, err := dbstate.GetStateIndicesSalt(dirs, false, logger); err != nil {
		return err
	} else if salt == nil {
		return fmt.Errorf("verify needs %s", filepath.Join(dirs.Snap, "salt-state.txt"))
	}
	hasHistory, err := dbstate.HasCommitmentHistoryFiles(dirs)
	if err != nil {
		return err
	}
	if hasHistory {
		statecfg.EnableHistoricalCommitment()
	}
	agg, err := openStateFiles(ctx, dirs, logger)
	if err != nil {
		return err
	}
	defer agg.Close()
	agg.DisableAllDependencies()
	asOf := make([]uint64, len(verifyAsOf))
	for i, txNum := range verifyAsOf {
		asOf[i] = uint64(txNum)
	}
	return dbstate.VerifyCommitmentV3(ctx, agg, asOf, verifyHistory, logger)
}

var cmdCommitmentRebuild = &cobra.Command{
	Use:          "rebuild",
	Short:        "",
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger, ctx := debug.SetupCobra(cmd, "integration"), cmd.Context()
		return runCommitmentRebuild(cmd, args, logger, ctx)
	},
}

func runCommitmentRebuild(cmd *cobra.Command, _ []string, logger log.Logger, ctx context.Context) error {
	sourceDirs := datadir.Open(datadirCli)
	if _, _, _, err := utils.SetCommitmentV3FromFiles(sourceDirs); err != nil {
		return err
	}
	target, err := resolveCommitmentRebuildTarget()
	if err != nil {
		return err
	}
	target.MaxShardSteps = rebuildMaxShardSteps
	if err := checkRebuildFlags(rebuildOutputDatadir != ""); err != nil {
		return err
	}
	// The rebuild writes a file per shard and per merge; in-memory existence filters and hash indexes of those files grow the heap until the run ends.
	statecfg.Schema.CommitmentDomain.ExistenceFilter = statecfg.ExistenceFilterRandom
	commitmentRebuildOpen, clearsCommitmentState = true, !resume && !reset && rebuildOutputDatadir == ""
	defer func() { commitmentRebuildOpen, clearsCommitmentState = false, false }()
	if reset {
		db, err := openDB(ctx, dbCfg(dbcfg.ChainDB, chaindata), true, logger)
		if err != nil {
			return fmt.Errorf("opening DB: %w", err)
		}
		defer db.Close()
		return rawdbreset.Reset(ctx, db, stages.Execution)
	}
	if err := refuseRebuildFromSource(target, sourceDirs); err != nil {
		return err
	}
	var out *rebuildOutput
	if rebuildOutputDatadir != "" {
		if out, err = stageRebuildOutput(datadir.Open(datadirCli), rebuildOutputDatadir, target, resume, logger); err != nil {
			return err
		}
		datadirCli = out.dirs.DataDir
	}
	db, err := openDB(ctx, dbCfg(dbcfg.ChainDB, chaindata), out == nil, logger)
	if err != nil {
		return fmt.Errorf("opening DB: %w", err)
	}
	defer db.Close()
	return commitmentRebuild(db, cmd.Context(), logger, target, out)
}

func resolveCommitmentRebuildTarget() (dbstate.RebuildTarget, error) {
	return dbstate.DefaultRebuildTarget().Resolve()
}

var commitmentRebuildOpen, clearsCommitmentState bool

// checkRebuildFlags refuses the flag combinations a rebuild cannot honour. It runs
// before the output datadir is staged, so a refused run touches no filesystem.
func checkRebuildFlags(hasOutput bool) error {
	if clearCommitment && resume {
		return errors.New("--clear-commitment and --resume are mutually exclusive")
	}
	if noHistory && clearCommitment {
		return errors.New("--no-history and --clear-commitment are mutually exclusive")
	}
	if hasOutput && clearCommitment {
		return errors.New("--clear-commitment and --output.datadir are mutually exclusive: --clear-commitment deletes the source datadir's commitment files")
	}
	if hasOutput && reset {
		return errors.New("--reset and --output.datadir are mutually exclusive: --reset writes to the source datadir")
	}
	if hasOutput && !noHistory {
		return errors.New("--output.datadir needs --no-history: the staged directory holds no commitment history files to extend, and the with-history rebuild ignores the rebuild target")
	}
	return nil
}

func commitmentRebuildDomain(_ dbstate.RebuildTarget, _ []kv.Domain) kv.Domain {
	return kv.CommitmentDomain
}

func commitmentRebuild(db kv.TemporalRwDB, ctx context.Context, logger log.Logger, rebuildTarget dbstate.RebuildTarget, out *rebuildOutput) error {
	if err := checkRebuildFlags(out != nil); err != nil {
		return err
	}
	if reset {
		return rawdbreset.Reset(ctx, db, stages.Execution)
	}
	if !clearCommitment {
		if err := checkCommitmentTrieMatchesFiles(); err != nil {
			return err
		}
	}

	dirs := datadir.New(datadirCli)
	var source *dbstate.ErigonDBSettings
	if out != nil {
		source = out.source
	} else {
		var err error
		source, err = dbstate.ReadErigonDBSettings(dirs)
		if errors.Is(err, fs.ErrNotExist) {
			source = nil
		} else if err != nil {
			return fmt.Errorf("commitment rebuild: read source erigondb.toml: %w", err)
		}
	}
	if source != nil {
		if err := refuseRebuildFromSettings(rebuildTarget, source, dirs.DataDir); err != nil {
			return err
		}
	}
	agg := db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	rebuildDomain := commitmentRebuildDomain(rebuildTarget, agg.CommitmentDomains())

	br, _ := blocksIO(db, logger)
	cfg := stagedsync.StageTrieCfg(db, true, true, dirs.Tmp, br, dbg.MaxReorgDepth)

	rwTx, err := db.BeginTemporalRw(ctx)
	if err != nil {
		return err
	}
	defer rwTx.Rollback()
	if err := dbstate.AggTx(rwTx).AssertRetired(rwTx); err != nil {
		return err
	}

	if !clearCommitment {
		domainProgress := rwTx.Debug().DomainProgress(rebuildDomain)
		ok, err := br.TxnumReader().IsMaxTxNumPopulated(rwTx, domainProgress)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("max tx num is not populated; run: integration stage_headers --reset --datadir=<dir> --chain=<chain>")
		}
	}

	commitmentHistoryEnabled, _, err := rawdb.ReadDBCommitmentHistoryEnabled(rwTx)
	if err != nil {
		return err
	}
	if commitmentHistoryEnabled {
		statecfg.EnableHistoricalCommitment()
	}

	if resume && !commitmentHistoryEnabled && !noHistory {
		logger.Info("[commitment_rebuild] commitment history not enabled in DB; resuming in --no-history mode")
		noHistory = true
	}

	withHistory := false
	if noHistory {
		// --no-history explicitly requested: skip history regeneration entirely
		withHistory = false
	} else if commitmentHistoryEnabled {
		if clearCommitment || resume || yes {
			withHistory = true
		} else {
			fmt.Print("commitment history is enabled. Rebuild with history? (yes/no): ")
			scanner := bufio.NewScanner(os.Stdin)
			scanner.Scan()
			resp := strings.ToLower(strings.TrimSpace(scanner.Text()))
			switch resp {
			case "y", "yes":
				withHistory = true
			case "n", "no":
			default:
				return fmt.Errorf("invalid response %q: expected yes or no", resp)
			}
		}
	}

	switch {
	case out != nil:
		// The staged output holds no commitment files unless --resume asked for them,
		// so there is nothing to clear; the source datadir and its DB stay inputs.
		rwTx.Rollback()
	case !resume:
		agg.CloseFilesNoReopen()
		// remove all existing state commitment snapshots
		// when not rebuilding with history, only delete domain files (preserve existing history/index)
		if err := app.DeleteStateSnapshots(app.DeleteStateSnapshotsArgs{
			Dirs:                   dirs,
			RemoveLatest:           false,
			PromptUserBeforeDelete: !yes,
			DryRun:                 false,
			StepRange:              "0-999999",
			OnlyDomain:             !withHistory,
			DomainNames:            []string{rebuildDomain.String()},
		}); err != nil {
			return err
		}

		log.Info("Clearing commitment-related DB tables to rebuild on clean data...")
		sconf := statecfg.Schema.GetDomainCfg(rebuildDomain)
		for _, tn := range sconf.Tables() {
			log.Info("Clearing", "table", tn)
			if err := rwTx.ClearTable(tn); err != nil {
				return fmt.Errorf("failed to clear table %s: %w", tn, err)
			}
		}
		if err := rwTx.Commit(); err != nil {
			return err
		}
		if !withHistory && !clearCommitment {
			if err := rawdbreset.ResetExec(ctx, db); err != nil {
				return err
			}
		}
	default:
		rwTx.Rollback()
	}

	if clearCommitment {
		log.Info("Commitment data removed from DB and state files deleted")
		return nil
	}

	temporalDB := db.(*temporal.DB)
	if err = temporalDB.OpenStateSnapshots(ctx); err != nil { // reopen after snapshot file deletions
		return fmt.Errorf("failed to re-open aggregator: %w", err)
	}

	blockSnapBuildSema := semaphore.NewWeighted(int64(runtime.NumCPU()))
	agg.ForTestReferencesInCommitmentBranches(rebuildDomain, false)
	agg.SetSnapshotBuildSema(blockSnapBuildSema)
	agg.SetErigondbDomainStepsInFrozenFile(config3.UnboundedDomainMerge)
	agg.PresetOfflineMerge()
	agg.PeriodicalyPrintProcessSet(ctx)

	var report *dbstate.RebuildReport
	if withHistory {
		if _, err := stagedsync.RebuildPatriciaTrieWithHistory(ctx, cfg, squeeze); err != nil {
			return err
		}
	} else {
		if _, report, err = stagedsync.RebuildPatriciaTrieBasedOnFiles(ctx, cfg, squeeze, rebuildTarget); err != nil {
			return err
		}
	}

	files, err := commitmentFileSizes(rebuildReportDir(out, dirs))
	if err != nil {
		return err
	}
	fmt.Println(formatRebuildReport(files, report))
	return nil
}

// integration commitment print
var cmdCommitmentPrint = &cobra.Command{
	Use:          "print",
	Short:        "",
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger, ctx := debug.SetupCobra(cmd, "integration"), cmd.Context()
		db, err := openDB(ctx, dbCfg(dbcfg.ChainDB, chaindata), true, logger)
		if err != nil {
			return fmt.Errorf("opening DB: %w", err)
		}
		defer db.Close()

		return printCommitment(db, cmd.Context())
	},
}

// commitmentFileState describes the commitment state record of the .kv file whose last txNum is maxTxNum.
func commitmentFileState(acRo *dbstate.AggregatorRoTx, maxTxNum uint64) (string, error) {
	v3 := statecfg.Schema.CommitmentDomain.CommitmentV3Records
	key := commitment.KeyCommitmentState
	if v3 {
		key = commitment.KeyCommitmentV3State
	}
	record, found, _, fileEnd, err := acRo.DebugGetLatestFromFiles(kv.CommitmentDomain, key, maxTxNum)
	if err != nil {
		return "", fmt.Errorf("failed to get the commitment state from files: %w", err)
	}
	if !found || fileEnd != maxTxNum+1 { // an older file's record is not this file's state
		return "no state record", nil
	}
	if !v3 {
		return v2.HexTrieStateToShortString(record)
	}
	blockNum, txNum, root, err := commitment.DecodeCommitmentV3State(record)
	return fmt.Sprintf("block: %d txn: %d rootHash: %x", blockNum, txNum, root), err
}

func printCommitment(db kv.TemporalRwDB, ctx context.Context) error {
	if err := checkCommitmentTrieMatchesFiles(); err != nil {
		return err
	}
	agg := db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	blockSnapBuildSema := semaphore.NewWeighted(int64(runtime.NumCPU()))
	agg.SetSnapshotBuildSema(blockSnapBuildSema)
	agg.PeriodicalyPrintProcessSet(ctx)

	// disable hard alignment; allowing commitment and storage/account to have
	// different visibleFiles
	agg.DisableAllDependencies()

	acRo := agg.BeginFilesRo() // this tx is used to read existing domain files and closed in the end
	defer acRo.Close()
	defer acRo.MadvNormal().DisableReadAhead()

	commitmentFiles := acRo.Files(kv.CommitmentDomain)
	fmt.Printf("Commitment files: %d\n", len(commitmentFiles))
	for _, f := range commitmentFiles {
		name := filepath.Base(f.Fullpath())
		count := acRo.KeyCountInFiles(kv.CommitmentDomain, f.StartRootNum(), f.EndRootNum())
		rootString, err := commitmentFileState(acRo, f.EndRootNum()-1)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		fmt.Printf("%28s: prefixes %8s %s\n", name, common.PrettyCounter(count), rootString)
	}

	str, err := dbstate.CheckCommitmentForPrint(ctx, db)
	if err != nil {
		return fmt.Errorf("failed to check commitment: %w", err)
	}
	fmt.Printf("\n%s", str)

	return nil
}

// integration commitment convert
var cmdCommitmentConvert = &cobra.Command{
	Use:   "convert",
	Short: "Re-encode commitment domain .kv files between squeeze and key-encoding states",
	Long: `Offline converter that re-encodes existing commitment domain .kv files
between two independent axes: value squeeze state and key encoding (V1/V2).

Both flags default false. Flag value is the target state, not direction; the
tool detects the current state of each file and converts only what is needed.
Files already in the target state on disk under <datadir>/snapshots/domain/
are skipped.

It reads and writes snapshot files only: <datadir>/chaindata is never opened and may be absent.

Originals are preserved at <datadir>/snapshots/backup/domains/ for revert.

--restore is a sibling mode that moves the originals back into place and
removes the converted files. It is mutually exclusive with --squeeze and
--nibbles.v2.

--continue resumes a prior interrupted run, re-using complete shards left
in <datadir>/snap/rebuild/domain/ and converted commitment history files
whose .v, .vi, .ef and .efi all exist in snap/rebuild/{history,idx,accessor}/,
and re-doing the rest. The operator MUST pass the same --squeeze and
--nibbles.v2 values used in the original run; a mismatch silently produces
mixed-encoding output. Without --continue, a mid-run crash discards any
in-progress work in snap/rebuild/domain/ and snap/rebuild/{history,idx,accessor}/
and Phase 1 restarts from scratch. --continue is mutually exclusive with
--restore.

For --v3, history is converted when snapshots/history holds commitment .v files; --no-domain skips domain files and --no-history skips history files; a split run converts history (--no-domain) first. --no-domain with no commitment .v files, or --no-history with no commitment .kv files, is an error.

Examples:
  integration commitment convert --datadir /path/to/datadir --chain mainnet
  integration commitment convert --datadir /path/to/datadir --chain mainnet --squeeze=true
  integration commitment convert --datadir /path/to/datadir --chain mainnet --squeeze=true --nibbles.v2=true
  integration commitment convert --continue --datadir /path/to/datadir --chain mainnet --squeeze=true --nibbles.v2=true
  integration commitment convert --restore --datadir /path/to/datadir --chain mainnet
  integration commitment convert --v3 --datadir /path/to/datadir --chain mainnet`,
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger, ctx := debug.SetupCobra(cmd, "integration"), cmd.Context()
		if convertRestore && (cmd.Flags().Changed("squeeze") || cmd.Flags().Changed("nibbles.v2")) {
			return errors.New("--restore is mutually exclusive with --squeeze/--nibbles.v2")
		}
		if convertV3 && (convertRestore || cmd.Flags().Changed("squeeze") || cmd.Flags().Changed("nibbles.v2")) {
			return errors.New("--v3 is mutually exclusive with --restore/--squeeze/--nibbles.v2")
		}
		if !convertV3 && (convertNoDomain || convertNoHistory) {
			return errors.New("--no-domain and --no-history require --v3")
		}
		if convertNoDomain && convertNoHistory {
			return errors.New("--no-domain and --no-history together leave nothing to convert")
		}
		if convertRestore && convertContinue {
			return errors.New("--continue is mutually exclusive with --restore")
		}
		if convertRestore {
			return commitmentRestore(ctx, logger)
		}
		dirs := datadir.Open(datadirCli)
		_, filesFound, envName, err := utils.SetCommitmentV3FromFiles(dirs)
		if err != nil {
			return err
		}
		if statecfg.ExperimentalCommitmentV3 && !convertV3 {
			if envName != "" {
				return fmt.Errorf("commitment convert opens legacy commitment files; %s=true is set", envName)
			}
			if filesFound {
				return errors.New("commitment convert opens legacy commitment files; the datadir already holds v3 commitment files")
			}
		}
		opts := dbstate.ConvertOpts{
			TargetSqueeze:   convertSqueeze,
			TargetNibblesV2: convertNibblesV2,
			Continue:        convertContinue,
			TargetV3:        convertV3,
			NoDomain:        convertNoDomain,
			NoHistory:       convertNoHistory,
		}
		return commitmentConvertWithoutChaindata(ctx, logger, opts)
	},
}

func commitmentRestore(ctx context.Context, logger log.Logger) error {
	if err := dbstate.RestoreCommitmentFiles(ctx, datadir.New(datadirCli), logger); err != nil {
		return err
	}
	logger.Info("Commitment files restored. Next step: integration stage_exec --reset")
	return nil
}

func commitmentConvert(agg *dbstate.Aggregator, ctx context.Context, logger log.Logger, opts dbstate.ConvertOpts) error {
	agg.PresetOfflineMerge()
	agg.SetSnapshotBuildSema(semaphore.NewWeighted(int64(runtime.NumCPU())))
	agg.DisableAllDependencies()

	acRo := agg.BeginFilesRo()
	defer acRo.Close()
	// Don't defer acRo.MadvNormal().DisableReadAhead(): ConvertCommitmentFiles
	// calls agg.ReloadFiles() in Phase 5 which closes the decompressors acRo
	// references. The deferred Close itself is safe (refcount decrement +
	// nil-guarded closeFiles), but MadvNormal would dereference freed mmap.

	return dbstate.ConvertCommitmentFiles(ctx, acRo, opts, logger)
}

func openStateFiles(ctx context.Context, dirs datadir.Dirs, logger log.Logger) (*dbstate.Aggregator, error) {
	if err := dbstate.MatchCommitmentSchemaToFiles(dirs); err != nil {
		return nil, err
	}
	if err := dbstate.CheckSnapshotFileVersions(dirs); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dirs.Tmp, dir.DirPerm); err != nil { // sorts and folds spill there
		return nil, err
	}
	settings, err := dbstate.ResolveErigonDBSettings(dirs, logger, false)
	if err != nil {
		return nil, err
	}
	agg, err := dbstate.New(dirs).Logger(logger).WithErigonDBSettings(settings).Open(ctx)
	if err != nil {
		return nil, err
	}
	if err := agg.OpenFolder(nil); err != nil {
		agg.Close()
		return nil, err
	}
	return agg, nil
}

func commitmentConvertWithoutChaindata(ctx context.Context, logger log.Logger, opts dbstate.ConvertOpts) error {
	dirs := datadir.Open(datadirCli)
	if err := CheckSaltFilesExist(dirs); err != nil {
		return err
	}
	if opts.TargetV3 {
		hasHistory, err := dbstate.HasCommitmentHistoryFiles(dirs)
		if err != nil {
			return err
		}
		if hasHistory {
			statecfg.EnableHistoricalCommitment()
		}
	}
	agg, err := openStateFiles(ctx, dirs, logger)
	if err != nil {
		return err
	}
	defer agg.Close()
	if opts.TargetV3 && !opts.NoDomain {
		blockSnaps := blocksnapshots.NewRoSnapshots(ethconfig.BlocksFreezing{}, dirs.Snap, logger)
		defer blockSnaps.Close()
		if err := blockSnaps.OpenFolder(); err != nil {
			return err
		}
		rawDB, err := mdbx.New(dbcfg.ChainDB, logger).InMem(dirs.Tmp).Open(ctx)
		if err != nil {
			return err
		}
		db, err := temporal.New(rawDB, agg, blockSnaps)
		if err != nil {
			rawDB.Close()
			return err
		}
		defer db.Close()
		opts.DB, opts.TxNums = db, freezeblocks.NewBlockReader(blockSnaps).TxnumReader()
	}
	return commitmentConvert(agg, ctx, logger, opts)
}

// integration commitment visualize
var cmdCommitmentVisualize = &cobra.Command{
	Use:   "visualize [files...]",
	Short: "Visualize commitment .kv files and generate HTML analysis",
	Long: `Analyzes commitment .kv files and generates HTML visualization with charts
showing prefix length distribution, cell counters, medians, and file contents.

Examples:
  integration commitment visualize /path/to/commitment.kv
  integration commitment visualize --output /tmp/analysis /path/to/*.kv
  integration commitment visualize --state /path/to/commitment.kv  # print state only`,
	Args:         cobra.MinimumNArgs(1),
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		_ = debug.SetupCobra(cmd, "integration")
		return visualizeCommitmentFiles(args)
	},
}

// integration commitment bench-lookup
var cmdCommitmentBenchLookup = &cobra.Command{
	Use:   "bench-lookup",
	Short: "Benchmark commitment domain lookup performance",
	Long: `Benchmarks trie node lookup times in the commitment domain.
Uses reservoir sampling to select random keys and measures lookup latencies.

Examples:
  integration commitment bench-lookup --chain=mainnet --datadir ~/data/eth-mainnet
  integration commitment bench-lookup --datadir /path/to/datadir --sample-size 100000
  integration commitment bench-lookup --datadir /path/to/datadir --seed 12345`,
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := debug.SetupCobra(cmd, "integration")
		ctx := cmd.Context()

		return benchLookup(ctx, logger)
	},
}

// integration commitment bench-history-lookup
var cmdCommitmentBenchHistoryLookup = &cobra.Command{
	Use:   "bench-history-lookup",
	Short: "Benchmark commitment history lookup performance across different files",
	Long: `Benchmarks GetAsOf() lookup times for a specific key across commitment history files.
Samples txnums from each history file's range and measures lookup latencies per file.

Examples:
  integration commitment bench-history-lookup --chain=mainnet --datadir ~/data/eth-mainnet --prefix aa
  integration commitment bench-history-lookup --datadir /path/to/datadir --prefix 0a1b2c --sample-percentage 5
  integration commitment bench-history-lookup --datadir /path/to/datadir --prefix aa --seed 12345`,
	SilenceUsage: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := debug.SetupCobra(cmd, "integration")
		ctx := cmd.Context()

		return benchHistoryLookup(ctx, logger)
	},
}

type BenchStats struct {
	Count      int
	TotalTime  time.Duration
	Min        time.Duration
	Max        time.Duration
	Mean       time.Duration
	Median     time.Duration
	P50        time.Duration
	P90        time.Duration
	P95        time.Duration
	P99        time.Duration
	P999       time.Duration
	StdDev     time.Duration
	Throughput float64 // ops/sec
}

func benchLookup(ctx context.Context, logger log.Logger) error {
	if benchSampleSize <= 0 {
		return fmt.Errorf("sample-size must be positive, got %d", benchSampleSize)
	}

	seed := benchSeed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	rng := rand.New(rand.NewSource(seed))

	dirs := datadir.New(datadirCli)
	chainDb, err := openDB(ctx, dbCfg(dbcfg.ChainDB, dirs.Chaindata), true, logger)
	if err != nil {
		return fmt.Errorf("opening DB: %w", err)
	}
	defer chainDb.Close()

	agg := chainDb.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	agg.DisableAllDependencies()

	acRo := agg.BeginFilesRo()
	defer acRo.Close()

	// Sample keys from commtiment domain using reservoir sampling
	logger.Info("Sampling keys from commitment domain files...", "sampleSize", benchSampleSize)

	keys, totalCount, err := sampleCommitmentKeysFromFiles(ctx, acRo, benchSampleSize, rng, logger)
	if err != nil {
		return fmt.Errorf("failed to sample keys: %w", err)
	}

	if len(keys) == 0 {
		logger.Warn("No keys found in commitment domain")
		return nil
	}

	logger.Info("Sampled keys",
		"sampledKeys", len(keys),
		"totalKeysInFiles", totalCount,
		"sampleRate", fmt.Sprintf("%.4f%%", float64(len(keys))/float64(totalCount)*100))

	// Benchmark lookups
	logger.Info("Benchmarking lookups...", "keyCount", len(keys))

	// Shuffle keys to randomize access pattern
	rng.Shuffle(len(keys), func(i, j int) {
		keys[i], keys[j] = keys[j], keys[i]
	})

	tx, err := chainDb.BeginTemporalRo(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin temporal tx: %w", err)
	}
	defer tx.Rollback()

	var commitmentReader commitmentdb.StateReader
	if benchUseGetAsOf {
		logger.Info("Using GetAsOf(math.MaxUint64) for lookups")
		commitmentReader = commitmentdb.NewHistoryStateReader(tx, math.MaxUint64)
	} else {
		logger.Info("Using GetLatest() for lookups")
		sd, err := execctx.NewSharedDomains(ctx, tx, logger)
		if err != nil {
			return fmt.Errorf("failed to create shared domains: %w", err)
		}
		defer sd.Close()
		commitmentReader = commitmentdb.NewLatestStateReader(tx, sd, commitmentdb.LatestStateReaderOptions{})
	}
	durations := make([]time.Duration, len(keys))
	var totalSize int64
	stepSize := tx.Debug().StepSize()

	startTime := time.Now()
	for i, key := range keys {
		lookupStart := time.Now()
		val, _, err := commitmentReader.Read(kv.CommitmentDomain, key, stepSize)
		durations[i] = time.Since(lookupStart)

		if err != nil {
			logger.Warn("Lookup failed", "key", fmt.Sprintf("%x", key), "error", err)
			continue
		}
		totalSize += int64(len(val))

		// Progress logging
		if (i+1)%10000 == 0 {
			elapsed := time.Since(startTime)
			opsPerSec := float64(i+1) / elapsed.Seconds()
			logger.Info("Progress", "completed", i+1, "total", len(keys), "ops/sec", fmt.Sprintf("%.0f", opsPerSec))
		}
	}
	totalBenchTime := time.Since(startTime)

	// Calculate statistics
	stats := calculateBenchStats(durations)
	stats.Throughput = float64(len(keys)) / totalBenchTime.Seconds()

	// Print results
	printBenchResults("Commitment Domain Lookups", stats, totalSize, len(keys), totalCount)

	return nil
}

type HistoryBenchStats struct {
	Name        string
	StartTxNum  uint64
	EndTxNum    uint64
	SampleCount int
	TotalTime   time.Duration
	Stats       BenchStats
}

func benchHistoryLookup(ctx context.Context, logger log.Logger) error {
	if benchHistorySamplePct <= 0 || benchHistorySamplePct > 100 {
		return fmt.Errorf("--sample-percentage must be between 0 and 100, got %.2f", benchHistorySamplePct)
	}

	// Parse prefix from hex (empty string = root lookup)
	var prefix []byte
	var err error
	if benchHistoryPrefix != "" {
		prefix, err = hex.DecodeString(benchHistoryPrefix)
		if err != nil {
			return fmt.Errorf("invalid hex prefix %q: %w", benchHistoryPrefix, err)
		}
	}

	// Convert hex nibbles to compact bytes for commitment lookup
	compactKey := nibbles.HexToCompact(prefix)

	seed := benchHistorySeed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	rng := rand.New(rand.NewSource(seed))

	dirs := datadir.New(datadirCli)
	chainDb, err := openDB(ctx, dbCfg(dbcfg.ChainDB, dirs.Chaindata), true, logger)
	if err != nil {
		return fmt.Errorf("opening DB: %w", err)
	}
	defer chainDb.Close()

	agg := chainDb.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	agg.DisableAllDependencies()

	acRo := agg.BeginFilesRo()
	defer acRo.Close()

	// Get commitment files and filter for history .v files
	commitmentFiles := acRo.Files(kv.CommitmentDomain)

	var historyFiles []dbstate.VisibleFile
	for _, f := range commitmentFiles {
		if strings.HasSuffix(f.Fullpath(), ".v") {
			historyFiles = append(historyFiles, f)
		}
	}

	// Sort by StartRootNum for consistent ordering
	if len(historyFiles) > 0 {
		slices.SortFunc(historyFiles, func(a, b dbstate.VisibleFile) int {
			if a.StartRootNum() < b.StartRootNum() {
				return -1
			}
			if a.StartRootNum() > b.StartRootNum() {
				return 1
			}
			return 0
		})
	}

	// Find the max txnum covered by history files
	var maxFileTxNum uint64
	for _, f := range historyFiles {
		if f.EndRootNum() > maxFileTxNum {
			maxFileTxNum = f.EndRootNum()
		}
	}

	logger.Info("Found commitment history files",
		"historyFiles", len(historyFiles),
		"totalFiles", len(commitmentFiles),
		"maxFileTxNum", maxFileTxNum,
		"prefix", benchHistoryPrefix,
		"samplePercentage", benchHistorySamplePct)

	tx, err := chainDb.BeginTemporalRo(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin temporal tx: %w", err)
	}
	defer tx.Rollback()

	// Benchmark lookup in snapshot history files
	allFileStats, err := benchSnapshotsHistoryLookup(ctx, tx, historyFiles, compactKey, benchHistorySamplePct, rng, logger)
	if err != nil {
		return err
	}

	// Sample and benchmark keys from MDBX
	mdbxStats, err := benchMdbxHistoryLookup(ctx, tx, compactKey, maxFileTxNum, benchHistorySamplePct, rng, logger)
	if err != nil {
		logger.Warn("Failed to benchmark MDBX history lookups", "error", err)
	}
	allStats := allFileStats
	if mdbxStats != nil {
		allStats = append(allStats, *mdbxStats)
	}

	// Print results table
	printHistoryBenchResultsTable(prefix, compactKey, allStats)

	return nil
}

// benchSnapshotsHistoryLookup benchmarks history lookups across snapshot files
func benchSnapshotsHistoryLookup(ctx context.Context, tx kv.TemporalTx, historyFiles []dbstate.VisibleFile, compactKey []byte, samplePct float64, rng *rand.Rand, logger log.Logger) ([]HistoryBenchStats, error) {
	allFileStats := make([]HistoryBenchStats, 0, len(historyFiles))
	stepSize := tx.Debug().StepSize()

	for _, f := range historyFiles {
		fpath := f.Fullpath()
		fname := filepath.Base(fpath)
		startTxNum := f.StartRootNum()
		endTxNum := f.EndRootNum()
		txnumRange := endTxNum - startTxNum

		if txnumRange == 0 {
			logger.Warn("Skipping file with empty range", "file", fname)
			continue
		}

		// Calculate number of samples based on percentage
		sampleCount := int(float64(txnumRange) * samplePct / 100.0)

		logger.Info("Benchmarking file...",
			"file", fname,
			"startTxNum", startTxNum,
			"endTxNum", endTxNum,
			"range", txnumRange,
			"sampleCount", sampleCount)

		// Generate random sample of txnums within this file's range
		sampledTxNums := make([]uint64, sampleCount)
		for i := range sampleCount {
			// Generate random txnum in [startTxNum, endTxNum)
			sampledTxNums[i] = startTxNum + uint64(rng.Int63n(int64(txnumRange)))
		}

		// Shuffle for random access pattern
		rng.Shuffle(len(sampledTxNums), func(i, j int) {
			sampledTxNums[i], sampledTxNums[j] = sampledTxNums[j], sampledTxNums[i]
		})

		// Benchmark lookups for this file using HistoryStateReader
		durations := make([]time.Duration, 0, sampleCount)

		startTime := time.Now()
		for _, txNum := range sampledTxNums {
			// Create a HistoryStateReader for this txNum
			reader := commitmentdb.NewHistoryStateReader(tx, txNum)

			lookupStart := time.Now()
			_, _, err := reader.Read(kv.CommitmentDomain, compactKey, stepSize)
			elapsed := time.Since(lookupStart)

			if err != nil {
				logger.Warn("Lookup failed", "txNum", txNum, "error", err)
				continue
			}

			durations = append(durations, elapsed)

			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
			}
		}
		totalTime := time.Since(startTime)

		// Calculate statistics for this file
		stats := calculateBenchStats(durations)
		if len(durations) > 0 {
			stats.Throughput = float64(len(durations)) / totalTime.Seconds()
		}

		fileStats := HistoryBenchStats{
			Name:        fname,
			StartTxNum:  startTxNum,
			EndTxNum:    endTxNum,
			SampleCount: len(durations),
			TotalTime:   totalTime,
			Stats:       stats,
		}
		allFileStats = append(allFileStats, fileStats)

		logger.Info("File complete",
			"file", fname,
			"samples", len(durations),
			"throughput", fmt.Sprintf("%.0f ops/sec", stats.Throughput),
			"p50", stats.P50,
			"p99", stats.P99)
	}

	return allFileStats, nil
}

// benchMdbxHistoryLookup benchmarks history lookups for txnums in the MDBX range
func benchMdbxHistoryLookup(ctx context.Context, tx kv.TemporalTx, compactKey []byte, minTxNum uint64, samplePct float64, rng *rand.Rand, logger log.Logger) (*HistoryBenchStats, error) {
	// Get the max txnum in MDBX via DomainProgress API
	aggTx := dbstate.AggTx(tx)
	maxTxNum := aggTx.DomainProgress(kv.CommitmentDomain, tx)

	logger.Info("Finding MDBX txnum range...",
		"minTxNum", minTxNum,
		"maxTxNum", maxTxNum)

	txnumRange := maxTxNum - minTxNum
	if txnumRange <= 0 {
		logger.Info("No MDBX history entries found for txnums > minTxNum",
			"minTxNum", minTxNum,
			"maxTxNum", maxTxNum)
		return nil, nil
	}

	// Calculate number of samples based on sampling percentage
	sampleCount := int(float64(txnumRange) * samplePct / 100.0)

	logger.Info("Benchmarking MDBX history lookups...",
		"minTxNum", minTxNum,
		"maxTxNum", maxTxNum,
		"range", txnumRange,
		"sampleCount", sampleCount)

	// Generate random txnums in [minTxNum, maxTxNum)
	sampledTxNums := make([]uint64, sampleCount)
	for i := range sampleCount {
		sampledTxNums[i] = minTxNum + uint64(rng.Int63n(int64(txnumRange)))
	}

	// Shuffle for random access pattern
	rng.Shuffle(len(sampledTxNums), func(i, j int) {
		sampledTxNums[i], sampledTxNums[j] = sampledTxNums[j], sampledTxNums[i]
	})

	// Benchmark lookups using HistoryStateReader - same API as file benchmarks
	// The reader has logic to determine whether to look in snapshots or MDBX
	durations := make([]time.Duration, 0, sampleCount)
	stepSize := tx.Debug().StepSize()

	benchStart := time.Now()
	for _, txNum := range sampledTxNums {
		// Create a HistoryStateReader for this txNum
		reader := commitmentdb.NewHistoryStateReader(tx, txNum)

		lookupStart := time.Now()
		_, _, err := reader.Read(kv.CommitmentDomain, compactKey, stepSize)
		elapsed := time.Since(lookupStart)

		if err != nil {
			logger.Warn("MDBX lookup failed", "txNum", txNum, "error", err)
			continue
		}

		durations = append(durations, elapsed)

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
	}
	totalTime := time.Since(benchStart)

	// Calculate statistics
	stats := calculateBenchStats(durations)
	if len(durations) > 0 {
		stats.Throughput = float64(len(durations)) / totalTime.Seconds()
	}

	mdbxStats := &HistoryBenchStats{
		Name:        "MDBX",
		StartTxNum:  minTxNum,
		EndTxNum:    maxTxNum,
		SampleCount: len(durations),
		TotalTime:   totalTime,
		Stats:       stats,
	}

	logger.Info("MDBX benchmark complete",
		"samples", len(durations),
		"throughput", fmt.Sprintf("%.0f ops/sec", stats.Throughput),
		"p50", stats.P50,
		"p99", stats.P99)

	return mdbxStats, nil
}

func printHistoryBenchResultsTable(prefix []byte, compactKey []byte, fileStats []HistoryBenchStats) {
	fmt.Println()
	fmt.Println("================================================================================")
	fmt.Printf("  HISTORY LOOKUP BENCHMARK RESULTS\n")
	if len(prefix) == 0 {
		fmt.Printf("  Prefix: (empty - root lookup)\n")
	} else {
		fmt.Printf("  Prefix: %x\n", prefix)
	}
	fmt.Printf("  Compact Key: %x\n", compactKey)
	fmt.Println("================================================================================")
	fmt.Println()

	// Print header
	fmt.Printf("%-45s %12s %12s %8s %10s %10s %10s %10s\n",
		"File", "StartTxNum", "EndTxNum", "Samples", "Mean", "P50", "P95", "P99")
	fmt.Println(strings.Repeat("-", 127))

	// Print each file's stats
	var totalSamples int
	var totalDuration time.Duration

	for i := range fileStats {
		fs := &fileStats[i]
		fmt.Printf("%-45s %12d %12d %8d %10v %10v %10v %10v\n",
			fs.Name,
			fs.StartTxNum,
			fs.EndTxNum,
			fs.SampleCount,
			fs.Stats.Mean,
			fs.Stats.P50,
			fs.Stats.P95,
			fs.Stats.P99)

		totalSamples += fs.SampleCount
		totalDuration += fs.TotalTime
	}

	fmt.Println(strings.Repeat("-", 127))

	fmt.Println()
	fmt.Printf("  Total Files:    %d\n", len(fileStats))
	fmt.Printf("  Total Samples:  %d\n", totalSamples)
	fmt.Printf("  Total Duration: %v\n", totalDuration)
	fmt.Println()
	fmt.Println("================================================================================")
	fmt.Println()
}

// sampleCommitmentKeysFromFiles samples keys from all commitment domain .kv files using reservoir sampling.
// This iterates over ALL key-value pairs in ALL .kv files
func sampleCommitmentKeysFromFiles(ctx context.Context, acRo *dbstate.AggregatorRoTx, sampleSize int, rng *rand.Rand, logger log.Logger) ([][]byte, int, error) {
	keys := make([][]byte, 0, sampleSize)
	globalCount := 0
	lastLog := time.Now()

	commitmentFiles := acRo.Files(kv.CommitmentDomain)

	// consider .kv files only
	var commitmentKVFiles []dbstate.VisibleFile
	for _, f := range commitmentFiles {
		if strings.HasSuffix(f.Fullpath(), ".kv") {
			commitmentKVFiles = append(commitmentKVFiles, f)
		}
	}
	logger.Info("Found commitment .kv files", "kvFiles", len(commitmentKVFiles), "totalFiles", len(commitmentFiles))

	for fileIdx, f := range commitmentKVFiles {
		if err := func() error {
			fpath := f.Fullpath()
			logger.Info("Scanning file...", "file", filepath.Base(fpath), "fileIdx", fileIdx+1, "totalFiles", len(commitmentKVFiles))

			dec, err := seg.NewDecompressor(fpath)
			if err != nil {
				return fmt.Errorf("failed to create decompressor for %s: %w", fpath, err)
			}
			defer dec.Close()

			fc := statecfg.Schema.GetDomainCfg(kv.CommitmentDomain).Compression
			getter := seg.NewReader(dec.MakeGetter(), fc)

			fileKeyCount := 0
			for getter.HasNext() {
				key, _ := getter.Next(nil)
				if !getter.HasNext() {
					return fmt.Errorf("invalid key/value pair in %s", fpath)
				}
				getter.Skip() // skip value

				// Skip the "state" key
				if bytes.Equal(key, []byte("state")) {
					continue
				}

				globalCount++
				fileKeyCount++

				if len(keys) < sampleSize {
					// Reservoir not full yet - always add
					keyCopy := make([]byte, len(key))
					copy(keyCopy, key)
					keys = append(keys, keyCopy)
				} else {
					// Reservoir full - replace with probability sampleSize/globalCount
					j := rng.Intn(globalCount)
					if j < sampleSize {
						if len(keys[j]) != len(key) {
							keys[j] = make([]byte, len(key))
						}
						copy(keys[j], key)
					}
				}

				if time.Since(lastLog) > 10*time.Second {
					logger.Info("Sampling...",
						"file", filepath.Base(fpath),
						"fileKeys", fileKeyCount,
						"globalScanned", globalCount,
						"reservoir", len(keys))
					lastLog = time.Now()
				}

				select {
				case <-ctx.Done():
					return ctx.Err()
				default:
				}
			}
			logger.Info("File complete", "file", filepath.Base(fpath), "keysInFile", fileKeyCount)
			return nil
		}(); err != nil {
			return nil, 0, err
		}
	}

	return keys, globalCount, nil
}

func calculateBenchStats(durations []time.Duration) BenchStats {
	if len(durations) == 0 {
		return BenchStats{}
	}

	// Sort for percentile calculations
	sorted := make([]time.Duration, len(durations))
	copy(sorted, durations)
	slices.Sort(sorted)

	// Calculate basic stats
	var total time.Duration
	minD := sorted[0]
	maxD := sorted[len(sorted)-1]

	for _, d := range sorted {
		total += d
	}

	mean := total / time.Duration(len(sorted))

	// Calculate standard deviation
	var sumSquaredDiff float64
	meanFloat := float64(mean)
	for _, d := range sorted {
		diff := float64(d) - meanFloat
		sumSquaredDiff += diff * diff
	}
	variance := sumSquaredDiff / float64(len(sorted))
	stdDev := time.Duration(math.Sqrt(variance))

	return BenchStats{
		Count:     len(durations),
		TotalTime: total,
		Min:       minD,
		Max:       maxD,
		Mean:      mean,
		Median:    benchPercentile(sorted, 0.50),
		P50:       benchPercentile(sorted, 0.50),
		P90:       benchPercentile(sorted, 0.90),
		P95:       benchPercentile(sorted, 0.95),
		P99:       benchPercentile(sorted, 0.99),
		P999:      benchPercentile(sorted, 0.999),
		StdDev:    stdDev,
	}
}

func benchPercentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func printBenchResults(name string, stats BenchStats, totalSize int64, keyCount int, totalKeysInFiles int) {
	avgValueSize := float64(totalSize) / float64(keyCount)

	fmt.Println()
	fmt.Println("================================================================================")
	fmt.Printf("  BENCHMARK RESULTS: %s\n", name)
	fmt.Println("================================================================================")
	fmt.Println()
	fmt.Printf("  Total Keys in Files: %d\n", totalKeysInFiles)
	fmt.Printf("  Sampled Keys:        %d\n", keyCount)
	fmt.Printf("  Sample Rate:         %.4f%%\n", float64(keyCount)/float64(totalKeysInFiles)*100)
	fmt.Println()
	fmt.Printf("  Total Lookups:       %d\n", stats.Count)
	fmt.Printf("  Total Time:          %v\n", stats.TotalTime)
	fmt.Printf("  Throughput:          %.2f ops/sec\n", stats.Throughput)
	fmt.Printf("  Avg Value Size:      %.2f bytes\n", avgValueSize)
	fmt.Println()
	fmt.Println("  Latency Statistics:")
	fmt.Println("  -------------------")
	fmt.Printf("  Min:                 %v\n", stats.Min)
	fmt.Printf("  Max:                 %v\n", stats.Max)
	fmt.Printf("  Mean:                %v\n", stats.Mean)
	fmt.Printf("  Std Dev:             %v\n", stats.StdDev)
	fmt.Println()
	fmt.Println("  Percentiles:")
	fmt.Println("  ------------")
	fmt.Printf("  P50 (Median):        %v\n", stats.P50)
	fmt.Printf("  P90:                 %v\n", stats.P90)
	fmt.Printf("  P95:                 %v\n", stats.P95)
	fmt.Printf("  P99:                 %v\n", stats.P99)
	fmt.Printf("  P99.9:               %v\n", stats.P999)
	fmt.Println()
	fmt.Println("================================================================================")
	fmt.Println()
}

func visualizeCommitmentFiles(files []string) error {
	sema := make(chan struct{}, visualizeConcurrency)
	for i := 0; i < cap(sema); i++ {
		sema <- struct{}{}
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	var failed []error

	page := components.NewPage()
	page.SetLayout(components.PageFlexLayout)
	page.PageTitle = "Commitment Analysis"

	for i, fp := range files {
		fpath, pos := fp, i
		_ = pos
		<-sema

		fmt.Printf("[%d/%d] - %s..", pos+1, len(files), path.Base(fpath))

		wg.Go(func() {
			defer func() { sema <- struct{}{} }()

			stat, err := processCommitmentFile(fpath)
			if err != nil {
				fmt.Printf("processing failed: %v", err)
				mu.Lock()
				failed = append(failed, err)
				mu.Unlock()
				return
			}

			mu.Lock()
			page.AddCharts(
				prefixLenCountChart(fpath, stat),
				countersChart(fpath, stat),
				mediansChart(fpath, stat),
				fileContentsMapChart(fpath, stat),
			)
			mu.Unlock()
		})
	}
	wg.Wait()
	fmt.Println()
	if visualizePrintState || len(failed) == len(files) {
		return errors.Join(failed...)
	}

	outDir := filepath.Dir(files[0])
	if visualizeOutputDir != "" {
		outDir = visualizeOutputDir
	}
	if err := os.MkdirAll(outDir, os.ModePerm); err != nil {
		return fmt.Errorf("create output dir: %w", err)
	}
	outPath := path.Join(outDir, "analysis.html")
	fmt.Printf("rendering total graph to %s\n", outPath)

	var out bytes.Buffer
	if err := page.Render(&out); err != nil {
		return fmt.Errorf("render output file: %w", err)
	}
	if err := dir.WriteFileWithFsync(outPath, out.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write output file: %w", err)
	}
	return errors.Join(failed...)
}

type visualizeOverallStat struct {
	branches   *branch.BranchStat
	roots      *branch.BranchStat
	prefixes   map[uint64]*branch.BranchStat
	prefCount  map[uint64]uint64
	rootsCount uint64
}

func newVisualizeOverallStat() *visualizeOverallStat {
	return &visualizeOverallStat{
		branches:  new(branch.BranchStat),
		roots:     new(branch.BranchStat),
		prefixes:  make(map[uint64]*branch.BranchStat),
		prefCount: make(map[uint64]uint64),
	}
}

func extractKVPairFromCompressed(filename string, keysSink chan branch.BranchStat) error {
	defer close(keysSink)
	dec, err := seg.NewDecompressor(filename)
	if err != nil {
		return fmt.Errorf("failed to create decompressor: %w", err)
	}
	defer dec.Close()
	tv := commitment.ParseTrieVariant(visualizeTrieVariant)
	if tv == commitment.VariantBinPatriciaTrie {
		return fmt.Errorf("commitment visualize decodes hex records only, not %s", tv)
	}

	fc, err := seg.ParseFileCompression(visualizeCompression)
	if err != nil {
		return err
	}
	size := dec.Size()
	pairs := dec.Count() / 2
	cpair := 0
	depth := visualizeDepth
	var afterValPos uint64
	var key, val []byte
	getter := seg.NewReader(dec.MakeGetter(), fc)
	for getter.HasNext() {
		key, _ = getter.Next(key[:0])
		if !getter.HasNext() {
			return errors.New("invalid key/value pair during decompression")
		}
		if visualizePrintState && !bytes.Equal(key, []byte("state")) {
			getter.Skip()
			continue
		}

		val, afterValPos = getter.Next(val[:0])
		cpair++
		if bytes.Equal(key, []byte("state")) {
			str, err := v2.HexTrieStateToString(val)
			if err != nil {
				fmt.Printf("[ERR] failed to decode state: %v", err)
			}
			fmt.Printf("\n%s: %s\n", dec.FileName(), str)
			continue
		}

		if cpair%100000 == 0 {
			fmt.Printf("\r%s pair %d/%d %s/%s", filename, cpair, pairs,
				datasize.ByteSize(afterValPos).HumanReadable(), datasize.ByteSize(size).HumanReadable())
		}

		if depth > len(key) {
			continue
		}
		stat := v2.DecodeBranchAndCollectStat(key, val, tv)
		if stat == nil {
			return fmt.Errorf("failed to decode branch: %x %x", key, val)
		}
		keysSink <- *stat
	}
	return nil
}

func processCommitmentFile(fpath string) (*visualizeOverallStat, error) {
	if v, _ := version.ParseVersion(filepath.Base(fpath)); v.Major >= 3 {
		return nil, fmt.Errorf("%s holds v3 commitment records; visualize decodes legacy branches only", filepath.Base(fpath))
	}
	stats := make(chan branch.BranchStat, 8)
	errch := make(chan error, 1)
	go func() { errch <- extractKVPairFromCompressed(fpath, stats) }()

	totals := newVisualizeOverallStat()
	for s := range stats {
		if s.IsRoot {
			totals.rootsCount++
			totals.roots.Collect(&s)
		} else {
			totals.branches.Collect(&s)
		}
		totals.prefCount[s.KeySize]++

		ps, ok := totals.prefixes[s.KeySize]
		if !ok {
			ps = new(branch.BranchStat)
		}
		ps.Collect(&s)
		totals.prefixes[s.KeySize] = ps
	}

	if err := <-errch; err != nil {
		return nil, err
	}
	return totals, nil
}

func prefixLenCountChart(fname string, data *visualizeOverallStat) *charts.Pie {
	items := make([]opts.PieData, 0, len(data.prefCount))
	for prefSize, count := range data.prefCount {
		items = append(items, opts.PieData{Name: strconv.FormatUint(prefSize, 10), Value: count})
	}

	pie := charts.NewPie()
	pie.SetGlobalOptions(
		charts.WithTooltipOpts(opts.Tooltip{Show: opts.Bool(true)}),
		charts.WithTitleOpts(opts.Title{Subtitle: filepath.Base(fname), Title: "key prefix length distribution (bytes)", Top: "25"}),
	)

	pie.AddSeries("prefixLen/count", items)
	return pie
}

func fileContentsMapChart(fileName string, data *visualizeOverallStat) *charts.TreeMap {
	TreeMap := []opts.TreeMapNode{
		{Name: "prefixes"},
		{Name: "values"},
	}

	keysIndex := 0
	TreeMap[keysIndex].Children = make([]opts.TreeMapNode, len(data.prefixes))
	i := 0
	for prefSize, stat := range data.prefixes {
		TreeMap[keysIndex].Children[i] = opts.TreeMapNode{
			Name:  strconv.FormatUint(prefSize, 10),
			Value: int(stat.KeySize),
		}
		i++
	}

	valsIndex := 1
	TreeMap[valsIndex].Children = []opts.TreeMapNode{
		{
			Name:  "hashes",
			Value: int(data.branches.HashSize),
		},
		{
			Name:  "extensions",
			Value: int(data.branches.ExtSize),
		},
		{
			Name:  "accountKey",
			Value: int(data.branches.APKSize),
		},
		{
			Name:  "storageKey",
			Value: int(data.branches.SPKSize),
		},
		{
			Name:  "leafHashes",
			Value: int(data.branches.LeafHashSize),
		},
	}

	graph := charts.NewTreeMap()
	graph.SetGlobalOptions(
		charts.WithInitializationOpts(opts.Initialization{Theme: types.ThemeMacarons}),
		charts.WithLegendOpts(opts.Legend{Show: opts.Bool(true)}),
		charts.WithTooltipOpts(opts.Tooltip{
			Show:      opts.Bool(true),
			Formatter: opts.FuncOpts(visualizeToolTipFormatter),
		}),
	)

	// Add initialized data to graph.
	graph.AddSeries(filepath.Base(fileName), TreeMap).
		SetSeriesOptions(
			charts.WithTreeMapOpts(
				opts.TreeMapChart{
					UpperLabel: &opts.UpperLabel{Show: opts.Bool(true), Color: "#fff"},
					Levels: &[]opts.TreeMapLevel{
						{ // Series
							ItemStyle: &opts.ItemStyle{
								BorderColor: "#777",
								BorderWidth: 1,
								GapWidth:    1,
							},
							UpperLabel: &opts.UpperLabel{Show: opts.Bool(true)},
						},
						{ // Level
							ItemStyle: &opts.ItemStyle{
								BorderColor: "#666",
								BorderWidth: 1,
								GapWidth:    1,
							},
							Emphasis: &opts.Emphasis{
								ItemStyle: &opts.ItemStyle{BorderColor: "#555"},
							},
						},
						{ // Node
							ColorSaturation: []float32{0.35, 0.5},
							ItemStyle: &opts.ItemStyle{
								GapWidth:              1,
								BorderWidth:           0,
								BorderColorSaturation: 0.6,
							},
						},
					},
				},
			),
			charts.WithItemStyleOpts(opts.ItemStyle{BorderColor: "#fff"}),
			charts.WithLabelOpts(opts.Label{Show: opts.Bool(true), Position: "inside", Color: "White"}),
		)
	return graph
}

var visualizeToolTipFormatter = `
function (info) {
    var bytes = Number(info.value);
    const KB = 1024;
    const MB = 1024 * KB;
    const GB = 1024 * MB;

    let result;
    if (bytes >= GB) {
        result = (bytes / GB).toFixed(2) + ' GB';
    } else if (bytes >= MB) {
        result = (bytes / MB).toFixed(2) + ' MB';
    } else if (bytes >= KB) {
        result = (bytes / KB).toFixed(2) + ' KB';
    } else {
        result = bytes + ' bytes';
    }

    var formatUtil = echarts.format;
    var treePathInfo = info.treePathInfo;
    var treePath = [];
    for (var i = 1; i < treePathInfo.length; i++) {
        treePath.push(treePathInfo[i].name);
    }

    return [
        '<div class="tooltip-title" style="color: white;">' + formatUtil.encodeHTML(treePath.join('/')) + '</div>',
				'<span style="color: white;">Disk Usage: ' + result + '</span>',
    ].join('');
}
`

func countersChart(fname string, data *visualizeOverallStat) *charts.Sankey {
	sankey := charts.NewSankey()
	sankey.SetGlobalOptions(
		charts.WithLegendOpts(opts.Legend{Show: opts.Bool(true)}),
		charts.WithTooltipOpts(opts.Tooltip{Show: opts.Bool(true)}),
	)

	nodes := []opts.SankeyNode{
		{Name: "Cells"},
		{Name: "APK"},
		{Name: "SPK"},
		{Name: "Hashes"},
		{Name: "Extensions"},
		{Name: "LeafHashes"},
	}
	sankeyLink := []opts.SankeyLink{
		{Source: nodes[0].Name, Target: nodes[1].Name, Value: float32(data.branches.APKCount)},
		{Source: nodes[0].Name, Target: nodes[2].Name, Value: float32(data.branches.SPKCount)},
		{Source: nodes[0].Name, Target: nodes[3].Name, Value: float32(data.branches.HashCount)},
		{Source: nodes[0].Name, Target: nodes[4].Name, Value: float32(data.branches.ExtCount)},
		{Source: nodes[0].Name, Target: nodes[5].Name, Value: float32(data.branches.LeafHashCount)},
	}

	sankey.AddSeries("Counts "+filepath.Base(fname), nodes, sankeyLink).
		SetSeriesOptions(
			charts.WithLineStyleOpts(opts.LineStyle{
				Color:     "source",
				Curveness: 0.5,
			}),
			charts.WithLabelOpts(opts.Label{
				Show: opts.Bool(true),
			}),
		)
	return sankey
}

func mediansChart(fname string, data *visualizeOverallStat) *charts.Sankey {
	sankey := charts.NewSankey()
	sankey.SetGlobalOptions(
		charts.WithLegendOpts(opts.Legend{Show: opts.Bool(true)}),
		charts.WithTooltipOpts(opts.Tooltip{Show: opts.Bool(true)}),
	)

	nodes := []opts.SankeyNode{
		{Name: "Cells"},
		{Name: "Addr"},
		{Name: "Addr+Storage"},
		{Name: "Hashes"},
		{Name: "Extensions"},
		{Name: "LeafHashes"},
	}
	sankeyLink := []opts.SankeyLink{
		{Source: nodes[0].Name, Target: nodes[1].Name, Value: float32(data.branches.MedianAPK)},
		{Source: nodes[0].Name, Target: nodes[2].Name, Value: float32(data.branches.MedianSPK)},
		{Source: nodes[0].Name, Target: nodes[3].Name, Value: float32(data.branches.MedianHash)},
		{Source: nodes[0].Name, Target: nodes[4].Name, Value: float32(data.branches.MedianExt)},
		{Source: nodes[0].Name, Target: nodes[5].Name, Value: float32(data.branches.MedianLH)},
	}

	sankey.AddSeries("Medians "+filepath.Base(fname), nodes, sankeyLink).
		SetSeriesOptions(
			charts.WithLineStyleOpts(opts.LineStyle{
				Color:     "source",
				Curveness: 0.5,
			}),
			charts.WithLabelOpts(opts.Label{
				Show: opts.Bool(true),
			}),
		)
	return sankey
}
