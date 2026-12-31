// Copyright 2026 The Erigon Authors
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

package utils

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/log/v3"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/ethconfig"
)

const caplinPruneArgsEnv = "ERIGON_TEST_CAPLIN_PRUNE_ARGS"

func caplinDevnetFlags(t *testing.T, dir, config string) (string, string) {
	t.Helper()
	path := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(config), 0o600))
	return "--caplin.custom-config=" + path, "--caplin.custom-genesis=" + filepath.Join(dir, "genesis.ssz")
}

func caplinRetentionArgs(cfg clparams.CaplinConfig, flags string) []string {
	args := strings.Fields(flags)
	if cfg.Devnet != nil {
		args = append(args, "--caplin.custom-config="+cfg.CustomConfigPath, "--caplin.custom-genesis="+cfg.CustomGenesisStatePath)
	}
	return args
}

func caplinTestFlags() []cli.Flag {
	mode, distance, sidecars, pruneStates := CaplinPruneModeFlag, CaplinPruneDistanceFlag, CaplinPruneSidecarsFlag, CaplinPruneStatesFlag
	blocks, states, blobs := CaplinArchiveBlocksFlag, CaplinArchiveStatesFlag, CaplinArchiveBlobsFlag
	fromSlot, columns, noPruning := CaplinArchiveBlobsFromSlotFlag, CaplinColumnKeepSlotsFlag, CaplinDisableBlobPruningFlag
	immediate, snapgen, engineAPI := CaplinImmediateBlobBackfillFlag, CaplinEnableSnapshotGeneration, CaplinUseEngineApiFlag
	customConfig, customGenesis := CaplinCustomConfigFlag, CaplinCustomGenesisFlag
	endpoint, external := CaplinBlobsBackfillEndpointFlag, ExternalConsensusFlag
	return []cli.Flag{&mode, &distance, &sidecars, &pruneStates, &blocks, &states, &blobs, &fromSlot, &columns, &noPruning, &immediate, &snapgen, &engineAPI, &customConfig, &customGenesis, &endpoint, &external}
}

func parseCaplin(t *testing.T, networkID uint64, args ...string) (clparams.CaplinConfig, string) {
	t.Helper()
	var out bytes.Buffer
	previous := log.Root().GetHandler()
	log.Root().SetHandler(log.StreamHandler(&out, log.LogfmtFormat()))
	defer log.Root().SetHandler(previous)
	cfg := ethconfig.Config{NetworkID: networkID}
	app := &cli.Command{
		Flags: caplinTestFlags(),
		Action: func(_ context.Context, cmd *cli.Command) error {
			setCaplin(cmd, &cfg)
			return nil
		},
	}
	require.NoError(t, app.Run(context.Background(), append([]string{"test"}, args...)))
	return cfg.CaplinConfig, out.String()
}

func deprecationLines(logs string) []string {
	var lines []string
	for line := range strings.SplitSeq(logs, "\n") {
		if strings.Contains(line, "deprecated") {
			lines = append(lines, line)
		}
	}
	return lines
}

func TestCaplinPruneFlagsSetRetention(t *testing.T) {
	custom, genesis := caplinDevnetFlags(t, t.TempDir(), "MIN_EPOCHS_FOR_BLOB_SIDECARS_REQUESTS: 10\nMIN_EPOCHS_FOR_DATA_COLUMN_SIDECARS_REQUESTS: 10\n")
	from := func(slot uint64) clparams.CaplinFloor {
		return clparams.CaplinFloor{Archive: true, Slot: slot}
	}
	distance := func(slots uint64) clparams.CaplinFloor {
		return clparams.CaplinFloor{Distance: slots}
	}
	everything := clparams.CaplinRetention{Blocks: true, States: true, Sidecars: from(0)}
	allBlocks := clparams.CaplinRetention{Blocks: true}
	sidecars := func(blocks bool, f clparams.CaplinFloor) clparams.CaplinRetention {
		return clparams.CaplinRetention{Blocks: blocks, Sidecars: f}
	}
	for _, tc := range []struct {
		args    string
		network uint64
		want    clparams.CaplinRetention
	}{
		{args: ""},
		{args: "--caplin.prune.mode=minimal"},
		{args: "--caplin.prune.mode=pruned"},
		{args: "--caplin.prune.mode=archive", want: everything},
		{args: "--caplin.prune.distance=keep-all", want: allBlocks},
		{args: "--caplin.prune.mode=pruned --caplin.prune.distance=keep-all", want: allBlocks},
		{args: "--caplin.prune.states=0"},
		{args: "--caplin.prune.distance=keep-all --caplin.prune.states=keep-all", want: clparams.CaplinRetention{Blocks: true, States: true}},
		{args: "--caplin.prune.sidecars=131072", want: sidecars(false, distance(131_072))},
		{args: "--caplin.prune.sidecars=1056768", want: sidecars(false, distance(1_056_768))},
		{args: "--caplin.prune.distance=keep-all --caplin.prune.sidecars=2000000", want: sidecars(true, distance(2_000_000))},
		{args: "--caplin.prune.distance=keep-all --caplin.prune.sidecars=from:9000000", want: sidecars(true, from(9_000_000))},
		{args: "--caplin.prune.distance=keep-all --caplin.prune.sidecars=keep-all", want: sidecars(true, from(0))},
		{args: "--caplin.prune.sidecars=262144", network: chainspec.GnosisChainID, want: sidecars(false, distance(262_144))},
		{args: "--caplin.prune.sidecars=320 " + custom + " " + genesis, want: sidecars(false, distance(320))},
		{args: "--caplin.snapgen --caplin.prune.sidecars=300000", want: sidecars(false, distance(300_000))},
		{args: "--caplin.snapgen --caplin.prune.distance=keep-all --caplin.prune.sidecars=from:9000000", want: sidecars(true, from(9_000_000))},
	} {
		t.Run(tc.args, func(t *testing.T) {
			if tc.network == 0 {
				tc.network = chainspec.MainnetChainID
			}
			cfg, logs := parseCaplin(t, tc.network, strings.Fields(tc.args)...)
			require.Equal(t, tc.args != "", cfg.PruneFlagsSet)
			require.Equal(t, tc.want, cfg.Retention)
			flags := caplinRetentionArgs(cfg, cfg.Retention.Flags())
			got, _ := parseCaplin(t, tc.network, flags...)
			require.Equal(t, tc.want, got.Retention)
			require.Empty(t, deprecationLines(logs))
		})
	}
}

func TestCaplinLegacyRetentionSet(t *testing.T) {
	for _, arg := range []string{
		"--caplin.blocks-archive", "--caplin.states-archive", "--caplin.blobs-archive", "--caplin.blobs-archive-from-slot=0",
	} {
		cfg, _ := parseCaplin(t, chainspec.MainnetChainID, arg)
		require.NotZero(t, cfg.Retention, arg)
		require.False(t, cfg.PruneFlagsSet, arg)
	}
	for _, arg := range []string{"--caplin.blocks-archive=false", "--caplin.states-archive=false", "--caplin.blobs-archive=false"} {
		cfg, _ := parseCaplin(t, chainspec.MainnetChainID, arg)
		require.Zero(t, cfg.Retention, arg)
		require.False(t, cfg.PruneFlagsSet, arg)
	}
	cfg, _ := parseCaplin(t, chainspec.MainnetChainID, "--caplin.blobs-no-pruning", "--caplin.blobs-immediate-backfill", "--caplin.columns-keep-slots=1", "--caplin.snapgen")
	require.Zero(t, cfg.Retention)
	require.False(t, cfg.PruneFlagsSet)
}

func TestCaplinPruneFlagsRejectInvalidSets(t *testing.T) {
	if args, ok := os.LookupEnv(caplinPruneArgsEnv); ok {
		network, flags, _ := strings.Cut(args, " ")
		parseCaplin(t, map[string]uint64{"mainnet": chainspec.MainnetChainID, "gnosis": chainspec.GnosisChainID}[network], strings.Fields(flags)...)
		return
	}
	combined := func(flag string) string {
		return "--" + flag + " cannot be combined with the --caplin.prune.* flags"
	}
	custom := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(custom, []byte("PRESET_BASE: mainnet\n"), 0o600))
	for _, tc := range []struct {
		args, network, want string
	}{
		{args: "--caplin.prune.mode=tip", want: "--caplin.prune.mode=tip is not available yet"},
		{args: "--caplin.prune.mode=full", want: `invalid --caplin.prune.mode "full": want archive, pruned or minimal`},
		{args: "--caplin.prune.mode=archive --caplin.prune.sidecars=131072", want: "--caplin.prune.mode=archive does not take"},
		{args: "--caplin.prune.mode=minimal --caplin.prune.distance=keep-all", want: "--caplin.prune.mode=minimal does not take"},
		{args: "--caplin.prune.mode=minimal --caplin.prune.states=0", want: "--caplin.prune.mode=minimal does not take"},
		{args: "--caplin.prune.distance=1000000", want: "a block distance is not available yet"},
		{args: "--caplin.prune.distance=all", want: `invalid --caplin.prune.distance "all": want keep-all`},
		{args: "--caplin.prune.states=1000", want: `invalid --caplin.prune.states "1000": want 0 or keep-all`},
		{args: "--caplin.prune.states=keep-all", want: "--caplin.prune.states=keep-all needs --caplin.prune.distance=keep-all"},
		{args: "--caplin.prune.sidecars=131071", want: "below the sidecar window of this chain: the minimum is 131072"},
		{args: "--caplin.prune.sidecars=131072", network: "gnosis", want: "below the sidecar window of this chain: the minimum is 262144"},
		{args: "--caplin.prune.sidecars=131072 --caplin.custom-config=" + custom, want: "devnet config and genesis state paths must be set together"},
		{args: "--caplin.prune.sidecars=1056769", want: "is above the block window 1056768 and needs --caplin.prune.distance=keep-all"},
		{args: "--caplin.prune.sidecars=from:9000000", want: "--caplin.prune.sidecars=from:9000000 needs --caplin.prune.distance=keep-all"},
		{args: "--caplin.prune.sidecars=keep-all", want: "--caplin.prune.sidecars=keep-all needs --caplin.prune.distance=keep-all"},
		{args: "--caplin.prune.sidecars=4096e", want: `invalid --caplin.prune.sidecars "4096e"`},
		{args: "--caplin.prune.distance=keep-all --caplin.prune.sidecars=from:", want: `invalid --caplin.prune.sidecars "from:"`},
		{args: "--caplin.prune.distance=keep-all --caplin.prune.sidecars=from:18446744073709540001", want: "Option --caplin.prune.sidecars must be at most 18446744073709540000 to fit a full blob segment"},
		{args: "--caplin.prune.distance=keep-all --caplin.blocks-archive", want: combined("caplin.blocks-archive")},
		{args: "--caplin.prune.distance=keep-all --caplin.states-archive", want: combined("caplin.states-archive")},
		{args: "--caplin.prune.distance=keep-all --caplin.blobs-archive", want: combined("caplin.blobs-archive")},
		{args: "--caplin.prune.distance=keep-all --caplin.blobs-archive-from-slot=1", want: combined("caplin.blobs-archive-from-slot")},
		{args: "--caplin.prune.mode=minimal --caplin.columns-keep-slots=1", want: combined("caplin.columns-keep-slots")},
		{args: "--caplin.prune.mode=minimal --caplin.blobs-immediate-backfill", want: combined("caplin.blobs-immediate-backfill")},
	} {
		t.Run(tc.args, func(t *testing.T) {
			if tc.network == "" {
				tc.network = "mainnet"
			}
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCaplinPruneFlagsRejectInvalidSets$")
			cmd.Env = append(os.Environ(), caplinPruneArgsEnv+"="+tc.network+" "+tc.args)
			output, err := cmd.CombinedOutput()
			require.Error(t, err, string(output))
			require.Contains(t, string(output), "Fatal: ")
			require.Contains(t, string(output), tc.want)
		})
	}
}

func TestCaplinPruneFlagsAllowDisablingBlobPruning(t *testing.T) {
	got, _ := parseCaplin(t, chainspec.MainnetChainID, "--caplin.prune.sidecars=131072", "--caplin.blobs-no-pruning")
	require.True(t, got.BlobPruningDisabled)
	require.True(t, got.PruneFlagsSet)
	require.Empty(t, got.DeprecatedFlags)
	require.Equal(t, uint64(131_072), got.Retention.Sidecars.Distance)
}

func TestCaplinPruneFlagsAreIgnoredUnderEngineAPI(t *testing.T) {
	got, logs := parseCaplin(t, chainspec.MainnetChainID, "--caplin.use-engine-api", "--caplin.prune.mode=tip", "--caplin.blocks-archive")
	require.Equal(t, clparams.CaplinRetention{}, got.Retention)
	require.False(t, got.PruneFlagsSet)
	require.Contains(t, logs, "Caplin's prune flags are ignored when engine API is enabled")
}

func TestCaplinOldRetentionFlagsWarnWithTheNewForm(t *testing.T) {
	custom, genesis := caplinDevnetFlags(t, t.TempDir(), "MIN_EPOCHS_FOR_BLOB_SIDECARS_REQUESTS: 10\nMIN_EPOCHS_FOR_DATA_COLUMN_SIDECARS_REQUESTS: 10\n")
	const (
		singular            = " is deprecated and goes away in the next release"
		plural              = " are deprecated and go away in the next release"
		blocksForm          = "use --caplin.prune.distance=keep-all"
		sidecarsAll         = "--caplin.prune.distance=keep-all --caplin.prune.sidecars=keep-all"
		columnsCost         = "; --caplin.prune.sidecars also takes all data columns and stores whole blobs; it backfills one blob serving window"
		blockDownload       = "; forward sync waits for missing beacon blocks back to the start of the blob serving window"
		allBlocks           = "; this also downloads and keeps all beacon blocks; forward sync waits for missing beacon blocks back to Bellatrix or existing snapshots"
		fullColumns         = "; this keeps data columns for 131072 slots instead of 1000"
		columnDefault       = "; the default column window can turn lazy blob storage back on for supernodes"
		pruningEffect       = ": without it, Caplin deletes expired blob folders except those kept as history"
		noPruningHasNoForm  = "; --caplin.blobs-no-pruning has no new form"
		withPruneFlags      = "--caplin.blobs-no-pruning" + singular + "; it has no new form"
		columnsBeyondWindow = "; --caplin.columns-keep-slots has no new form with a blob archive: data columns are kept for the window of 131072 slots, older columns can be pruned"
		engineAPINoForm     = "the --caplin.prune.* flags are ignored when engine API is enabled"
		engineColumns       = "; --caplin.columns-keep-slots still applies and has no replacement in this mode"
		engineImmediate     = "; --caplin.blobs-immediate-backfill still applies and has no replacement in this mode"
	)
	for _, tc := range []struct {
		args string
		want string
	}{
		{"--caplin.blocks-archive", "--caplin.blocks-archive" + singular + "; " + blocksForm},
		{"--caplin.states-archive", "--caplin.states-archive" + singular + "; " + blocksForm + " --caplin.prune.states=keep-all"},
		{"--caplin.blobs-archive", "--caplin.blobs-archive" + singular + "; use " + sidecarsAll},
		{
			"--caplin.blocks-archive --caplin.states-archive --caplin.blobs-archive",
			"--caplin.blocks-archive, --caplin.states-archive, --caplin.blobs-archive" + plural + "; use --caplin.prune.mode=archive",
		},
		{
			"--caplin.blobs-archive-from-slot=9000000",
			"--caplin.blobs-archive-from-slot" + singular + "; use --caplin.prune.distance=keep-all --caplin.prune.sidecars=from:9000000",
		},
		{
			"--caplin.states-archive --caplin.blobs-archive-from-slot=9000000",
			"--caplin.states-archive, --caplin.blobs-archive-from-slot" + plural + "; use --caplin.prune.distance=keep-all --caplin.prune.states=keep-all --caplin.prune.sidecars=from:9000000",
		},
		{"--caplin.blobs-archive-from-slot=0", "--caplin.blobs-archive-from-slot" + singular + "; use " + sidecarsAll},
		{"--caplin.columns-keep-slots=200000", "--caplin.columns-keep-slots" + singular + "; use --caplin.prune.sidecars=200000" + columnsCost + blockDownload + "; this keeps blobs for 200000 slots instead of one serving window"},
		{
			"--caplin.columns-keep-slots=2000000",
			"--caplin.columns-keep-slots" + singular +
				"; use --caplin.prune.distance=keep-all --caplin.prune.sidecars=2000000" + columnsCost + allBlocks + "; this keeps blobs for 2000000 slots instead of one serving window",
		},
		{"--caplin.columns-keep-slots=131072", "--caplin.columns-keep-slots" + singular + "; use no new flag" + columnDefault},
		{"--caplin.columns-keep-slots=1000", "--caplin.columns-keep-slots" + singular + "; use no new flag" + columnDefault + fullColumns},
		{
			"--caplin.blobs-archive --caplin.columns-keep-slots=1000",
			"--caplin.blobs-archive, --caplin.columns-keep-slots" + plural +
				"; use " + sidecarsAll + fullColumns,
		},
		{
			"--caplin.blobs-immediate-backfill --caplin.columns-keep-slots=1000",
			"--caplin.columns-keep-slots, --caplin.blobs-immediate-backfill" + plural +
				"; use --caplin.prune.sidecars=131072" + fullColumns + blockDownload,
		},
		{
			"--caplin.blobs-archive --caplin.columns-keep-slots=200000",
			"--caplin.blobs-archive, --caplin.columns-keep-slots" + plural +
				"; use " + sidecarsAll + columnsBeyondWindow,
		},
		{"--caplin.blobs-immediate-backfill", "--caplin.blobs-immediate-backfill" + singular + "; use --caplin.prune.sidecars=131072" + blockDownload},
		{
			"--caplin.blobs-immediate-backfill --caplin.columns-keep-slots=200000",
			"--caplin.columns-keep-slots, --caplin.blobs-immediate-backfill" + plural +
				"; use --caplin.prune.sidecars=200000" + blockDownload + "; this keeps blobs for 200000 slots instead of one serving window",
		},
		{
			"--caplin.blobs-immediate-backfill " + custom + " " + genesis,
			"--caplin.blobs-immediate-backfill" + singular +
				"; use --caplin.prune.sidecars=320" + blockDownload,
		},
		{
			"--caplin.blobs-immediate-backfill --caplin.custom-config=" + filepath.Join(t.TempDir(), "missing.yaml") + " " + genesis,
			"--caplin.blobs-immediate-backfill" + singular +
				"; use --caplin.prune.sidecars=131072" + blockDownload,
		},
		{
			"--caplin.blobs-immediate-backfill --caplin.custom-config=" + filepath.Join(t.TempDir(), "missing.yaml"),
			"--caplin.blobs-immediate-backfill" + singular +
				"; use --caplin.prune.sidecars=131072" + blockDownload,
		},
		{"--caplin.blobs-immediate-backfill=false", "--caplin.blobs-immediate-backfill" + singular + "; use no new flag"},
		{"--caplin.blobs-no-pruning=false", "--caplin.blobs-no-pruning" + singular + "; use no new flag"},
		{"--caplin.columns-keep-slots=0", "--caplin.columns-keep-slots" + singular + "; use no new flag"},
		{"--caplin.use-engine-api --caplin.blobs-immediate-backfill=false", "--caplin.blobs-immediate-backfill" + singular + "; " + engineAPINoForm + engineImmediate},
		{
			"--caplin.blocks-archive --caplin.blobs-immediate-backfill",
			"--caplin.blocks-archive, --caplin.blobs-immediate-backfill" + plural + "; " +
				blocksForm + " --caplin.prune.sidecars=131072",
		},
		{"--caplin.blobs-no-pruning", "--caplin.blobs-no-pruning" + singular + "; use no new flag" + noPruningHasNoForm + pruningEffect},
		{"--caplin.prune.mode=archive --caplin.blobs-no-pruning", withPruneFlags},
		{"--caplin.prune.sidecars=131072 --caplin.blobs-no-pruning", withPruneFlags + pruningEffect},
		{"--caplin.blobs-archive --caplin.blobs-no-pruning", "--caplin.blobs-archive, --caplin.blobs-no-pruning" + plural + "; use " + sidecarsAll},
		{
			"--caplin.blobs-archive-from-slot=9000000 --caplin.blobs-no-pruning",
			"--caplin.blobs-archive-from-slot, --caplin.blobs-no-pruning" + plural + "; " +
				blocksForm + " --caplin.prune.sidecars=from:9000000" + noPruningHasNoForm + ": without it, Caplin deletes blobs older than both the start slot and the serving window",
		},
		{"--caplin.use-engine-api --caplin.blocks-archive", "--caplin.blocks-archive" + singular + "; " + engineAPINoForm},
		{"--caplin.use-engine-api --caplin.columns-keep-slots=200000", "--caplin.columns-keep-slots" + singular + "; " + engineAPINoForm + engineColumns},
		{"--caplin.use-engine-api --caplin.blobs-immediate-backfill", "--caplin.blobs-immediate-backfill" + singular + "; " + engineAPINoForm + engineImmediate},
		{"--caplin.use-engine-api --caplin.blobs-no-pruning", "--caplin.blobs-no-pruning" + singular + "; " + engineAPINoForm},
		{
			"--caplin.use-engine-api --caplin.columns-keep-slots=200000 --caplin.blobs-immediate-backfill",
			"--caplin.columns-keep-slots, --caplin.blobs-immediate-backfill" + plural + "; " + engineAPINoForm + engineColumns + engineImmediate,
		},
		{"--caplin.use-engine-api --caplin.prune.mode=archive --caplin.blobs-no-pruning", "--caplin.blobs-no-pruning" + singular + "; " + engineAPINoForm},
	} {
		t.Run(tc.args, func(t *testing.T) {
			args := strings.Fields(tc.args)
			cfg, logs := parseCaplin(t, chainspec.MainnetChainID, args...)
			if cfg.DeprecatedFlags != "" {
				require.Empty(t, deprecationLines(logs))
				_, logs = parseCaplin(t, chainspec.MainnetChainID, append(args, "--externalcl")...)
			}
			lines := deprecationLines(logs)
			require.Len(t, lines, 1)
			require.Contains(t, lines[0], `msg="`+tc.want+`"`)
			if _, replacement, ok := strings.Cut(tc.want, "; use --"); ok {
				flags, _, _ := strings.Cut(replacement, ";")
				next, _ := parseCaplin(t, chainspec.MainnetChainID, caplinRetentionArgs(cfg, "--"+flags)...)
				require.Equal(t, next.Retention, cfg.AdvisedRetention)
			}
		})
	}
}

func TestCaplinReplacementKeepsStoredRetention(t *testing.T) {
	for _, tc := range []struct {
		flag   string
		stored clparams.CaplinRetention
		want   string
	}{
		{"--caplin.blocks-archive", clparams.CaplinRetention{Blocks: true, States: true}, "use --caplin.prune.distance=keep-all --caplin.prune.states=keep-all"},
		{"--caplin.blobs-immediate-backfill", clparams.CaplinRetention{Blocks: true, States: true}, "use --caplin.prune.distance=keep-all --caplin.prune.states=keep-all --caplin.prune.sidecars=131072"},
		{"--caplin.columns-keep-slots=200000", clparams.CaplinRetention{}, "the replacement flags --caplin.prune.sidecars=200000 need a new Caplin database"},
		{"--caplin.columns-keep-slots=200000", clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true}}, "use --caplin.prune.distance=keep-all --caplin.prune.sidecars=keep-all; --caplin.columns-keep-slots has no new form with a blob archive"},
		{"--caplin.blobs-no-pruning", clparams.CaplinRetention{Blocks: true}, "use --caplin.prune.distance=keep-all; --caplin.blobs-no-pruning has no new form: without it, Caplin deletes expired blob folders except those kept as history"},
	} {
		cfg, logs := parseCaplin(t, chainspec.MainnetChainID, tc.flag)
		require.Empty(t, deprecationLines(logs))
		cfg.Retention = tc.stored
		cfg.StoredRetention = &tc.stored
		require.Contains(t, cfg.CaplinRetentionWarning(&clparams.MainnetBeaconConfig), tc.want)
	}
}

func TestCaplinImmediateBackfillAlreadyStoresWholeBlobs(t *testing.T) {
	cfg, logs := parseCaplin(t, chainspec.MainnetChainID, "--externalcl", "--caplin.blobs-immediate-backfill", "--caplin.columns-keep-slots=200000")
	require.True(t, cfg.IsArchivedMode())
	require.Contains(t, logs, "use --caplin.prune.sidecars=200000")
	require.NotContains(t, logs, "also takes all data columns and stores whole blobs")
}

func TestCaplinPrintedNewFormGivesTheRetentionOfTheOldFlags(t *testing.T) {
	const (
		current = uint64(16_000_000)
		window  = 131_072
	)
	beacon := &clparams.MainnetBeaconConfig
	for _, tc := range []struct {
		old          string
		columns      uint64
		distance     uint64
		addBlocks    bool
		newBlobFloor uint64
		note         string
	}{
		{old: "--caplin.blocks-archive"},
		{old: "--caplin.states-archive"},
		{old: "--caplin.blobs-archive"},
		{old: "--caplin.states-archive --caplin.blobs-archive"},
		{old: "--caplin.blobs-archive-from-slot=0"},
		{old: "--caplin.blobs-archive-from-slot=9000000"},
		{old: "--caplin.states-archive --caplin.blobs-archive-from-slot=9000000"},
		{old: "--caplin.columns-keep-slots=0"},
		{old: "--caplin.columns-keep-slots=1", columns: 1, note: "lazy blob storage"},
		{old: "--caplin.columns-keep-slots=131072", columns: window, note: "lazy blob storage"},
		{old: "--caplin.columns-keep-slots=200000", columns: 200_000, distance: 200_000, note: "takes all data columns and stores whole blobs"},
		{old: "--caplin.columns-keep-slots=2000000", columns: 2_000_000, distance: 2_000_000, addBlocks: true, note: "downloads and keeps all beacon blocks"},
		{old: "--caplin.blobs-archive --caplin.columns-keep-slots=200000", columns: 200_000, note: "data columns are kept for the window"},
		{old: "--caplin.blobs-immediate-backfill", distance: window, note: "forward sync waits for missing beacon blocks"},
		{old: "--caplin.blocks-archive --caplin.snapgen --caplin.blobs-immediate-backfill", distance: window, note: "a slot count builds no new blob snapshots"},
		{old: "--caplin.blobs-immediate-backfill --caplin.columns-keep-slots=200000", columns: 200_000, distance: 200_000, note: "keeps blobs for 200000 slots instead of one serving window"},
		{old: "--caplin.blobs-no-pruning", newBlobFloor: current - window, note: "deletes expired blob folders except those kept as history"},
		{old: "--caplin.blobs-archive --caplin.blobs-no-pruning"},
		{old: "--caplin.blobs-archive-from-slot=9000000 --caplin.blobs-no-pruning", newBlobFloor: 9_000_000, note: "deletes blobs older than both the start slot and the serving window"},
	} {
		t.Run(tc.old, func(t *testing.T) {
			old, logs := parseCaplin(t, chainspec.MainnetChainID, append(strings.Fields(tc.old), "--externalcl")...)
			_, form, found := strings.Cut(logs, "; use ")
			require.True(t, found, logs)
			form, _, _ = strings.Cut(form, `"`)
			form, _, _ = strings.Cut(form, ";")
			if form == "no new flag" {
				form = ""
			}
			args := strings.Fields(form)
			if old.SnapshotGenerationEnabled {
				args = append(args, "--caplin.snapgen")
			}
			got, _ := parseCaplin(t, chainspec.MainnetChainID, args...)
			want := old.Retention
			if tc.addBlocks {
				require.False(t, want.Blocks)
				want.Blocks = true
			}
			switch {
			case tc.distance != 0:
				require.Zero(t, old.Retention.Sidecars)
				want.Sidecars.Distance = tc.distance
				require.Equal(t, current-window, old.BlobRetentionFloor(beacon, current))
				require.Equal(t, current-tc.distance, got.BlobRetentionFloor(beacon, current))
				require.Equal(t, strings.Contains(tc.old, "--caplin.blobs-immediate-backfill"), old.IsArchivedMode())
				require.False(t, got.ImmediateBlobsBackfilling)
				require.True(t, got.IsArchivedMode())
			case tc.newBlobFloor != 0:
				require.Zero(t, old.BlobRetentionFloor(beacon, current))
				require.Equal(t, tc.newBlobFloor, got.BlobRetentionFloor(beacon, current), form)
			default:
				require.Equal(t, old.BlobRetentionFloor(beacon, current), got.BlobRetentionFloor(beacon, current))
			}
			require.Equal(t, want, got.Retention, form)
			require.Equal(t, tc.columns, old.ColumnKeepSlots)
			require.Zero(t, got.ColumnKeepSlots)
			if tc.columns != 0 {
				require.Equal(t, current-tc.columns, old.ColumnRetentionFloor(beacon, current))
			} else {
				require.Equal(t, current-window, old.ColumnRetentionFloor(beacon, current))
			}
			require.Equal(t, current-max(window, tc.distance), got.ColumnRetentionFloor(beacon, current))
			if tc.note != "" {
				require.Contains(t, logs, tc.note)
			}
		})
	}
	t.Run("engine API", func(t *testing.T) {
		old, logs := parseCaplin(t, chainspec.MainnetChainID, "--caplin.use-engine-api", "--caplin.columns-keep-slots=200000", "--caplin.blobs-immediate-backfill")
		got, _ := parseCaplin(t, chainspec.MainnetChainID, "--caplin.use-engine-api", "--caplin.prune.sidecars=200000")
		require.Equal(t, current-200_000, old.ColumnRetentionFloor(beacon, current))
		require.Equal(t, current-window, got.ColumnRetentionFloor(beacon, current))
		require.True(t, old.ImmediateBlobsBackfilling)
		require.False(t, got.IsArchivedMode())
		assert.NotContains(t, logs, "immediate blob backfilling is disabled")
		assert.Contains(t, logs, "Caplin still backfills one blob serving window")
		assert.Contains(t, logs, "--caplin.columns-keep-slots still applies and has no replacement")
		assert.Contains(t, logs, "--caplin.blobs-immediate-backfill still applies and has no replacement")

		archive, logs := parseCaplin(t, chainspec.MainnetChainID, "--caplin.use-engine-api", "--caplin.blobs-archive", "--caplin.blobs-immediate-backfill")
		require.False(t, archive.Retention.Sidecars.Archive)
		require.True(t, archive.ImmediateBlobsBackfilling)
		assert.NotContains(t, logs, "blob backfilling is disabled")
		assert.Contains(t, logs, "blob archive flags are ignored")
	})
}

func TestCaplinRetentionHelp(t *testing.T) {
	var out bytes.Buffer
	app := cli.Command{Writer: &out, Flags: caplinTestFlags()}
	require.NoError(t, app.Run(t.Context(), []string{"test", "--help"}))
	help := strings.Join(strings.Fields(out.String()), " ")
	assert.Equal(t, 7, strings.Count(help, "(DEPRECATED:"))
	assert.Contains(t, help, "Without a blob archive, Caplin backfills only the blob serving window.")
	assert.Contains(t, help, "behind the current slot")
	assert.Contains(t, help, "caplin/retention.json")
	assert.Contains(t, help, "A nonzero value must be at least the stored sidecar distance.")
	assert.NotContains(t, help, "pending")
}

func TestCaplinImmediateBackfillWarningUsesTheWindowOfTheChain(t *testing.T) {
	cfg, logs := parseCaplin(t, chainspec.GnosisChainID, "--externalcl", "--caplin.blobs-immediate-backfill")
	require.Contains(t, logs, "--caplin.prune.sidecars=262144")
	require.Equal(t, uint64(262_144), cfg.AdvisedRetention.Sidecars.Distance)

	cfg, logs = parseCaplin(t, 99_999, "--externalcl", "--caplin.blobs-immediate-backfill")
	require.Contains(t, logs, "--caplin.prune.sidecars=131072")
	require.Equal(t, uint64(131_072), cfg.AdvisedRetention.Sidecars.Distance)
}

func TestCaplinColumnWarningWithShorterColumnWindow(t *testing.T) {
	custom, genesis := caplinDevnetFlags(t, t.TempDir(), "MIN_EPOCHS_FOR_BLOB_SIDECARS_REQUESTS: 10\nMIN_EPOCHS_FOR_DATA_COLUMN_SIDECARS_REQUESTS: 5\n")

	_, logs := parseCaplin(t, chainspec.MainnetChainID, "--externalcl", custom, genesis, "--caplin.columns-keep-slots=200")
	require.Contains(t, logs, "use --caplin.prune.sidecars=320")

	_, logs = parseCaplin(t, chainspec.MainnetChainID, "--externalcl", custom, genesis, "--caplin.columns-keep-slots=200", "--caplin.blobs-archive")
	require.Contains(t, logs, "--caplin.columns-keep-slots has no new form with a blob archive")
}

func TestCaplinColumnWarningWithoutBlockBackfill(t *testing.T) {
	custom, genesis := caplinDevnetFlags(t, t.TempDir(), "DEPOSIT_NETWORK_ID: 99999\n")
	_, logs := parseCaplin(t, chainspec.MainnetChainID, "--externalcl", custom, genesis, "--caplin.columns-keep-slots=2000000")
	require.Contains(t, logs, "--caplin.prune.distance=keep-all --caplin.prune.sidecars=2000000")
	require.Contains(t, logs, "this network does not backfill all beacon blocks; forward sync waits for missing beacon blocks back to the start of the blob serving window")
	require.NotContains(t, logs, "downloads and keeps all beacon blocks")
}

func TestCaplinSnapshotGenerationFlagHasNoDeprecationWarning(t *testing.T) {
	_, logs := parseCaplin(t, chainspec.MainnetChainID, "--caplin.snapgen")
	require.Empty(t, deprecationLines(logs))
}
