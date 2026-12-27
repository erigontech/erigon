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

func parseCaplin(t *testing.T, networkID uint64, args ...string) (clparams.CaplinConfig, string) {
	t.Helper()
	mode, distance, sidecars, pruneStates := CaplinPruneModeFlag, CaplinPruneDistanceFlag, CaplinPruneSidecarsFlag, CaplinPruneStatesFlag
	blocks, states, blobs := CaplinArchiveBlocksFlag, CaplinArchiveStatesFlag, CaplinArchiveBlobsFlag
	fromSlot, columns, noPruning := CaplinArchiveBlobsFromSlotFlag, CaplinColumnKeepSlotsFlag, CaplinDisableBlobPruningFlag
	immediate, snapgen, engineAPI := CaplinImmediateBlobBackfillFlag, CaplinEnableSnapshotGeneration, CaplinUseEngineApiFlag
	customConfig, customGenesis := CaplinCustomConfigFlag, CaplinCustomGenesisFlag
	var out bytes.Buffer
	previous := log.Root().GetHandler()
	log.Root().SetHandler(log.StreamHandler(&out, log.LogfmtFormat()))
	defer log.Root().SetHandler(previous)
	cfg := ethconfig.Config{NetworkID: networkID}
	app := &cli.Command{
		Flags: []cli.Flag{&mode, &distance, &sidecars, &pruneStates, &blocks, &states, &blobs, &fromSlot, &columns, &noPruning, &immediate, &snapgen, &engineAPI, &customConfig, &customGenesis},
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
			require.Equal(t, tc.args != "", cfg.RetentionSet)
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
		require.True(t, cfg.RetentionSet, arg)
		require.False(t, cfg.PruneFlagsSet, arg)
	}
	for _, arg := range []string{"--caplin.blocks-archive=false", "--caplin.states-archive=false", "--caplin.blobs-archive=false"} {
		cfg, _ := parseCaplin(t, chainspec.MainnetChainID, arg)
		require.False(t, cfg.RetentionSet, arg)
		require.False(t, cfg.PruneFlagsSet, arg)
	}
	cfg, _ := parseCaplin(t, chainspec.MainnetChainID, "--caplin.blobs-no-pruning", "--caplin.blobs-immediate-backfill", "--caplin.columns-keep-slots=1", "--caplin.snapgen")
	require.False(t, cfg.RetentionSet)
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
	require.Empty(t, got.RetentionAdvice)
	require.Equal(t, uint64(131_072), got.Retention.Sidecars.Distance)
}

func TestCaplinPruneFlagsAreIgnoredUnderEngineAPI(t *testing.T) {
	got, logs := parseCaplin(t, chainspec.MainnetChainID, "--caplin.use-engine-api", "--caplin.prune.mode=tip", "--caplin.blocks-archive")
	require.Equal(t, clparams.CaplinRetention{}, got.Retention)
	require.False(t, got.RetentionSet)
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
		columnsCost         = "; --caplin.prune.sidecars also takes all data columns and stores whole blobs"
		pruningEffect       = ": without it, Caplin deletes expired blob folders except those kept as history"
		noPruningHasNoForm  = "; --caplin.blobs-no-pruning has no new form"
		withPruneFlags      = "--caplin.blobs-no-pruning" + singular + "; it has no new form"
		columnsBeyondWindow = "; --caplin.columns-keep-slots has no new form with a blob archive: data columns are kept for the window"
		engineAPINoForm     = "the --caplin.prune.* flags are ignored when engine API is enabled"
	)
	for _, tc := range []struct {
		args   string
		want   string
		advice string
	}{
		{"--caplin.blocks-archive", "--caplin.blocks-archive" + singular + "; " + blocksForm, ""},
		{"--caplin.states-archive", "--caplin.states-archive" + singular + "; " + blocksForm + " --caplin.prune.states=keep-all", ""},
		{"--caplin.blobs-archive", "--caplin.blobs-archive" + singular + "; use " + sidecarsAll, ""},
		{
			"--caplin.blocks-archive --caplin.states-archive --caplin.blobs-archive",
			"--caplin.blocks-archive, --caplin.states-archive, --caplin.blobs-archive" + plural + "; use --caplin.prune.mode=archive",
			"",
		},
		{
			"--caplin.blobs-archive-from-slot=9000000",
			"--caplin.blobs-archive-from-slot" + singular + "; use --caplin.prune.distance=keep-all --caplin.prune.sidecars=from:9000000",
			"",
		},
		{
			"--caplin.states-archive --caplin.blobs-archive-from-slot=9000000",
			"--caplin.states-archive, --caplin.blobs-archive-from-slot" + plural + "; use --caplin.prune.distance=keep-all --caplin.prune.states=keep-all --caplin.prune.sidecars=from:9000000",
			"",
		},
		{"--caplin.blobs-archive-from-slot=0", "--caplin.blobs-archive-from-slot" + singular + "; use " + sidecarsAll, ""},
		{"--caplin.columns-keep-slots=200000", "--caplin.columns-keep-slots" + singular, "use --caplin.prune.sidecars=200000" + columnsCost},
		{
			"--caplin.columns-keep-slots=2000000",
			"--caplin.columns-keep-slots" + singular,
			"use --caplin.prune.distance=keep-all --caplin.prune.sidecars=2000000" + columnsCost,
		},
		{"--caplin.columns-keep-slots=131072", "--caplin.columns-keep-slots" + singular, "use no new flag"},
		{"--caplin.columns-keep-slots=1000", "--caplin.columns-keep-slots" + singular, "use no new flag"},
		{
			"--caplin.blobs-archive --caplin.columns-keep-slots=200000",
			"--caplin.blobs-archive, --caplin.columns-keep-slots" + plural,
			"use " + sidecarsAll + columnsBeyondWindow,
		},
		{"--caplin.blobs-immediate-backfill", "--caplin.blobs-immediate-backfill" + singular, "use --caplin.prune.sidecars=131072"},
		{
			"--caplin.blobs-immediate-backfill " + custom + " " + genesis,
			"--caplin.blobs-immediate-backfill" + singular,
			"use --caplin.prune.sidecars=320",
		},
		{
			"--caplin.blobs-immediate-backfill --caplin.custom-config=" + filepath.Join(t.TempDir(), "missing.yaml") + " " + genesis,
			"--caplin.blobs-immediate-backfill" + singular,
			"use --caplin.prune.sidecars=131072",
		},
		{
			"--caplin.blobs-immediate-backfill --caplin.custom-config=" + filepath.Join(t.TempDir(), "missing.yaml"),
			"--caplin.blobs-immediate-backfill" + singular,
			"use --caplin.prune.sidecars=131072",
		},
		{"--caplin.blobs-immediate-backfill=false", "--caplin.blobs-immediate-backfill" + singular + "; use no new flag", ""},
		{"--caplin.blobs-no-pruning=false", "--caplin.blobs-no-pruning" + singular + "; use no new flag", ""},
		{"--caplin.columns-keep-slots=0", "--caplin.columns-keep-slots" + singular + "; use no new flag", ""},
		{"--caplin.use-engine-api --caplin.blobs-immediate-backfill=false", "--caplin.blobs-immediate-backfill" + singular + "; " + engineAPINoForm, ""},
		{
			"--caplin.blocks-archive --caplin.blobs-immediate-backfill",
			"--caplin.blocks-archive, --caplin.blobs-immediate-backfill" + plural,
			blocksForm + " --caplin.prune.sidecars=131072",
		},
		{"--caplin.blobs-no-pruning", "--caplin.blobs-no-pruning" + singular, "use no new flag" + noPruningHasNoForm + pruningEffect},
		{"--caplin.prune.mode=archive --caplin.blobs-no-pruning", withPruneFlags, ""},
		{"--caplin.prune.sidecars=131072 --caplin.blobs-no-pruning", withPruneFlags + pruningEffect, ""},
		{"--caplin.blobs-archive --caplin.blobs-no-pruning", "--caplin.blobs-archive, --caplin.blobs-no-pruning" + plural, "use " + sidecarsAll},
		{
			"--caplin.blobs-archive-from-slot=9000000 --caplin.blobs-no-pruning",
			"--caplin.blobs-archive-from-slot, --caplin.blobs-no-pruning" + plural,
			blocksForm + " --caplin.prune.sidecars=from:9000000" + noPruningHasNoForm + ": without it, Caplin deletes blobs older than both the start slot and the serving window",
		},
		{"--caplin.use-engine-api --caplin.blocks-archive", "--caplin.blocks-archive" + singular + "; " + engineAPINoForm, ""},
		{"--caplin.use-engine-api --caplin.columns-keep-slots=200000", "--caplin.columns-keep-slots" + singular + "; " + engineAPINoForm, engineAPINoForm},
		{"--caplin.use-engine-api --caplin.blobs-immediate-backfill", "--caplin.blobs-immediate-backfill" + singular + "; " + engineAPINoForm, engineAPINoForm},
		{"--caplin.use-engine-api --caplin.blobs-no-pruning", "--caplin.blobs-no-pruning" + singular + "; " + engineAPINoForm, engineAPINoForm},
		{
			"--caplin.use-engine-api --caplin.columns-keep-slots=200000 --caplin.blobs-immediate-backfill",
			"--caplin.columns-keep-slots, --caplin.blobs-immediate-backfill" + plural + "; " + engineAPINoForm,
			engineAPINoForm,
		},
		{"--caplin.use-engine-api --caplin.prune.mode=archive --caplin.blobs-no-pruning", "--caplin.blobs-no-pruning" + singular + "; " + engineAPINoForm, ""},
	} {
		t.Run(tc.args, func(t *testing.T) {
			cfg, logs := parseCaplin(t, chainspec.MainnetChainID, strings.Fields(tc.args)...)
			lines := deprecationLines(logs)
			require.Len(t, lines, 1)
			require.Contains(t, lines[0], `msg="`+tc.want+`"`)
			require.Equal(t, tc.advice, cfg.RetentionAdvice)
			if strings.HasPrefix(tc.advice, "use --") {
				flags, _, _ := strings.Cut(strings.TrimPrefix(tc.advice, "use "), ";")
				next, _ := parseCaplin(t, chainspec.MainnetChainID, caplinRetentionArgs(cfg, flags)...)
				require.Equal(t, next.Retention, cfg.AdvisedRetention)
			} else if tc.advice != "" {
				require.Equal(t, clparams.CaplinRetention{}, cfg.AdvisedRetention)
			}
		})
	}
}

func TestCaplinImmediateBackfillAlreadyStoresWholeBlobs(t *testing.T) {
	cfg, logs := parseCaplin(t, chainspec.MainnetChainID, "--caplin.blobs-immediate-backfill", "--caplin.columns-keep-slots=200000")
	require.True(t, cfg.IsArchivedMode())
	require.Contains(t, cfg.RetentionAdvice, "use --caplin.prune.sidecars=200000")
	require.NotContains(t, cfg.RetentionAdvice, "also takes all data columns and stores whole blobs")
	require.NotContains(t, logs, "also takes all data columns and stores whole blobs")
}

func TestCaplinPrintedNewFormGivesTheRetentionOfTheOldFlags(t *testing.T) {
	for _, old := range []string{
		"--caplin.blocks-archive",
		"--caplin.states-archive",
		"--caplin.blobs-archive",
		"--caplin.states-archive --caplin.blobs-archive",
		"--caplin.blobs-archive-from-slot=9000000",
		"--caplin.states-archive --caplin.blobs-archive-from-slot=9000000",
	} {
		t.Run(old, func(t *testing.T) {
			want, logs := parseCaplin(t, chainspec.MainnetChainID, strings.Fields(old)...)
			_, form, found := strings.Cut(logs, "; use ")
			require.True(t, found, logs)
			form, _, _ = strings.Cut(form, `"`)
			got, _ := parseCaplin(t, chainspec.MainnetChainID, strings.Fields(form)...)
			require.Equal(t, want.Retention, got.Retention, form)
		})
	}
}

func TestCaplinImmediateBackfillWarningUsesTheWindowOfTheChain(t *testing.T) {
	cfg, _ := parseCaplin(t, chainspec.GnosisChainID, "--caplin.blobs-immediate-backfill")
	require.Contains(t, cfg.RetentionAdvice, "--caplin.prune.sidecars=262144")
	require.Equal(t, uint64(262_144), cfg.AdvisedRetention.Sidecars.Distance)

	cfg, _ = parseCaplin(t, 99_999, "--caplin.blobs-immediate-backfill")
	require.Contains(t, cfg.RetentionAdvice, "--caplin.prune.sidecars=131072")
	require.Equal(t, uint64(131_072), cfg.AdvisedRetention.Sidecars.Distance)
}

func TestCaplinColumnWarningWithShorterColumnWindow(t *testing.T) {
	custom, genesis := caplinDevnetFlags(t, t.TempDir(), "MIN_EPOCHS_FOR_BLOB_SIDECARS_REQUESTS: 10\nMIN_EPOCHS_FOR_DATA_COLUMN_SIDECARS_REQUESTS: 5\n")

	cfg, _ := parseCaplin(t, chainspec.MainnetChainID, custom, genesis, "--caplin.columns-keep-slots=200")
	require.Contains(t, cfg.RetentionAdvice, "use --caplin.prune.sidecars=320")

	cfg, _ = parseCaplin(t, chainspec.MainnetChainID, custom, genesis, "--caplin.columns-keep-slots=200", "--caplin.blobs-archive")
	require.Contains(t, cfg.RetentionAdvice, "--caplin.columns-keep-slots has no new form with a blob archive")
}

func TestCaplinSnapshotGenerationFlagHasNoDeprecationWarning(t *testing.T) {
	_, logs := parseCaplin(t, chainspec.MainnetChainID, "--caplin.snapgen")
	require.Empty(t, deprecationLines(logs))
}
