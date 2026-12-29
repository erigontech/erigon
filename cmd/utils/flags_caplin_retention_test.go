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
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/ethconfig"
)

var updateCaplinRetentionGolden = flag.Bool("update-caplin-retention-golden", false, "rewrite the Caplin retention golden file")

const (
	caplinFlagsEnv     = "ERIGON_TEST_CAPLIN_FLAGS"
	configFileFromSlot = "config-file:blobs-archive-from-slot=9000000"
)

func parseCaplinFlags(t *testing.T, args ...string) clparams.CaplinConfig {
	t.Helper()
	blocks, states, blobs := CaplinArchiveBlocksFlag, CaplinArchiveStatesFlag, CaplinArchiveBlobsFlag
	fromSlot, noPruning, engineAPI := CaplinArchiveBlobsFromSlotFlag, CaplinDisableBlobPruningFlag, CaplinUseEngineApiFlag
	immediate, snapgen := CaplinImmediateBlobBackfillFlag, CaplinEnableSnapshotGeneration
	customConfig, customGenesis := CaplinCustomConfigFlag, CaplinCustomGenesisFlag
	var cfg ethconfig.Config
	app := &cli.Command{
		Flags: []cli.Flag{&blocks, &states, &blobs, &fromSlot, &noPruning, &engineAPI, &immediate, &snapgen, &customConfig, &customGenesis},
		Action: func(_ context.Context, cmd *cli.Command) error {
			if slices.Contains(args, configFileFromSlot) {
				require.NoError(t, cmd.Set(fromSlot.Name, "9000000"))
			}
			setCaplin(cmd, &cfg)
			return nil
		},
	}
	argv := slices.DeleteFunc(append([]string{"test"}, args...), func(arg string) bool { return arg == configFileFromSlot })
	require.NoError(t, app.Run(context.Background(), argv))
	return cfg.CaplinConfig
}

func caplinRetentionReaders(beaconCfg *clparams.BeaconChainConfig, c clparams.CaplinConfig) string {
	var blobFloors []uint64
	for _, head := range []uint64{8_700_000, 9_050_000, 14_000_000} {
		blobFloors = append(blobFloors, c.BlobRetentionFloor(beaconCfg, head))
	}
	return fmt.Sprintf("blocks=%t states=%t blobs=%t from=%d download-from=%d archived-mode=%t blob-floor=%v",
		c.Retention.Blocks, c.Retention.States, c.Retention.Sidecars.Archive, c.Retention.Sidecars.Slot, c.SnapshotBlobsFromSlot(), c.IsArchivedMode(), blobFloors)
}

func caplinRetentionRow(t *testing.T, beaconCfg *clparams.BeaconChainConfig, args []string) string {
	t.Helper()
	if !slices.Contains(args, "--"+CaplinEnableSnapshotGeneration.Name) {
		cfg := parseCaplinFlags(t, args...)
		if cfg.IsDevnet() {
			var err error
			beaconCfg, _, err = cfg.LoadDevnetConfig()
			require.NoError(t, err)
		}
		return caplinRetentionReaders(beaconCfg, cfg)
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCaplinRetentionFlagReaders$")
	cmd.Env = append(os.Environ(), caplinFlagsEnv+"="+strings.Join(args, " "))
	output, err := cmd.CombinedOutput()
	marker := "row: "
	if err != nil {
		marker = "Fatal: "
	}
	_, row, found := strings.Cut(string(output), marker)
	require.Truef(t, found, "%v: %s", err, output)
	row, _, _ = strings.Cut(row, "\n")
	if err != nil {
		return marker + row
	}
	return row
}

func TestCaplinBlobArchiveStartMustLeaveRoomForOneSegment(t *testing.T) {
	_, beaconCfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	for _, slot := range []string{"18446744073709540000", "18446744073709540001", "18446744073709551615"} {
		t.Run(slot, func(t *testing.T) {
			row := caplinRetentionRow(t, beaconCfg, []string{"--caplin.snapgen", "--caplin.blobs-archive-from-slot=" + slot})
			if slot == "18446744073709540000" {
				require.Contains(t, row, " from="+slot+" ")
				return
			}
			require.Contains(t, row, "Fatal: ")
			require.Contains(t, row, "--caplin.blobs-archive-from-slot")
		})
	}
}

func TestCaplinRetentionFlagReaders(t *testing.T) {
	_, beaconCfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	if args, ok := os.LookupEnv(caplinFlagsEnv); ok {
		fmt.Println("row: " + caplinRetentionReaders(beaconCfg, parseCaplinFlags(t, strings.Fields(args)...)))
		return
	}

	set := func(f string, values ...string) []string {
		if len(values) == 0 {
			return []string{"--" + f}
		}
		var args []string
		for _, v := range values {
			args = append(args, "--"+f+"="+v)
		}
		return args
	}
	product := func(dimensions ...[]string) [][]string {
		flagSets := [][]string{nil}
		for _, choices := range dimensions {
			var next [][]string
			for _, args := range flagSets {
				next = append(next, args)
				for _, choice := range choices {
					next = append(next, append(slices.Clip(args), choice))
				}
			}
			flagSets = next
		}
		return flagSets
	}
	fromSlot := set(CaplinArchiveBlobsFromSlotFlag.Name, "0", "9000000")
	engineAPI := set(CaplinUseEngineApiFlag.Name)
	flagSets := product(
		set(CaplinArchiveBlocksFlag.Name),
		set(CaplinArchiveStatesFlag.Name),
		set(CaplinArchiveBlobsFlag.Name),
		fromSlot,
		set(CaplinDisableBlobPruningFlag.Name),
		engineAPI,
	)
	fromSlotOrFile := append(slices.Clip(fromSlot), configFileFromSlot)
	dir := filepath.Clean(t.TempDir())
	custom, genesis := caplinDevnetFlags(t, dir, `ALTAIR_FORK_EPOCH: 74240
BELLATRIX_FORK_EPOCH: 144896
CAPELLA_FORK_EPOCH: 194048
DENEB_FORK_EPOCH: 269568
`)
	for _, args := range product(fromSlotOrFile, engineAPI, set(CaplinImmediateBlobBackfillFlag.Name)) {
		flagSets = append(flagSets, args, append(slices.Clip(args), custom, genesis))
	}
	for _, args := range product(fromSlotOrFile, engineAPI) {
		flagSets = append(flagSets, append(slices.Clip(args), "--"+CaplinEnableSnapshotGeneration.Name))
	}

	var rows []string
	for _, args := range flagSets {
		name := strings.ReplaceAll(strings.Join(args, " "), "--caplin.", "")
		name = strings.ReplaceAll(name, dir+string(filepath.Separator), "")
		rows = append(rows, fmt.Sprintf("[%s] %s", name, caplinRetentionRow(t, beaconCfg, args)))
	}

	golden := filepath.Join("testdata", "caplin_retention_flags.golden")
	if *updateCaplinRetentionGolden {
		require.NoError(t, os.WriteFile(golden, []byte(strings.Join(rows, "\n")+"\n"), 0o644))
	}
	want, err := os.ReadFile(golden)
	require.NoError(t, err, "generate with -update-caplin-retention-golden")
	wantRows := strings.Split(strings.TrimSuffix(strings.ReplaceAll(string(want), "\r\n", "\n"), "\n"), "\n")
	require.Equal(t, wantRows, rows)
}
