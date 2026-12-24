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
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/das"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/p2p/enode"
)

var updateCaplinRetentionGolden = flag.Bool("update-caplin-retention-golden", false, "rewrite the Caplin retention golden file")

func parseCaplinFlags(t *testing.T, args ...string) clparams.CaplinConfig {
	t.Helper()
	blocks, states, blobs := CaplinArchiveBlocksFlag, CaplinArchiveStatesFlag, CaplinArchiveBlobsFlag
	fromSlot, keepSlots := CaplinArchiveBlobsFromSlotFlag, CaplinColumnKeepSlotsFlag
	noPruning, engineAPI := CaplinDisableBlobPruningFlag, CaplinUseEngineApiFlag
	immediate, snapgen := CaplinImmediateBlobBackfillFlag, CaplinEnableSnapshotGeneration
	var cfg ethconfig.Config
	app := &cli.Command{
		Flags: []cli.Flag{&blocks, &states, &blobs, &fromSlot, &keepSlots, &noPruning, &engineAPI, &immediate, &snapgen},
		Action: func(_ context.Context, cmd *cli.Command) error {
			setCaplin(cmd, &cfg)
			return nil
		},
	}
	require.NoError(t, app.Run(context.Background(), append([]string{"test"}, args...)))
	return cfg.CaplinConfig
}

func caplinArchivedMode(beaconCfg *clparams.BeaconChainConfig, c clparams.CaplinConfig) bool {
	return das.NewPeerDas(nil, beaconCfg, &c, nil, nil, nil, enode.ID{}, nil, nil, nil, nil, nil).IsArchivedMode()
}

func caplinRetentionReaders(beaconCfg *clparams.BeaconChainConfig, c clparams.CaplinConfig) string {
	var blobFloors, columnFloors []uint64
	for _, head := range []uint64{8_700_000, 9_050_000, 14_000_000} {
		blobFloors = append(blobFloors, c.BlobRetentionFloor(beaconCfg, head))
		columnFloors = append(columnFloors, c.ColumnRetentionFloor(beaconCfg, head))
	}
	return fmt.Sprintf("blocks=%t states=%t blobs=%t from=%d download-from=%d archived-mode=%t blob-floor=%v column-floor=%v",
		c.Retention.Blocks.AtSlot, c.Retention.States.AtSlot, c.Retention.Sidecars.AtSlot, c.Retention.Sidecars.Slot, c.SnapshotBlobsFromSlot(), caplinArchivedMode(beaconCfg, c), blobFloors, columnFloors)
}

func TestCaplinRetentionFlagReaders(t *testing.T) {
	_, beaconCfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)

	set := func(f string, values ...string) []string {
		args := []string{""}
		if len(values) == 0 {
			return append(args, "--"+f)
		}
		for _, v := range values {
			args = append(args, "--"+f+"="+v)
		}
		return args
	}
	flagSets := [][]string{nil}
	for _, choices := range [][]string{
		set(CaplinArchiveBlocksFlag.Name),
		set(CaplinArchiveStatesFlag.Name),
		set(CaplinArchiveBlobsFlag.Name),
		set(CaplinArchiveBlobsFromSlotFlag.Name, "0", "9000000"),
		set(CaplinColumnKeepSlotsFlag.Name, "65536", "131072", "143417", "2000000"),
		set(CaplinDisableBlobPruningFlag.Name),
		set(CaplinUseEngineApiFlag.Name),
	} {
		var next [][]string
		for _, args := range flagSets {
			for _, choice := range choices {
				if choice == "" {
					next = append(next, args)
					continue
				}
				next = append(next, append(slices.Clip(args), choice))
			}
		}
		flagSets = next
	}
	flagSets = append(flagSets, []string{"--" + CaplinImmediateBlobBackfillFlag.Name})

	var rows []string
	for _, args := range flagSets {
		name := strings.ReplaceAll(strings.Join(args, " "), "--caplin.", "")
		rows = append(rows, fmt.Sprintf("[%s] %s", name, caplinRetentionReaders(beaconCfg, parseCaplinFlags(t, args...))))
	}

	golden := filepath.Join("testdata", "caplin_retention_flags.golden")
	if *updateCaplinRetentionGolden {
		require.NoError(t, os.WriteFile(golden, []byte(strings.Join(rows, "\n")+"\n"), 0o644))
	}
	want, err := os.ReadFile(golden)
	require.NoError(t, err, "generate with -update-caplin-retention-golden")
	wantRows := strings.Split(strings.TrimSuffix(string(want), "\n"), "\n")
	require.Len(t, rows, len(wantRows))
	for i, row := range rows {
		require.Equal(t, wantRows[i], row)
	}
}

func TestCaplinImmediateBlobBackfillReachesConfig(t *testing.T) {
	_, beaconCfg := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)

	require.False(t, parseCaplinFlags(t).ImmediateBlobsBackfilling)
	cfg := parseCaplinFlags(t, "--"+CaplinImmediateBlobBackfillFlag.Name)
	require.True(t, cfg.ImmediateBlobsBackfilling)
	require.True(t, caplinArchivedMode(beaconCfg, cfg))
}

func TestCaplinSnapshotGenerationReachesConfig(t *testing.T) {
	require.False(t, parseCaplinFlags(t).SnapshotGenerationEnabled)
	require.True(t, parseCaplinFlags(t, "--"+CaplinEnableSnapshotGeneration.Name).SnapshotGenerationEnabled)
}
