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

package app

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/genesisdb"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/ethconfig"
)

func caplinStateReplayCommand(t *testing.T, corruptStateEvents bool, draw func(drawn []uint64) bool) error {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	blocks, preState, postState := tests.GetPhase0Random()
	lastSlot, genesisSlot := blocks[len(blocks)-1].Block.Slot, preState.Slot()
	dirs := datadir.New(t.TempDir())
	chainDB := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	chainConfig := *chainspec.Bloatnet.Config
	chainConfig.ChainName = "mainnet"
	require.NoError(t, chainDB.Update(t.Context(), func(tx kv.RwTx) error {
		if err := rawdb.WriteCanonicalHash(tx, chainspec.Bloatnet.GenesisHash, 0); err != nil {
			return err
		}
		return rawdb.WriteChainConfig(tx, chainspec.Bloatnet.GenesisHash, &chainConfig)
	}))
	chainDB.Close()
	for _, name := range []string{"salt-blocks.txt", "salt-state.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte{0, 0, 0, 1}, 0o644))
	}
	require.NoError(t, os.MkdirAll(dirs.CaplinGenesis, 0o755))
	require.NoError(t, genesisdb.NewGenesisDB(cfg, dirs.CaplinGenesis).Initialize(preState))
	genesisStateRoot, err := preState.HashSSZ()
	require.NoError(t, err)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := tests.LoadChain(blocks, db, t)
	syncedData := synced_data.NewSyncedDataManager(cfg, true)
	require.NoError(t, syncedData.OnHeadState(postState))
	states := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, dirs, snapshotsync.MakeCaplinStateSnapshotsTypes(db, cfg), log.New())
	defer states.Close()
	a := antiquary.NewAntiquary(t.Context(), nil, preState, state_accessors.NewStaticValidatorTable(), cfg, dirs, nil, db, states, nil, reader, syncedData, log.New(), true, true, true, false, nil)
	require.NoError(t, a.IncrementBeaconState(t.Context(), lastSlot+33))

	headRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for slot := range uint64(snaptype.CaplinMergeLimit) {
			pads := map[string]common.Hash{kv.BlockRoot: blocks[0].Block.ParentRoot, kv.StateRoot: genesisStateRoot}
			if slot >= lastSlot {
				pads[kv.BlockRoot], pads[kv.StateRoot] = headRoot, blocks[len(blocks)-1].Block.StateRoot
			}
			if slot%cfg.SlotsPerEpoch == 0 {
				pads[kv.RandaoMixes] = common.Hash{0xba, 0xdd, byte(slot), byte(slot >> 8)}
			}
			key := base_encoding.Encode64ToBytes4(slot)
			for table, pad := range pads {
				v, getErr := tx.GetOne(table, key)
				if getErr != nil {
					return getErr
				}
				if len(v) != 0 {
					continue
				}
				if putErr := tx.Put(table, key, pad[:]); putErr != nil {
					return putErr
				}
			}
		}
		if !corruptStateEvents {
			return nil
		}
		key := base_encoding.Encode64ToBytes4(genesisSlot)
		v, getErr := tx.GetOne(kv.StateEvents, key)
		if getErr != nil {
			return getErr
		}
		event := bytes.Clone(v)
		event[9]++
		return tx.Put(kv.StateEvents, key, event)
	}))
	require.NoError(t, states.DumpCaplinState(t.Context(), snaptype.CaplinMergeLimit, snaptype.CaplinMergeLimit, 0, dirs, 1, log.LvlCrit, log.New()))
	indexDB, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	tests.LoadChain(blocks, indexDB, t)
	indexDB.Close()

	seed := strconv.FormatInt(commandSeedDrawing(t, draw), 10)
	command := cli.Command{Name: "integrity", Flags: snapshotCommand.Command("integrity").Flags, Action: doIntegrity}
	return command.Run(t.Context(), []string{"integrity", "--datadir", dirs.DataDir, "--log.dir.disable", "--check", "CaplinStateReplay", "--skip-check", "TorrentPieces", "--sample", "1", "--seed", seed})
}

func commandSeedDrawing(t *testing.T, match func(drawn []uint64) bool) int64 {
	t.Helper()
	for seed := range int64(1_000_000) {
		if match(slices.Collect((integrity.SamplerCfg{Seed: seed, SampleRatio: 1.0 / 10_000}).NewSampler().BlockNums(0, snaptype.CaplinMergeLimit))) {
			return seed
		}
	}
	t.Fatal("no seed matches")
	return 0
}

func TestIntegrityCaplinStateReplay(t *testing.T) {
	const firstBlockSlot, lastBlockSlot = uint64(8288), uint64(8322)
	for _, tc := range []struct {
		name     string
		draw     func(drawn []uint64) bool
		compared uint64
	}{
		{"a slot with a block drawn", func(drawn []uint64) bool { return slices.Contains(drawn, firstBlockSlot) }, firstBlockSlot},
		{"nothing drawn", func(drawn []uint64) bool { return len(drawn) == 0 }, lastBlockSlot},
		{"only slots without a block drawn", func(drawn []uint64) bool {
			return len(drawn) > 0 && !slices.Contains(drawn, firstBlockSlot) && !slices.Contains(drawn, lastBlockSlot)
		}, lastBlockSlot},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, caplinStateReplayCommand(t, false, tc.draw))
			require.ErrorContains(t, caplinStateReplayCommand(t, true, tc.draw), fmt.Sprintf("CaplinStateReplay: slot %d: expected state root", tc.compared))
		})
	}
}
