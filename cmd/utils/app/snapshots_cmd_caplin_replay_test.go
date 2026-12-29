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
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/genesisdb"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	"github.com/erigontech/erigon/common/dir"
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

func caplinStateDatadir(t *testing.T, slotsPerFile uint64, corruptStateEvents bool) datadir.Dirs {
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
	require.NoError(t, genesisdb.NewGenesisDB(cfg, dirs.CaplinGenesis).Initialize(preState))
	genesisStateRoot, err := preState.HashSSZ()
	require.NoError(t, err)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := tests.LoadChain(blocks, db, t)
	syncedData := synced_data.NewSyncedDataManager(cfg, true)
	require.NoError(t, syncedData.OnHeadState(postState))
	states := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, dirs, snapshotsync.MakeCaplinStateSnapshotsTypes(db, cfg), log.New())
	defer states.Close()
	a := antiquary.NewAntiquary(t.Context(), nil, preState, state_accessors.NewStaticValidatorTable(), cfg, dirs, nil, db, states, nil, reader, syncedData, log.New(), true, true, true, false, 0, nil, nil)
	require.NoError(t, a.IncrementBeaconState(t.Context(), lastSlot+33))

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if padErr := tests.PadReplayRows(tx, blocks, snaptype.CaplinMergeLimit, cfg.SlotsPerEpoch, genesisStateRoot); padErr != nil {
			return padErr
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
	require.NoError(t, states.DumpCaplinState(t.Context(), snaptype.CaplinMergeLimit, slotsPerFile, 0, dirs, 1, log.LvlCrit, log.New()))
	indexDB, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	tests.LoadChain(blocks, indexDB, t)
	indexDB.Close()
	return dirs
}

func TestCaplinStateRequiresSlotZeroWithOrWithoutStateArchive(t *testing.T) {
	const firstSlot = snaptype.CaplinMergeLimit / 2
	dirs := caplinStateDatadir(t, firstSlot, false)
	check := func(states bool) error {
		db, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
		require.NoError(t, err)
		err = db.Update(t.Context(), func(tx kv.RwTx) error {
			return beacon_indicies.WriteCaplinRetention(tx, clparams.CaplinRetention{Blocks: true, States: states})
		})
		db.Close()
		require.NoError(t, err)
		command := cli.Command{Name: "integrity", Flags: snapshotCommand.Command("integrity").Flags, Action: doIntegrity}
		return command.Run(t.Context(), []string{"integrity", "--datadir", dirs.DataDir, "--check", "CaplinState"})
	}
	require.NoError(t, check(false))
	require.NoError(t, check(true))

	typ := snaptype.BlockRoot
	require.NoError(t, dir.RemoveFile(filepath.Join(dirs.SnapCaplin, typ.FileName(typ.Versions().Current, 0, firstSlot))))
	require.NoError(t, dir.RemoveFile(filepath.Join(dirs.SnapCaplin, typ.IdxFileName(typ.Versions().Current, 0, firstSlot))))
	wantErr := fmt.Sprintf("table BlockRoot starts at slot %d, expected slot 0", firstSlot)
	require.ErrorContains(t, check(true), wantErr)
	require.ErrorContains(t, check(false), wantErr)

	require.NoError(t, dir.RemoveFilesByMask(filepath.Join(dirs.SnapCaplin, "*.idx")))
	require.NoError(t, dir.RemoveFilesByMask(filepath.Join(dirs.SnapCaplin, "*.seg")))
	require.NoError(t, check(false))
	require.NoError(t, check(true))
}

func runCaplinStateReplay(t *testing.T, dirs datadir.Dirs, draw func(drawn []uint64) bool) error {
	t.Helper()
	seed := strconv.FormatInt(commandSeedDrawing(t, draw), 10)
	command := cli.Command{Name: "integrity", Flags: snapshotCommand.Command("integrity").Flags, Action: doIntegrity}
	return command.Run(t.Context(), []string{"integrity", "--datadir", dirs.DataDir, "--log.dir.disable", "--check", "CaplinStateReplay", "--skip-check", "TorrentPieces", "--sample", "1", "--seed", seed})
}

func commandSeedDrawing(t *testing.T, match func(drawn []uint64) bool) int64 {
	t.Helper()
	for seed := range int64(1_000_000) {
		if match(slices.Collect((integrity.SamplerCfg{Seed: seed, SampleRatio: 1.0 / integrity.CaplinStateReplaySampleDivisor}).NewSampler().BlockNums(0, snaptype.CaplinMergeLimit))) {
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
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, runCaplinStateReplay(t, caplinStateDatadir(t, snaptype.CaplinMergeLimit, false), tc.draw))
			require.ErrorContains(t, runCaplinStateReplay(t, caplinStateDatadir(t, snaptype.CaplinMergeLimit, true), tc.draw), fmt.Sprintf("CaplinStateReplay: slot %d: expected state root", tc.compared))
		})
	}
}

func TestIntegrityCaplinStateReplayWithoutAReplayableSlot(t *testing.T) {
	dirs := caplinStateDatadir(t, snaptype.CaplinMergeLimit, false)
	draw := func([]uint64) bool { return true }
	remove := func(pattern string) {
		t.Helper()
		files, err := filepath.Glob(filepath.Join(dirs.SnapCaplin, pattern))
		require.NoError(t, err)
		require.NotEmpty(t, files)
		for _, file := range files {
			require.NoError(t, dir.RemoveFile(file))
		}
	}
	noVisibleSegment := "no slot can be replayed: state table " + kv.ValidatorBalance + " has no visible segment"

	remove("*-" + kv.ValidatorBalance + ".idx")
	require.ErrorContains(t, runCaplinStateReplay(t, dirs, draw), noVisibleSegment)
	remove("*-" + kv.ValidatorBalance + ".seg")
	require.ErrorContains(t, runCaplinStateReplay(t, dirs, draw), noVisibleSegment)
	remove("*.idx")
	require.ErrorContains(t, runCaplinStateReplay(t, dirs, draw), "no slot can be replayed")
	remove("*.seg")
	require.NoError(t, runCaplinStateReplay(t, dirs, draw))
}
