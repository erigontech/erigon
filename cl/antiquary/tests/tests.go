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

package tests

import (
	"context"
	"crypto/sha256"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"strconv"
	"sync"
	"testing"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types"
)

//go:embed test_data/electra/blocks_0.ssz_snappy
var electra_blocks_0_ssz_snappy []byte

//go:embed test_data/electra/blocks_1.ssz_snappy
var electra_blocks_1_ssz_snappy []byte

//go:embed test_data/electra/pre.ssz_snappy
var electra_pre_state_ssz_snappy []byte

//go:embed test_data/electra/post.ssz_snappy
var electra_post_state_ssz_snappy []byte

//go:embed test_data/capella/blocks_0.ssz_snappy
var capella_blocks_0_ssz_snappy []byte

//go:embed test_data/capella/blocks_1.ssz_snappy
var capella_blocks_1_ssz_snappy []byte

//go:embed test_data/capella/pre.ssz_snappy
var capella_pre_state_ssz_snappy []byte

//go:embed test_data/capella/post.ssz_snappy
var capella_post_state_ssz_snappy []byte

//go:embed test_data/phase0/blocks_0.ssz_snappy
var phase0_blocks_0_ssz_snappy []byte

//go:embed test_data/phase0/blocks_1.ssz_snappy
var phase0_blocks_1_ssz_snappy []byte

//go:embed test_data/phase0/pre.ssz_snappy
var phase0_pre_state_ssz_snappy []byte

//go:embed test_data/phase0/post.ssz_snappy
var phase0_post_state_ssz_snappy []byte

// bellatrix is long

//go:embed test_data/bellatrix
var bellatrixFS embed.FS

//go:embed test_data/gloas
var gloasFS embed.FS

type GloasFixture struct {
	Config    *clparams.BeaconChainConfig
	Blocks    []*cltypes.SignedBeaconBlock
	PreState  *state.CachingBeaconState
	PostState *state.CachingBeaconState
}

func GetGloasFixture(name string, transitionFixture bool, forkEpoch uint64) GloasFixture {
	root, err := fs.Sub(gloasFS, "test_data/gloas/"+name)
	if err != nil {
		panic(err)
	}
	preVersion := clparams.GloasVersion
	if transitionFixture {
		preVersion = clparams.FuluVersion
	}
	preState, err := spectest.ReadBeaconState(root, preVersion, spectest.PreSsz)
	if err != nil {
		panic(err)
	}
	cfg := preState.BeaconConfig()
	cfg.GloasForkEpoch = forkEpoch
	postState, err := spectest.ReadBeaconState(root, clparams.GloasVersion, spectest.PostSsz)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		panic(err)
	}
	blocks := make([]*cltypes.SignedBeaconBlock, 0)
	for index := 0; ; index++ {
		slot, err := spectest.ReadBlockSlot(root, index)
		if err != nil {
			panic(err)
		}
		version := clparams.GloasVersion
		if transitionFixture && slot < forkEpoch*cfg.SlotsPerEpoch {
			version = clparams.FuluVersion
		}
		block, err := spectest.ReadBlock(root, version, index)
		if err != nil {
			panic(fmt.Errorf("read %s block %d: %w", name, index, err))
		}
		if block == nil {
			break
		}
		blocks = append(blocks, block)
	}
	return GloasFixture{Config: cfg, Blocks: blocks, PreState: preState, PostState: postState}
}

type MockBlockReader struct {
	U                map[uint64]*cltypes.SignedBeaconBlock
	CachedBodies     []uint64
	CachedBodyHashes []common.Hash
	FrozenFrom       uint64
	FrozenTo         uint64
}

func NewMockBlockReader() *MockBlockReader {
	return &MockBlockReader{U: make(map[uint64]*cltypes.SignedBeaconBlock)}
}

func (m *MockBlockReader) ReadBlockBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	return m.U[slot], nil
}

func (m *MockBlockReader) ReadBlockBySlotWithCoverage(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, bool, error) {
	return m.U[slot], slot >= m.FrozenFrom && slot < m.FrozenTo, nil
}

func (m *MockBlockReader) ReadBeaconBlockBodyBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	return m.U[slot], nil
}

func (m *MockBlockReader) ReadBlindedBlockBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBlindedBeaconBlock, error) {
	block := m.U[slot]
	if block == nil {
		return nil, nil
	}
	return block.Blinded()
}

func (m *MockBlockReader) ReadBlockByRoot(ctx context.Context, tx kv.Tx, blockRoot common.Hash) (*cltypes.SignedBeaconBlock, error) {
	// do a linear search
	for _, v := range m.U {
		r, err := v.Block.HashSSZ()
		if err != nil {
			return nil, err
		}

		if r == blockRoot {
			return v, nil
		}
	}
	return nil, nil
}

func (m *MockBlockReader) ReadHeaderByRoot(ctx context.Context, tx kv.Tx, blockRoot common.Hash) (*cltypes.SignedBeaconBlockHeader, error) {
	block, err := m.ReadBlockByRoot(ctx, tx, blockRoot)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, nil
	}
	return block.SignedBeaconBlockHeader(), nil
}

func (m *MockBlockReader) ReadFrozenHeaderBySlot(slot uint64) (*cltypes.SignedBeaconBlockHeader, error) {
	block := m.U[slot]
	if block == nil || slot < m.FrozenFrom || slot >= m.FrozenTo {
		return nil, nil
	}
	return block.SignedBeaconBlockHeader(), nil
}

func (m *MockBlockReader) FrozenSlots() uint64 {
	panic("implement me")
}

func (m *MockBlockReader) CacheBlockBody(blockNumber uint64, blockHash common.Hash, transactions [][]byte, withdrawals []*types.Withdrawal) {
	m.CachedBodies = append(m.CachedBodies, blockNumber)
	m.CachedBodyHashes = append(m.CachedBodyHashes, blockHash)
}

func LoadChain(blocks []*cltypes.SignedBeaconBlock, db kv.RwDB, t *testing.T) *MockBlockReader {
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	m := NewMockBlockReader()
	for _, block := range blocks {
		m.U[block.Block.Slot] = block
		require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true))
		require.NoError(t, beacon_indicies.WriteHighestFinalized(tx, block.Block.Slot+64))
	}

	require.NoError(t, tx.Commit())
	return m
}

func PadReplayRows(tx kv.RwTx, blocks []*cltypes.SignedBeaconBlock, slots, slotsPerEpoch uint64, genesisStateRoot common.Hash) error {
	head := blocks[len(blocks)-1].Block
	headRoot, err := head.HashSSZ()
	if err != nil {
		return err
	}
	for slot := range slots {
		pads := map[string]common.Hash{kv.BlockRoot: blocks[0].Block.ParentRoot, kv.StateRoot: genesisStateRoot}
		if slot >= head.Slot {
			pads[kv.BlockRoot], pads[kv.StateRoot] = headRoot, head.StateRoot
		}
		if slot%slotsPerEpoch == 0 {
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
	return nil
}

var stateFixtureBytes sync.Map

func decodeStateFixture(src []byte, version clparams.StateVersion) *state.CachingBeaconState {
	cached, _ := stateFixtureBytes.LoadOrStore(sha256.Sum256(src), sync.OnceValues(func() ([]byte, error) {
		return snappy.Decode(nil, src)
	}))
	decoded, err := cached.(func() ([]byte, error))()
	if err != nil {
		panic(err)
	}
	result := state.New(&clparams.MainnetBeaconConfig)
	if err := result.DecodeSSZ(decoded, int(version)); err != nil {
		panic(err)
	}
	return result
}

func GetElectraRandom() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState, *state.CachingBeaconState) {
	block1 := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.ElectraVersion)
	block2 := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.ElectraVersion)

	// Lets do te
	if err := utils.DecodeSSZSnappy(block1, electra_blocks_0_ssz_snappy, int(clparams.ElectraVersion)); err != nil {
		panic(err)
	}
	if err := utils.DecodeSSZSnappy(block2, electra_blocks_1_ssz_snappy, int(clparams.ElectraVersion)); err != nil {
		panic(err)
	}

	preState := decodeStateFixture(electra_pre_state_ssz_snappy, clparams.ElectraVersion)
	postState := decodeStateFixture(electra_post_state_ssz_snappy, clparams.ElectraVersion)
	return []*cltypes.SignedBeaconBlock{block1, block2}, preState, postState
}

func GetCapellaRandom() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState, *state.CachingBeaconState) {
	block1 := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.CapellaVersion)
	block2 := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.CapellaVersion)

	// Lets do te
	if err := utils.DecodeSSZSnappy(block1, capella_blocks_0_ssz_snappy, int(clparams.CapellaVersion)); err != nil {
		panic(err)
	}
	if err := utils.DecodeSSZSnappy(block2, capella_blocks_1_ssz_snappy, int(clparams.CapellaVersion)); err != nil {
		panic(err)
	}

	preState := decodeStateFixture(capella_pre_state_ssz_snappy, clparams.CapellaVersion)
	postState := decodeStateFixture(capella_post_state_ssz_snappy, clparams.CapellaVersion)
	return []*cltypes.SignedBeaconBlock{block1, block2}, preState, postState
}

func GetPhase0Random() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState, *state.CachingBeaconState) {
	block1 := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	block2 := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)

	// Lets do te
	if err := utils.DecodeSSZSnappy(block1, phase0_blocks_0_ssz_snappy, int(clparams.Phase0Version)); err != nil {
		panic(err)
	}
	if err := utils.DecodeSSZSnappy(block2, phase0_blocks_1_ssz_snappy, int(clparams.Phase0Version)); err != nil {
		panic(err)
	}

	preState := decodeStateFixture(phase0_pre_state_ssz_snappy, clparams.Phase0Version)
	postState := decodeStateFixture(phase0_post_state_ssz_snappy, clparams.Phase0Version)
	return []*cltypes.SignedBeaconBlock{block1, block2}, preState, postState
}

func GetBellatrixRandom() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState, *state.CachingBeaconState) {
	ret := make([]*cltypes.SignedBeaconBlock, 0, 96)
	// format for blocks is blocks_{i}.ssz_snappy where i is the index of the block, starting from 0 to 95 included.
	for i := range 96 {
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.BellatrixVersion)
		// Lets do te
		b, err := bellatrixFS.ReadFile("test_data/bellatrix/blocks_" + strconv.Itoa(i) + ".ssz_snappy")
		if err != nil {
			panic(err)
		}
		if err := utils.DecodeSSZSnappy(block, b, int(clparams.BellatrixVersion)); err != nil {
			panic(err)
		}
		ret = append(ret, block)
	}
	b, err := bellatrixFS.ReadFile("test_data/bellatrix/pre.ssz_snappy")
	if err != nil {
		panic(err)
	}
	preState := decodeStateFixture(b, clparams.BellatrixVersion)
	b, err = bellatrixFS.ReadFile("test_data/bellatrix/post.ssz_snappy")
	if err != nil {
		panic(err)
	}
	postState := decodeStateFixture(b, clparams.BellatrixVersion)
	return ret, preState, postState
}

func copyFixtureState(t testing.TB, st *state.CachingBeaconState) *state.CachingBeaconState {
	t.Helper()
	out, err := st.Copy()
	require.NoError(t, err)
	return out
}

// StatesPerFork returns one state per fork up to Gloas, reaching forks without a fixture through the upgrade chain.
func StatesPerFork(t testing.TB) map[clparams.StateVersion]*state.CachingBeaconState {
	t.Helper()
	_, phase0, _ := GetPhase0Random()
	altair := copyFixtureState(t, phase0)
	require.NoError(t, altair.UpgradeToAltair())
	bellatrix := copyFixtureState(t, altair)
	require.NoError(t, bellatrix.UpgradeToBellatrix())
	_, capella, _ := GetCapellaRandom()
	deneb := copyFixtureState(t, capella)
	require.NoError(t, deneb.UpgradeToDeneb())
	_, electra, _ := GetElectraRandom()
	fulu := copyFixtureState(t, electra)
	require.NoError(t, fulu.UpgradeToFulu())
	gloas := copyFixtureState(t, fulu)
	require.NoError(t, gloas.UpgradeToGloas())
	return map[clparams.StateVersion]*state.CachingBeaconState{
		clparams.Phase0Version:    phase0,
		clparams.AltairVersion:    altair,
		clparams.BellatrixVersion: bellatrix,
		clparams.CapellaVersion:   capella,
		clparams.DenebVersion:     deneb,
		clparams.ElectraVersion:   electra,
		clparams.FuluVersion:      fulu,
		clparams.GloasVersion:     gloas,
	}
}
