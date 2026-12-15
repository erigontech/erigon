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

package handler

import (
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

func TestGetRandaoFromForkchoice(t *testing.T) {
	_, blocks, _, _, postState, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)
	postRoot, err := postState.HashSSZ()
	require.NoError(t, err)
	lastRoot, err := blocks[len(blocks)-1].Block.HashSSZ()
	require.NoError(t, err)

	cfg := handler.beaconChainCfg
	stateEpoch := postState.Slot() / cfg.SlotsPerEpoch
	fcu.RandaoMixesVal = map[common.Hash]map[uint64]common.Hash{
		lastRoot: {
			stateEpoch:     {0x11, 0x22},
			stateEpoch - 1: {0x33, 0x44},
		},
	}

	code, body := getProposerDutiesStatus(t, handler, "/eth/v1/beacon/states/0x"+common.Bytes2Hex(postRoot[:])+"/randao")
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, `{"data":{"randao":"0x1122000000000000000000000000000000000000000000000000000000000000"},"execution_optimistic":false,"finalized":false}`+"\n", body)

	code, body = getProposerDutiesStatus(t, handler, "/eth/v1/beacon/states/0x"+common.Bytes2Hex(postRoot[:])+"/randao?epoch="+strconv.FormatUint(stateEpoch-1, 10))
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, `{"data":{"randao":"0x3344000000000000000000000000000000000000000000000000000000000000"},"execution_optimistic":false,"finalized":false}`+"\n", body)
}

func TestGetRandaoNonCanonicalForkchoice(t *testing.T) {
	db, blocks, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), false)

	nonCanonicalBlock := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, clparams.BellatrixVersion)
	nonCanonicalBlock.Block.Slot = blocks[0].Block.Slot
	nonCanonicalBlock.Block.ParentRoot = blocks[0].Block.ParentRoot
	nonCanonicalBlock.Block.StateRoot = common.Hash{0xca, 0xfe}
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, beacon_indicies.WriteBeaconBlockAndIndicies(tx, nonCanonicalBlock, false))
	require.NoError(t, tx.Commit())
	root, err := nonCanonicalBlock.Block.HashSSZ()
	require.NoError(t, err)

	cfg := handler.beaconChainCfg
	stateEpoch := nonCanonicalBlock.Block.Slot / cfg.SlotsPerEpoch
	fcu.RandaoMixesVal = map[common.Hash]map[uint64]common.Hash{root: {stateEpoch: {0x55, 0x66}}}
	path := "/eth/v1/beacon/states/0x" + common.Bytes2Hex(nonCanonicalBlock.Block.StateRoot[:]) + "/randao"

	code, body := getProposerDutiesStatus(t, handler, path)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, `{"data":{"randao":"0x5566000000000000000000000000000000000000000000000000000000000000"},"execution_optimistic":false,"finalized":false}`+"\n", body)

	delete(fcu.RandaoMixesVal, root)
	code, _ = getProposerDutiesStatus(t, handler, path)
	require.Equal(t, http.StatusNotFound, code)
}
