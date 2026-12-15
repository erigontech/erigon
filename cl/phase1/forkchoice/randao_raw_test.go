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

package forkchoice

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/common"
)

func TestRandaoMixNearestDeltaWinsAcrossVectorWrap(t *testing.T) {
	c := newRandaoChain(t)
	r0 := c.addVector(0, common.Hash{})
	r9 := c.addDelta(9, r0, 0)
	r521 := c.addDelta(521, r9, 0)

	requireMix(t, c, r521, 2, deltaMix(9, 0))
	requireMix(t, c, r521, 64, deltaMix(9, 0))
	requireMix(t, c, r521, 65, deltaMix(521, 0))
	requireMix(t, c, r9, 1, deltaMix(9, 0))
}

func TestRandaoCacheHoldsRawVectors(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	size := int(cfg.EpochsPerHistoricalVector) * 32

	anchor := state.New(&cfg)
	root, err := anchor.BlockRoot()
	require.NoError(t, err)
	store, err := NewForkChoiceStore(nil, anchor, nil, pool.OperationsPool{}, nil, nil, nil, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	cached, ok := store.randaoMixesLists.Peek(root)
	require.True(t, ok)
	require.Equal(t, size, len(cached))
	require.Equal(t, size, cap(cached))
	require.Equal(t, anchor.RandaoMixes().Bytes(), cached)

	_, bellatrixAnchor, _ := tests.GetBellatrixRandom()
	st, err := bellatrixAnchor.Copy()
	require.NoError(t, err)
	slotsPerEpoch := st.BeaconConfig().SlotsPerEpoch
	require.NoError(t, st.SetSlot((st.Slot()/slotsPerEpoch+1)*slotsPerEpoch))
	prepared := preparePostState(st, cltypes.NewBeaconBlock(st.BeaconConfig(), st.Version()))
	require.Equal(t, size, len(prepared.randaoMixes))
	require.Equal(t, size, cap(prepared.randaoMixes))
}
