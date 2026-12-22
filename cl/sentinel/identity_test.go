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

package sentinel

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	peerdasstatemock "github.com/erigontech/erigon/cl/das/state/mock_services"
	"github.com/erigontech/erigon/p2p/enr"
)

func TestIdentityBeforeForkChoiceHasPeerDas(t *testing.T) {
	stateReader := peerdasstatemock.NewMockPeerDasStateReader(gomock.NewController(t))
	stateReader.EXPECT().GetAdvertisedCgc().Return(uint64(8)).AnyTimes()
	stateReader.EXPECT().GetEarliestAvailableSlot().Return(uint64(0)).AnyTimes()
	sent := newTestSentinel(t, getEthClock(t), nil, nil, stateReader)
	sent.LocalNode().Set(enr.WithEntry(sent.cfg.NetworkConfig.CgcKey, uint64(8)))

	_, _, _, _, metadata := sent.Identity()
	require.Equal(t, uint64(8), *metadata.CustodyGroupCount)
	sent.LocalNode().Set(enr.WithEntry(sent.cfg.NetworkConfig.CgcKey, uint64(9)))
	_, _, _, _, next := sent.Identity()
	require.Greater(t, next.SeqNumber, metadata.SeqNumber)
	require.Equal(t, uint64(9), *next.CustodyGroupCount)
}
