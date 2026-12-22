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

package caplin1

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/log/v3"
)

func TestUpgradeGenesisStateRejectsForkWithoutUpgrade(t *testing.T) {
	require.ErrorContains(t, upgradeGenesisState(nil, clparams.GloasVersion, clparams.IzarVersion), "izar")
}

func TestStatesArchiveIsOffOnAPQNetwork(t *testing.T) {
	config := clparams.CaplinConfig{ArchiveStates: true}
	disableStatesArchiveAtPQ(&config, &clparams.MainnetBeaconConfig, log.New())
	require.True(t, config.ArchiveStates)

	pq := clparams.MainnetBeaconConfig
	pq.IzarForkEpoch = 0
	disableStatesArchiveAtPQ(&config, &pq, log.New())
	require.False(t, config.ArchiveStates)
}
