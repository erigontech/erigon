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

package eth_clock

import (
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

// A bootnode ENR of a network that runs the PQ fork from genesis.
const pqBootnodeENR = "enr:-Mm4QKn_aJuF6Be8c2u6Cp45pos7HywYYGM6zqE5kFdV3d1fCxY5gyoaiepSLOJOkMkBRmxNxe4PPOP2IU0dtwPuS34Gh2F0dG5ldHOIYAAAAAAAAACDY2djgYCEZXRoMpAW1QWt4HcAkP__________gmlkgnY0gmlwhLI-5qiDbmZkhAAAAACEcXVpY4IjKYlzZWNwMjU2azGhA5DqyzsfdBy7RdD9qg8NlIJ6V7Px9k8Qgnji6_gJb5Y2g3RjcIIjKIN1ZHCCIyg"

func TestPQGenesisForkIdMatchesBootnodeENR(t *testing.T) {
	cfg, _, err := clparams.CustomConfig(filepath.Join("..", "..", "clparams", "testdata", "pq_devnet_config.yaml"))
	require.NoError(t, err)
	gvr := common.HexToHash("0x386687e86ad6e2933e474bf3ca177f290805c114078b914a27794d91004b6cf9")
	now := func() time.Time { return time.Unix(int64(cfg.MinGenesisTime), 0) }
	clock := NewEthereumClockWithNow(cfg.MinGenesisTime, gvr, &cfg, now)

	node, err := enode.Parse(enode.ValidSchemes, pqBootnodeENR)
	require.NoError(t, err)
	var eth2 []byte
	require.NoError(t, node.Load(enr.WithEntry("eth2", &eth2)))
	require.Len(t, eth2, 16)

	digest, err := clock.ComputeForkDigest(0)
	require.NoError(t, err)
	require.Equal(t, common.Bytes4(eth2[:4]), digest)

	forkID, err := clock.ForkId()
	require.NoError(t, err)
	require.Equal(t, eth2, forkID)

	version, err := clock.StateVersionByForkDigest(digest)
	require.NoError(t, err)
	require.Equal(t, clparams.IzarVersion, version)
}

func TestForkDigestWithUnscheduledPQSharingHezeVersion(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = cfg.FuluForkEpoch + 1
	cfg.HezeForkEpoch = cfg.GloasForkEpoch + 1
	cfg.FarFutureEpoch = cfg.HezeForkEpoch
	cfg.IzarForkVersion = cfg.HezeForkVersion
	cfg.BlobSchedule = []clparams.BlobParameters{{Epoch: cfg.HezeForkEpoch + 1, MaxBlobsPerBlock: 15}}
	cfg.InitializeForkSchedule()
	clock := NewEthereumClock(0, common.Hash{}, &cfg)

	heze, err := clock.ComputeForkDigest(cfg.HezeForkEpoch)
	require.NoError(t, err)
	blob, err := clock.ComputeForkDigest(cfg.HezeForkEpoch + 1)
	require.NoError(t, err)
	require.NotEqual(t, heze, blob)
	for _, digest := range []common.Bytes4{blob, heze} {
		version, err := clock.StateVersionByForkDigest(digest)
		require.NoError(t, err)
		require.Equal(t, clparams.HezeVersion, version)
	}
}

func TestForkDigestRegistrationAtPQ(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = cfg.FuluForkEpoch + 1
	cfg.HezeForkEpoch = cfg.GloasForkEpoch + 1
	cfg.IzarForkEpoch = cfg.HezeForkEpoch + 1
	cfg.BlobSchedule = nil
	cfg.InitializeForkSchedule()
	clock := NewEthereumClock(0, common.Hash{}, &cfg)
	pq, err := clock.ComputeForkDigest(cfg.IzarForkEpoch)
	require.NoError(t, err)
	version, err := clock.StateVersionByForkDigest(pq)
	require.NoError(t, err)
	require.Equal(t, clparams.IzarVersion, version)

	t.Run("unscheduled PQ", func(t *testing.T) {
		disabled := cfg
		disabled.IzarForkEpoch = math.MaxUint64
		disabled.InitializeForkSchedule()
		receiver := NewEthereumClock(0, common.Hash{}, &disabled)
		got, err := receiver.StateVersionByForkDigest(pq)
		require.ErrorContains(t, err, "unknown fork digest", "digest %x resolved to %s", pq, got)
	})
	t.Run("blob changes", func(t *testing.T) {
		withBlobs := cfg
		withBlobs.FarFutureEpoch = cfg.IzarForkEpoch + 1
		withBlobs.BlobSchedule = []clparams.BlobParameters{
			{Epoch: withBlobs.FarFutureEpoch, MaxBlobsPerBlock: 12},
			{Epoch: math.MaxUint64, MaxBlobsPerBlock: 15},
		}
		withBlobs.InitializeForkSchedule()
		receiver := NewEthereumClock(0, common.Hash{}, &withBlobs)
		active, err := receiver.ComputeForkDigest(withBlobs.FarFutureEpoch)
		require.NoError(t, err)
		require.NotEqual(t, pq, active)
		version, err := receiver.StateVersionByForkDigest(active)
		require.NoError(t, err)
		require.Equal(t, clparams.IzarVersion, version)
		disabled, err := receiver.ComputeForkDigest(math.MaxUint64)
		require.NoError(t, err)
		require.NotEqual(t, active, disabled)
		got, err := receiver.StateVersionByForkDigest(disabled)
		require.ErrorContains(t, err, "unknown fork digest", "digest %x resolved to %s", disabled, got)
	})
}
