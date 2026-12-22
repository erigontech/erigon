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

package p2p

import (
	"context"
	"encoding/binary"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/OffchainLabs/go-bitfield"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/p2p/discover"
	"github.com/erigontech/erigon/p2p/enr"
)

func newENRTestP2P(t *testing.T, subscribeAll bool) (*p2pManager, *discover.UDPv5) {
	t.Helper()
	networkConfig, beaconConfig := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	privateKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	cfg := &P2PConfig{
		NetworkConfig:      networkConfig,
		BeaconConfig:       beaconConfig,
		IpAddr:             "127.0.0.1",
		Port:               0,
		TCPPort:            4001,
		TmpDir:             t.TempDir(),
		SubscribeAllTopics: subscribeAll,
	}
	listener, err := NewUDPv5Listener(t.Context(), cfg, discover.Config{PrivateKey: privateKey}, log.Root())
	require.NoError(t, err)
	t.Cleanup(func() {
		listener.Close()
		listener.LocalNode().Database().Close()
	})
	return &p2pManager{
		cfg:      cfg,
		udpv5:    listener,
		ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig),
	}, listener
}

func TestSetupENRForkFields(t *testing.T) {
	for _, tt := range []struct {
		name            string
		epoch, far      uint64
		digest, version uint32
		nextEpoch       uint64
		nextDigest      uint32
	}{
		{"finite", 411393, 411393, 0xe4ae6998, 0x08000000, 411394, 0x69b56110},
		{"zero", 0, 0, 0xf5a5fd42, 0x01000000, 74240, 0x16abab34},
		{"control", 411393, math.MaxUint64, 0xe4ae6998, 0x08000000, 411394, 0x69b56110},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p, listener := newENRTestP2P(t, false)
			cfg := p.cfg.BeaconConfig
			cfg.GloasForkEpoch, cfg.HezeForkEpoch = 411393, 411394
			cfg.FarFutureEpoch = tt.far
			cfg.BlobSchedule = nil
			cfg.InitializeForkSchedule()
			now := time.Unix(int64(tt.epoch*cfg.SlotsPerEpoch*cfg.SecondsPerSlot), 0)
			p.ethClock = eth_clock.NewEthereumClockWithNow(0, common.Hash{}, cfg, func() time.Time { return now })
			require.Equal(t, tt.epoch, p.ethClock.GetCurrentEpoch())
			require.NoError(t, p.setupENR())

			node := listener.LocalNode().Node()
			var id [16]byte
			if assert.NoError(t, node.Load(enr.WithEntry(p.cfg.NetworkConfig.Eth2key, &id))) {
				require.Equal(t, tt.digest, binary.BigEndian.Uint32(id[:4]))
				require.Equal(t, tt.version, binary.BigEndian.Uint32(id[4:8]))
				require.Equal(t, tt.nextEpoch, binary.LittleEndian.Uint64(id[8:]))
			}
			var nfd [4]byte
			if assert.NoError(t, node.Load(enr.WithEntry(p.cfg.NetworkConfig.NfdKey, &nfd))) {
				require.Equal(t, tt.nextDigest, binary.BigEndian.Uint32(nfd[:]))
			}
			require.Same(t, node, p.LocalENR())
		})
	}
}

func TestSetupENRAttestationSubnets(t *testing.T) {
	tests := []struct {
		name         string
		subscribeAll bool
		phase0       bool
		pq           bool
		wantAttnets  uint64
		wantSyncnets byte
	}{
		{name: "persistent subnets are set later", wantAttnets: 0, wantSyncnets: 0x00},
		{name: "subscribe all", subscribeAll: true, wantAttnets: 64, wantSyncnets: 0x0f},
		{name: "phase0 subscribe all", subscribeAll: true, phase0: true, wantAttnets: 64},
		{name: "phase0 persistent subnets", phase0: true},
		{name: "subscribe all at pq", subscribeAll: true, pq: true, wantAttnets: 64},
		{name: "persistent subnets at pq", pq: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, listener := newENRTestP2P(t, tt.subscribeAll)
			if tt.pq {
				pqConfig := *p.cfg.BeaconConfig
				pqConfig.AltairForkEpoch, pqConfig.BellatrixForkEpoch, pqConfig.CapellaForkEpoch, pqConfig.DenebForkEpoch = 0, 0, 0, 0
				pqConfig.ElectraForkEpoch, pqConfig.FuluForkEpoch, pqConfig.GloasForkEpoch, pqConfig.HezeForkEpoch, pqConfig.IzarForkEpoch = 0, 0, 0, 0, 0
				p.cfg.BeaconConfig = &pqConfig
				p.ethClock = eth_clock.NewEthereumClock(0, common.Hash{}, &pqConfig)
			}
			if tt.phase0 {
				cfg := p.cfg.BeaconConfig
				far := cfg.FarFutureEpoch
				cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = far, far, far
				cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = far, far, far
				cfg.GloasForkEpoch, cfg.HezeForkEpoch = far, far
				cfg.BlobSchedule = nil
				cfg.GasLimitSchedule = nil
				cfg.InitializeForkSchedule()
				p.ethClock = eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
			}
			require.NoError(t, p.setupENR())

			var attnets bitfield.Bitvector64
			require.NoError(t, listener.LocalNode().Node().Load(enr.WithEntry(p.cfg.NetworkConfig.AttSubnetKey, &attnets)))
			require.Equal(t, tt.wantAttnets, attnets.Count())
			var syncnets bitfield.Bitvector4
			if tt.pq {
				requireNoSyncnets(t, p)
				p.UpdateENRSyncNets(1, true)
				requireNoSyncnets(t, p)
				return
			}
			require.NoError(t, listener.LocalNode().Node().Load(enr.WithEntry(p.cfg.NetworkConfig.SyncCommsSubnetKey, &syncnets)))
			require.Equal(t, []byte{tt.wantSyncnets}, syncnets.Bytes())
			p.UpdateENRSyncNets(1, true)
			require.NoError(t, listener.LocalNode().Node().Load(enr.WithEntry(p.cfg.NetworkConfig.SyncCommsSubnetKey, &syncnets)))
			if tt.phase0 {
				require.Equal(t, []byte{0}, syncnets.Bytes())
			} else {
				require.Equal(t, []byte{tt.wantSyncnets | 0x02}, syncnets.Bytes())
			}
		})
	}
}

func requireNoSyncnets(t *testing.T, p *p2pManager) {
	t.Helper()
	var syncnets [1]byte
	err := p.udpv5.LocalNode().Node().Load(enr.WithEntry(p.cfg.NetworkConfig.SyncCommsSubnetKey, &syncnets))
	require.True(t, enr.IsNotFound(err), "syncnets=%x err=%v", syncnets, err)
}

func TestENRSubnetsAtPQ(t *testing.T) {
	for _, tt := range []struct {
		name string
		all  bool
		want [8]byte
	}{
		{"subscribe all", true, [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}},
		{"dynamic", false, [8]byte{0x02, 0x80, 0x01, 7: 0x80}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p, listener := newENRTestP2P(t, tt.all)
			cfg := p.cfg.BeaconConfig
			cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = cfg.FuluForkEpoch, cfg.FuluForkEpoch, cfg.FuluForkEpoch+1
			epoch := cfg.IzarForkEpoch - 1
			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GenesisTime().Return(uint64(0))
			clock.EXPECT().GetCurrentEpoch().DoAndReturn(func() uint64 { return epoch }).AnyTimes()
			clock.EXPECT().ForkId().Return(make([]byte, 16), nil).Times(2)
			clock.EXPECT().NextForkDigest().Return(common.Bytes4{}, nil).Times(2)
			clock.EXPECT().NextForkEpochIncludeBPO().Return(cfg.IzarForkEpoch)
			clock.EXPECT().GetSlotTime(cfg.IzarForkEpoch * cfg.SlotsPerEpoch).DoAndReturn(func(uint64) time.Time {
				epoch = cfg.IzarForkEpoch
				return time.Now()
			})
			clock.EXPECT().NextForkEpochIncludeBPO().Return(cfg.FarFutureEpoch)
			p.ethClock = clock
			require.NoError(t, p.setupENR())
			if !tt.all {
				p.SetENRAttSubnets([]uint64{1, 15, 16, 63})
				p.UpdateENRSyncNets(2, true)
			}
			var syncnets [1]byte
			require.NoError(t, listener.LocalNode().Node().Load(enr.WithEntry(p.cfg.NetworkConfig.SyncCommsSubnetKey, &syncnets)))
			require.NotZero(t, syncnets)
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				p.updateENR(t.Context())
				require.Zero(t, time.Since(start), "PQ ENR update was delayed after the fork")
			})
			requireNoSyncnets(t, p)
			var attnets [8]byte
			require.NoError(t, listener.LocalNode().Node().Load(enr.WithEntry(p.cfg.NetworkConfig.AttSubnetKey, &attnets)))
			require.Equal(t, tt.want, attnets)
			p.UpdateENRSyncNets(2, false)
			requireNoSyncnets(t, p)
			p.UpdateENRSyncNets(1, true)
			requireNoSyncnets(t, p)
			if !tt.all {
				p.SetENRAttSubnets([]uint64{8, 17, 63})
				require.NoError(t, listener.LocalNode().Node().Load(enr.WithEntry(p.cfg.NetworkConfig.AttSubnetKey, &attnets)))
				require.Equal(t, [8]byte{0, 1, 2, 7: 0x80}, attnets)
			}
		})
	}
}

func TestENRUpdateAtPQ(t *testing.T) {
	p, listener := newENRTestP2P(t, true)
	cfg := p.cfg.BeaconConfig
	cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = cfg.FuluForkEpoch, cfg.FuluForkEpoch, cfg.FuluForkEpoch+1
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GenesisTime().Return(uint64(0))
	p.ethClock = clock
	epoch := cfg.FuluForkEpoch
	clock.EXPECT().GetCurrentEpoch().DoAndReturn(func() uint64 {
		if epoch == cfg.IzarForkEpoch {
			node := listener.LocalNode().Node()
			var id [16]byte
			require.NoError(t, node.Load(enr.WithEntry(p.cfg.NetworkConfig.Eth2key, &id)))
			if id[0] == 1 {
				requireNoSyncnets(t, p)
			}
		}
		return epoch
	}).AnyTimes()
	clock.EXPECT().ForkId().Return(make([]byte, 16), nil)
	pqID := [16]byte{1}
	clock.EXPECT().ForkId().Return(pqID[:], nil)
	clock.EXPECT().NextForkDigest().Return(common.Bytes4{}, nil).Times(2)
	clock.EXPECT().NextForkEpochIncludeBPO().Return(cfg.IzarForkEpoch)
	clock.EXPECT().GetSlotTime(cfg.IzarForkEpoch * cfg.SlotsPerEpoch).DoAndReturn(func(uint64) time.Time {
		epoch = cfg.IzarForkEpoch
		return time.Unix(0, 0)
	})
	clock.EXPECT().NextForkEpochIncludeBPO().Return(cfg.FarFutureEpoch)
	require.NoError(t, p.setupENR())
	p.updateENR(t.Context())
	requireNoSyncnets(t, p)
	var got [16]byte
	require.NoError(t, listener.LocalNode().Node().Load(enr.WithEntry(p.cfg.NetworkConfig.Eth2key, &got)))
	require.Equal(t, pqID, got)
}

func TestENRWaitCancelled(t *testing.T) {
	p, _ := newENRTestP2P(t, true)
	cfg := p.cfg.BeaconConfig
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GenesisTime().Return(uint64(0))
	p.ethClock = clock
	clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	clock.EXPECT().ForkId().Return(make([]byte, 16), nil).AnyTimes()
	clock.EXPECT().NextForkDigest().Return(common.Bytes4{}, nil).AnyTimes()
	clock.EXPECT().NextForkEpochIncludeBPO().Return(cfg.AltairForkEpoch)
	clock.EXPECT().NextForkEpochIncludeBPO().Return(cfg.FarFutureEpoch).AnyTimes()
	require.NoError(t, p.setupENR())
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		clock.EXPECT().GetSlotTime(cfg.AltairForkEpoch * cfg.SlotsPerEpoch).Return(start.Add(time.Hour))
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.updateENR(ctx)
		}()
		synctest.Wait()
		cancel()
		<-done
		require.Zero(t, time.Since(start))
	})
}

func TestENRStartupAcrossPQ(t *testing.T) {
	p, listener := newENRTestP2P(t, true)
	cfg := p.cfg.BeaconConfig
	cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = cfg.FuluForkEpoch, cfg.FuluForkEpoch, cfg.FuluForkEpoch+1
	cfg.BlobSchedule, cfg.GasLimitSchedule = nil, nil
	cfg.InitializeForkSchedule()
	now := time.Unix(int64(cfg.FuluForkEpoch*cfg.SlotsPerEpoch*cfg.SecondsPerSlot), 0)
	p.ethClock = eth_clock.NewEthereumClockWithNow(0, common.Hash{}, cfg, func() time.Time { return now })
	require.NoError(t, p.setupENR())
	now = p.ethClock.GetSlotTime(cfg.IzarForkEpoch * cfg.SlotsPerEpoch)
	p.updateENR(t.Context())
	requireNoSyncnets(t, p)
	node := listener.LocalNode().Node()
	var attnets [8]byte
	require.NoError(t, node.Load(enr.WithEntry(p.cfg.NetworkConfig.AttSubnetKey, &attnets)))
	require.Equal(t, [8]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, attnets)
	var forkID []byte
	require.NoError(t, node.Load(enr.WithEntry(p.cfg.NetworkConfig.Eth2key, &forkID)))
	want, err := p.ethClock.ForkId()
	require.NoError(t, err)
	require.Equal(t, want, forkID)
}

func TestENRSyncSubnetAtAltair(t *testing.T) {
	p, listener := newENRTestP2P(t, false)
	cfg := p.cfg.BeaconConfig
	epoch := cfg.AltairForkEpoch - 1
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GenesisTime().Return(uint64(0)).AnyTimes()
	clock.EXPECT().GetCurrentEpoch().DoAndReturn(func() uint64 { return epoch }).AnyTimes()
	clock.EXPECT().ForkId().Return(make([]byte, 16), nil).Times(2)
	clock.EXPECT().NextForkDigest().Return(common.Bytes4{}, nil).Times(2)
	clock.EXPECT().NextForkEpochIncludeBPO().Return(cfg.AltairForkEpoch)
	clock.EXPECT().GetSlotTime(cfg.AltairForkEpoch * cfg.SlotsPerEpoch).DoAndReturn(func(uint64) time.Time {
		epoch = cfg.AltairForkEpoch
		return time.Unix(0, 0)
	})
	clock.EXPECT().NextForkEpochIncludeBPO().Return(cfg.FarFutureEpoch)
	p.ethClock = clock
	require.NoError(t, p.setupENR())
	p.UpdateENRSyncNets(1, true)
	var before, after bitfield.Bitvector4
	require.NoError(t, listener.LocalNode().Node().Load(enr.WithEntry(p.cfg.NetworkConfig.SyncCommsSubnetKey, &before)))
	p.updateENR(t.Context())
	require.NoError(t, listener.LocalNode().Node().Load(enr.WithEntry(p.cfg.NetworkConfig.SyncCommsSubnetKey, &after)))
	require.Equal(t, []byte{0}, before.Bytes())
	require.Equal(t, []byte{0x02}, after.Bytes())
}

func TestSetENRAttSubnets(t *testing.T) {
	p, listener := newENRTestP2P(t, false)
	require.NoError(t, p.setupENR())

	p.SetENRAttSubnets([]uint64{3, 8})
	var attnets bitfield.Bitvector64
	require.NoError(t, listener.LocalNode().Node().Load(enr.WithEntry(p.cfg.NetworkConfig.AttSubnetKey, &attnets)))
	require.Equal(t, []byte{0x08, 0x01, 0, 0, 0, 0, 0, 0}, attnets.Bytes())
	seq := listener.LocalNode().Node().Seq()

	p.SetENRAttSubnets([]uint64{3, 8})
	require.Equal(t, seq, listener.LocalNode().Node().Seq())

	p.SetENRAttSubnets([]uint64{1})
	var updated bitfield.Bitvector64
	require.NoError(t, listener.LocalNode().Node().Load(enr.WithEntry(p.cfg.NetworkConfig.AttSubnetKey, &updated)))
	require.Equal(t, []byte{0x02, 0, 0, 0, 0, 0, 0, 0}, updated.Bytes())
	require.Greater(t, listener.LocalNode().Node().Seq(), seq)
}

// setupENR once wrote the cgc entry as an empty byte slice, which is the canonical
// encoding of zero, so the node advertised custody of no groups. This drives the real
// setup path rather than the encoder, so reverting that line fails here.
func TestSetupENRAdvertisesTheCustodyRequirement(t *testing.T) {
	netCfg, beaconCfg, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	privKey, err := crypto.GenerateKey()
	require.NoError(t, err)

	cfg := &P2PConfig{
		NetworkConfig: netCfg,
		BeaconConfig:  beaconCfg,
		IpAddr:        "127.0.0.1",
		Port:          0,
		TCPPort:       4001,
		TmpDir:        t.TempDir(),
	}
	listener, err := NewUDPv5Listener(context.Background(), cfg, discover.Config{PrivateKey: privKey}, log.Root())
	require.NoError(t, err)
	defer listener.LocalNode().Database().Close()
	defer listener.Close()

	p := &p2pManager{
		cfg:      cfg,
		udpv5:    listener,
		ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, beaconCfg),
	}
	require.NoError(t, p.setupENR())

	var got []byte
	require.NoError(t, listener.LocalNode().Node().Load(enr.WithEntry(cfg.NetworkConfig.CgcKey, &got)))

	// fulu p2p-interface.md: big endian, no leading zero bytes. CUSTODY_REQUIREMENT is
	// 4 on every network, so one byte - not a zero-padded uint64.
	require.NotEmpty(t, got, "cgc advertised as empty, i.e. custody of no groups")
	require.Equal(t, []byte{byte(beaconCfg.CustodyRequirement)}, got)
}

func TestSetupENRAdvertisesQUICPort(t *testing.T) {
	netCfg, beaconCfg, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	privKey, err := crypto.GenerateKey()
	require.NoError(t, err)

	cfg := &P2PConfig{
		NetworkConfig: netCfg,
		BeaconConfig:  beaconCfg,
		IpAddr:        "127.0.0.1",
		Port:          0,
		TCPPort:       4001,
		QUICPort:      4002,
		TmpDir:        t.TempDir(),
	}
	listener, err := NewUDPv5Listener(context.Background(), cfg, discover.Config{PrivateKey: privKey}, log.Root())
	require.NoError(t, err)
	defer listener.LocalNode().Database().Close()
	defer listener.Close()

	p := &p2pManager{
		cfg:      cfg,
		udpv5:    listener,
		ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, beaconCfg),
	}
	require.NoError(t, p.setupENR())

	var port enr.QUIC
	require.NoError(t, listener.LocalNode().Node().Load(&port))
	require.Equal(t, enr.QUIC(4002), port)
}

func TestSetupENRAdvertisesIPv6QUICPort(t *testing.T) {
	netCfg, beaconCfg, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	privKey, err := crypto.GenerateKey()
	require.NoError(t, err)

	cfg := &P2PConfig{
		NetworkConfig: netCfg,
		BeaconConfig:  beaconCfg,
		IpAddr:        "::1",
		Port:          0,
		TCPPort:       4001,
		QUICPort:      4002,
		TmpDir:        t.TempDir(),
	}
	listener, err := NewUDPv5Listener(context.Background(), cfg, discover.Config{PrivateKey: privKey}, log.Root())
	require.NoError(t, err)
	defer listener.LocalNode().Database().Close()
	defer listener.Close()

	p := &p2pManager{
		cfg:      cfg,
		udpv5:    listener,
		ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, beaconCfg),
	}
	require.NoError(t, p.setupENR())

	var port enr.QUIC6
	require.NoError(t, listener.LocalNode().Node().Load(&port))
	require.Equal(t, enr.QUIC6(4002), port)
}

type enrTestClock struct {
	eth_clock.EthereumClock
	wait func(uint64) time.Time
}

func (c enrTestClock) GetSlotTime(slot uint64) time.Time {
	return c.wait(slot)
}

func requireENRFork(t *testing.T, p *p2pManager, current, next uint64, version clparams.ConfigForkVersion) {
	t.Helper()
	node := p.udpv5.LocalNode().Node()
	var id [16]byte
	var nfd common.Bytes4
	require.NoError(t, node.Load(enr.WithEntry(p.cfg.NetworkConfig.Eth2key, &id)))
	require.NoError(t, node.Load(enr.WithEntry(p.cfg.NetworkConfig.NfdKey, &nfd)))
	digest, err := p.ethClock.ComputeForkDigest(current)
	require.NoError(t, err)
	require.Equal(t, digest, common.Bytes4(id[:4]))
	require.Equal(t, uint32(version), binary.BigEndian.Uint32(id[4:8]))
	require.Equal(t, next, binary.LittleEndian.Uint64(id[8:]))
	if next == math.MaxUint64 {
		require.Zero(t, nfd)
		return
	}
	want, err := p.ethClock.ComputeForkDigest(next)
	require.NoError(t, err)
	require.NotZero(t, want)
	require.Equal(t, want, nfd)
}

func TestENRUpdateAtFarFutureEpoch(t *testing.T) {
	p, _ := newENRTestP2P(t, false)
	cfg := p.cfg.BeaconConfig
	cfg.GloasForkEpoch = cfg.FuluForkEpoch + 1
	cfg.HezeForkEpoch = cfg.GloasForkEpoch + 1
	cfg.FarFutureEpoch = cfg.HezeForkEpoch
	blobEpoch := cfg.HezeForkEpoch + 1
	cfg.BlobSchedule = []clparams.BlobParameters{{Epoch: blobEpoch, MaxBlobsPerBlock: 15}}
	cfg.InitializeForkSchedule()

	now := time.Unix(int64(cfg.GloasForkEpoch*cfg.SlotsPerEpoch*cfg.SecondsPerSlot), 0)
	clock := eth_clock.NewEthereumClockWithNow(0, common.Hash{}, cfg, func() time.Time { return now })
	p.ethClock = enrTestClock{clock, func(slot uint64) time.Time {
		current := clock.GetCurrentEpoch()
		require.Less(t, current, blobEpoch)
		require.Equal(t, (current+1)*cfg.SlotsPerEpoch, slot)
		requireENRFork(t, p, current, current+1, cfg.HezeForkVersion)
		now = clock.GetSlotTime(slot)
		return now
	}}
	require.NoError(t, p.setupENR())
	p.updateENR(t.Context())
	requireENRFork(t, p, blobEpoch, math.MaxUint64, cfg.HezeForkVersion)
}

func TestENRUpdateBeyondClockRange(t *testing.T) {
	const genesis = 1_000_000
	for _, tc := range []struct {
		name  string
		epoch uint64
	}{
		{"slot overflow", 1 << 59},
		{"seconds overflow", 1 << 57},
		{"signed timestamp overflow", 1 << 55},
		{"genesis addition overflow", math.MaxInt64 / 384},
		{"time overflow", (math.MaxInt64 - genesis) / 384},
		{"genesis crosses time limit", uint64(math.MaxInt64+time.Time{}.Unix()) / 384},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _ := newENRTestP2P(t, false)
			cfg := p.cfg.BeaconConfig
			cfg.FarFutureEpoch = tc.epoch
			cfg.BlobSchedule = []clparams.BlobParameters{{Epoch: tc.epoch, MaxBlobsPerBlock: 15}}
			cfg.InitializeForkSchedule()
			now := time.Unix(genesis+int64(cfg.GloasForkEpoch*cfg.SlotsPerEpoch*cfg.SecondsPerSlot), 0)
			clock := eth_clock.NewEthereumClockWithNow(genesis, common.Hash{}, cfg, func() time.Time { return now })
			require.Equal(t, tc.epoch, clock.NextForkEpochIncludeBPO())
			p.ethClock = enrTestClock{clock, func(slot uint64) time.Time {
				when := clock.GetSlotTime(slot)
				t.Fatalf("unrepresentable epoch %d reached slot %d, Unix time %d, before genesis %t", tc.epoch, slot, when.Unix(), when.Before(time.Unix(genesis, 0)))
				return time.Time{}
			}}
			require.NoError(t, p.setupENR())
			p.updateENR(t.Context())
			requireENRFork(t, p, cfg.GloasForkEpoch, tc.epoch, cfg.GloasForkVersion)
		})
	}
}
