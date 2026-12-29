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

package handlers

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/snappypool"
	"github.com/erigontech/erigon/common/ssz"
)

var altairSlot = clparams.MainnetBeaconConfig.AltairForkEpoch*clparams.MainnetBeaconConfig.SlotsPerEpoch + 1

func TestLightClientUnavailableInPhase0(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clock := eth_clock.NewEthereumClockWithNow(0, common.Hash{}, &cfg, func() time.Time { return time.Unix(0, 0) })
	f := mock_services.NewForkChoiceStorageMock(t)
	c := &ConsensusHandlers{beaconConfig: &cfg, ethClock: clock, forkChoiceReader: f, rateLimiter: newPeerRateLimiter()}
	requireUnavailable := func(t *testing.T, stream *envelopeHandlerStream, err error) {
		t.Helper()
		require.NoError(t, err)
		code, err := stream.response.ReadByte()
		require.NoError(t, err)
		require.Equal(t, byte(ResourceUnavailablePrefix), code)
	}
	t.Run("empty range", func(t *testing.T) {
		stream := newHandlerTestStream(t, communication.LightClientUpdatesByRangeProtocolV1,
			&cltypes.LightClientUpdatesByRangeRequest{StartPeriod: 0, Count: 1})
		require.NoError(t, c.lightClientUpdatesByRangeHandler(stream))
		_, err := stream.response.ReadByte()
		require.ErrorIs(t, err, io.EOF)
	})
	update := cltypes.NewLightClientUpdate(clparams.AltairVersion, &cfg)
	update.AttestedHeader.Beacon.Slot = altairSlot
	f.NewestLCUpdate = update
	f.NewestLCFinalityUpdate = update
	t.Run("optimistic", func(t *testing.T) {
		stream := &envelopeHandlerStream{}
		requireUnavailable(t, stream, c.optimisticLightClientUpdateHandler(stream))
	})
	t.Run("finality", func(t *testing.T) {
		stream := &envelopeHandlerStream{}
		requireUnavailable(t, stream, c.finalityLightClientUpdateHandler(stream))
	})
	t.Run("bootstrap", func(t *testing.T) {
		root := common.Hash{1}
		bootstrap := cltypes.NewLightClientBootstrap(clparams.AltairVersion, &cfg)
		bootstrap.Header.Beacon.Slot = altairSlot
		f.LightClientBootstraps[root] = bootstrap
		stream := newHandlerTestStream(t, communication.LightClientBootstrapProtocolV1, &cltypes.Root{Root: root})
		requireUnavailable(t, stream, c.lightClientBootstrapHandler(stream))
	})
}

func TestLightClientUpdatesRequestCost(t *testing.T) {
	for _, tc := range []struct {
		count uint64
		cost  int
	}{{0, 0}, {1, 0}, {3, 2}, {100, 99}, {101, 99}, {math.MaxUint64 - 1, 99}} {
		t.Run(fmt.Sprint(tc.count), func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			c := &ConsensusHandlers{
				beaconConfig: &cfg, ethClock: getEthClock(t),
				forkChoiceReader: mock_services.NewForkChoiceStorageMock(t), rateLimiter: newPeerRateLimiter(),
			}
			stream := newHandlerTestStream(t, communication.LightClientUpdatesByRangeProtocolV1,
				&cltypes.LightClientUpdatesByRangeRequest{StartPeriod: 1, Count: tc.count})
			bucket := admitHandlerTestRequest(t, c, stream)
			require.NoError(t, c.lightClientUpdatesByRangeHandler(stream))
			require.Empty(t, stream.response.Bytes())
			require.Equal(t, bucket.maxTokens-1-float64(tc.cost), bucket.tokens)
		})
	}
}

func TestLightClientUpdatesRejectsOverflow(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	c := &ConsensusHandlers{beaconConfig: &cfg, ethClock: getEthClock(t), rateLimiter: newPeerRateLimiter()}
	stream := newHandlerTestStream(t, communication.LightClientUpdatesByRangeProtocolV1,
		&cltypes.LightClientUpdatesByRangeRequest{StartPeriod: math.MaxUint64 - 1, Count: 2})
	require.NoError(t, c.lightClientUpdatesByRangeHandler(stream))
	code, err := stream.response.ReadByte()
	require.NoError(t, err)
	require.Equal(t, byte(InvalidRequestPrefix), code)
}

func TestLightClientUpdatesStopsAtGap(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	f := mock_services.NewForkChoiceStorageMock(t)
	start := cfg.SyncCommitteePeriod(altairSlot) + 1
	for _, offset := range []uint64{0, 2, 3} {
		update := cltypes.NewLightClientUpdate(clparams.AltairVersion, &cfg)
		update.AttestedHeader.Beacon.Slot = (start + offset) * cfg.SlotsPerEpoch * cfg.EpochsPerSyncCommitteePeriod
		f.LCUpdates[start+offset] = update
	}
	c := &ConsensusHandlers{beaconConfig: &cfg, ethClock: getEthClock(t), forkChoiceReader: f, rateLimiter: newPeerRateLimiter()}
	stream := newHandlerTestStream(t, communication.LightClientUpdatesByRangeProtocolV1,
		&cltypes.LightClientUpdatesByRangeRequest{StartPeriod: start - 1, Count: 5})

	require.NoError(t, c.lightClientUpdatesByRangeHandler(stream))
	code, err := stream.response.ReadByte()
	require.NoError(t, err)
	require.Equal(t, byte(SuccessfulResponsePrefix), code)
	update := cltypes.NewLightClientUpdate(clparams.AltairVersion, &cfg)
	require.NoError(t, decodeAndRead(&stream.response, update, c.ethClock))
	require.Equal(t, f.LCUpdates[start], update)
	require.Zero(t, stream.response.Len())
}

func TestLightClientOptimistic(t *testing.T) {
	ctx := context.Background()

	host, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host.Close() })

	host1, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host1.Close() })

	err = host.Connect(ctx, peer.AddrInfo{
		ID:    host1.ID(),
		Addrs: host1.Addrs(),
	})
	require.NoError(t, err)

	beaconDB, indiciesDB := setupStore(t)

	f := mock_services.NewForkChoiceStorageMock(t)

	f.NewestLCUpdate = &cltypes.LightClientUpdate{
		AttestedHeader:    cltypes.NewLightClientHeader(clparams.AltairVersion),
		NextSyncCommittee: solid.NewSyncCommittee(),
		SignatureSlot:     1234,
		SyncAggregate:     cltypes.NewSyncAggregate(),
		FinalizedHeader:   cltypes.NewLightClientHeader(clparams.AltairVersion),
		// 8 is fine as this is a test
		FinalityBranch:          solid.NewHashVector(8),
		NextSyncCommitteeBranch: solid.NewHashVector(8),
	}
	f.NewestLCUpdate.AttestedHeader.Beacon.Slot = altairSlot

	ethClock := getEthClock(t)
	_, beaconCfg := clparams.GetConfigsByNetwork(1)
	c := NewConsensusHandlers(
		ctx,
		beaconDB,
		indiciesDB,
		host,
		&clparams.NetworkConfig{},
		nil,
		beaconCfg,
		ethClock,
		nil, f, nil, nil, nil, nil, true, nil,
	)
	c.Start()

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.LightClientOptimisticUpdateProtocolV1))
	require.NoError(t, err)

	_, err = stream.Write(nil)
	require.NoError(t, err)

	firstByte := make([]byte, 1)
	_, err = stream.Read(firstByte)
	require.NoError(t, err)
	require.Equal(t, firstByte[0], byte(0))

	optimistic := &cltypes.LightClientOptimisticUpdate{}

	err = decodeAndRead(stream, optimistic, ethClock)
	require.NoError(t, err)

	require.Equal(t, f.NewestLCUpdate.AttestedHeader, optimistic.AttestedHeader)
	require.Equal(t, f.NewestLCUpdate.SignatureSlot, optimistic.SignatureSlot)
	require.Equal(t, f.NewestLCUpdate.SyncAggregate, optimistic.SyncAggregate)
}

func TestLightClientFinality(t *testing.T) {
	ctx := context.Background()

	host, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host.Close() })

	host1, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host1.Close() })

	err = host.Connect(ctx, peer.AddrInfo{
		ID:    host1.ID(),
		Addrs: host1.Addrs(),
	})
	require.NoError(t, err)

	beaconDB, indiciesDB := setupStore(t)

	f := mock_services.NewForkChoiceStorageMock(t)

	f.NewestLCFinalityUpdate = &cltypes.LightClientUpdate{
		AttestedHeader:          cltypes.NewLightClientHeader(clparams.AltairVersion),
		NextSyncCommittee:       solid.NewSyncCommittee(),
		SignatureSlot:           altairSlot,
		SyncAggregate:           cltypes.NewSyncAggregate(),
		FinalizedHeader:         cltypes.NewLightClientHeader(clparams.AltairVersion),
		FinalityBranch:          solid.NewHashVector(cltypes.FinalizedBranchSize),
		NextSyncCommitteeBranch: solid.NewHashVector(cltypes.SyncCommitteeBranchSize),
	}
	f.NewestLCFinalityUpdate.AttestedHeader.Beacon.Slot = altairSlot
	ethClock := getEthClock(t)

	_, beaconCfg := clparams.GetConfigsByNetwork(1)
	c := NewConsensusHandlers(
		ctx,
		beaconDB,
		indiciesDB,
		host,
		&clparams.NetworkConfig{},
		nil,
		beaconCfg,
		ethClock,
		nil, f, nil, nil, nil, nil, true, nil,
	)
	c.Start()

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.LightClientFinalityUpdateProtocolV1))
	require.NoError(t, err)

	_, err = stream.Write(nil)
	require.NoError(t, err)

	firstByte := make([]byte, 1)
	_, err = stream.Read(firstByte)
	require.NoError(t, err)
	require.Equal(t, firstByte[0], byte(0))

	got := &cltypes.LightClientFinalityUpdate{}

	err = decodeAndRead(stream, got, ethClock)
	require.NoError(t, err)

	require.Equal(t, got.AttestedHeader, f.NewestLCFinalityUpdate.AttestedHeader)
	require.Equal(t, got.SyncAggregate, f.NewestLCFinalityUpdate.SyncAggregate)
	require.Equal(t, got.FinalizedHeader, f.NewestLCFinalityUpdate.FinalizedHeader)
	require.Equal(t, got.FinalityBranch, f.NewestLCFinalityUpdate.FinalityBranch)
	require.Equal(t, got.SignatureSlot, f.NewestLCFinalityUpdate.SignatureSlot)
}

func TestLightClientBootstrap(t *testing.T) {
	ctx := context.Background()
	ethClock := getEthClock(t)

	host, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host.Close() })

	host1, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host1.Close() })

	err = host.Connect(ctx, peer.AddrInfo{
		ID:    host1.ID(),
		Addrs: host1.Addrs(),
	})
	require.NoError(t, err)

	beaconDB, indiciesDB := setupStore(t)

	f := mock_services.NewForkChoiceStorageMock(t)

	f.NewestLCUpdate = &cltypes.LightClientUpdate{
		AttestedHeader:          cltypes.NewLightClientHeader(clparams.AltairVersion),
		NextSyncCommittee:       solid.NewSyncCommittee(),
		SignatureSlot:           altairSlot,
		SyncAggregate:           cltypes.NewSyncAggregate(),
		FinalizedHeader:         cltypes.NewLightClientHeader(clparams.AltairVersion),
		FinalityBranch:          solid.NewHashVector(cltypes.FinalizedBranchSize),
		NextSyncCommitteeBranch: solid.NewHashVector(cltypes.SyncCommitteeBranchSize),
	}
	f.NewestLCUpdate.AttestedHeader.Beacon.Slot = altairSlot
	reqRoot := common.Hash{1, 2, 3}
	f.LightClientBootstraps[reqRoot] = &cltypes.LightClientBootstrap{
		Header:                     cltypes.NewLightClientHeader(clparams.AltairVersion),
		CurrentSyncCommittee:       solid.NewSyncCommittee(),
		CurrentSyncCommitteeBranch: solid.NewHashVector(cltypes.SyncCommitteeBranchSize),
	}
	f.LightClientBootstraps[reqRoot].Header.Beacon.Slot = altairSlot
	_, beaconCfg := clparams.GetConfigsByNetwork(1)
	c := NewConsensusHandlers(
		ctx,
		beaconDB,
		indiciesDB,
		host,
		&clparams.NetworkConfig{},
		nil,
		beaconCfg,
		ethClock,
		nil, f, nil, nil, nil, nil, true, nil,
	)
	c.Start()

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.LightClientBootstrapProtocolV1))
	require.NoError(t, err)

	var reqBuf bytes.Buffer
	if err := ssz_snappy.EncodeAndWrite(&reqBuf, &cltypes.Root{Root: reqRoot}); err != nil {
		return
	}
	require.NoError(t, err)

	reqData := bytes.Clone(reqBuf.Bytes())
	_, err = stream.Write(reqData)
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())

	firstByte := make([]byte, 1)
	_, err = stream.Read(firstByte)
	require.NoError(t, err)
	require.Equal(t, firstByte[0], byte(0))

	got := &cltypes.LightClientBootstrap{}

	err = decodeAndRead(stream, got, ethClock)
	require.NoError(t, err)

	expected := f.LightClientBootstraps[reqRoot]
	require.Equal(t, expected.Header, got.Header)
	require.Equal(t, expected.CurrentSyncCommittee, got.CurrentSyncCommittee)
	require.Equal(t, expected.CurrentSyncCommitteeBranch, got.CurrentSyncCommitteeBranch)
}

func TestLightClientUpdates(t *testing.T) {
	ctx := context.Background()

	host, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host.Close() })

	host1, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host1.Close() })

	err = host.Connect(ctx, peer.AddrInfo{
		ID:    host1.ID(),
		Addrs: host1.Addrs(),
	})
	require.NoError(t, err)

	beaconDB, indiciesDB := setupStore(t)

	f := mock_services.NewForkChoiceStorageMock(t)
	ethClock := getEthClock(t)

	_, beaconCfg := clparams.GetConfigsByNetwork(1)

	// just some stupid randomization
	for i := 1; i < 5; i++ {
		upC := cltypes.NewLightClientUpdate(clparams.AltairVersion, beaconCfg)
		upC.AttestedHeader.Beacon.Slot = altairSlot
		upC.SignatureSlot = uint64(i)
		f.LCUpdates[uint64(i)] = upC
	}
	c := NewConsensusHandlers(
		ctx,
		beaconDB,
		indiciesDB,
		host,
		&clparams.NetworkConfig{},
		nil,
		beaconCfg,
		ethClock,
		nil, f, nil, nil, nil, nil, true, nil,
	)
	c.Start()

	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.LightClientUpdatesByRangeProtocolV1))
	require.NoError(t, err)

	var reqBuf bytes.Buffer
	if err := ssz_snappy.EncodeAndWrite(&reqBuf, &cltypes.LightClientUpdatesByRangeRequest{StartPeriod: 0, Count: 2}); err != nil {
		return
	}
	require.NoError(t, err)

	reqData := bytes.Clone(reqBuf.Bytes())
	_, err = stream.Write(reqData)
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())

	firstByte := make([]byte, 1)
	_, err = stream.Read(firstByte)
	require.NoError(t, err)
	require.Equal(t, firstByte[0], byte(0))

	got := []*cltypes.LightClientUpdate{}
	_ = got
	expectedCount := 1
	currentPeriod := 1
	sr := snappypool.Reader(stream)
	defer snappypool.PutReader(sr)
	for range expectedCount {
		forkDigest := make([]byte, 4)

		_, err := stream.Read(forkDigest)
		if err != nil {
			if err == io.EOF { //nolint:errorlint // intentional bare sentinel check
				t.Fatal("Stream is empty")
			} else {
				require.NoError(t, err)
			}
		}

		encodedLn, err := ssz_snappy.ReadUvarint(stream)
		require.NoError(t, err)

		raw := make([]byte, encodedLn)
		sr.Reset(stream)
		bytesRead := 0
		for bytesRead < int(encodedLn) {
			n, err := sr.Read(raw[bytesRead:])
			require.NoError(t, err)
			bytesRead += n
		}

		// Fork digests
		respForkDigest := binary.BigEndian.Uint32(forkDigest)
		if respForkDigest == 0 {
			require.NoError(t, fmt.Errorf("null fork digest"))
		}

		version, err := ethClock.StateVersionByForkDigest(utils.Uint32ToBytes4(respForkDigest))
		if err != nil {
			require.NoError(t, err)
		}

		update := cltypes.NewLightClientUpdate(version, beaconCfg)
		if err = update.DecodeSSZ(raw, int(version)); err != nil {
			require.NoError(t, err)
			return
		}
		require.Equal(t, f.LCUpdates[uint64(currentPeriod)], update)
		currentPeriod++

		if _, err := stream.Read(make([]byte, 1)); err != nil && err != io.EOF { //nolint:errorlint // intentional bare sentinel check
			require.NoError(t, err)
		}
	}

	_, err = stream.Read(make([]byte, 1))
	if err != io.EOF { //nolint:errorlint // intentional bare sentinel check
		t.Fatal("Stream is not empty")
	}
}

func decodeAndRead(r io.Reader, val ssz.EncodableSSZ, ethClock eth_clock.EthereumClock) error {
	var forkDigest [4]byte
	if _, err := io.ReadFull(r, forkDigest[:]); err != nil {
		return err
	}
	version, err := ethClock.StateVersionByForkDigest(forkDigest)
	if err != nil {
		return err
	}
	return ssz_snappy.DecodeAndReadNoForkDigest(r, val, version)
}
