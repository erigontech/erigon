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

package network

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type scriptedEnvelopeSentinel struct {
	envelopeResponseSentinel
	byRoot, byRange [][]byte
	rootsAsked      [][]common.Hash
	byRangeCalls    int
}

func (s *scriptedEnvelopeSentinel) SendRequest(_ context.Context, req *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	var responses [][]byte
	var call int
	if req.Topic == communication.ExecutionPayloadEnvelopesByRangeProtocolV1 {
		responses, call = s.byRange, s.byRangeCalls
		s.byRangeCalls++
	} else {
		asked := solid.NewHashList(int(clparams.MainnetBeaconConfig.MaxRequestPayloads))
		if err := ssz_snappy.DecodeAndReadNoForkDigest(bytes.NewReader(req.Data), asked, clparams.GloasVersion); err != nil {
			return nil, err
		}
		var roots []common.Hash
		asked.Range(func(_ int, root common.Hash, _ int) bool {
			roots = append(roots, root)
			return true
		})
		responses, call = s.byRoot, len(s.rootsAsked)
		s.rootsAsked = append(s.rootsAsked, roots)
	}
	response := &sentinelproto.ResponseData{Peer: &sentinelproto.Peer{Pid: "scripted-peer"}}
	if call < len(responses) {
		response.Data = responses[call]
	}
	return response, nil
}

type unknownBlockFixture struct {
	cfg    *clparams.BeaconChainConfig
	clock  eth_clock.EthereumClock
	blocks []*cltypes.SignedBeaconBlock
	roots  []common.Hash
	wire   [][]byte
}

func newUnknownBlockFixture(t *testing.T, count int) unknownBlockFixture {
	t.Helper()
	cfg := gloasFromGenesisConfig()
	cfg.InitializeForkSchedule()
	f := unknownBlockFixture{cfg: cfg, clock: eth_clock.NewEthereumClock(0, common.Hash{}, cfg)}
	digest, err := f.clock.ComputeForkDigest(0)
	require.NoError(t, err)
	for i := range count {
		_, block, envelope := backfilledGloasEnvelopeFixture(t, cfg, uint64(10+i), clparams.BuilderIndexSelfBuild, 0, backfillProposerKey)
		var wire bytes.Buffer
		require.NoError(t, ssz_snappy.EncodeAndWrite(&wire, envelope, digest[:]...))
		f.blocks = append(f.blocks, block)
		f.roots = append(f.roots, envelope.Message.BeaconBlockRoot)
		f.wire = append(f.wire, wire.Bytes())
	}
	return f
}

func TestRequestEnvelopesFranticallyDropsRootWithUnknownBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newUnknownBlockFixture(t, 1)
		sentinel := &scriptedEnvelopeSentinel{byRoot: [][]byte{f.wire[0]}}
		client := rpc.NewBeaconRpcP2P(t.Context(), sentinel, f.cfg, f.clock)
		var bans atomic.Int32
		start := time.Now()

		received, _, err := RequestEnvelopesFrantically(t.Context(), client, [][32]byte{f.roots[0]},
			NewEnvelopeBlockValidator(f.cfg, blockLookup(nil)), func(context.Context, string) { bans.Add(1) })

		require.NoError(t, err)
		require.Empty(t, received)
		require.Len(t, sentinel.rootsAsked, 1)
		require.Zero(t, time.Since(start))
		require.Zero(t, bans.Load())
	})
}

func TestRequestEnvelopesFranticallyKeepsRequestingKnownRoots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newUnknownBlockFixture(t, 2)
		sentinel := &scriptedEnvelopeSentinel{byRoot: [][]byte{f.wire[0], f.wire[1]}}
		client := rpc.NewBeaconRpcP2P(t.Context(), sentinel, f.cfg, f.clock)
		var bans atomic.Int32

		received, _, err := RequestEnvelopesFrantically(t.Context(), client, [][32]byte{f.roots[0], f.roots[1]},
			NewEnvelopeBlockValidator(f.cfg, blockLookup(f.blocks[1:])), func(context.Context, string) { bans.Add(1) })

		require.NoError(t, err)
		require.Len(t, received, 1)
		require.Contains(t, received, f.roots[1])
		require.Equal(t, [][]common.Hash{{f.roots[0], f.roots[1]}, {f.roots[1]}}, sentinel.rootsAsked)
		require.Zero(t, bans.Load())
	})
}

func TestRequestEnvelopesFranticallyDropsUnknownBlockFromRangeResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newUnknownBlockFixture(t, 1)
		sentinel := &scriptedEnvelopeSentinel{byRange: [][]byte{f.wire[0]}}
		client := rpc.NewBeaconRpcP2P(t.Context(), sentinel, f.cfg, f.clock)
		var bans atomic.Int32

		received, _, err := RequestEnvelopesFrantically(t.Context(), client, [][32]byte{f.roots[0]},
			NewEnvelopeBlockValidator(f.cfg, blockLookup(nil)), func(context.Context, string) { bans.Add(1) }, f.blocks[0])

		require.NoError(t, err)
		require.Empty(t, received)
		require.Len(t, sentinel.rootsAsked, 3)
		require.Equal(t, 1, sentinel.byRangeCalls)
		require.Zero(t, bans.Load())
	})
}
