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
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/golang/snappy"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/snappypool"
	"github.com/erigontech/erigon/common/ssz"
	"github.com/erigontech/erigon/db/kv"
)

type interruptedRangeStream struct {
	*envelopeHandlerStream
	remaining int
}

func (s *interruptedRangeStream) Write(p []byte) (int, error) {
	if s.remaining < 0 {
		panic("write after stream failure")
	}
	if len(p) > s.remaining {
		n := s.remaining
		s.remaining = -1
		s.response.Write(p[:n])
		return n, io.ErrClosedPipe
	}
	s.remaining -= len(p)
	return s.response.Write(p)
}

func TestBeaconBlocksByRangeResponseBytes(t *testing.T) {
	_, db := setupStore(t)
	store := tests.NewMockBlockReader()
	cfg := clparams.MainnetBeaconConfig
	c := &ConsensusHandlers{
		ctx: t.Context(), beaconDB: store, indiciesDB: db, beaconConfig: &cfg,
		ethClock: getEthClock(t), rateLimiter: newPeerRateLimiter(), now: time.Now,
	}
	start := cfg.FuluForkEpoch * cfg.SlotsPerEpoch
	var want bytes.Buffer
	var cut int
	for i, size := range []int{128 << 10, 32, 256 << 10} {
		slot := start + uint64(i)
		block := cltypes.NewSignedBeaconBlock(&cfg, clparams.FuluVersion)
		block.Block.Slot = slot
		tx := bytes.Repeat([]byte{byte(i + 1)}, size)
		block.Block.Body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{tx})
		store.U[slot] = block
		digest, err := c.ethClock.ComputeForkDigest(slot / cfg.SlotsPerEpoch)
		require.NoError(t, err)
		want.WriteByte(0)
		want.Write(digest[:])
		if i == 1 {
			cut = want.Len() + 16
		}
		require.NoError(t, ssz_snappy.EncodeAndWrite(&want, block))
	}
	req := &cltypes.BeaconBlocksByRangeRequest{StartSlot: start, Count: 3, Step: 1}
	broken := &interruptedRangeStream{newHandlerTestStream(t, communication.BeaconBlocksByRangeProtocolV2, req), cut}
	require.ErrorIs(t, runHandler(t, c, broken, c.beaconBlocksByRangeHandler), io.ErrClosedPipe)
	require.Equal(t, want.Bytes()[:cut], broken.response.Bytes())
	stream := newHandlerTestStream(t, communication.BeaconBlocksByRangeProtocolV2, req)
	require.NoError(t, runHandler(t, c, stream, c.beaconBlocksByRangeHandler))
	require.Equal(t, want.Bytes(), stream.response.Bytes())
	stream.request = bytes.NewReader(stream.response.Bytes())
	require.Equal(t, []uint64{start, start + 1, start + 2}, readBlocksByRangeSlots(t, stream, c.ethClock))
}

func TestBeaconBlocksByRangeRequestCost(t *testing.T) {
	for _, tc := range []struct {
		count uint64
		cost  int
	}{{0, 0}, {1, 0}, {3, 2}, {96, 95}, {128, 95}} {
		t.Run(fmt.Sprint(tc.count), func(t *testing.T) {
			_, db := setupStore(t)
			cfg := clparams.MainnetBeaconConfig
			c := &ConsensusHandlers{
				ctx: t.Context(), indiciesDB: db, beaconConfig: &cfg,
				beaconDB: tests.NewMockBlockReader(), ethClock: getEthClock(t), forkChoiceReader: &mock_services.ForkChoiceStorageMock{
					HeadSlotVal: 99,
				},
				rateLimiter: newPeerRateLimiter(), now: time.Now,
			}
			stream := newHandlerTestStream(t, communication.BeaconBlocksByRangeProtocolV2,
				&cltypes.BeaconBlocksByRangeRequest{StartSlot: 100, Count: tc.count, Step: 1})
			bucket := admitHandlerTestRequest(t, c, stream)
			require.NoError(t, runHandler(t, c, stream, c.beaconBlocksByRangeHandler))
			require.Empty(t, stream.response.Bytes())
			require.Equal(t, bucket.maxTokens-1-float64(tc.cost), bucket.tokens)
		})
	}
}

func TestBlocksByRootHandler(t *testing.T) {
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

	_, indiciesDB := setupStore(t)
	store := tests.NewMockBlockReader()

	tx, err := indiciesDB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	startSlot := uint64(100)
	count := uint64(10)
	step := uint64(1)

	expBlocks := populateDatabaseWithBlocks(t, store, tx, startSlot, count)
	require.NoError(t, tx.Commit())

	ethClock := getEthClock(t)
	_, beaconCfg := clparams.GetConfigsByNetwork(1)
	c := NewConsensusHandlers(
		ctx,
		store,
		indiciesDB,
		host,
		&clparams.NetworkConfig{},
		nil,
		beaconCfg,
		ethClock,
		nil, &mock_services.ForkChoiceStorageMock{}, nil, nil, nil, nil, true, nil,
	)
	c.Start()
	req := &cltypes.BeaconBlocksByRangeRequest{
		StartSlot: startSlot,
		Count:     count,
		Step:      step,
	}
	var reqBuf bytes.Buffer
	if err := ssz_snappy.EncodeAndWrite(&reqBuf, req); err != nil {
		return
	}

	reqData := bytes.Clone(reqBuf.Bytes())
	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.BeaconBlocksByRangeProtocolV2))
	require.NoError(t, err)

	_, err = stream.Write(reqData)
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())

	firstByte := make([]byte, 1)
	_, err = stream.Read(firstByte)
	require.NoError(t, err)
	require.Equal(t, firstByte[0], byte(0))

	sr := snappypool.Reader(stream)
	defer snappypool.PutReader(sr)
	for i := 0; i < int(count); i++ {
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
		require.NoError(t, err)

		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, version)
		if err = block.DecodeSSZ(raw, int(version)); err != nil {
			require.NoError(t, err)
			return
		}
		require.Equal(t, expBlocks[i].Block.Slot, block.Block.Slot)
		require.Equal(t, expBlocks[i].Block.StateRoot, block.Block.StateRoot)
		require.Equal(t, expBlocks[i].Block.ParentRoot, block.Block.ParentRoot)
		require.Equal(t, expBlocks[i].Block.ProposerIndex, block.Block.ProposerIndex)
		require.Equal(t, expBlocks[i].Block.Body.ExecutionPayload.BlockNumber, block.Block.Body.ExecutionPayload.BlockNumber)
		if _, err := stream.Read(make([]byte, 1)); err != nil && err != io.EOF { //nolint:errorlint // intentional bare sentinel check
			require.NoError(t, err)
		}
	}

	_, err = stream.Read(make([]byte, 1))
	if err != io.EOF { //nolint:errorlint // intentional bare sentinel check
		t.Fatal("Stream is not empty")
	}

	indiciesDB.Close()
	tx.Rollback()
}

// TestBeaconBlocksByRangeHandlerStaysInRequestedRange checks that a response only holds blocks with
// start_slot <= slot < start_slot+count. Empty slots inside the range are left out, not replaced by
// blocks after it.
func TestBeaconBlocksByRangeHandlerStaysInRequestedRange(t *testing.T) {
	for _, tc := range []struct {
		name        string
		blockSlots  []uint64
		start       uint64
		count       uint64
		want        []uint64
		wantInvalid bool
	}{
		{name: "empty slot in range", blockSlots: []uint64{100, 102, 110, 111, 112}, start: 100, count: 5, want: []uint64{100, 102}},
		{name: "zero count", blockSlots: []uint64{100, 102, 110, 111, 112}, start: 100, count: 0, want: nil},
		// MAX_REQUEST_BLOCKS_DENEB is 128: the whole range is searched, not only its first 96 slots.
		{name: "first block late in a full-size range", blockSlots: []uint64{99, 200}, start: 100, count: 128, want: []uint64{200}},
		{name: "response limited to 96 blocks", blockSlots: slotRange(100, 128), start: 100, count: 128, want: slotRange(100, MaxRequestsBlocks)},
		// A larger count is capped, not rejected: Caplin's chain tip sync can request more than 128 slots.
		{name: "count above the request limit is capped", blockSlots: []uint64{100, 300}, start: 100, count: 1000, want: []uint64{100}},
		{name: "end slot overflow", blockSlots: []uint64{100}, start: math.MaxUint64 - 2, count: 5, wantInvalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			host, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
			require.NoError(t, err)
			t.Cleanup(func() { host.Close() })
			host1, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
			require.NoError(t, err)
			t.Cleanup(func() { host1.Close() })
			require.NoError(t, host.Connect(ctx, peer.AddrInfo{ID: host1.ID(), Addrs: host1.Addrs()}))

			_, indiciesDB := setupStore(t)
			store := tests.NewMockBlockReader()
			writeLinkedBlocks(t, store, indiciesDB, tc.blockSlots...)

			ethClock := getEthClock(t)
			_, beaconCfg := clparams.GetConfigsByNetwork(1)
			c := NewConsensusHandlers(ctx, store, indiciesDB, host, &clparams.NetworkConfig{}, nil,
				beaconCfg, ethClock, nil, &mock_services.ForkChoiceStorageMock{}, nil, nil, nil, nil, true, nil)
			c.Start()

			var reqBuf bytes.Buffer
			require.NoError(t, ssz_snappy.EncodeAndWrite(&reqBuf, &cltypes.BeaconBlocksByRangeRequest{StartSlot: tc.start, Count: tc.count, Step: 1}))
			stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.BeaconBlocksByRangeProtocolV2))
			require.NoError(t, err)
			_, err = stream.Write(reqBuf.Bytes())
			require.NoError(t, err)
			require.NoError(t, stream.CloseWrite())

			if tc.wantInvalid {
				code := make([]byte, 1)
				_, err := io.ReadFull(stream, code)
				require.NoError(t, err)
				require.Equal(t, byte(InvalidRequestPrefix), code[0])
				return
			}
			require.Equal(t, tc.want, readBlocksByRangeSlots(t, stream, ethClock))
		})
	}
}

func slotRange(start, n uint64) []uint64 {
	slots := make([]uint64, n)
	for i := range slots {
		slots[i] = start + uint64(i)
	}
	return slots
}

func writeLinkedBlocks(t *testing.T, store *tests.MockBlockReader, db kv.RwDB, slots ...uint64) map[uint64]common.Hash {
	t.Helper()
	roots := make(map[uint64]common.Hash, len(slots))
	parentRoot := common.Hash{0x99}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, slot := range slots {
			block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
			block.Block.Slot = slot
			block.Block.ParentRoot = parentRoot
			if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true); err != nil {
				return err
			}
			root, err := block.Block.HashSSZ()
			if err != nil {
				return err
			}
			parentRoot = root
			roots[slot] = root
			store.U[slot] = block
		}
		return nil
	}))
	return roots
}

func TestBeaconBlocksByRangeSeparatesEmptySlotsFromBlocksNotHeld(t *testing.T) {
	slots := []uint64{100, 101, 103, 110}
	for _, tc := range []struct {
		name            string
		blockSlots      []uint64
		anchorSlot      *uint64
		frozenFrom      uint64
		frozenTo        uint64
		indexedFrom     uint64
		headChainSlots  []uint64
		headBlockSlots  []uint64
		headParentSlot  uint64
		headErr         error
		missingBodies   []uint64
		missingWords    []uint64
		start           uint64
		count           uint64
		want            []uint64
		wantUnavailable bool
	}{
		{name: "range below the first held block", blockSlots: slots, start: 90, count: 5, wantUnavailable: true},
		{name: "range crosses the first held block", blockSlots: slots, start: 98, count: 6, wantUnavailable: true},
		{name: "range starts at the first held block", blockSlots: slots, start: 100, count: 5, want: []uint64{100, 101, 103}},
		{name: "empty slot", blockSlots: slots, start: 102, count: 1},
		{name: "empty slots", blockSlots: slots, start: 104, count: 6},
		{name: "empty first slot", blockSlots: slots, start: 102, count: 5, want: []uint64{103}},
		{name: "after the head", blockSlots: slots, start: 111, count: 10},
		{name: "empty slot and a head that is not indexed yet", blockSlots: slots, headChainSlots: []uint64{100, 101, 103, 110, 112}, start: 111, count: 2, wantUnavailable: true},
		{name: "head that is not indexed yet", blockSlots: slots, headChainSlots: []uint64{100, 101, 103, 110, 112}, start: 112, count: 1, wantUnavailable: true},
		{name: "held head that is not indexed yet", blockSlots: slots, headChainSlots: []uint64{100, 101, 103, 110, 112}, headBlockSlots: []uint64{112}, start: 112, count: 32, want: []uint64{112}},
		{name: "held blocks after the indexed ones", blockSlots: slots, headChainSlots: []uint64{100, 101, 103, 110, 112, 113, 115, 117}, headBlockSlots: []uint64{112, 113, 115, 117}, start: 111, count: 5, want: []uint64{112, 113, 115}},
		{name: "a later block after the indexed ones is not held", blockSlots: slots, headChainSlots: []uint64{100, 101, 103, 110, 112, 113, 115}, headBlockSlots: []uint64{112, 115}, start: 111, count: 5, want: []uint64{112}},
		{name: "the first block after the indexed ones is not held", blockSlots: slots, headChainSlots: []uint64{100, 101, 103, 110, 112, 113, 115}, headBlockSlots: []uint64{113, 115}, start: 111, count: 5, wantUnavailable: true},
		{name: "held first block with an unknown parent", blockSlots: slots, headChainSlots: []uint64{112, 113}, headBlockSlots: []uint64{112, 113}, start: 112, count: 5, want: []uint64{112, 113}},
		{name: "held blocks with an unknown parent", blockSlots: slots, headChainSlots: []uint64{113, 115}, headBlockSlots: []uint64{113, 115}, start: 111, count: 5, wantUnavailable: true},
		{name: "held blocks with an indexed parent that fork choice does not hold", blockSlots: slots, headChainSlots: []uint64{112, 113}, headBlockSlots: []uint64{112, 113}, headParentSlot: 110, start: 111, count: 5, want: []uint64{112, 113}},
		{name: "held blocks with a parent that only a snapshot holds", frozenTo: 111, indexedFrom: 111, blockSlots: slots, headChainSlots: []uint64{112, 113}, headBlockSlots: []uint64{112, 113}, headParentSlot: 110, start: 111, count: 5, want: []uint64{112, 113}},
		{name: "held blocks with a parent below the last indexed block", blockSlots: slots, headChainSlots: []uint64{112, 113}, headBlockSlots: []uint64{112, 113}, headParentSlot: 103, start: 111, count: 5, wantUnavailable: true},
		{name: "held blocks after genesis that are not indexed", headChainSlots: []uint64{0, 1, 2}, headBlockSlots: []uint64{1, 2}, start: 0, count: 3, want: []uint64{1, 2}},
		{name: "empty slots after genesis that are not indexed", headChainSlots: []uint64{0, 5}, headBlockSlots: []uint64{5}, start: 0, count: 3, wantUnavailable: true},
		{name: "more held blocks than the response limit", blockSlots: slots, headChainSlots: slotRange(110, 120), headBlockSlots: slotRange(111, 119), start: 111, count: 128, want: slotRange(111, MaxRequestsBlocks)},
		{name: "indexed block without a body that fork choice holds", blockSlots: slots, headBlockSlots: []uint64{101}, missingBodies: []uint64{101}, start: 101, count: 1, want: []uint64{101}},
		{name: "empty slot below a head that is not indexed yet", blockSlots: slots, headChainSlots: []uint64{100, 101, 103, 110, 111}, start: 102, count: 1},
		{name: "empty slot before a head that is not indexed yet", blockSlots: slots, headChainSlots: []uint64{100, 101, 103, 110, 112}, start: 111, count: 1},
		{name: "empty slot older than the fork choice blocks", blockSlots: slots, headChainSlots: []uint64{110, 111}, start: 102, count: 1},
		{name: "no body in a range older than the fork choice blocks", blockSlots: slots, headChainSlots: []uint64{110, 111}, missingBodies: []uint64{101}, start: 101, count: 1, wantUnavailable: true},
		{name: "block of the new chain in an empty slot of the old chain", blockSlots: slots, headChainSlots: []uint64{100, 101, 102, 111}, start: 102, count: 1, wantUnavailable: true},
		{name: "empty slots of both chains in a reorg", blockSlots: slots, headChainSlots: []uint64{100, 101, 102, 111}, start: 104, count: 6},
		{name: "beyond the last slot key", blockSlots: slots, start: 1 << 40, count: 10},
		{name: "zero count below the first held block", blockSlots: slots, start: 90, count: 0},
		{name: "no body in the range", blockSlots: slots, missingBodies: []uint64{100, 101}, start: 100, count: 2, wantUnavailable: true},
		{name: "no body for a block with a held parent", blockSlots: slots, missingBodies: []uint64{101}, start: 101, count: 1, wantUnavailable: true},
		{name: "no body for the first block", blockSlots: slots, missingBodies: []uint64{100, 101}, start: 100, count: 5, wantUnavailable: true},
		{name: "no body after the first block", blockSlots: slots, missingBodies: []uint64{101}, start: 100, count: 5, want: []uint64{100}},
		{name: "block at slot 1", blockSlots: []uint64{1, 3}, start: 0, count: 5, want: []uint64{1, 3}},
		{name: "empty slot 1 from genesis", anchorSlot: new(uint64(0)), blockSlots: []uint64{2}, start: 0, count: 5, want: []uint64{2}},
		{name: "empty slot 1 after genesis", anchorSlot: new(uint64(0)), blockSlots: []uint64{2}, start: 1, count: 5, want: []uint64{2}},
		{name: "no block before the first one", anchorSlot: new(uint64(0)), blockSlots: []uint64{4}, start: 1, count: 3},
		{name: "genesis block that is not held", anchorSlot: new(uint64(0)), blockSlots: []uint64{4}, start: 0, count: 1, wantUnavailable: true},
		{name: "no block after a genesis block that is not held", anchorSlot: new(uint64(0)), blockSlots: []uint64{4}, start: 0, count: 4, wantUnavailable: true},
		{name: "no genesis block in the snapshots", frozenTo: 1000, headChainSlots: []uint64{2000}, start: 0, count: 4, wantUnavailable: true},
		{name: "zero count from genesis", blockSlots: slots, start: 0, count: 0},
		{name: "empty slot after an anchor", anchorSlot: new(uint64(64)), blockSlots: []uint64{66}, start: 65, count: 2, want: []uint64{66}},
		{name: "empty range after an anchor", anchorSlot: new(uint64(64)), blockSlots: []uint64{66}, start: 65, count: 1},
		{name: "range crosses an anchor that is not held", anchorSlot: new(uint64(64)), blockSlots: []uint64{66}, start: 63, count: 4, wantUnavailable: true},
		{name: "range below an anchor with an unknown parent", anchorSlot: new(uint64(64)), blockSlots: []uint64{66}, start: 10, count: 5, wantUnavailable: true},
		{name: "empty slot after a block of another chain", anchorSlot: new(uint64(101)), blockSlots: []uint64{100, 103}, headChainSlots: []uint64{110}, start: 102, count: 1, wantUnavailable: true},
		{name: "range starts after a block of another chain", anchorSlot: new(uint64(101)), blockSlots: []uint64{100, 103}, start: 102, count: 2, wantUnavailable: true},
		{name: "empty slot in snapshots that are not indexed", frozenTo: 1000, indexedFrom: 1000, blockSlots: slots, headChainSlots: []uint64{2000}, start: 102, count: 2, want: []uint64{103}},
		{name: "empty range in snapshots that are not indexed", frozenTo: 1000, indexedFrom: 1000, blockSlots: slots, headChainSlots: []uint64{2000}, start: 104, count: 6},
		{name: "range crosses the first snapshot", frozenFrom: 102, frozenTo: 1000, indexedFrom: 1000, blockSlots: []uint64{103}, headChainSlots: []uint64{2000}, start: 101, count: 5, wantUnavailable: true},
		{name: "empty slots across the last snapshot", frozenTo: 106, blockSlots: slots, start: 104, count: 7, want: []uint64{110}},
		{name: "range after the last snapshot that is not indexed", frozenTo: 106, indexedFrom: 1000, blockSlots: slots, headChainSlots: []uint64{2000}, start: 104, count: 6, wantUnavailable: true},
		{name: "block after a last snapshot that is not indexed", frozenTo: 106, indexedFrom: 106, blockSlots: slots, start: 104, count: 7, want: []uint64{110}},
		{name: "block in a range that starts after a last snapshot that is not indexed", frozenTo: 106, indexedFrom: 106, blockSlots: slots, start: 108, count: 7, want: []uint64{110}},
		{name: "empty range after a last snapshot that is not indexed", frozenTo: 106, indexedFrom: 106, blockSlots: slots, headChainSlots: []uint64{2000}, start: 104, count: 6},
		{name: "last snapshot ends before the parent of the first block", frozenTo: 103, indexedFrom: 106, blockSlots: slots, start: 104, count: 7, wantUnavailable: true},
		{name: "last snapshot has more empty slots than the search limit", frozenTo: 300, indexedFrom: 300, blockSlots: []uint64{100, 310}, start: 300, count: 20, wantUnavailable: true},
		{name: "range starts after a block of another chain above the last snapshot", anchorSlot: new(uint64(101)), blockSlots: []uint64{100, 103}, frozenTo: 101, start: 102, count: 2, wantUnavailable: true},
		{name: "empty slot after a block of another chain above the last snapshot", anchorSlot: new(uint64(101)), blockSlots: []uint64{100, 103}, frozenTo: 101, headChainSlots: []uint64{110}, start: 102, count: 1, wantUnavailable: true},
		{name: "no word for the first block in a snapshot", frozenTo: 1000, blockSlots: slots, headChainSlots: []uint64{2000}, missingWords: []uint64{100}, start: 100, count: 2, wantUnavailable: true},
		{name: "no word after the first block in a snapshot", frozenTo: 1000, blockSlots: slots, headChainSlots: []uint64{2000}, missingWords: []uint64{101}, start: 100, count: 5, want: []uint64{100}},
		{name: "no word for an empty slot in a snapshot", frozenTo: 1000, blockSlots: slots, headChainSlots: []uint64{2000}, missingWords: []uint64{102}, start: 102, count: 2, want: []uint64{103}},
		{name: "no word for the parent in a last snapshot that is not indexed", frozenTo: 106, indexedFrom: 106, blockSlots: slots, missingWords: []uint64{103}, start: 108, count: 7, wantUnavailable: true},
		{name: "no word for an empty slot before the range", frozenTo: 106, indexedFrom: 106, blockSlots: slots, missingWords: []uint64{105}, start: 108, count: 7, want: []uint64{110}},
		{name: "unknown parent of the first block", blockSlots: []uint64{2}, start: 0, count: 5, wantUnavailable: true},
		{name: "no canonical block", headChainSlots: []uint64{64}, start: 1, count: 5, wantUnavailable: true},
		{name: "no head", headErr: errors.New("no justified state"), start: 1, count: 5},
		{name: "after a genesis head", headChainSlots: []uint64{0}, start: 1, count: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, db := setupStore(t)
			store := tests.NewMockBlockReader()
			roots := writeLinkedBlocks(t, store, db, tc.blockSlots...)
			store.FrozenFrom, store.FrozenTo = tc.frozenFrom, tc.frozenTo
			if tc.indexedFrom > 0 {
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					return beacon_indicies.DeleteCanonicalRootsBetween(tx, 0, tc.indexedFrom)
				}))
			}
			if tc.anchorSlot != nil {
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					return beacon_indicies.MarkRootCanonical(tx, *tc.anchorSlot, common.Hash{0x99})
				}))
			}
			forkChoice := mock_services.NewForkChoiceStorageMock(t)
			forkChoice.HeadVal = roots[tc.headParentSlot]
			headChainSlots := tc.headChainSlots
			if headChainSlots == nil {
				headChainSlots = tc.blockSlots
			}
			for _, slot := range headChainSlots {
				root, ok := roots[slot]
				if !ok {
					root = common.Hash{0x98, byte(slot)}
				}
				forkChoice.Headers[root] = &cltypes.BeaconBlockHeader{Slot: slot, ParentRoot: forkChoice.HeadVal}
				if slices.Contains(tc.headBlockSlots, slot) {
					block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
					block.Block.Slot = slot
					forkChoice.Blocks[root] = block
				}
				forkChoice.HeadVal, forkChoice.HeadSlotVal = root, slot
			}
			if tc.headErr != nil {
				forkChoice.GetHeadNodeFn = func() (forkchoice.ForkChoiceNode, uint64, error) {
					return forkchoice.ForkChoiceNode{}, 0, tc.headErr
				}
			}
			forkChoice.AncestorFn = func(root common.Hash, slot uint64) forkchoice.ForkChoiceNode {
				require.Equal(t, forkChoice.HeadVal, root)
				var ancestor forkchoice.ForkChoiceNode
				for headerRoot, header := range forkChoice.Headers {
					best := forkChoice.Headers[ancestor.Root]
					if header.Slot <= slot && (best == nil || header.Slot > best.Slot) {
						ancestor.Root = headerRoot
					}
				}
				return ancestor
			}
			for _, slot := range tc.missingBodies {
				delete(store.U, slot)
			}
			cfg := clparams.MainnetBeaconConfig
			c := &ConsensusHandlers{
				ctx: t.Context(), beaconDB: &missingWordReader{MockBlockReader: store, slots: tc.missingWords}, indiciesDB: db, beaconConfig: &cfg,
				forkChoiceReader: forkChoice, ethClock: getEthClock(t), rateLimiter: newPeerRateLimiter(), now: time.Now,
			}
			stream := newHandlerTestStream(t, communication.BeaconBlocksByRangeProtocolV2,
				&cltypes.BeaconBlocksByRangeRequest{StartSlot: tc.start, Count: tc.count, Step: 1})

			require.NoError(t, runHandler(t, c, stream, c.beaconBlocksByRangeHandler))

			if tc.start > forkChoice.HeadSlotVal {
				require.Zero(t, forkChoice.AncestorCalls.Load(), "the range starts after the head")
			}
			stream.request = bytes.NewReader(stream.response.Bytes())
			if tc.headErr != nil {
				requireResponseCode(t, stream, ServerErrorPrefix)
				return
			}
			if tc.wantUnavailable {
				requireResponseCode(t, stream, byte(ResourceUnavailablePrefix))
				return
			}
			require.Equal(t, tc.want, readBlocksByRangeSlots(t, stream, c.ethClock))
		})
	}
}

// readBlocksByRangeSlots reads every response chunk until the stream ends and returns the block slots.
func readBlocksByRangeSlots(t *testing.T, stream network.Stream, ethClock eth_clock.EthereumClock) []uint64 {
	t.Helper()
	sr := snappypool.Reader(stream)
	defer snappypool.PutReader(sr)
	var slots []uint64
	for {
		code := make([]byte, 1)
		if _, err := io.ReadFull(stream, code); errors.Is(err, io.EOF) {
			return slots
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, byte(0), code[0])
		forkDigest := make([]byte, 4)
		_, err := io.ReadFull(stream, forkDigest)
		require.NoError(t, err)
		encodedLn, err := ssz_snappy.ReadUvarint(stream)
		require.NoError(t, err)
		raw := make([]byte, encodedLn)
		sr.Reset(stream)
		_, err = io.ReadFull(sr, raw)
		require.NoError(t, err)
		version, err := ethClock.StateVersionByForkDigest(utils.Uint32ToBytes4(binary.BigEndian.Uint32(forkDigest)))
		require.NoError(t, err)
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, version)
		require.NoError(t, block.DecodeSSZ(raw, int(version)))
		slots = append(slots, block.Block.Slot)
	}
}

type countingStream struct {
	network.Stream
	r    io.Reader
	read int
	w    bytes.Buffer
}

func (s *countingStream) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	s.read += n
	return n, err
}

func (s *countingStream) Write(p []byte) (int, error) { return s.w.Write(p) }

// A fixed-size request whose prefix claims a large payload must be refused before that payload is read.
func TestBlocksByRangeRefusesOversizedRequest(t *testing.T) {
	payload := make([]byte, clparams.MaxPayloadSize)
	var req bytes.Buffer
	req.Write(binary.AppendUvarint(nil, uint64(len(payload))))
	sw := snappy.NewBufferedWriter(&req)
	_, err := sw.Write(payload)
	require.NoError(t, err)
	require.NoError(t, sw.Close())

	s := &countingStream{r: &req}
	require.NoError(t, (&ConsensusHandlers{now: time.Now}).beaconBlocksByRangeHandler(s))
	require.Equal(t, byte(InvalidRequestPrefix), s.w.Bytes()[0])
	require.Less(t, s.read, 64, "the handler read the claimed payload")
}

func TestOversizedFixedSizeRequestGetsInvalidRequest(t *testing.T) {
	for _, p := range []string{
		communication.BeaconBlocksByRangeProtocolV2,
		communication.BeaconBlocksByHeadProtocolV1,
		communication.BlobSidecarByRangeProtocolV1,
		communication.LightClientBootstrapProtocolV1,
		communication.LightClientUpdatesByRangeProtocolV1,
	} {
		t.Run(p, func(t *testing.T) {
			stream, _ := newHeartbeatTestStream(t, protocol.ID(p))
			require.NoError(t, stream.SetDeadline(time.Now().Add(5*time.Second)))
			_, err := stream.Write(binary.AppendUvarint(nil, uint64(clparams.MaxPayloadSize)))
			require.NoError(t, err)
			requireResponseCode(t, stream, InvalidRequestPrefix)
		})
	}
}

func TestRequestWithTrailingByteGetsInvalidRequest(t *testing.T) {
	roots := solid.NewHashList(1)
	roots.Append(common.Hash{1})
	blobIDs := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](1, new(cltypes.BlobIdentifier).EncodingSizeSSZ())
	blobIDs.Append(&cltypes.BlobIdentifier{BlockRoot: common.Hash{1}})
	for _, tc := range []struct {
		protocol string
		request  ssz.Marshaler
	}{
		{communication.BeaconBlocksByRangeProtocolV2, &cltypes.BeaconBlocksByRangeRequest{StartSlot: 1, Count: 1, Step: 1}},
		{communication.BeaconBlocksByRootProtocolV2, roots},
		{communication.BlobSidecarByRootProtocolV1, blobIDs},
		{communication.LightClientBootstrapProtocolV1, &cltypes.Root{Root: common.Hash{1}}},
	} {
		t.Run(tc.protocol, func(t *testing.T) {
			var wire bytes.Buffer
			require.NoError(t, ssz_snappy.EncodeAndWrite(&wire, tc.request))
			wire.WriteByte(0x00)

			stream, _ := newHeartbeatTestStream(t, protocol.ID(tc.protocol))
			require.NoError(t, stream.SetDeadline(time.Now().Add(5*time.Second)))
			_, err := stream.Write(wire.Bytes())
			require.NoError(t, err)
			require.NoError(t, stream.CloseWrite())
			requireResponseCode(t, stream, InvalidRequestPrefix)
		})
	}
}
