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

package p2p

import (
	"cmp"
	"context"
	"encoding/binary"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/testlog"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/p2p/protocols/eth"
	"github.com/erigontech/erigon/p2p/sentry/libsentry"
)

func TestPeerTracker(t *testing.T) {
	t.Parallel()

	peerTracker := newPeerTrackerTest(t)
	peerIds := peerTracker.ListPeersMayHaveBlockNum(100)
	require.Empty(t, peerIds)

	peerTracker.PeerConnected(PeerIdFromUint64(1))
	peerTracker.PeerConnected(PeerIdFromUint64(2))
	peerIds = peerTracker.ListPeersMayHaveBlockNum(100)
	require.Len(t, peerIds, 2)
	sortPeerIdsAssumingUints(peerIds)
	require.Equal(t, PeerIdFromUint64(1), peerIds[0])
	require.Equal(t, PeerIdFromUint64(2), peerIds[1])

	peerIds = peerTracker.ListPeers()
	require.Len(t, peerIds, 2)
	sortPeerIdsAssumingUints(peerIds)
	require.Equal(t, PeerIdFromUint64(1), peerIds[0])
	require.Equal(t, PeerIdFromUint64(2), peerIds[1])

	peerTracker.BlockNumMissing(PeerIdFromUint64(1), 50)
	peerIds = peerTracker.ListPeersMayHaveBlockNum(100)
	require.Len(t, peerIds, 1)
	require.Equal(t, PeerIdFromUint64(2), peerIds[0])

	peerTracker.BlockNumPresent(PeerIdFromUint64(1), 100)
	peerIds = peerTracker.ListPeersMayHaveBlockNum(100)
	require.Len(t, peerIds, 2)
	sortPeerIdsAssumingUints(peerIds)
	require.Equal(t, PeerIdFromUint64(1), peerIds[0])
	require.Equal(t, PeerIdFromUint64(2), peerIds[1])

	peerTracker.peerDisconnected(PeerIdFromUint64(2))
	peerIds = peerTracker.ListPeersMayHaveBlockNum(100)
	require.Len(t, peerIds, 1)
	require.Equal(t, PeerIdFromUint64(1), peerIds[0])

	peerIds = peerTracker.ListPeers()
	require.Len(t, peerIds, 1)
	sortPeerIdsAssumingUints(peerIds)
	require.Equal(t, PeerIdFromUint64(1), peerIds[0])

	peerTracker.PeerConnected(PeerIdFromUint64(2))
	peerIds = peerTracker.ListPeersMayMissBlockHash(common.HexToHash("0x0"))
	require.Len(t, peerIds, 2)
	sortPeerIdsAssumingUints(peerIds)
	require.Equal(t, PeerIdFromUint64(1), peerIds[0])
	require.Equal(t, PeerIdFromUint64(2), peerIds[1])

	peerTracker.BlockHashPresent(PeerIdFromUint64(2), common.HexToHash("0x0"))
	peerIds = peerTracker.ListPeersMayMissBlockHash(common.HexToHash("0x0"))
	require.Len(t, peerIds, 1)
	require.Equal(t, PeerIdFromUint64(1), peerIds[0])

	peerTracker.BlockHashPresent(PeerIdFromUint64(1), common.HexToHash("0x0"))
	peerIds = peerTracker.ListPeersMayMissBlockHash(common.HexToHash("0x0"))
	require.Empty(t, peerIds)
}

func TestPeerTrackerBALStateRemovedOnDisconnect(t *testing.T) {
	t.Parallel()
	peerTracker := newPeerTrackerTest(t)
	peerID := PeerIdFromUint64(1)
	peerTracker.PeerConnected(peerID)
	peerTracker.BALNumMissing(peerID, 100)
	require.False(t, peerTracker.PeerMayHaveBALNum(peerID, 100))
	peerTracker.peerDisconnected(peerID)
	require.True(t, peerTracker.PeerMayHaveBALNum(peerID, 100))
}

func TestPeerTrackerPeerEventObserver(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		alreadyConnectedPeerEnode := "enode://c87922d094c326ca660248b48cf1aa6d0ec6eb3a572c5cb64152008c1e3c8d67f5d9b66df427883aae6b01383c8cc56027eaf7e6062c9b191663076ad397b1e5@194.233.65.96:30303"
		alreadyConnectedPeerId, err := PeerIdFromEnode(alreadyConnectedPeerEnode)
		require.NoError(t, err)
		_, peerTracker, peerEventsStream := newTrackerFixture(t)
		sendConnections(t, peerEventsStream, alreadyConnectedPeerId)
		startTracker(t, peerTracker)
		sendConnections(t, peerEventsStream, PeerIdFromUint64(1), PeerIdFromUint64(2))
		synctest.Wait()
		peerIds := peerTracker.ListPeersMayHaveBlockNum(100)
		require.Len(t, peerIds, 3)
		sortPeerIdsAssumingUints(peerIds)
		require.Equal(t, PeerIdFromUint64(1), peerIds[0])
		require.Equal(t, PeerIdFromUint64(2), peerIds[1])
		require.Equal(t, alreadyConnectedPeerId, peerIds[2])

		require.NoError(t, peerEventsStream.Send(&sentryproto.PeerEvent{
			PeerId:  PeerIdFromUint64(1).H512(),
			EventId: sentryproto.PeerEvent_Disconnect,
		}))

		synctest.Wait()
		peerIds = peerTracker.ListPeersMayHaveBlockNum(100)
		require.Len(t, peerIds, 2)
		sortPeerIdsAssumingUints(peerIds)
		require.Equal(t, PeerIdFromUint64(2), peerIds[0])
		require.Equal(t, alreadyConnectedPeerId, peerIds[1])
	})
}

func TestPeerTrackerNewBlockHashesObserver(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		listener, peerTracker, peerEventsStream := newTrackerFixture(t)
		startTracker(t, peerTracker)
		sendConnections(t, peerEventsStream, PeerIdFromUint64(1), PeerIdFromUint64(2))
		synctest.Wait()
		peerIds := peerTracker.ListPeersMayMissBlockHash(common.HexToHash("0x0"))
		require.Len(t, peerIds, 2)
		sortPeerIdsAssumingUints(peerIds)
		require.Equal(t, PeerIdFromUint64(1), peerIds[0])
		require.Equal(t, PeerIdFromUint64(2), peerIds[1])

		listener.newBlockHashesObservers.NotifySync(&DecodedInboundMessage[*eth.NewBlockHashesPacket]{
			PeerId: PeerIdFromUint64(2),
			Decoded: &eth.NewBlockHashesPacket{
				{
					Hash:   common.HexToHash("0x0"),
					Number: 1,
				},
			},
		})

		synctest.Wait()
		peerIds = peerTracker.ListPeersMayMissBlockHash(common.HexToHash("0x0"))
		require.Len(t, peerIds, 1)
		require.Equal(t, PeerIdFromUint64(1), peerIds[0])
	})
}

func TestPeerTrackerNewBlocksObserver(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		listener, peerTracker, peerEventsStream := newTrackerFixture(t)
		startTracker(t, peerTracker)
		sendConnections(t, peerEventsStream, PeerIdFromUint64(1), PeerIdFromUint64(2))
		header := &types.Header{Number: *uint256.NewInt(123)}
		synctest.Wait()
		peerIds := peerTracker.ListPeersMayMissBlockHash(header.Hash())
		require.Len(t, peerIds, 2)
		sortPeerIdsAssumingUints(peerIds)
		require.Equal(t, PeerIdFromUint64(1), peerIds[0])
		require.Equal(t, PeerIdFromUint64(2), peerIds[1])

		listener.newBlockObservers.NotifySync(&DecodedInboundMessage[*eth.NewBlockPacket]{
			PeerId: PeerIdFromUint64(2),
			Decoded: &eth.NewBlockPacket{
				Block: types.NewBlockWithHeader(header, nil),
			},
		})

		synctest.Wait()
		peerIds = peerTracker.ListPeersMayMissBlockHash(header.Hash())
		require.Len(t, peerIds, 1)
		require.Equal(t, PeerIdFromUint64(1), peerIds[0])
	})
}

func newPeerTrackerTest(t *testing.T) *PeerTracker {
	return NewPeerTracker(testlog.Logger(t, log.LvlCrit), nil, WithPreservingPeerShuffle)
}

func startTracker(t *testing.T, tracker *PeerTracker) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- tracker.Run(t.Context()) }()
	t.Cleanup(func() { require.ErrorIs(t, <-done, context.Canceled) })
}

func newTrackerFixture(t *testing.T) (*MessageListener, *PeerTracker, *libsentry.SentryStreamS[*sentryproto.PeerEvent]) {
	t.Helper()
	listener := newMessageListenerTest(t)
	t.Cleanup(listener.ctxCancel)
	stream := expectPeerStream(t, listener.sentryClient)
	listener.mockSentryStreams()
	tracker := NewPeerTracker(listener.logger, listener.messageListener, WithPreservingPeerShuffle)
	return listener.messageListener, tracker, stream
}

// sortPeerIdsAssumingUints is a hacky way for us to sort peer ids in tests - assuming they are all created
// by using PeerIdFromUint64 and so uint64 value is sorted in first 8 bytes. Sorting is needed since
// ListPeersMayHaveBlockNum returns peer ids from a map and order is non-deterministic.
func sortPeerIdsAssumingUints(peerIds []*PeerId) {
	slices.SortFunc(peerIds, func(a, b *PeerId) int {
		numA := binary.BigEndian.Uint64((*a)[:8])
		numB := binary.BigEndian.Uint64((*b)[:8])
		return cmp.Compare(numA, numB)
	})
}

func TestPeerTrackerInterruptedReplay(t *testing.T) {
	pt := newPeerTrackerTest(t)
	first, second := PeerIdFromUint64(1), PeerIdFromUint64(2)
	pt.PeerConnected(first)
	pt.PeerConnected(second)
	pt.BlockNumMissing(second, 50)
	pt.resetPeers(nil)
	pt.PeerConnected(first)
	pt.resetPeers(nil)
	require.Empty(t, pt.ListPeers())
	pt.PeerConnected(second)
	require.Empty(t, pt.ListPeersMayHaveBlockNum(100))
	require.Equal(t, []*PeerId{second}, pt.ListPeersMayHaveBlockNum(49))
	pt.peerDisconnected(second)
	pt.PeerConnected(second)
	require.Equal(t, []*PeerId{second}, pt.ListPeersMayHaveBlockNum(100))
}

func TestPeerTrackerInterruptedReplayRanges(t *testing.T) {
	pt := newPeerTrackerTest(t)
	old, fresh := PeerIdFromUint64(1), PeerIdFromUint64(2)
	pt.PeerConnected(old)
	pt.PeerConnected(fresh)
	pt.BlockNumMissing(old, 50)
	pt.resetPeers(nil)
	pt.PeerConnected(fresh)
	pt.BALNumMissing(fresh, 100)
	pt.resetPeers(nil)
	pt.PeerConnected(old)
	pt.PeerConnected(fresh)
	require.False(t, pt.PeerMayHaveBALNum(fresh, 100))
	require.Equal(t, []*PeerId{fresh}, pt.ListPeersMayHaveBlockNum(100))
	pt.resetPeers(nil)
	pt.BlockNumPresent(old, 100)
	require.Empty(t, pt.ListPeersMayHaveBlockNum(100))
	pt.PeerConnected(old)
	require.Equal(t, []*PeerId{old}, pt.ListPeersMayHaveBlockNum(100))
}

func TestPeerTrackerCarriesBALOnlyAcrossDisjointReplays(t *testing.T) {
	pt := newPeerTrackerTest(t)
	old, fresh := PeerIdFromUint64(1), PeerIdFromUint64(2)
	pt.PeerConnected(old)
	pt.BALNumMissing(old, 100)
	pt.resetPeers(nil)
	require.False(t, pt.PeerMayHaveBALNum(old, 100))
	pt.PeerConnected(fresh)
	pt.resetPeers(nil)
	pt.PeerConnected(old)
	require.False(t, pt.PeerMayHaveBALNum(old, 100))
}

func TestPeerTrackerInterruptedReplayLateReport(t *testing.T) {
	pt := newPeerTrackerTest(t)
	first, late, bal := PeerIdFromUint64(1), PeerIdFromUint64(2), PeerIdFromUint64(3)
	pt.PeerConnected(first)
	pt.PeerConnected(late)
	pt.PeerConnected(bal)
	pt.BALNumMissing(bal, 100)
	pt.resetPeers(nil)
	pt.PeerConnected(first)
	pt.resetPeers(nil)
	pt.BlockNumMissing(late, 50)
	require.Empty(t, pt.ListPeers())
	pt.PeerConnected(late)
	require.Empty(t, pt.ListPeersMayHaveBlockNum(100))
	pt.PeerConnected(bal)
	require.False(t, pt.PeerMayHaveBALNum(bal, 100))
}

func TestPeerTrackerFirstMissingReportDuringReplay(t *testing.T) {
	pt := newPeerTrackerTest(t)
	id, hash := PeerIdFromUint64(1), common.Hash{1}
	pt.PeerConnected(id)
	pt.BlockHashPresent(id, hash)
	require.Empty(t, pt.ListPeersMayMissBlockHash(hash))
	pt.resetPeers(nil)
	pt.BlockNumMissing(id, 50)
	pt.BALNumMissing(id, 100)
	require.Empty(t, pt.ListPeers())
	pt.PeerConnected(id)
	require.Empty(t, pt.ListPeersMayHaveBlockNum(100))
	require.False(t, pt.PeerMayHaveBALNum(id, 100))
	require.Equal(t, []*PeerId{id}, pt.ListPeersMayMissBlockHash(hash))
}

func TestPeerTrackerReplayHistoryBound(t *testing.T) {
	pt := newPeerTrackerTest(t)
	report := func(i uint64, missing bool) {
		id := PeerIdFromUint64(i)
		pt.PeerConnected(id)
		if missing {
			pt.BlockNumMissing(id, 100)
		}
		pt.resetPeers(nil)
	}
	report(1, true)
	for i := uint64(2); i <= 1026; i++ {
		report(i, false)
	}
	require.False(t, pt.withdrawnIdle.Contains(*PeerIdFromUint64(2)))
	require.True(t, pt.withdrawnIdle.Contains(*PeerIdFromUint64(1026)))
	require.Equal(t, 1, pt.previousProgress.Len())
	require.Equal(t, 1024, pt.withdrawnIdle.Len())
	require.NotNil(t, pt.progress(*PeerIdFromUint64(1)))
	for i := uint64(2); i <= 1025; i++ {
		report(i, true)
	}
	require.Equal(t, 1024, pt.previousProgress.Len())
	require.Nil(t, pt.progress(*PeerIdFromUint64(1)))
	require.False(t, pt.progress(*PeerIdFromUint64(2)).peerMayHaveBlockNum(100))
	pt.BlockNumPresent(PeerIdFromUint64(2), 100)
	require.Equal(t, 1023, pt.previousProgress.Len())
}
