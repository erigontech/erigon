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

package txpool

import (
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/p2p/sentry/libsentry"
)

func partialPeerIDs() map[string]*typesproto.H512 {
	full := func() *typesproto.H512 { return gointerfaces.ConvertHashToH512([64]byte{1}) }
	hh, hl, lh, ll := full(), full(), full(), full()
	hh.Hi.Hi, hl.Hi.Lo, lh.Lo.Hi, ll.Lo.Lo = nil, nil, nil, nil
	return map[string]*typesproto.H512{
		"nil": nil, "empty": {}, "no Hi.Hi": hh, "no Hi.Lo": hl, "no Lo.Hi": lh, "no Lo.Lo": ll,
	}
}

func TestPeerEventsWithoutAFullPeerIDAreIgnored(t *testing.T) {
	for name, id := range partialPeerIDs() {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			pool := NewMockPool(ctrl)
			sentry := sentryproto.NewMockSentryClient(ctrl)
			server, stream := libsentry.NewSentryStream[*sentryproto.PeerEvent](t.Context())
			require.NoError(t, server.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Connect, PeerId: id}))
			require.NoError(t, server.Send(&sentryproto.PeerEvent{EventId: sentryproto.PeerEvent_Connect, PeerId: peerID}))
			server.Close()
			sentry.EXPECT().PeerEvents(gomock.Any(), gomock.Any()).Return(stream, nil)
			pool.EXPECT().AddNewGoodPeer(peerID)
			fetch := NewFetch(t.Context(), nil, pool, nil, nil, u256.N1, log.New())

			require.ErrorIs(t, fetch.receivePeer(sentry), io.EOF)
		})
	}
}

func TestIncompletePeerIDDoesNotSuppressValidTransaction(t *testing.T) {
	txns := ptp66EncodeTests[1].txns[:1]
	for name, id := range partialPeerIDs() {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			pool := NewMockPool(ctrl)
			client := sentryproto.NewMockSentryClient(ctrl)
			pool.EXPECT().Started().Return(true).AnyTimes()
			pool.EXPECT().IdHashKnown(gomock.Any(), gomock.Any()).Return(false, nil)
			pool.EXPECT().AddRemoteTxns(gomock.Any(), gomock.Any(), peerID, client)

			data := EncodePooledTransactions66(txns, 1, nil)
			messages := []*sentryproto.InboundMessage{
				{Id: sentryproto.MessageId_POOLED_TRANSACTIONS_66, Data: data, PeerId: id},
				{Id: sentryproto.MessageId_POOLED_TRANSACTIONS_66, Data: data, PeerId: peerID},
			}
			var wg sync.WaitGroup
			wg.Add(len(messages))
			stream := &boundedBatchStream{recv: func() (*sentryproto.InboundMessage, error) {
				if len(messages) == 0 {
					return nil, nil
				}
				msg := messages[0]
				messages = messages[1:]
				return msg, nil
			}}
			client.EXPECT().Messages(gomock.Any(), gomock.Any(), gomock.Any()).Return(stream, nil)
			fetch := NewFetch(t.Context(), nil, pool, nil, mdbxtest.NewTestDB(t, dbcfg.TxPoolDB), u256.N1, log.New(), WithP2PFetcherWg(&wg))
			require.NoError(t, fetch.receiveMessage(t.Context(), client))
			wg.Wait()
		})
	}
}
