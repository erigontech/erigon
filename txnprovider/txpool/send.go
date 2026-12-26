// Copyright 2021 The Erigon Authors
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
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
)

// Send - does send concrete P2P messages to Sentry. Same as Fetch but for outbound traffic
// does not initiate any messages by self
type Send struct {
	ctx           context.Context
	wg            *sync.WaitGroup
	sentryClients []sentryproto.SentryClient // sentry clients that will be used for accessing the network
	logger        log.Logger
}

func NewSend(ctx context.Context, sentryClients []sentryproto.SentryClient, logger log.Logger, opts ...Option) *Send {
	options := applyOpts(opts...)
	return &Send{
		ctx:           ctx,
		sentryClients: sentryClients,
		logger:        logger,
		wg:            options.p2pSenderWg,
	}
}

const (
	// p2pTxPacketLimit is the target size for outbound transaction and announcement
	// packets. Adding the last transaction can push a batch over the target.
	p2pTxPacketLimit = 100 * 1024

	// Bound each sentry RPC like a transaction fetch, regardless of batch size.
	sentrySendTimeout = 5 * time.Second
)

func (f *Send) notifyTests() {
	if f.wg != nil {
		f.wg.Done()
	}
}

func (f *Send) forEachSentry(send func(int, sentryproto.SentryClient)) {
	var wg sync.WaitGroup
	for i, client := range f.sentryClients {
		if ready, ok := client.(interface{ Ready() bool }); ok && !ready.Ready() {
			continue
		}
		wg.Go(func() { send(i, client) })
	}
	wg.Wait()
}

type txPacket struct {
	data []byte
	end  int
}

func (f *Send) BroadcastPooledTxns(rlps [][]byte, maxPeers uint64) []int {
	defer f.notifyTests()
	if len(rlps) == 0 {
		return nil
	}
	var packets []txPacket
	var start, size int
	for i, txn := range rlps {
		size += len(txn)
		if i+1 == len(rlps) || size >= p2pTxPacketLimit || i+1-start >= maxTransactionsPerPacket {
			packets = append(packets, txPacket{data: EncodeTransactions(rlps[start:i+1], nil), end: i + 1})
			start, size = i+1, 0
		}
	}
	return f.sendToRandomPeers(sentryproto.MessageId_TRANSACTIONS_66, packets, maxPeers)
}

func announcementPackets(types []byte, sizes []uint32, hashes []byte) []txPacket {
	var packets []txPacket
	for start := 0; start < len(types); {
		end := start + 1
		for end < len(types) && announcementsLen(types[start:end+1], sizes[start:end+1], hashes[32*start:32*(end+1)]) < p2pTxPacketLimit {
			end++
		}
		size := announcementsLen(types[start:end], sizes[start:end], hashes[32*start:32*end])
		data := make([]byte, size)
		if n := encodeAnnouncements(types[start:end], sizes[start:end], hashes[32*start:32*end], data); n != size {
			panic(fmt.Sprintf("Serialised announcements encoding len mismatch, expected %d, got %d", size, n))
		}
		packets = append(packets, txPacket{data: data, end: end})
		start = end
	}
	return packets
}

func (f *Send) AnnouncePooledTxns(types []byte, sizes []uint32, hashes Hashes, maxPeers uint64) []int {
	defer f.notifyTests()
	if len(types) == 0 {
		return nil
	}
	return f.sendToRandomPeers(sentryproto.MessageId_NEW_POOLED_TRANSACTION_HASHES_68, announcementPackets(types, sizes, hashes), maxPeers)
}

func (f *Send) sendToRandomPeers(id sentryproto.MessageId, packets []txPacket, maxPeers uint64) []int {
	replies := make([][]int, len(packets))
	for j := range packets {
		replies[j] = make([]int, len(f.sentryClients))
	}
	f.forEachSentry(func(i int, client sentryproto.SentryClient) {
		for j, packet := range packets {
			if f.ctx.Err() != nil {
				return
			}
			ctx, cancel := context.WithTimeout(f.ctx, sentrySendTimeout)
			peers, err := client.SendMessageToRandomPeers(ctx, &sentryproto.SendMessageToRandomPeersRequest{
				Data:     &sentryproto.OutboundMessageData{Id: id, Data: packet.data},
				MaxPeers: maxPeers,
			})
			cancel()
			if err != nil {
				if ctx.Err() == context.DeadlineExceeded {
					f.logger.Warn("[txpool.send] sentry timed out, stopping batch", "sentry", i, "id", id)
					return
				}
				f.logger.Debug("[txpool.send] SendMessageToRandomPeers", "id", id, "err", err)
			}
			if peers != nil {
				replies[j][i] = len(peers.Peers)
			}
		}
	})

	sentTo := make([]int, packets[len(packets)-1].end)
	start := 0
	for j, packet := range packets {
		count := 0
		for _, sent := range replies[j] {
			count += sent
		}
		for ; start < packet.end; start++ {
			sentTo[start] = count
		}
	}
	return sentTo
}

func (f *Send) PropagatePooledTxnsToPeersList(peers []PeerID, types []byte, sizes []uint32, hashes []byte) {
	defer f.notifyTests()
	if len(types) == 0 || len(peers) == 0 {
		return
	}

	packets := announcementPackets(types, sizes, hashes)
	f.forEachSentry(func(i int, client sentryproto.SentryClient) {
		for _, packet := range packets {
			for _, peer := range peers {
				if f.ctx.Err() != nil {
					return
				}
				// The sentry checks both the destination and the negotiated protocol.
				ctx, cancel := context.WithTimeout(f.ctx, sentrySendTimeout)
				_, err := client.SendMessageById(ctx, &sentryproto.SendMessageByIdRequest{
					PeerId: peer,
					Data:   &sentryproto.OutboundMessageData{Id: sentryproto.MessageId_NEW_POOLED_TRANSACTION_HASHES_68, Data: packet.data},
				})
				cancel()
				if err != nil {
					if ctx.Err() == context.DeadlineExceeded {
						f.logger.Warn("[txpool.send] sentry timed out, stopping batch", "sentry", i, "id", sentryproto.MessageId_NEW_POOLED_TRANSACTION_HASHES_68)
						return
					}
					f.logger.Debug("[txpool.send] PropagatePooledTxnsToPeersList", "err", err)
				}
			}
		}
	})
}
