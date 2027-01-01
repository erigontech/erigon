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
	"context"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/common/event"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/p2p/protocols/eth"
	"github.com/erigontech/erigon/p2p/sentry/libsentry"
)

type DecodedInboundMessage[TPacket any] struct {
	*sentryproto.InboundMessage
	Decoded TPacket
	PeerId  *PeerId
}

// BlockBodiesEnvelope holds the request ID and the concatenated RLP encodings of the bodies.
type BlockBodiesEnvelope struct {
	RequestId     uint64
	EncodedBodies []byte
}

// BlockAccessListsEnvelope holds the request ID and the concatenated RLP encodings of the BAL entries.
type BlockAccessListsEnvelope struct {
	RequestId          uint64
	EncodedAccessLists []byte
}

type UnregisterFunc = event.UnregisterFunc

type RegisterOpt func(*registerOptions)

// WithReplayConnected reports the peers still connected through other sentries
// before delivering the first valid event of a replacement stream.
// The callback may keep the snapshot after it returns.
func WithReplayConnected(ctx context.Context, reset func(map[PeerId]int)) RegisterOpt {
	return func(opts *registerOptions) {
		opts.ctx, opts.reset = ctx, reset
	}
}

type registerOptions struct {
	ctx   context.Context
	reset func(map[PeerId]int)
}

func NewMessageListener(
	logger log.Logger,
	sentryClient sentryproto.SentryClient,
	statusDataFactory libsentry.StatusDataFactory,
	peerPenalizer *PeerPenalizer,
) *MessageListener {
	return &MessageListener{
		logger:                    logger,
		sentryClient:              sentryClient,
		statusDataFactory:         statusDataFactory,
		peerPenalizer:             peerPenalizer,
		newBlockObservers:         event.NewObservers[*DecodedInboundMessage[*eth.NewBlockPacket]](),
		newBlockHashesObservers:   event.NewObservers[*DecodedInboundMessage[*eth.NewBlockHashesPacket]](),
		blockHeadersObservers:     event.NewObservers[*DecodedInboundMessage[*eth.BlockHeadersPacket66]](),
		blockBodiesObservers:      event.NewObservers[*DecodedInboundMessage[BlockBodiesEnvelope]](),
		blockAccessListsObservers: event.NewObservers[*DecodedInboundMessage[BlockAccessListsEnvelope]](),
		peerEventsRequested:       make(chan struct{}),
		peerEventObservers:        event.NewObservers[*sentryproto.PeerEvent](),
	}
}

type MessageListener struct {
	logger                    log.Logger
	sentryClient              sentryproto.SentryClient
	statusDataFactory         libsentry.StatusDataFactory
	peerPenalizer             *PeerPenalizer
	newBlockObservers         *event.Observers[*DecodedInboundMessage[*eth.NewBlockPacket]]
	newBlockHashesObservers   *event.Observers[*DecodedInboundMessage[*eth.NewBlockHashesPacket]]
	blockHeadersObservers     *event.Observers[*DecodedInboundMessage[*eth.BlockHeadersPacket66]]
	blockBodiesObservers      *event.Observers[*DecodedInboundMessage[BlockBodiesEnvelope]]
	blockAccessListsObservers *event.Observers[*DecodedInboundMessage[BlockAccessListsEnvelope]]
	peerEventObservers        *event.Observers[*sentryproto.PeerEvent]
	peerEventsRequested       chan struct{}
	requestPeerEvents         sync.Once
}

func (ml *MessageListener) Run(ctx context.Context) error {
	ml.logger.Info(messageListenerLogPrefix("running p2p message listener component"))

	var wg sync.WaitGroup
	wg.Go(func() { ml.listenInboundMessages(ctx) })
	select {
	case <-ml.peerEventsRequested:
		ml.listenPeerEventsBackground(ctx)
	case <-ctx.Done():
	}
	wg.Wait()
	ml.peerEventObservers.Close()

	// Unregister the inbound message observers.
	ml.newBlockObservers.Close()
	ml.newBlockHashesObservers.Close()
	ml.blockHeadersObservers.Close()
	ml.blockBodiesObservers.Close()
	ml.blockAccessListsObservers.Close()
	return ctx.Err()
}

func (ml *MessageListener) RegisterNewBlockObserver(observer event.Observer[*DecodedInboundMessage[*eth.NewBlockPacket]]) UnregisterFunc {
	return ml.newBlockObservers.Register(observer)
}

func (ml *MessageListener) RegisterNewBlockHashesObserver(observer event.Observer[*DecodedInboundMessage[*eth.NewBlockHashesPacket]]) UnregisterFunc {
	return ml.newBlockHashesObservers.Register(observer)
}

func (ml *MessageListener) RegisterBlockHeadersObserver(observer event.Observer[*DecodedInboundMessage[*eth.BlockHeadersPacket66]]) UnregisterFunc {
	return ml.blockHeadersObservers.Register(observer)
}

func (ml *MessageListener) RegisterBlockBodiesObserver(observer event.Observer[*DecodedInboundMessage[BlockBodiesEnvelope]]) UnregisterFunc {
	return ml.blockBodiesObservers.Register(observer)
}

func (ml *MessageListener) RegisterBlockAccessListsObserver(observer event.Observer[*DecodedInboundMessage[BlockAccessListsEnvelope]]) UnregisterFunc {
	return ml.blockAccessListsObservers.Register(observer)
}

func (ml *MessageListener) RegisterPeerEventObserver(observer event.Observer[*sentryproto.PeerEvent], opts ...RegisterOpt) UnregisterFunc {
	var options registerOptions
	for _, opt := range opts {
		opt(&options)
	}
	if options.reset == nil {
		unregister := ml.peerEventObservers.Register(observer)
		ml.requestPeerEvents.Do(func() { close(ml.peerEventsRequested) })
		return unregister
	}
	ctx, cancel := context.WithCancel(options.ctx)
	// A public callback can unregister itself, so it cannot wait for its own loop.
	ml.trackPeerSources(ctx, new(sync.Mutex), func(counts map[PeerId]int) {
		// Grace expiry runs outside the stream's panic handler.
		defer func() {
			if r := recover(); r != nil {
				ml.logger.Warn("Peer reset callback panicked", "err", r)
			}
		}()
		options.reset(maps.Clone(counts))
	}, observer)
	return UnregisterFunc(cancel)
}

func (ml *MessageListener) RegisterPeerTracker(ctx context.Context, pt *PeerTracker) UnregisterFunc {
	ctx, cancel := context.WithCancel(ctx)
	wait := ml.trackPeerSources(ctx, &pt.mu, pt.resetPeers, func(msg *sentryproto.PeerEvent) {
		id := PeerIdFromH512(msg.PeerId)
		if msg.EventId == sentryproto.PeerEvent_Connect {
			// A kick can still be waiting on another sentry after this peer reconnects.
			if ml.peerPenalizer != nil {
				ml.peerPenalizer.reconnected(*id)
			}
			pt.peerConnected(id)
		} else {
			pt.peerDisconnected(id)
		}
	})
	return func() {
		cancel()
		wait()
	}
}

// The tracker shares its lock with replay so readers see the first event and
// source withdrawal together. Public observers have their own lock.
func (ml *MessageListener) trackPeerSources(ctx context.Context, mu *sync.Mutex, reset func(map[PeerId]int), observer event.Observer[*sentryproto.PeerEvent]) func() {
	counts := make(map[PeerId]int)
	var wg sync.WaitGroup
	for _, source := range libsentry.Sources(ml.sentryClient) {
		live := make(map[PeerId]bool)
		drop := func(id PeerId) {
			delete(live, id)
			counts[id]--
			if counts[id] == 0 {
				delete(counts, id)
			}
		}
		withdraw := func() {
			for id := range live {
				drop(id)
			}
			reset(counts)
		}

		var current <-chan struct{}
		var replaced chan struct{}
		handle := func(streamCtx context.Context, msg *sentryproto.PeerEvent) error {
			id := *PeerIdFromH512(msg.PeerId)
			mu.Lock()
			defer mu.Unlock()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			ended := streamCtx.Done()
			if current != ended {
				// Replace this source and apply its first usable event atomically.
				// Stop the previous waiter promptly during rapid reconnects.
				if replaced != nil {
					close(replaced)
				}
				current = ended
				stop := make(chan struct{})
				replaced = stop
				wg.Go(func() {
					<-ended
					select {
					case <-ctx.Done():
					case <-stop:
					case <-time.After(10 * time.Second):
						mu.Lock()
						defer mu.Unlock()
						// Replacement and expiry can race after the timer fires.
						if current == ended && ctx.Err() == nil {
							withdraw()
						}
					}
				})
				withdraw()
				if ctx.Err() != nil {
					return ctx.Err()
				}
			}
			switch msg.EventId {
			case sentryproto.PeerEvent_Connect:
				if !live[id] {
					live[id] = true
					counts[id]++
					observer(msg)
				}
			case sentryproto.PeerEvent_Disconnect:
				if live[id] {
					drop(id)
					if counts[id] == 0 {
						observer(msg)
					}
				}
			}
			return nil
		}
		wg.Go(func() { ml.listenPeerEvents(ctx, source, uuid.New().String(), handle) })
	}
	return wg.Wait
}

func (ml *MessageListener) listenInboundMessages(ctx context.Context) {
	streamFactory := func(ctx context.Context, sentryClient sentryproto.SentryClient) (grpc.ClientStream, error) {
		messagesRequest := sentryproto.MessagesRequest{
			Ids: []sentryproto.MessageId{
				sentryproto.MessageId_NEW_BLOCK_66,
				sentryproto.MessageId_NEW_BLOCK_HASHES_66,
				sentryproto.MessageId_BLOCK_HEADERS_66,
				sentryproto.MessageId_BLOCK_BODIES_66,
				sentryproto.MessageId_BLOCK_ACCESS_LISTS_71,
			},
		}

		return sentryClient.Messages(ctx, &messagesRequest, grpc.WaitForReady(true))
	}

	handle := func(_ context.Context, message *sentryproto.InboundMessage) error {
		switch message.Id {
		case sentryproto.MessageId_NEW_BLOCK_66:
			return notifyInboundMessageObservers(ctx, ml.logger, ml.peerPenalizer, ml.newBlockObservers, message)
		case sentryproto.MessageId_NEW_BLOCK_HASHES_66:
			return notifyInboundMessageObservers(ctx, ml.logger, ml.peerPenalizer, ml.newBlockHashesObservers, message)
		case sentryproto.MessageId_BLOCK_HEADERS_66:
			return notifyInboundMessageObservers(ctx, ml.logger, ml.peerPenalizer, ml.blockHeadersObservers, message)
		case sentryproto.MessageId_BLOCK_BODIES_66, sentryproto.MessageId_BLOCK_ACCESS_LISTS_71:
			return ml.notifyListResponse(ctx, message)
		default:
			return nil
		}
	}
	// A slow handshake must not block replies from another sentry.
	var wg sync.WaitGroup
	for _, source := range libsentry.Sources(ml.sentryClient) {
		wg.Go(func() { streamMessages(ctx, ml, source, "InboundMessages", streamFactory, handle) })
	}
	wg.Wait()
}

func (ml *MessageListener) listenPeerEventsBackground(ctx context.Context) {
	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, source := range libsentry.Sources(ml.sentryClient) {
		wg.Go(func() {
			ml.listenPeerEvents(ctx, source, "Background", func(_ context.Context, msg *sentryproto.PeerEvent) error {
				// Plain observers have always received one callback at a time.
				mu.Lock()
				defer mu.Unlock()
				ml.peerEventObservers.NotifySync(msg)
				return nil
			})
		})
	}
	wg.Wait()
}

func (ml *MessageListener) listenPeerEvents(ctx context.Context, source sentryproto.SentryClient, suffix string, handler func(context.Context, *sentryproto.PeerEvent) error) {
	streamFactory := func(ctx context.Context, sentryClient sentryproto.SentryClient) (grpc.ClientStream, error) {
		return sentryClient.PeerEvents(ctx, &sentryproto.PeerEventsRequest{}, grpc.WaitForReady(true))
	}
	streamMessages(ctx, ml, source, "PeerEvents-"+suffix, streamFactory, func(streamCtx context.Context, msg *sentryproto.PeerEvent) error {
		id := msg.PeerId
		if id.GetHi().GetHi() == nil || id.GetHi().GetLo() == nil || id.GetLo().GetHi() == nil || id.GetLo().GetLo() == nil {
			return fmt.Errorf("incomplete peer ID")
		}
		if msg.EventId != sentryproto.PeerEvent_Connect && msg.EventId != sentryproto.PeerEvent_Disconnect {
			return fmt.Errorf("unknown peer event %d", msg.EventId)
		}
		return handler(streamCtx, msg)
	})
}

func streamMessages[TMessage any](
	ctx context.Context,
	ml *MessageListener,
	source sentryproto.SentryClient,
	name string,
	streamFactory libsentry.MessageStreamFactory,
	handler func(context.Context, *TMessage) error,
) {
	messageHandler := func(streamCtx context.Context, event *TMessage, _ sentryproto.SentryClient) error {
		return handler(streamCtx, event)
	}

	libsentry.ReconnectAndPumpStreamLoop(
		ctx,
		source,
		ml.statusDataFactory,
		name,
		streamFactory,
		func() *TMessage { return new(TMessage) },
		messageHandler,
		nil,
		ml.logger,
	)
}

func notifyInboundMessageObservers[TPacket any](
	ctx context.Context,
	logger log.Logger,
	peerPenalizer *PeerPenalizer,
	observers *event.Observers[*DecodedInboundMessage[TPacket]],
	message *sentryproto.InboundMessage,
) error {
	peerId := PeerIdFromH512(message.PeerId)

	var decodedData TPacket
	if err := rlp.DecodeBytes(message.Data, &decodedData); err != nil {
		return handleInboundMessageDecodeError(ctx, logger, peerPenalizer, peerId, err)
	}

	notifyDecodedMessage(observers, message, peerId, decodedData)
	return nil
}

func notifyDecodedMessage[TPacket any](
	observers *event.Observers[*DecodedInboundMessage[TPacket]],
	message *sentryproto.InboundMessage,
	peerId *PeerId,
	decoded TPacket,
) {
	observers.Notify(&DecodedInboundMessage[TPacket]{InboundMessage: message, PeerId: peerId, Decoded: decoded})
}

func (ml *MessageListener) notifyListResponse(ctx context.Context, message *sentryproto.InboundMessage) error {
	peerId := PeerIdFromH512(message.PeerId)
	requestId, payload, err := decodeListResponseEnvelope(message.Data)
	if err != nil {
		return handleInboundMessageDecodeError(ctx, ml.logger, ml.peerPenalizer, peerId, err)
	}
	if message.Id == sentryproto.MessageId_BLOCK_BODIES_66 {
		notifyDecodedMessage(ml.blockBodiesObservers, message, peerId, BlockBodiesEnvelope{requestId, payload})
	} else {
		notifyDecodedMessage(ml.blockAccessListsObservers, message, peerId, BlockAccessListsEnvelope{requestId, payload})
	}
	return nil
}

// decodeListResponseEnvelope reads [request ID, [entries...]]. Both lists must end
// at the packet boundary. It returns a read-only view of the encoded entries so
// the fetcher can match the peer and request ID before decoding them.
func decodeListResponseEnvelope(data []byte) (uint64, []byte, error) {
	stream := rlp.NewBytesStream(data)
	defer rlp.PutStream(stream)

	envelopeSize, err := stream.List()
	if err != nil {
		return 0, nil, err
	}
	if envelopeSize != uint64(len(stream.Peek())) {
		return 0, nil, rlp.ErrMoreThanOneValue
	}

	requestId, err := stream.Uint64()
	if err != nil {
		return 0, nil, err
	}
	listSize, err := stream.List()
	if err != nil {
		return 0, nil, err
	}
	payload := stream.Peek()
	if listSize != uint64(len(payload)) {
		return 0, nil, rlp.ErrMoreThanOneValue
	}

	return requestId, payload, nil
}

func handleInboundMessageDecodeError(
	ctx context.Context,
	logger log.Logger,
	peerPenalizer *PeerPenalizer,
	peerId *PeerId,
	err error,
) error {
	if !rlp.IsInvalidRLPError(err) {
		return err
	}

	logger.Debug(messageListenerLogPrefix("penalizing peer - invalid rlp"), "peerId", peerId, "err", err)
	peerPenalizer.penalizeAsync(ctx, peerId, logger)
	return err
}

func messageListenerLogPrefix(message string) string {
	return "[p2p.message.listener] " + message
}
