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

func WithReplayConnected(ctx context.Context) RegisterOpt {
	return func(opts *registerOptions) {
		opts.replayConnectedCtx = ctx
	}
}

type registerOptions struct {
	replayConnectedCtx context.Context
}

func applyRegisterOptions(opts []RegisterOpt) *registerOptions {
	defaultOptions := &registerOptions{}
	for _, opt := range opts {
		opt(defaultOptions)
	}
	return defaultOptions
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
	stopWg                    sync.WaitGroup
}

func (ml *MessageListener) Run(ctx context.Context) error {
	ml.logger.Info(messageListenerLogPrefix("running p2p message listener component"))

	backgroundLoops := []func(ctx context.Context){
		ml.listenInboundMessages,
		ml.listenPeerEventsBackground,
	}

	for _, loop := range backgroundLoops {
		ml.stopWg.Go(func() {
			loop(ctx)
		})
	}

	<-ctx.Done()
	// once context has been cancelled wait for the background loops to stop
	ml.stopWg.Wait()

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
	options := applyRegisterOptions(opts)
	if options.replayConnectedCtx == nil {
		return ml.peerEventObservers.Register(observer)
	}
	ctx, cancel := context.WithCancel(options.replayConnectedCtx)
	// Public observers may unregister themselves from inside the callback.
	go ml.listenPeerEvents(ctx, ml.sentryClient, uuid.New().String(), func(_ context.Context, msg *sentryproto.PeerEvent) error {
		observer(msg)
		return nil
	})
	return UnregisterFunc(cancel)
}

// The tracker lock covers both source membership and the peers visible to readers.
func (ml *MessageListener) RegisterPeerTracker(ctx context.Context, pt *PeerTracker) UnregisterFunc {
	ctx, cancel := context.WithCancel(ctx)
	counts := make(map[PeerId]int)
	var wg sync.WaitGroup
	for _, source := range libsentry.PeerEventSources(ml.sentryClient) {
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
			pt.resetPeers(counts)
		}

		var current <-chan struct{}
		var replaced chan struct{}
		handle := func(streamCtx context.Context, msg *sentryproto.PeerEvent) error {
			id := *PeerIdFromH512(msg.PeerId)
			pt.mu.Lock()
			defer pt.mu.Unlock()
			if current != streamCtx.Done() {
				// Replace this source and apply its first usable event atomically.
				if replaced != nil {
					close(replaced)
				}
				ended := streamCtx.Done()
				current = ended
				stop := make(chan struct{})
				replaced = stop
				withdraw()
				wg.Go(func() {
					<-ended
					select {
					case <-ctx.Done():
					case <-stop:
					case <-time.After(10 * time.Second):
						pt.mu.Lock()
						defer pt.mu.Unlock()
						if replaced == stop {
							withdraw()
						}
					}
				})
			}
			switch msg.EventId {
			case sentryproto.PeerEvent_Connect:
				if !live[id] {
					live[id] = true
					counts[id]++
					pt.peerConnected(&id)
				}
			case sentryproto.PeerEvent_Disconnect:
				if live[id] {
					drop(id)
					if counts[id] == 0 {
						pt.peerDisconnected(&id)
					}
				}
			}
			return nil
		}
		wg.Go(func() { ml.listenPeerEvents(ctx, source, uuid.New().String(), handle) })
	}
	return func() {
		cancel()
		wg.Wait()
	}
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
	for _, source := range libsentry.PeerEventSources(ml.sentryClient) {
		wg.Go(func() { streamMessages(ctx, ml, source, "InboundMessages", streamFactory, handle) })
	}
	wg.Wait()
}

func (ml *MessageListener) listenPeerEventsBackground(ctx context.Context) {
	ml.listenPeerEvents(ctx, ml.sentryClient, "Background", func(_ context.Context, msg *sentryproto.PeerEvent) error {
		ml.peerEventObservers.NotifySync(msg)
		return nil
	})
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
	// Penalization reaches all sentries. Bound the wait before reading the next reply.
	penaltyCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if penalizeErr := peerPenalizer.Penalize(penaltyCtx, peerId); penalizeErr != nil {
		return fmt.Errorf("%w: %w", penalizeErr, err)
	}
	return err
}

func messageListenerLogPrefix(message string) string {
	return "[p2p.message.listener] " + message
}
