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

package libsentry

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
)

type (
	MessageStreamFactory  func(context.Context, sentryproto.SentryClient) (grpc.ClientStream, error)
	StatusDataFactory     func(context.Context) (*sentryproto.StatusData, error)
	MessageFactory[T any] func() T
	MessageHandler[T any] func(context.Context, T, sentryproto.SentryClient) error
)

// contextSleep sleeps for the given duration but returns early if ctx is cancelled.
func contextSleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func ReconnectAndPumpStreamLoop[TMessage any](
	ctx context.Context,
	sentryClient sentryproto.SentryClient,
	statusDataFactory StatusDataFactory,
	streamName string,
	streamFactory MessageStreamFactory,
	messageFactory MessageFactory[TMessage],
	handleInboundMessage MessageHandler[TMessage],
	wg *sync.WaitGroup,
	logger log.Logger,
) {
	for ctx.Err() == nil {
		if _, err := sentryClient.HandShake(ctx, &emptypb.Empty{}, grpc.WaitForReady(true)); err != nil {
			if errors.Is(err, context.Canceled) {
				continue
			}
			if grpcutil.IsRetryLater(err) || grpcutil.IsEndOfStream(err) {
				contextSleep(ctx, 3*time.Second)
				continue
			}
			logger.Warn("HandShake error, sentry not ready yet", "stream", streamName, "err", err)
			contextSleep(ctx, time.Second)
			continue
		}

		statusData, err := statusDataFactory(ctx)
		if err != nil {
			logger.Error("SentryReconnectAndPumpStreamLoop: statusDataFactory error", "stream", streamName, "err", err)
			contextSleep(ctx, time.Second)
			continue
		}

		if _, err := sentryClient.SetStatus(ctx, statusData); err != nil {
			if errors.Is(err, context.Canceled) {
				continue
			}
			if grpcutil.IsRetryLater(err) || grpcutil.IsEndOfStream(err) {
				contextSleep(ctx, 3*time.Second)
				continue
			}
			logger.Warn("Status error, sentry not ready yet", "stream", streamName, "err", err)
			contextSleep(ctx, time.Second)
			continue
		}

		if err := pumpStreamLoop(ctx, sentryClient, streamName, streamFactory, messageFactory, handleInboundMessage, wg, logger); err != nil {
			if errors.Is(err, context.Canceled) {
				continue
			}
			if IsPeerNotFoundErr(err) {
				continue
			}
			if grpcutil.IsRetryLater(err) || grpcutil.IsEndOfStream(err) {
				contextSleep(ctx, 3*time.Second)
				continue
			}
			logger.Warn("pumpStreamLoop failure", "stream", streamName, "err", err)
			continue
		}
	}
}

// pumpStreamLoop is normally run in a separate go-routine.
// It only exists until there are no more messages
// to be received (end of process, or interruption, or end of test).
// wg is used only in tests to avoid using waits, which is brittle. For non-test code wg == nil.
func pumpStreamLoop[TMessage any](
	ctx context.Context,
	sentry sentryproto.SentryClient,
	streamName string,
	streamFactory MessageStreamFactory,
	messageFactory MessageFactory[TMessage],
	handleInboundMessage MessageHandler[TMessage],
	wg *sync.WaitGroup,
	logger log.Logger,
) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("%+v, trace: %s", rec, dbg.Stack())
		}
	}() // avoid crash because Erigon's core does many things

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	if disconnectedMarker, ok := sentry.(interface{ MarkDisconnected() }); ok {
		defer disconnectedMarker.MarkDisconnected()
	}

	stream, err := streamFactory(ctx, sentry)
	if err != nil {
		return err
	}

	// Clear stream-specific state before reconnecting, including on an observer panic.
	if lifecycle, ok := stream.(interface{ OnStreamEnd() }); ok {
		defer lifecycle.OnStreamEnd()
	}
	for ctx.Err() == nil {
		req := messageFactory()
		err := stream.RecvMsg(req)
		if err != nil {
			return err
		}

		// Handle before reading again so slow consumers leave the backlog upstream.
		// Read-ahead would retain payload copies after the upstream queues release
		// their byte budget, bypassing the queue limits.
		if err := handleInboundMessage(ctx, req, sentry); err != nil {
			logger.Debug("Handling incoming message", "stream", streamName, "err", err)
		}
		if wg != nil {
			wg.Done()
		}
	}

	return ctx.Err()
}

func IsPeerNotFoundErr(err error) bool {
	return strings.Contains(err.Error(), "peer not found")
}
