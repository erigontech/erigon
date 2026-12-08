// Copyright 2019 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

// handler handles JSON-RPC messages. There is one handler per connection. Note that
// handler is not safe for concurrent use. On a connection, message handling never blocks
// indefinitely because RPCs are processed on background goroutines launched by handler;
// with inlineCalls they run on the caller's goroutine, which a single HTTP request owns.
//
// The entry points for incoming messages are:
//
//	h.handleMsg(message)
//	h.handleBatch(message)
//
// Outgoing calls use the requestOp struct. Register the request before sending it
// on the connection:
//
//	op := &requestOp{ids: ...}
//	h.addRequestOp(op)
//
// Now send the request, then wait for the reply to be delivered through handleMsg:
//
//	if err := op.wait(...); err != nil {
//	    h.removeRequestOp(op) // timeout, etc.
//	}
type handler struct {
	reg            *serviceRegistry
	idgen          func() ID                      // subscription ID generator
	respWait       map[string]*requestOp          // active client requests
	clientSubs     map[string]*ClientSubscription // active client subscriptions
	callWG         sync.WaitGroup                 // pending call goroutines
	rootCtx        context.Context                // canceled by close()
	cancelRoot     func()                         // cancel function for rootCtx
	conn           jsonWriter                     // where responses will be sent
	baseLogger     log.Logger                     // without the connection context, read it through log()
	allowSubscribe bool
	inlineCalls    bool // the caller waits for every answer, as a single HTTP request does

	allowList AllowList // a list of explicitly allowed methods, if empty -- everything is allowed

	unsubscribeCb   *callback
	unsubscribeOnce sync.Once
	connLogger      log.Logger
	connLoggerOnce  sync.Once

	subLock             sync.Mutex
	serverSubs          map[ID]*Subscription
	subscriptionLimit   int // concurrent subscriptions a connection may hold; 0 = unlimited
	pendingSubs         int // subscribe calls in flight, each holding one slot of subscriptionLimit
	maxBatchConcurrency uint
	traceRequests       bool

	// slow requests
	slowLogThreshold time.Duration
	slowLogBlacklist []string
}

type callProc struct {
	ctx       context.Context
	notifiers []*RemoteNotifier
}

func HandleError(err error, stream *jsonstream.Stream) {
	if err != nil {
		stream.Field("error")
		stream.WriteObjectStart()
		stream.Field("code")
		if ec, ok := errors.AsType[Error](err); ok {
			stream.Int(int64(ec.ErrorCode()))
		} else {
			stream.Int(int64(ErrCodeDefault))
		}
		stream.Field("message")
		stream.WriteString(err.Error())
		if de, ok := errors.AsType[DataError](err); ok {
			stream.Field("data")
			data, derr := json.Marshal(de.ErrorData())
			if derr == nil {
				stream.WriteRawBytes(data)
			} else {
				stream.WriteString(derr.Error())
			}
		}
		stream.WriteObjectEnd()
	}
}

func newHandler(
	connCtx context.Context,
	conn jsonWriter,
	idgen func() ID,
	reg *serviceRegistry,
	subscriptionLimit int,
	allowList AllowList,
	maxBatchConcurrency uint,
	traceRequests bool,
	logger log.Logger,
	rpcSlowLogThreshold time.Duration,
) *handler {
	rootCtx, cancelRoot := context.WithCancel(connCtx)

	h := &handler{
		reg:            reg,
		idgen:          idgen,
		conn:           conn,
		rootCtx:        rootCtx,
		cancelRoot:     cancelRoot,
		allowSubscribe: true,
		baseLogger:     logger,
		allowList:      allowList,

		subscriptionLimit:   subscriptionLimit,
		maxBatchConcurrency: maxBatchConcurrency,
		traceRequests:       traceRequests,

		slowLogThreshold: rpcSlowLogThreshold,
		slowLogBlacklist: rpccfg.SlowLogBlackList,
	}

	return h
}

// log returns the logger tagged with the remote address. It is built on first use,
// since most single HTTP calls finish without logging anything.
func (h *handler) log() log.Logger {
	h.connLoggerOnce.Do(func() {
		h.connLogger = h.baseLogger
		if addr := h.conn.remoteAddr(); addr != "" {
			h.connLogger = h.baseLogger.New("conn", addr)
		}
	})
	return h.connLogger
}

func (h *handler) isRpcMethodNeedsCheck(method string) bool {
	return !slices.Contains(h.slowLogBlacklist, method)
}

// inOrderMethods change state that a later call of the same batch may depend on, such as a
// sender's next nonce in the txpool. A batch holding one runs its calls one by one, in order.
// eth_sendRawTransactionSync is left out: it holds its concurrency slot until its receipt,
// so sends cannot overtake each other, and running them in order would wait for each receipt in turn.
var inOrderMethods = map[string]struct{}{
	"eth_sendRawTransaction":     {},
	"graphql_sendRawTransaction": {},
	"eth_uninstallFilter":        {},
	"eth_getFilterChanges":       {},
	"admin_addPeer":              {},
	"admin_removePeer":           {},
	"admin_addTrustedPeer":       {},
	"admin_removeTrustedPeer":    {},
	"debug_setHead":              {},
	"debug_setGCPercent":         {},
	"debug_setMemoryLimit":       {},
	"eth_submitWork":             {},
	"eth_submitHashrate":         {},
	"testing_commitBlockV1":      {},
}

// hasInOrderCall also counts subscribe calls, each of which adds to the batch's notifiers that
// two goroutines must not append to at once, and unsubscribe calls.
func hasInOrderCall(calls []*jsonrpcMessage) bool {
	for _, msg := range calls {
		if _, ok := inOrderMethods[msg.Method]; ok || msg.isSubscribe() || msg.isUnsubscribe() || strings.HasPrefix(msg.Method, "engine_") {
			return true
		}
	}
	return false
}

// isTraceCall reports whether msg calls a method that takes a trace slot (TakeUntilAnswered) and counts its answer
// against --rpc.trace.limit. Only messages with such a call carry the token holder and the buffered-answer marker in
// their context, so other calls pay nothing for them.
func isTraceCall(msg *jsonrpcMessage) bool {
	return strings.HasPrefix(msg.Method, "trace_") || msg.Method == "ots_traceTransaction"
}

// answerBatchCall runs one call of a batch and returns its answer, or nil when it needs none. The answer of a trace
// call takes the place of what the call reserved in the bytes the batch holds, and a notification keeps what it
// reserved; other answers are not counted. An answer can take less than its call reserved, so near the limit whether
// a batch passes it depends on which of its calls run at the same time.
func (h *handler) answerBatchCall(cp *callProc, msg *jsonrpcMessage) []byte {
	select {
	case <-cp.ctx.Done():
		return nil
	default:
	}

	answer, _ := cp.ctx.Value(bufferedAnswerKey{}).(bufferedAnswer)
	call := cp
	if answer.held != nil && isTraceCall(msg) {
		answer.reserved = new(atomic.Int64)
		call = &callProc{ctx: context.WithValue(cp.ctx, bufferedAnswerKey{}, answer)}
	}
	// A non-nil res is an error answer that still has to be written. On nil the answer
	// is already in the stream, or the message needs none.
	buf := bytes.NewBuffer(nil)
	stream := jsonstream.Get(buf)
	defer jsonstream.Put(stream)
	if res := h.handleCallMsg(call, msg, stream); res != nil {
		res.writeTo(stream)
	}
	_ = stream.Flush()
	if answer.reserved != nil && !msg.isNotification() {
		answer.held.Add(int64(buf.Len()) - answer.reserved.Load())
	}
	if buf.Len() == 0 {
		return nil
	}
	return buf.Bytes()
}

// handleBatch handles a batch and calls done, when it is not nil, once the messages are
// no longer needed.
func (h *handler) handleBatch(msgs []*jsonrpcMessage, done func()) {
	if done == nil {
		done = func() {}
	}
	// Emit error response for empty batches:
	if len(msgs) == 0 {
		h.startCallProc(func(cp *callProc) {
			if err := h.conn.WriteJSON(cp.ctx, errorMessage(&invalidRequestError{"empty batch"})); err != nil {
				h.log().Debug("Failed to write RPC error response", "err", err)
			}
		}, done)
		return
	}
	// Handle non-call messages first:
	calls := make([]*jsonrpcMessage, 0, len(msgs))
	h.handleResponses(msgs, func(msg *jsonrpcMessage) {
		calls = append(calls, msg)
	})
	if len(calls) == 0 {
		done()
		return
	}

	// Calls may block indefinitely, so they go to a goroutine unless the caller waits anyway:
	h.startCallProc(func(cp *callProc) {
		var batch bufferedAnswer
		if slices.ContainsFunc(calls, isTraceCall) {
			held := new(heldToken) // The token of TakeUntilAnswered, given back once the batch is answered
			defer held.release()
			batch = bufferedAnswer{held: new(atomic.Int64), refused: new(atomic.Value)}
			cp.ctx = context.WithValue(context.WithValue(cp.ctx, heldKey{}, held), bufferedAnswerKey{}, batch)
		}
		// Answers go to their request's slot, because the reply order must match the request order.
		answersWithNils := make([][]byte, len(calls))
		if hasInOrderCall(calls) {
			for i, msg := range calls {
				answersWithNils[i] = h.answerBatchCall(cp, msg)
			}
		} else {
			// Bounded parallelism pattern explanation https://blog.golang.org/pipelines#TOC_9.
			boundedConcurrency := make(chan struct{}, h.maxBatchConcurrency)
			defer close(boundedConcurrency)
			wg := sync.WaitGroup{}
			for i := range calls {
				boundedConcurrency <- struct{}{}
				wg.Go(func() {
					defer func() {
						<-boundedConcurrency
					}()
					answersWithNils[i] = h.answerBatchCall(cp, calls[i])
				})
			}
			wg.Wait()
		}
		// The trace calls of a batch share one --rpc.trace.limit. Once they pass it, which of them passed it first
		// depends on timing, so each of them gets the limit error, as one request over the limit does.
		if batch.refused != nil {
			if err, _ := batch.refused.Load().(error); err != nil {
				for i, msg := range calls {
					if answersWithNils[i] != nil && isTraceCall(msg) {
						answersWithNils[i], _ = json.Marshal(msg.errorResponse(err))
					}
				}
			}
		}
		h.addSubscriptions(cp.notifiers)
		h.sendBatchAnswers(cp.ctx, answersWithNils)
		for _, n := range cp.notifiers {
			if err := n.activate(); err != nil {
				h.log().Debug("Failed to activate RPC notifier", "err", err)
			}
		}
	}, done)
}

// sendBatchAnswers sends the answers in request order, leaving out calls that have none.
func (h *handler) sendBatchAnswers(ctx context.Context, answers [][]byte) {
	batch := slices.DeleteFunc(answers, func(answer []byte) bool { return answer == nil })
	if len(batch) == 0 {
		return
	}
	if err := h.conn.WriteJSON(ctx, rawBatch(batch)); err != nil {
		h.log().Debug("Failed to write RPC batch response", "err", err)
	}
}

// answerBuffered serves a call for a transport that has no stream to write
// through: the whole response is built in a pooled stream and sent in one piece.
// It owns the stream, so the pool gets it back on any exit.
func (h *handler) answerBuffered(cp *callProc, msg *jsonrpcMessage) {
	stream := jsonstream.Get(nil)
	defer jsonstream.Put(stream)

	h.answerInto(cp, msg, stream)
	if msg.isNotification() {
		return
	}
	if err := h.conn.WriteJSON(cp.ctx, rawResponse(stream.Buffer())); err != nil {
		h.log().Debug("Failed to write RPC response", "err", err)
	}
}

// answerInto runs the call and leaves its response in stream. The call writes a success
// itself; only an error answer is encoded here.
func (h *handler) answerInto(cp *callProc, msg *jsonrpcMessage, stream *jsonstream.Stream) {
	answer := h.handleCallMsg(cp, msg, stream)
	h.addSubscriptions(cp.notifiers)
	if answer != nil {
		answer.writeTo(stream)
	}
}

// handleBatchTooLarge answers a batch the codec rejected for its size, and calls done, when
// it is not nil, once the answer is written.
func (h *handler) handleBatchTooLarge(tooLarge *batchTooLargeError, done func()) {
	if done == nil {
		done = func() {}
	}
	h.startCallProc(func(cp *callProc) {
		resp := errorMessage(&invalidRequestError{tooLarge.Error()})
		// The protocol has no error for a whole batch, so the error takes the first call's id.
		if tooLarge.id != nil {
			resp.ID = tooLarge.id
		}
		if err := h.conn.WriteJSON(cp.ctx, []*jsonrpcMessage{resp}); err != nil {
			h.log().Debug("Failed to write RPC batch-too-large response", "err", err)
		}
	}, done)
}

// handleMsg handles a single message and calls done, when it is not nil, once the message
// is no longer needed.
func (h *handler) handleMsg(msg *jsonrpcMessage, stream *jsonstream.Stream, done func()) {
	if done == nil {
		done = func() {}
	}
	if ok := h.handleImmediate(msg); ok {
		done()
		return
	}
	h.startCallProc(func(cp *callProc) {
		if isTraceCall(msg) {
			held := new(heldToken) // The token of TakeUntilAnswered, given back once the message is answered
			defer held.release()
			cp.ctx = context.WithValue(cp.ctx, heldKey{}, held)
		}
		if stream == nil {
			if isTraceCall(msg) {
				cp.ctx = context.WithValue(cp.ctx, bufferedAnswerKey{}, bufferedAnswer{})
			}
			h.answerBuffered(cp, msg)
		} else {
			h.answerInto(cp, msg, stream)
			if !msg.isNotification() {
				stream.WriteRaw("\n")
			}
		}
		for _, n := range cp.notifiers {
			if err := n.activate(); err != nil {
				h.log().Debug("Failed to activate RPC notifier", "err", err)
			}
		}
	}, done)
}

// handleResponses processes method call responses.
func (h *handler) handleResponses(batch []*jsonrpcMessage, handleCall func(*jsonrpcMessage)) {
	var resolvedOps []*requestOp
	handleResp := func(msg *jsonrpcMessage) {
		op := h.respWait[string(msg.ID)]
		if op == nil {
			h.log().Debug("Unsolicited RPC response", "reqid", idForLog(msg.ID))
			return
		}
		resolvedOps = append(resolvedOps, op)
		delete(h.respWait, string(msg.ID))

		// For subscription responses, start the subscription if the server
		// indicates success. EthSubscribe gets unblocked in either case through
		// the op.resp channel.
		if op.sub != nil {
			if msg.Error != nil {
				op.err = msg.Error
			} else {
				op.err = json.Unmarshal(msg.Result, &op.sub.subid)
				if op.err == nil {
					go op.sub.start()
					h.addClientSub(op.sub)
				}
			}
		}

		if !op.hadResponse {
			op.hadResponse = true
			op.resp <- batch
		}
	}

	for _, msg := range batch {
		start := time.Now()
		switch {
		case msg.isResponse():
			handleResp(msg)
			h.log().Trace("Handled RPC response", "reqid", idForLog(msg.ID), "duration", time.Since(start))

		case msg.isNotification():
			if strings.HasSuffix(msg.Method, notificationMethodSuffix) {
				h.handleSubscriptionResult(msg)
				continue
			}
			handleCall(msg)

		default:
			handleCall(msg)
		}
	}

	for _, op := range resolvedOps {
		h.removeRequestOp(op)
	}
}

// close cancels all requests except for inflightReq and waits for
// call goroutines to shut down.
func (h *handler) close(err error, inflightReq *requestOp) {
	h.cancelAllRequests(err, inflightReq)
	h.callWG.Wait()
	h.cancelRoot()
	h.cancelServerSubscriptions(err)
}

// addRequestOp registers a request operation.
func (h *handler) addRequestOp(op *requestOp) {
	if h.respWait == nil {
		h.respWait = make(map[string]*requestOp)
	}
	for _, id := range op.ids {
		h.respWait[string(id)] = op
	}
}

// removeRequestOps stops waiting for the given request IDs.
func (h *handler) removeRequestOp(op *requestOp) {
	for _, id := range op.ids {
		delete(h.respWait, string(id))
	}
}

// cancelAllRequests unblocks and removes pending requests and active subscriptions.
func (h *handler) cancelAllRequests(err error, inflightReq *requestOp) {
	didClose := make(map[*requestOp]bool)
	if inflightReq != nil {
		didClose[inflightReq] = true
	}

	for id, op := range h.respWait {
		// Remove the op so that later calls will not close op.resp again.
		delete(h.respWait, id)

		if !didClose[op] {
			op.err = err
			close(op.resp)
			didClose[op] = true
		}
	}
	for id, sub := range h.clientSubs {
		delete(h.clientSubs, id)
		sub.quitWithError(false, err)
	}
}

// reserveSubscription takes a slot for a subscribe call about to run. Once the call has
// returned, releaseSubscription gives the slot back when no subscription was created, and
// addSubscriptions turns it into a registered subscription otherwise.
func (h *handler) reserveSubscription() bool {
	h.subLock.Lock()
	defer h.subLock.Unlock()

	if h.subscriptionLimit > 0 && len(h.serverSubs)+h.pendingSubs >= h.subscriptionLimit {
		return false
	}
	h.pendingSubs++
	return true
}

func (h *handler) releaseSubscription() {
	h.subLock.Lock()
	h.pendingSubs--
	h.subLock.Unlock()
}

func (h *handler) addSubscriptions(nn []*RemoteNotifier) {
	h.subLock.Lock()
	defer h.subLock.Unlock()

	h.pendingSubs -= len(nn)
	for _, n := range nn {
		if sub := n.takeSubscription(); sub != nil {
			if h.serverSubs == nil {
				h.serverSubs = make(map[ID]*Subscription)
			}
			h.serverSubs[sub.ID] = sub
		}
	}
}

// cancelServerSubscriptions removes all subscriptions and closes their error channels.
func (h *handler) cancelServerSubscriptions(err error) {
	h.subLock.Lock()
	defer h.subLock.Unlock()

	for id, s := range h.serverSubs {
		s.err <- err
		close(s.err)
		delete(h.serverSubs, id)
	}
}

// startCallProc runs fn in a new goroutine tracked by h.callWG, or on the caller's goroutine
// when inlineCalls is set, and then done.
func (h *handler) startCallProc(fn func(*callProc), done func()) {
	if h.inlineCalls {
		// The caller owns the handler for this call only, and close cancels rootCtx.
		defer done()
		fn(&callProc{ctx: h.rootCtx})
		return
	}
	h.callWG.Go(func() {
		defer done()
		ctx, cancel := context.WithCancel(h.rootCtx)
		defer cancel()
		fn(&callProc{ctx: ctx})
	})
}

// handleImmediate executes non-call messages. It returns false if the message is a
// call or requires a reply.
func (h *handler) handleImmediate(msg *jsonrpcMessage) bool {
	switch {
	case msg.isNotification():
		if strings.HasSuffix(msg.Method, notificationMethodSuffix) {
			h.handleSubscriptionResult(msg)
			return true
		}
		return false
	case msg.isResponse():
		h.handleResponse(msg)
		return true
	default:
		return false
	}
}

// handleSubscriptionResult processes subscription notifications.
func (h *handler) handleSubscriptionResult(msg *jsonrpcMessage) {
	var result subscriptionResult
	if err := json.Unmarshal(msg.Params, &result); err != nil {
		h.log().Trace("Dropping invalid subscription message")
		return
	}
	if h.clientSubs[result.ID] != nil {
		h.clientSubs[result.ID].deliver(result.Result)
	}
}

// handleResponse processes method call responses.
func (h *handler) handleResponse(msg *jsonrpcMessage) {
	op := h.respWait[string(msg.ID)]
	if op == nil {
		h.log().Trace("[rpc] unsolicited response", "reqid", idForLog(msg.ID))
		return
	}
	delete(h.respWait, string(msg.ID))
	// For normal responses, just forward the reply to Call/BatchCall.
	if op.sub == nil {
		op.resp <- []*jsonrpcMessage{msg}
		return
	}
	// For subscription responses, start the subscription if the server
	// indicates success. EthSubscribe gets unblocked in either case through
	// the op.resp channel.
	defer close(op.resp)
	if msg.Error != nil {
		op.err = msg.Error
		return
	}
	if op.err = json.Unmarshal(msg.Result, &op.sub.subid); op.err == nil {
		go op.sub.start()
		h.addClientSub(op.sub)
	}
}

func (h *handler) addClientSub(sub *ClientSubscription) {
	if h.clientSubs == nil {
		h.clientSubs = make(map[string]*ClientSubscription)
	}
	h.clientSubs[sub.subid] = sub
}

// handleCallMsg executes a call message. It returns the error answer, or nil once the
// response is in the stream or the message needs none.
func (h *handler) handleCallMsg(ctx *callProc, msg *jsonrpcMessage, stream *jsonstream.Stream) *jsonrpcMessage {
	switch {
	case msg.isNotification():
		discard := jsonstream.Get(io.Discard)
		defer jsonstream.Put(discard)
		_, _ = h.handleCall(ctx, msg, discard)
		if h.traceRequests {
			h.log().Info("[rpc] served", "method", msg.Method, "params", string(msg.Params))
		}
		return nil
	case msg.isCall():
		var doSlowLog bool
		if h.slowLogThreshold > 0 {
			doSlowLog = h.isRpcMethodNeedsCheck(msg.Method)
			if doSlowLog {
				slowTimer := time.AfterFunc(h.slowLogThreshold, func() {
					h.log().Info("[rpc.slow] running", "method", msg.Method, "reqid", idForLog(msg.ID), "params", string(msg.Params))
				})
				defer slowTimer.Stop()
			}
		}

		var start time.Time
		if doSlowLog {
			start = time.Now()
		}

		resp, answered := h.handleCall(ctx, msg, stream)

		if doSlowLog {
			requestDuration := time.Since(start)
			if requestDuration > h.slowLogThreshold {
				h.log().Info("[rpc.slow] finished", "method", msg.Method, "reqid", idForLog(msg.ID), "duration", requestDuration)
			}
		}

		if !errors.Is(ctx.ctx.Err(), context.Canceled) {
			switch {
			case answered != nil:
				h.log().Log(servedLvl(answered), "[rpc] served", "method", msg.Method, "reqid", idForLog(msg.ID), "err", answered)
			case resp != nil && resp.Error != nil && resp.Error.Data != nil:
				h.log().Log(servedLvl(resp.Error), "[rpc] served", "method", msg.Method, "reqid", idForLog(msg.ID),
					"err", resp.Error.Message, "errdata", resp.Error.Data)
			case resp != nil && resp.Error != nil:
				h.log().Log(servedLvl(resp.Error), "[rpc] served", "method", msg.Method, "reqid", idForLog(msg.ID),
					"err", resp.Error.Message)
			}
		}
		if h.traceRequests {
			h.log().Info("Served", "method", msg.Method, "reqid", idForLog(msg.ID), "params", string(msg.Params))
		}

		return resp
	case msg.hasValidID():
		return msg.errorResponse(&invalidRequestError{"invalid request"})
	default:
		return errorMessage(&invalidRequestError{"invalid request"})
	}
}

func (h *handler) isMethodAllowedByGranularControl(method string) bool {
	if len(h.allowList) == 0 {
		return true
	}

	_, ok := h.allowList[method]
	return ok
}

// handleCall processes method calls.
func (h *handler) handleCall(cp *callProc, msg *jsonrpcMessage, stream *jsonstream.Stream) (*jsonrpcMessage, error) {
	allowed := h.isMethodAllowedByGranularControl(msg.Method)
	if msg.isSubscribe() && allowed {
		return h.handleSubscribe(cp, msg, stream)
	}
	var callb *callback
	if msg.isUnsubscribe() {
		callb = h.unsubscribeCallback()
	} else if allowed {
		callb = h.reg.callback(msg.Method)
	}
	if callb == nil {
		return msg.errorResponse(&methodNotFoundError{method: msg.Method}), nil
	}
	args, err := parsePositionalArguments(msg.Params, callb.argTypes)
	if err != nil {
		return msg.errorResponse(&InvalidParamsError{err.Error()}), nil
	}
	start := time.Now()
	answer, answered := h.runMethod(cp.ctx, msg, callb, args, stream)

	// Collect the statistics for RPC calls if metrics is enabled.
	// We only care about pure rpc call. Filter out subscription.
	if !msg.isUnsubscribe() {
		rpcRequestGauge.Inc()
		if answered != nil || (answer != nil && answer.Error != nil) {
			failedReqeustGauge.Inc()
			callb.timerFailure.ObserveDuration(start)
		} else {
			callb.timerSuccess.ObserveDuration(start)
		}
	}
	return answer, answered
}

// handleSubscribe processes *_subscribe method calls.
func (h *handler) handleSubscribe(cp *callProc, msg *jsonrpcMessage, stream *jsonstream.Stream) (*jsonrpcMessage, error) {
	if !h.allowSubscribe {
		return msg.errorResponse(ErrNotificationsUnsupported), nil
	}

	// Subscription method name is first argument.
	name, err := parseSubscriptionName(msg.Params)
	if err != nil {
		return msg.errorResponse(&InvalidParamsError{err.Error()}), nil
	}
	namespace := msg.namespace()
	callb := h.reg.subscription(namespace, name)
	if callb == nil {
		return msg.errorResponse(&subscriptionNotFoundError{namespace, name}), nil
	}

	// Parse subscription name arg too, but remove it before calling the callback.
	argTypes := append([]reflect.Type{stringType}, callb.argTypes...)
	args, err := parsePositionalArguments(msg.Params, argTypes)
	if err != nil {
		return msg.errorResponse(&InvalidParamsError{err.Error()}), nil
	}
	args = args[1:]

	if !h.reserveSubscription() {
		reason := fmt.Sprintf("subscription limit %d per connection exceeded (can increase by --rpc.subscription.limit)", h.subscriptionLimit)
		return msg.errorResponse(&CustomError{Code: ErrCodeServerOverloaded, Message: reason}), nil
	}
	// Install notifier in context so the subscription handler can find it.
	n := &RemoteNotifier{h: h, namespace: namespace}
	ctx := ContextWithNotifier(cp.ctx, n)
	answer, answered := h.runMethod(ctx, msg, callb, args, stream)
	if n.takeSubscription() == nil {
		h.releaseSubscription()
		return answer, answered
	}
	cp.notifiers = append(cp.notifiers, n)
	return answer, answered
}

// remapDBOverload converts kv.ErrReadTxLimitExceeded into a JSON-RPC -32005 error and sets
// the HTTP 503 flag in ctx so ServeHTTP can write the correct status before flushing.
func remapDBOverload(ctx context.Context, err error) error {
	if errors.Is(err, kv.ErrReadTxLimitExceeded) {
		SetOverloadedFlag(ctx)
		return errServerOverloaded
	}
	return err
}

// servedLvl logs an error the handler coded as an answer, such as a revert, at trace. Uncoded errors may be
// infrastructure failures, so they stay at warn with internal and overload errors.
func servedLvl(err error) log.Lvl {
	var coded Error
	if !errors.As(err, &coded) {
		return log.LvlWarn
	}
	switch coded.ErrorCode() {
	case ErrCodeDefault, ErrCodeInternalError, ErrCodeServerOverloaded:
		return log.LvlWarn
	}
	return log.LvlTrace
}

// runMethod runs the Go callback for an RPC method. It returns either a response for the caller to
// write, or the error it already answered with in the stream.
func (h *handler) runMethod(ctx context.Context, msg *jsonrpcMessage, callb *callback, args []reflect.Value, stream *jsonstream.Stream) (*jsonrpcMessage, error) {
	if !callb.streamable {
		result, err := callb.call(ctx, msg.Method, args, stream)
		if err != nil {
			return msg.errorResponse(remapDBOverload(ctx, err)), nil
		}
		if msg.isNotification() {
			return nil, nil
		}
		return nil, msg.writeResponse(stream, result)
	}

	return nil, writeResultResponse(stream, msg.ID, func(s *jsonstream.Stream) error {
		if _, err := callb.call(ctx, msg.Method, args, s); err != nil {
			return remapDBOverload(ctx, err)
		}
		return nil
	})
}

// writeTo writes a response built as a message, such as an error; success results go through
// writeResponse. Nothing here may reach the underlying writer: the response must stay in the
// stream buffer until the caller flushes, or the HTTP status is committed before ServeHTTP can set it.
func (msg *jsonrpcMessage) writeTo(stream *jsonstream.Stream) {
	buf, err := json.Marshal(msg)
	if err != nil {
		buf, err = json.Marshal(msg.errorResponse(err))
	}
	if err == nil {
		stream.WriteRawBytes(buf)
	}
}

// unsubscribeCallback builds the callback on first use, since reflecting over the
// method is a noticeable share of serving a single HTTP call that never needs it.
func (h *handler) unsubscribeCallback() *callback {
	h.unsubscribeOnce.Do(func() {
		h.unsubscribeCb = newCallback(reflect.Value{}, reflect.ValueOf(h.unsubscribe), "unsubscribe", h.log())
	})
	return h.unsubscribeCb
}

// unsubscribe is the callback function for all *_unsubscribe calls.
func (h *handler) unsubscribe(ctx context.Context, id ID) (bool, error) {
	h.subLock.Lock()
	defer h.subLock.Unlock()

	s := h.serverSubs[id]
	if s == nil {
		return false, ErrSubscriptionNotFound
	}
	close(s.err)
	delete(h.serverSubs, id)
	return true, nil
}

type idForLog json.RawMessage

func (id idForLog) String() string {
	if s, err := strconv.Unquote(string(id)); err == nil {
		return s
	}
	return string(id)
}
