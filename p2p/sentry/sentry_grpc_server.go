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

package sentry

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	mapset "github.com/deckarep/golang-set/v3"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/dnsdisc"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/protocols/eth"
	"github.com/erigontech/erigon/p2p/sentry/libsentry"
)

const (
	// handshakeTimeout is the maximum allowed time for the `eth` handshake to
	// complete before dropping the connection.= as malicious.
	handshakeTimeout = 5 * time.Second
	// awaitStatusTimeout caps how long an inbound peer's Protocol.Run waits
	// for the multi-client's first SetStatus to populate ss.statusData. It
	// only matters during the startup window when the shared p2p.Server is
	// already listening but SetStatus hasn't propagated yet.
	awaitStatusTimeout = 10 * time.Second
	maxPermitsPerPeer  = 4 // How many outstanding requests per peer we may have
	// The outbound queue evicts its oldest tasks to stay within these limits.
	// Replies waiting for bandwidth count toward both. The byte budget admits
	// a maximum-size ETH message and excludes the write already in progress.
	peerTasksQueueSize = 32
	peerTasksByteLimit = 16 * 1024 * 1024

	// The writer charges a pooled reply in full before sending it. The
	// limiter's burst must therefore fit the largest reply ETH permits.
	pooledTxReplyBytesPerSecond = 1024 * 1024
)

type peerTask struct {
	run         func()
	size        int
	pooledReply bool
}

// PeerInfo collects various extra bits of information about the peer,
// for example deadlines that is used for regulating requests sent to the peer
type PeerInfo struct {
	peer             *p2p.Peer
	lock             sync.RWMutex
	deadlines        []time.Time // Request deadlines
	latestDealine    time.Time
	minBlock, height uint64
	rw               p2p.MsgReadWriter
	protocol         uint

	ctx       context.Context
	ctxCancel context.CancelFunc

	// Remove cancels the peer context before publishing the reason. A write
	// already in progress can still finish after the reason becomes visible.
	removeReason atomic.Pointer[p2p.PeerError]
	removeOnce   sync.Once

	// The peer lock protects both the queue and its byte count. The single
	// writer runs tasks outside the lock so callers can queue work during a slow write.
	tasks            []peerTask
	taskAdded        chan struct{}
	queuedBytes      int
	pooledReplyBytes *rate.Limiter
}

type PeerRef struct {
	pi     *PeerInfo
	height uint64
}

// PeersByMinBlock is the priority queue of peers. Used to select certain number of peers considered to be "best available"
type PeersByMinBlock []PeerRef

// Len (part of heap.Interface) returns the current size of the best peers queue
func (bp PeersByMinBlock) Len() int {
	return len(bp)
}

// Less (part of heap.Interface) compares two peers
func (bp PeersByMinBlock) Less(i, j int) bool {
	return bp[i].height < bp[j].height
}

// Swap (part of heap.Interface) moves two peers in the queue into each other's places.
func (bp PeersByMinBlock) Swap(i, j int) {
	bp[i], bp[j] = bp[j], bp[i]
}

// Push (part of heap.Interface) places a new peer onto the end of queue.
func (bp *PeersByMinBlock) Push(x any) {
	// Push and Pop use pointer receivers because they modify the slice's length,
	// not just its contents.
	p := x.(PeerRef)
	*bp = append(*bp, p)
}

// Pop (part of heap.Interface) removes the first peer from the queue
func (bp *PeersByMinBlock) Pop() any {
	old := *bp
	n := len(old)
	x := old[n-1]
	old[n-1] = PeerRef{} // avoid memory leak
	*bp = old[0 : n-1]
	return x
}

func NewPeerInfo(peer *p2p.Peer, rw p2p.MsgReadWriter) *PeerInfo {
	ctx, cancel := context.WithCancel(context.Background())

	p := &PeerInfo{
		peer:             peer,
		rw:               rw,
		tasks:            make([]peerTask, 0, peerTasksQueueSize),
		taskAdded:        make(chan struct{}, 1),
		ctx:              ctx,
		ctxCancel:        cancel,
		pooledReplyBytes: rate.NewLimiter(pooledTxReplyBytesPerSecond, eth.ProtocolMaxMsgSize),
	}

	go p.runTasks()
	return p
}

func (pi *PeerInfo) Close() {
	pi.ctxCancel()
}

func (pi *PeerInfo) ID() [64]byte {
	return pi.peer.Pubkey()
}

// AddDeadline adds given deadline to the list of deadlines
// Deadlines must be added in the chronological order for the function
// ClearDeadlines to work correctly (it uses binary search)
func (pi *PeerInfo) AddDeadline(deadline time.Time) {
	pi.lock.Lock()
	defer pi.lock.Unlock()
	pi.deadlines = append(pi.deadlines, deadline)
	pi.latestDealine = deadline
}

func (pi *PeerInfo) Height() uint64 {
	pi.lock.RLock()
	defer pi.lock.RUnlock()
	return pi.height
}

// SetEthProtocol sets the negotiated ETH protocol version.
func (pi *PeerInfo) SetEthProtocol(version uint) {
	pi.lock.Lock()
	pi.protocol = version
	pi.lock.Unlock()
}

// EthProtocol returns the version negotiated before the peer was published.
func (pi *PeerInfo) EthProtocol() uint {
	pi.lock.RLock()
	defer pi.lock.RUnlock()
	return pi.protocol
}

// SetIncreasedHeight updates PeerInfo.height only if newHeight is higher (threadsafe)
func (pi *PeerInfo) SetIncreasedHeight(newHeight uint64) {
	pi.lock.Lock()
	if pi.height < newHeight {
		pi.height = newHeight
	}
	pi.lock.Unlock()
}

// MinBlock gets earliest block for eth/69 peers, falls back to height if not available
// We use this to select a peer, fallback behaviour is valid since it will give us potentially
// fewer peers but the peers will still be valid.
func (pi *PeerInfo) MinBlock() uint64 {
	pi.lock.RLock()
	defer pi.lock.RUnlock()

	if pi.minBlock != 0 {
		return pi.minBlock
	}
	return pi.height
}

// SetBlockRange updates minBlock and (monotonically) increases height under a single lock
func (pi *PeerInfo) SetBlockRange(newMinBlock, newHeight uint64) {
	pi.lock.Lock()
	defer pi.lock.Unlock()
	pi.minBlock = newMinBlock
	if pi.height < newHeight {
		pi.height = newHeight
	}
}

// SetMinimumBlock updates PeerInfo.minBlock from BlockRangeUpdate message
func (pi *PeerInfo) SetMinimumBlock(newMinBlock uint64) {
	pi.lock.Lock()
	pi.minBlock = newMinBlock
	pi.lock.Unlock()
}

// ClearDeadlines goes through the deadlines of
// given peers and removes the ones that have passed
// Optionally, it also clears one extra deadline - this is used when response is received
// It returns the number of deadlines left
func (pi *PeerInfo) ClearDeadlines(now time.Time, givePermit bool) int {
	pi.lock.Lock()
	defer pi.lock.Unlock()
	// Look for the first deadline which is not passed yet
	firstNotPassed := sort.Search(len(pi.deadlines), func(i int) bool {
		return pi.deadlines[i].After(now)
	})
	cutOff := firstNotPassed
	if cutOff < len(pi.deadlines) && givePermit {
		cutOff++
	}
	pi.deadlines = pi.deadlines[cutOff:]
	return len(pi.deadlines)
}

func (pi *PeerInfo) LatestDeadline() time.Time {
	pi.lock.RLock()
	defer pi.lock.RUnlock()
	return pi.latestDealine
}

func (pi *PeerInfo) Remove(reason *p2p.PeerError) {
	pi.removeOnce.Do(func() {
		pi.Close()
		pi.removeReason.Store(reason)
		pi.peer.Disconnect(reason)
	})
}

func (pi *PeerInfo) enqueueTask(task peerTask, logger log.Logger) {
	pi.lock.Lock()
	defer pi.lock.Unlock()
	if pi.ctx.Err() != nil {
		return
	}
	if task.size > peerTasksByteLimit || (task.pooledReply && task.size > pi.pooledReplyBytes.Burst()) {
		logger.Debug("[sentry] dropping oversized outbound message", "name", pi.peer.Name(), "size", task.size)
		return
	}
	dropped := false
	for pi.queuedBytes+task.size > peerTasksByteLimit {
		pi.removeTaskLocked(0)
		dropped = true
	}
	pi.tasks = append(pi.tasks, task)
	pi.queuedBytes += task.size
	if len(pi.tasks) == peerTasksQueueSize {
		for range peerTasksQueueSize / 2 {
			pi.removeTaskLocked(0)
		}
		dropped = true
	}
	if dropped {
		logger.Trace("[sentry] slow peer or too many requests, dropping its old requests", "name", pi.peer.Name())
	}

	// The writer rechecks the queue on wakeup, so one pending signal covers
	// all tasks that arrive during a bandwidth wait.
	select {
	case pi.taskAdded <- struct{}{}:
	default:
	}
}

func (pi *PeerInfo) removeTaskLocked(i int) peerTask {
	task := pi.tasks[i]
	pi.tasks = slices.Delete(pi.tasks, i, i+1)
	pi.queuedBytes -= task.size
	return task
}

// nextTask normally takes the oldest task. While a pooled reply waits for
// bandwidth, other message types can pass it. Keeping pooled replies in order
// keeps smaller replies from always passing a larger one.
//
// With no ready task, retryAfter is the wait for credit, or zero for an empty
// queue. The writer is done once the peer context is canceled and the queue
// is empty.
func (pi *PeerInfo) nextTask() (run func(), retryAfter time.Duration, done bool) {
	pi.lock.Lock()
	defer pi.lock.Unlock()
	if len(pi.tasks) == 0 {
		return nil, 0, pi.ctx.Err() != nil
	}
	i := 0
	if pi.tasks[0].pooledReply && pi.ctx.Err() == nil {
		now := time.Now()
		reservation := pi.pooledReplyBytes.ReserveN(now, pi.tasks[0].size)
		if delay := reservation.DelayFrom(now); delay > 0 {
			// Use the reservation to find the wakeup time. Release it so an
			// evicted reply costs no credit and a later check cannot charge the
			// same reply twice. After a slow socket write, the next reply must
			// fit the credit available when the writer selects it.
			reservation.CancelAt(now)
			i = slices.IndexFunc(pi.tasks, func(task peerTask) bool { return !task.pooledReply })
			if i < 0 {
				return nil, delay, false
			}
		}
	}
	return pi.removeTaskLocked(i).run, 0, false
}

func (pi *PeerInfo) runTasks() {
	var timer *time.Timer
	for {
		run, retryAfter, done := pi.nextTask()
		if done {
			return
		}
		if run != nil {
			run()
			continue
		}
		var credit <-chan time.Time
		if retryAfter > 0 {
			if timer == nil {
				timer = time.NewTimer(retryAfter)
			} else {
				timer.Reset(retryAfter)
			}
			credit = timer.C
		}
		select {
		case <-credit:
		case <-pi.taskAdded:
		case <-pi.ctx.Done():
		}
		if credit != nil {
			timer.Stop()
		}
	}
}

func (pi *PeerInfo) RemoveReason() *p2p.PeerError {
	return pi.removeReason.Load()
}

// ConvertH512ToPeerID ensures the return type is [64]byte
// so that short variable declarations will still be formatted as hex in logs
func ConvertH512ToPeerID(h512 *typesproto.H512) [64]byte {
	return gointerfaces.ConvertH512ToHash(h512)
}

func makeP2PServer(
	p2pConfig p2p.Config,
	bootnodes []string,
	protocols []p2p.Protocol,
) (*p2p.Server, error) {
	// Only fall back to chain-default bootnodes when the caller didn't configure
	// BootstrapNodes at all (nil slice). An empty non-nil slice signals explicit
	// opt-out (e.g., --bootnodes= on the CLI) and must be preserved.
	if p2pConfig.BootstrapNodes == nil && len(bootnodes) > 0 {
		bootstrapNodes, err := enode.ParseNodesFromURLs(bootnodes)
		if err != nil {
			return nil, fmt.Errorf("bad bootnodes option: %w", err)
		}
		p2pConfig.BootstrapNodes = bootstrapNodes
		p2pConfig.BootstrapNodesV5 = bootstrapNodes
	}
	p2pConfig.Protocols = protocols
	return &p2p.Server{Config: p2pConfig}, nil
}

const (
	// maxBlockHashesPerMsg caps the [hash, number] entries accepted in one NewBlockHashes packet; peers exceeding it are disconnected.
	maxBlockHashesPerMsg = 4096
	// maxNewBlockHashesBytes caps the wire bytes buffered before the entry count is checked, so an oversized packet is dropped before its payload is read.
	maxNewBlockHashesBytes = maxBlockHashesPerMsg * 48
	// Each peer gets independent limits for full blocks, block hashes and block range updates.
	// Short bursts are allowed; sustained block announcement floods disconnect the peer, excess range updates are dropped.
	blockAnnouncementsBurst            = 30
	blockAnnouncementsRate  rate.Limit = 10

	headerRequestsBurst            = 30
	headerRequestsRate  rate.Limit = 10

	// Some peers request all 4,096 hashes from one announcement at once.
	// Bound the request before the txpool decodes the entire list. At this
	// size RLP uses 33 bytes per hash, two 4-byte list prefixes and up to
	// 9 bytes for the request ID.
	maxPooledTxRequestBytes = 4096*33 + 2*4 + 9
	// A new peer can request transactions from several announcements at once.
	// The burst covers two 4,096-hash announcements at 256 hashes per request.
	pooledTxRequestsBurst = 32
	// The txpool processes remote transactions every 100 ms by default.
	// Each batch can trigger another request from the same peer.
	pooledTxRequestsRate rate.Limit = 10
	// At this rate, a full queue plus one request held by the worker takes
	// 1.7 seconds to drain. This leaves time to reply before go-ethereum's
	// five-second fetch timeout.
	pooledTxRequestsQueueSize = 16
)

// newBlockHashesExceedsCap reports whether the RLP NewBlockHashes payload holds more than maxBlockHashesPerMsg entries; malformed RLP returns false and is left to the decoding subscriber.
func newBlockHashesExceedsCap(payload []byte) bool {
	pos, listLen, err := rlp.ParseList(payload, 0)
	if err != nil {
		return false
	}
	end := pos + listLen
	count := 0
	for pos < end {
		var entryLen int
		pos, entryLen, err = rlp.ParseList(payload, pos)
		if err != nil {
			return false
		}
		pos += entryLen
		count++
		if count > maxBlockHashesPerMsg {
			return true
		}
	}
	return false
}

// pooledTxRequests forwards requests directly when the peer has credit and
// the worker is idle. Otherwise the worker waits for credit and forwards
// requests in order so the reader can keep handling other ETH messages.
// It drops oversized requests and any request that would overflow the queue.
type pooledTxRequests struct {
	limiter     *rate.Limiter
	send        func([]byte)
	pending     chan []byte
	outstanding atomic.Int32 // includes the worker's request until send returns
	worker      sync.WaitGroup
}

func (q *pooledTxRequests) forward(ctx context.Context, data []byte) {
	if len(data) > maxPooledTxRequestBytes {
		return
	}
	if q.outstanding.Load() == 0 && q.limiter.Allow() {
		q.send(bytes.Clone(data))
		return
	}
	if q.pending == nil {
		q.pending = make(chan []byte, pooledTxRequestsQueueSize)
		q.worker.Go(func() { q.drain(ctx) })
	}
	// Only the peer reader enqueues, so an available slot stays free until the send.
	if len(q.pending) == cap(q.pending) {
		return
	}
	q.outstanding.Add(1)
	q.pending <- bytes.Clone(data)
}

func (q *pooledTxRequests) drain(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case data := <-q.pending:
			if err := q.limiter.Wait(ctx); err != nil {
				return
			}
			q.send(data)
			q.outstanding.Add(-1)
		}
	}
}

func runPeer(
	ctx context.Context,
	peerID [64]byte,
	cap p2p.Cap,
	rw p2p.MsgReadWriter,
	peerInfo *PeerInfo,
	send func(msgId sentryproto.MessageId, peerID [64]byte, b []byte),
	hasSubscribers func(msgId sentryproto.MessageId) bool,
	logger log.Logger,
) *p2p.PeerError {
	protocol := cap.Version
	printTime := time.Now().Add(time.Minute)
	peerPrinted := false
	defer func() {
		select { // don't print logs if we stopping
		case <-ctx.Done():
			return
		default:
		}
		if peerPrinted {
			logger.Trace("Peer disconnected", "id", hex.EncodeToString(peerID[:]), "name", peerInfo.peer.Fullname())
		}
	}()

	newBlockHashesLimiter := rate.NewLimiter(blockAnnouncementsRate, blockAnnouncementsBurst)
	newBlockLimiter := rate.NewLimiter(blockAnnouncementsRate, blockAnnouncementsBurst)
	blockRangeUpdateLimiter := rate.NewLimiter(blockAnnouncementsRate, blockAnnouncementsBurst)
	headerRequestsLimiter := rate.NewLimiter(headerRequestsRate, headerRequestsBurst)
	pooledRequestID := eth.ToProto[protocol][eth.GetPooledTransactionsMsg]
	pooled := pooledTxRequests{
		limiter: rate.NewLimiter(pooledTxRequestsRate, pooledTxRequestsBurst),
		send:    func(data []byte) { send(pooledRequestID, peerID, data) },
	}
	// Peer removal or server shutdown must wake a worker waiting for credit,
	// even while the reader is blocked in ReadMsg.
	pooledCtx, cancelPooled := context.WithCancel(peerInfo.ctx)
	stopOnShutdown := context.AfterFunc(ctx, cancelPooled)
	defer func() {
		stopOnShutdown()
		cancelPooled()
		pooled.worker.Wait()
	}()

	// ReadMsg may return a pooled buffer. Copy its payload before forwarding
	// a message or queuing a request so the reader can release the original
	// on the next iteration or when the loop returns.
	var prev p2p.Msg
	defer func() { prev.Release() }()
	for {
		prev.Release()
		if !peerPrinted {
			if time.Now().After(printTime) {
				logger.Trace("Peer stable", "id", hex.EncodeToString(peerID[:]), "name", peerInfo.peer.Fullname())
				peerPrinted = true
			}
		}
		if err := common.Stopped(ctx.Done()); err != nil {
			return p2p.NewPeerError(p2p.PeerErrorDiscReason, p2p.DiscQuitting, ctx.Err(), "sentry.runPeer: context stopped")
		}
		if err := peerInfo.RemoveReason(); err != nil {
			return err
		}

		msg, err := rw.ReadMsg()
		if err != nil {
			return p2p.NewPeerError(p2p.PeerErrorMessageReceive, p2p.DiscNetworkError, err, "sentry.runPeer: ReadMsg error")
		}
		prev = msg

		if len(msg.Data) > eth.ProtocolMaxMsgSize {
			return p2p.NewPeerError(p2p.PeerErrorMessageSizeLimit, p2p.DiscSubprotocolError, nil, fmt.Sprintf("sentry.runPeer: message is too large %d, limit %d", len(msg.Data), eth.ProtocolMaxMsgSize))
		}

		if protocol >= direct.ETH69 && (msg.Code == eth.NewBlockHashesMsg || msg.Code == eth.NewBlockMsg) {
			return p2p.NewPeerError(p2p.PeerErrorInvalidMessage, p2p.DiscSubprotocolError, nil, fmt.Sprintf("sentry.runPeer: deprecated block announcement (code %d) on eth/%d", msg.Code, protocol))
		}

		givePermit := false
		switch msg.Code {
		case eth.StatusMsg:
			// Status messages should never arrive after the handshake
			return p2p.NewPeerError(p2p.PeerErrorStatusUnexpected, p2p.DiscSubprotocolError, nil, "sentry.runPeer: unexpected status message")
		case eth.GetBlockHeadersMsg:
			// Fast sequential downloads can exceed the rate limit.
			// Waiting keeps the connection open but also delays later ETH messages on it.
			if err := headerRequestsLimiter.Wait(ctx); err != nil {
				return p2p.NewPeerError(p2p.PeerErrorDiscReason, p2p.DiscQuitting, err, "sentry.runPeer: waiting for header request allowance")
			}
			if !hasSubscribers(eth.ToProto[protocol][msg.Code]) {
				continue
			}

			send(eth.ToProto[protocol][msg.Code], peerID, bytes.Clone(msg.Data))
		case eth.BlockHeadersMsg, eth.BlockBodiesMsg, eth.BlockAccessListsMsg:
			if !hasSubscribers(eth.ToProto[protocol][msg.Code]) {
				continue
			}
			givePermit = true
			send(eth.ToProto[protocol][msg.Code], peerID, bytes.Clone(msg.Data))
		case eth.GetPooledTransactionsMsg:
			if !hasSubscribers(pooledRequestID) {
				continue
			}
			pooled.forward(pooledCtx, msg.Data)
		case eth.GetBlockBodiesMsg, eth.GetBlockAccessListsMsg, eth.GetReceiptsMsg, eth.ReceiptsMsg,
			eth.NewPooledTransactionHashesMsg, eth.TransactionsMsg, eth.PooledTransactionsMsg:
			if !hasSubscribers(eth.ToProto[protocol][msg.Code]) {
				continue
			}
			send(eth.ToProto[protocol][msg.Code], peerID, bytes.Clone(msg.Data))
		case eth.NewBlockHashesMsg:
			if len(msg.Data) > maxNewBlockHashesBytes {
				return p2p.NewPeerError(p2p.PeerErrorMessageSizeLimit, p2p.DiscSubprotocolError, nil, fmt.Sprintf("sentry.runPeer: oversized NewBlockHashes %d > %d", len(msg.Data), maxNewBlockHashesBytes))
			}
			if !newBlockHashesLimiter.Allow() {
				return p2p.NewPeerError(p2p.PeerErrorInvalidMessage, p2p.DiscSubprotocolError, nil, "sentry.runPeer: NewBlockHashes rate limit exceeded")
			}
			if !hasSubscribers(eth.ToProto[protocol][msg.Code]) {
				continue
			}
			b := bytes.Clone(msg.Data)
			if newBlockHashesExceedsCap(b) {
				return p2p.NewPeerError(p2p.PeerErrorMessageSizeLimit, p2p.DiscSubprotocolError, nil, fmt.Sprintf("sentry.runPeer: NewBlockHashes exceeds %d entries", maxBlockHashesPerMsg))
			}
			send(eth.ToProto[protocol][msg.Code], peerID, b)
		case eth.NewBlockMsg:
			if !newBlockLimiter.Allow() {
				return p2p.NewPeerError(p2p.PeerErrorInvalidMessage, p2p.DiscSubprotocolError, nil, "sentry.runPeer: NewBlock rate limit exceeded")
			}
			if !hasSubscribers(eth.ToProto[protocol][msg.Code]) {
				continue
			}
			//log.Debug("NewBlockMsg from", "peerId", fmt.Sprintf("%x", peerID)[:20], "name", peerInfo.peer.Name())
			send(eth.ToProto[protocol][msg.Code], peerID, bytes.Clone(msg.Data))
		case eth.BlockRangeUpdateMsg:
			if !blockRangeUpdateLimiter.Allow() {
				continue
			}
			if !hasSubscribers(eth.ToProto[protocol][msg.Code]) {
				continue
			}

			send(eth.ToProto[protocol][msg.Code], peerID, bytes.Clone(msg.Data))
		default:
			if _, known := eth.ToProto[protocol][msg.Code]; known {
				logger.Error("[p2p] Message code has no handler", "code", msg.Code, "protocol", protocol)
			}
			return p2p.NewPeerError(p2p.PeerErrorInvalidMessage, p2p.DiscSubprotocolError, nil, fmt.Sprintf("sentry.runPeer: unknown message code %d", msg.Code))
		}

		peerInfo.ClearDeadlines(time.Now(), givePermit)
	}
}

func grpcSentryServer(ctx context.Context, sentryAddr string, ss *GrpcServer, healthCheck bool) (*grpc.Server, error) {
	// STARTING GRPC SERVER
	ss.logger.Info("Starting Sentry gRPC server", "on", sentryAddr)
	listenConfig := net.ListenConfig{
		Control: func(network, address string, _ syscall.RawConn) error {
			log.Info("[p2p] Sentry gRPC received connection", "via", network, "from", address)
			return nil
		},
	}
	lis, err := listenConfig.Listen(ctx, "tcp", sentryAddr)
	if err != nil {
		return nil, fmt.Errorf("could not create Sentry P2P listener: %w, addr=%s", err, sentryAddr)
	}
	grpcServer := grpcutil.NewServer(100, nil)
	sentryproto.RegisterSentryServer(grpcServer, ss)
	grpcutil.StartServerOnListener(grpcServer, lis, healthCheck, ss.logger, "Sentry gRPC server fail")
	return grpcServer, nil
}

func NewGrpcServer(ctx context.Context, dialCandidates func() enode.Iterator, readNodeInfo func() *eth.NodeInfo, cfg *p2p.Config, protocol uint, logger log.Logger, bootnodes []string, dnsNetwork string) *GrpcServer {
	ss := &GrpcServer{
		ctx:         ctx,
		p2p:         cfg,
		logger:      logger,
		ethVersion:  protocol,
		bootnodes:   bootnodes,
		dnsNetwork:  dnsNetwork,
		statusReady: make(chan struct{}),
	}
	ss.peers.Store(NewPeerStore())

	var disc enode.Iterator
	if dialCandidates != nil {
		disc = dialCandidates()
	} else {
		disc, _ = setupDiscovery(ss.p2p.DiscoveryDNS)
	}

	ss.Protocols = append(ss.Protocols, p2p.Protocol{
		Name:           eth.ProtocolName,
		Version:        protocol,
		Length:         eth.ProtocolLengths[protocol],
		DialCandidates: disc,
		Run: func(peer *p2p.Peer, rw p2p.MsgReadWriter) *p2p.PeerError {
			peerID := peer.Pubkey()
			printablePeerID := hex.EncodeToString(peerID[:])
			logger.Trace("[p2p] start with peer", "peerId", printablePeerID)
			// Wait briefly for the multi-client's first SetStatus to land.
			// With a shared p2p.Server (SetP2PServer) the listener can be up
			// before status arrives — without this wait those inbound dials
			// would all bounce off DiscProtocolError.
			status := ss.awaitStatus(awaitStatusTimeout)
			if status == nil {
				return p2p.NewPeerError(p2p.PeerErrorLocalStatusNeeded, p2p.DiscProtocolError, nil, "could not get status message from core")
			}

			var minBlock, latestBlock uint64
			if protocol >= direct.ETH69 {
				statusPacket69, err := handShake[eth.StatusPacket69](ctx, status, rw, protocol, protocol, encodeStatusPacket69, compatStatusPacket69, handshakeTimeout)
				if err != nil {
					return err
				}

				minBlock = statusPacket69.MinimumBlock
				latestBlock = statusPacket69.LatestBlock
			} else {
				statusPacket, err := handShake[eth.StatusPacket](ctx, status, rw, protocol, protocol, encodeStatusPacket, compatStatusPacket, handshakeTimeout)
				if err != nil {
					return err
				}

				peerBestHash := statusPacket.Head

				getBlockHeadersErr := ss.getBlockHeaders(ctx, peerBestHash, peerID)
				if getBlockHeadersErr != nil {
					return p2p.NewPeerError(p2p.PeerErrorFirstMessageSend, p2p.DiscNetworkError, getBlockHeadersErr, "p2p.Protocol.Run getBlockHeaders failure")
				}
			}

			// handshake is successful
			logger.Trace("[p2p] Received status message OK", "peerId", printablePeerID, "name", peer.Name(), "caps", peer.Caps())
			peerInfo, err := ss.connectPeer(peer, rw, minBlock, latestBlock)
			if err != nil {
				return err
			}
			defer peerInfo.Close()
			defer ss.deletePeerInfo(peerInfo)

			cap := p2p.Cap{Name: eth.ProtocolName, Version: protocol}

			return runPeer(
				ctx,
				peerID,
				cap,
				rw,
				peerInfo,
				ss.send,
				ss.hasSubscribers,
				logger,
			)
		},
		NodeInfo: func() any {
			return readNodeInfo()
		},
		PeerInfo: func(peerID [64]byte) any {
			// TODO: remember handshake reply per peer ID and return eth-related Status info (see ethPeerInfo in geth)
			return nil
		},
		// Attributes: []enr.Entry{eth.CurrentENREntry(chainConfig, genesisHash, headHeight)},
	})

	return ss
}

// Sentry creates and runs standalone sentry
func Sentry(ctx context.Context, dirs datadir.Dirs, sentryAddr string, discoveryDNS []string, cfg *p2p.Config, protocolVersion uint, healthCheck bool, logger log.Logger) error {
	dir.MustExist(dirs.DataDir)

	discovery := func() enode.Iterator {
		d, err := setupDiscovery(discoveryDNS)
		if err != nil {
			panic(err)
		}
		return d
	}
	cfg.DiscoveryDNS = discoveryDNS
	sentryServer := NewGrpcServer(ctx, discovery, func() *eth.NodeInfo { return nil }, cfg, protocolVersion, logger, nil, "")

	grpcServer, err := grpcSentryServer(ctx, sentryAddr, sentryServer, healthCheck)
	if err != nil {
		return err
	}

	<-ctx.Done()
	grpcServer.GracefulStop()
	sentryServer.Close()
	return nil
}

// PeerStore is the per-peer state registry shared by GrpcServers that back
// the same p2p.Server. Each GrpcServer owns a store by default; the shared
// server coordinator replaces it before accepting peers.
type PeerStore struct {
	mu          sync.RWMutex
	peers       map[[64]byte]*PeerInfo
	subscribers map[*peerSubscription]uint // negotiated ETH version
}

// NewPeerStore returns an empty PeerStore ready for sentries to share.
func NewPeerStore() *PeerStore {
	return &PeerStore{
		peers:       make(map[[64]byte]*PeerInfo),
		subscribers: make(map[*peerSubscription]uint),
	}
}

type GrpcServer struct {
	sentryproto.UnimplementedSentryServer
	ctx       context.Context
	Protocols []p2p.Protocol
	// ethVersion is the eth protocol version this sentry was constructed for.
	// Used by Peers / SimplePeerCount to filter the shared PeerStore down to
	// the peers this sentry actually owns. Set once in NewGrpcServer.
	ethVersion uint
	// peers is swapped to a coordinator-supplied store by SetSharedPeerStore;
	// the atomic.Pointer makes that swap race-free with concurrent readers
	// even though the documented contract is "swap before srv.Start".
	peers         atomic.Pointer[PeerStore]
	p2pServer     *p2p.Server
	p2pServerLock sync.RWMutex
	// external is true when p2pServer was injected by an outer coordinator
	// (e.g. node/components/sentry.Provider) via SetP2PServer rather than
	// created lazily inside SetStatus. External Servers are shared across
	// multiple GrpcServer instances and their lifecycle is owned by the
	// coordinator, so this GrpcServer must not Stop() them on Close().
	external bool
	// statusReady is closed by SetStatus the first time it stores a
	// non-empty statusData. Protocol.Run waits on it (with a timeout) so
	// inbound dials that land on the listener before the multi-client has
	// broadcast SetStatus don't get an instant DiscProtocolError disconnect.
	statusReady          chan struct{}
	statusReadyOnce      sync.Once
	statusData           *sentryproto.StatusData
	statusDataLock       sync.RWMutex
	messageStreams       map[sentryproto.MessageId]map[uint64]*libsentry.SentryStreamS[*sentryproto.InboundMessage]
	messagesSubscriberID uint64
	messageStreamsLock   sync.RWMutex
	p2p                  *p2p.Config
	logger               log.Logger
	bootnodes            []string // chain-specific bootnodes, used if p2pConfig has none
	dnsNetwork           string   // chain-specific DNS discovery URL

	// onP2PServerStarted is invoked once the p2p server has started
	// (inside startP2PServer, right after srv.Start succeeds). The
	// sentry component (node/components/sentry/provider.go) installs
	// a closure that launches ForceDiscv5Bonding under the component's
	// errgroup, so shutdown of the bonding loop is owned by the
	// component rather than orphaned to ss.ctx cancellation.
	//
	// nil by default. Installed via SetOnP2PServerStarted. Idempotent
	// at the callsite (a second start would just re-call the hook;
	// startP2PServer is only called once per GrpcServer in practice).
	onP2PServerStarted func(*p2p.Server)
}

// SetOnP2PServerStarted installs a callback invoked once the p2p
// server starts. The sentry component uses it to launch
// ForceDiscv5Bonding under its own errgroup. nil disables. Must be set
// before startP2PServer runs (i.e. before the first SetStatus).
func (ss *GrpcServer) SetOnP2PServerStarted(fn func(*p2p.Server)) {
	ss.onP2PServerStarted = fn
}

// SetSharedPeerStore swaps in a coordinator-supplied PeerStore so several
// GrpcServers backing the same p2p.Server can see one PeerInfo per peer.
//
// Must be called BEFORE SetP2PServer / srv.Start; the helpers that look up
// the store don't synchronise on the field itself, so concurrent peer Run
// closures must not be live when this swap happens. NewGrpcServer gives
// each sentry its own store by default — pass nil here to keep that.
func (ss *GrpcServer) SetSharedPeerStore(s *PeerStore) {
	if s == nil {
		return
	}
	ss.peers.Store(s)
}

// SetP2PServer injects an externally-managed p2p.Server into this GrpcServer
// so several GrpcServer instances can share one Server (and therefore one
// Node ID, one ENR, one listener port). It bypasses the lazy server
// construction inside SetStatus.
//
// Each GrpcServer reports peers (via Peers / SimplePeerCount) filtered by
// its own eth protocol version — even when SetSharedPeerStore is in
// effect and every sentry can see the same PeerInfo map. That's what
// keeps node/eth.Ethereum.Peers aggregation from N-fold-duplicating the
// result and lets the multi-sentry router map each peer to the correct
// sentry's gRPC client.
//
// Calling order: SetSharedPeerStore (optional), then SetP2PServer, then
// srv.Start. The Provider follows this order in Initialize before any
// peer can connect; LocalNode-touching paths (SetStatus) must still wait
// until after srv.Start because LocalNode is created there. Calling
// SetP2PServer more than once on the same GrpcServer returns an error —
// ownership is decided up front. A nil srv is rejected too: if it were
// accepted, SetStatus would lazily build its own Server (good) but Close
// would still see external=true and skip Stop (leak).
func (ss *GrpcServer) SetP2PServer(srv *p2p.Server) error {
	if srv == nil {
		return errors.New("sentry.GrpcServer: SetP2PServer called with nil *p2p.Server")
	}
	ss.p2pServerLock.Lock()
	defer ss.p2pServerLock.Unlock()
	if ss.p2pServer != nil {
		return errors.New("sentry.GrpcServer: SetP2PServer called when p2pServer is already set")
	}
	ss.p2pServer = srv
	ss.external = true
	return nil
}

func (ss *GrpcServer) rangePeers(f func(peerInfo *PeerInfo) bool) {
	store := ss.peers.Load()
	store.mu.RLock()
	defer store.mu.RUnlock()
	for _, peerInfo := range store.peers {
		if !f(peerInfo) {
			break
		}
	}
}

func (ss *GrpcServer) getPeer(peerID [64]byte) *PeerInfo {
	store := ss.peers.Load()
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.peers[peerID]
}

// PeerNode returns the enode.Node for the peer with the given ID, or nil
// if the peer is not present in the good-peers set. The signed ENR record it
// carries is what callers inspect for custom entries.
func (ss *GrpcServer) PeerNode(peerID [64]byte) *enode.Node {
	pi := ss.getPeer(peerID)
	if pi == nil {
		return nil
	}
	return pi.peer.Node()
}

func (ss *GrpcServer) connectPeer(peer *p2p.Peer, rw p2p.MsgReadWriter, minBlock, latestBlock uint64) (*PeerInfo, *p2p.PeerError) {
	id := peer.Pubkey()
	store := ss.peers.Load()
	store.mu.Lock()
	defer store.mu.Unlock()

	if store.peers[id] != nil {
		return nil, p2p.NewPeerError(p2p.PeerErrorDiscReason, p2p.DiscAlreadyConnected, nil, "peer already has connection")
	}
	pi := NewPeerInfo(peer, rw)
	pi.SetEthProtocol(ss.ethVersion)
	pi.SetBlockRange(minBlock, latestBlock)
	store.peers[id] = pi
	store.notify(pi, sentryproto.PeerEvent_Connect)
	return pi, nil
}

func (ss *GrpcServer) removePeerInfo(peerInfo *PeerInfo, reason *p2p.PeerError) {
	ss.deletePeerInfo(peerInfo)
	peerInfo.Remove(reason)
}

// An old connection's deferred cleanup must not disconnect its replacement.
func (ss *GrpcServer) deletePeerInfo(pi *PeerInfo) {
	id := pi.ID()
	store := ss.peers.Load()
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.peers[id] != pi {
		return
	}
	delete(store.peers, id)
	store.notify(pi, sentryproto.PeerEvent_Disconnect)
}

func (ss *GrpcServer) writePeer(logPrefix string, peerInfo *PeerInfo, msgcode uint64, data []byte, ttl time.Duration) {
	write := func() {
		// The worker drains queued tasks on shutdown. Recheck cancellation
		// here because the peer can close even after the task leaves the queue.
		if peerInfo.ctx.Err() != nil {
			return
		}

		err := peerInfo.rw.WriteMsg(p2p.Msg{Code: msgcode, Data: data})
		if err != nil {
			ss.removePeerInfo(peerInfo, p2p.NewPeerError(p2p.PeerErrorMessageSend, p2p.DiscNetworkError, err, fmt.Sprintf("%s writePeer msgcode=%d", logPrefix, msgcode)))
		} else if ttl > 0 {
			peerInfo.AddDeadline(time.Now().Add(ttl))
		}
	}
	peerInfo.enqueueTask(peerTask{run: write, size: len(data), pooledReply: msgcode == eth.PooledTransactionsMsg}, ss.logger)
}

func (ss *GrpcServer) getBlockHeaders(ctx context.Context, bestHash common.Hash, peerID [64]byte) error {
	b, err := rlp.EncodeToBytes(&eth.GetBlockHeadersPacket66{
		RequestId: rand.Uint64(), // nolint: gosec
		GetBlockHeadersPacket: &eth.GetBlockHeadersPacket{
			Amount:  1,
			Reverse: false,
			Skip:    0,
			Origin:  eth.HashOrNumber{Hash: bestHash},
		},
	})
	if err != nil {
		return fmt.Errorf("GrpcServer.getBlockHeaders encode packet failed: %w", err)
	}
	if _, err := ss.SendMessageById(ctx, &sentryproto.SendMessageByIdRequest{
		PeerId: gointerfaces.ConvertHashToH512(peerID),
		Data: &sentryproto.OutboundMessageData{
			Id:   sentryproto.MessageId_GET_BLOCK_HEADERS_66,
			Data: b,
		},
	}); err != nil {
		return err
	}
	return nil
}

func (ss *GrpcServer) PenalizePeer(_ context.Context, req *sentryproto.PenalizePeerRequest) (*emptypb.Empty, error) {
	//log.Warn("Received penalty", "kind", req.GetPenalty().Descriptor().FullName, "from", fmt.Sprintf("%s", req.GetPeerId()))
	peerID := ConvertH512ToPeerID(req.PeerId)
	peerInfo := ss.getPeer(peerID)
	if ss.GetStatus() != nil && peerInfo != nil && !peerInfo.peer.Info().Network.Static && !peerInfo.peer.Info().Network.Trusted {
		ss.removePeerInfo(peerInfo, p2p.NewPeerError(p2p.PeerErrorDiscReason, p2p.DiscRequested, nil, "penalized peer"))
	}
	return &emptypb.Empty{}, nil
}

func (ss *GrpcServer) SetPeerLatestBlock(_ context.Context, req *sentryproto.SetPeerLatestBlockRequest) (*emptypb.Empty, error) {
	peerID := ConvertH512ToPeerID(req.PeerId)
	if peerInfo := ss.getPeer(peerID); peerInfo != nil {
		peerInfo.SetIncreasedHeight(req.LatestBlockHeight)
	}
	return &emptypb.Empty{}, nil
}

func (ss *GrpcServer) SetPeerMinimumBlock(_ context.Context, req *sentryproto.SetPeerMinimumBlockRequest) (*emptypb.Empty, error) {
	peerID := ConvertH512ToPeerID(req.PeerId)
	if peerInfo := ss.getPeer(peerID); peerInfo != nil {
		peerInfo.SetMinimumBlock(req.MinBlockHeight)
	}
	return &emptypb.Empty{}, nil
}

func (ss *GrpcServer) SetPeerBlockRange(_ context.Context, req *sentryproto.SetPeerBlockRangeRequest) (*emptypb.Empty, error) {
	peerID := ConvertH512ToPeerID(req.PeerId)
	if peerInfo := ss.getPeer(peerID); peerInfo != nil {
		peerInfo.SetBlockRange(req.MinBlockHeight, req.LatestBlockHeight)
	}
	return &emptypb.Empty{}, nil
}

func (ss *GrpcServer) findBestPeersWithPermit(peerCount int) []*PeerInfo {
	// Choose peer(s) that we can send this request to, with maximum number of permits
	now := time.Now()
	byMinBlock := make(PeersByMinBlock, 0, peerCount)
	var pokePeer *PeerInfo // Peer with the earliest dealine, to be "poked" by the request
	var pokeDeadline time.Time
	ss.rangePeers(func(peerInfo *PeerInfo) bool {
		if peerInfo.EthProtocol() != ss.ethVersion {
			return true
		}
		deadlines := peerInfo.ClearDeadlines(now, false /* givePermit */)
		height := peerInfo.Height()
		//fmt.Printf("%d deadlines for peer %s\n", deadlines, peerID)
		if deadlines < maxPermitsPerPeer {
			heap.Push(&byMinBlock, PeerRef{pi: peerInfo, height: height})
			if byMinBlock.Len() > peerCount {
				// RemoveFile the worst peer
				peerRef := heap.Pop(&byMinBlock).(PeerRef)
				latestDeadline := peerRef.pi.LatestDeadline()
				if pokePeer == nil || latestDeadline.Before(pokeDeadline) {
					pokeDeadline = latestDeadline
					pokePeer = peerInfo
				}
			}
		}
		return true
	})
	var foundPeers []*PeerInfo
	if peerCount == 1 || pokePeer == nil {
		foundPeers = make([]*PeerInfo, len(byMinBlock))
	} else {
		foundPeers = make([]*PeerInfo, len(byMinBlock)+1)
		foundPeers[len(foundPeers)-1] = pokePeer
	}
	for i, peerRef := range byMinBlock {
		foundPeers[i] = peerRef.pi
	}
	return foundPeers
}

func (ss *GrpcServer) findPeerByMinBlock(minBlock uint64) (*PeerInfo, bool) {
	// Choose a peer that we can send this request to, with maximum number of permits
	var foundPeerInfo *PeerInfo
	var maxPermits int
	now := time.Now()
	ss.rangePeers(func(peerInfo *PeerInfo) bool {
		if peerInfo.EthProtocol() != ss.ethVersion {
			return true
		}
		if peerInfo.MinBlock() >= minBlock {
			deadlines := peerInfo.ClearDeadlines(now, false /* givePermit */)
			//fmt.Printf("%d deadlines for peer %s\n", deadlines, peerID)
			if deadlines < maxPermitsPerPeer {
				permits := maxPermitsPerPeer - deadlines
				if permits > maxPermits {
					maxPermits = permits
					foundPeerInfo = peerInfo
				}
			}
		}
		return true
	})
	return foundPeerInfo, maxPermits > 0
}

func (ss *GrpcServer) SendMessageByMinBlock(_ context.Context, inreq *sentryproto.SendMessageByMinBlockRequest) (*sentryproto.SentPeers, error) {
	reply := &sentryproto.SentPeers{}
	msgcode := eth.FromProto[ss.Protocols[0].Version][inreq.Data.Id]
	if msgcode != eth.GetBlockHeadersMsg &&
		msgcode != eth.GetBlockBodiesMsg &&
		msgcode != eth.GetPooledTransactionsMsg {
		return reply, fmt.Errorf("sendMessageByMinBlock not implemented for message Id: %s", inreq.Data.Id)
	}
	if inreq.MaxPeers == 1 {
		peerInfo, found := ss.findPeerByMinBlock(inreq.MinBlock)
		if found {
			ss.writePeer("[sentry] sendMessageByMinBlock", peerInfo, msgcode, inreq.Data.Data, 30*time.Second)
			reply.Peers = []*typesproto.H512{gointerfaces.ConvertHashToH512(peerInfo.ID())}
			return reply, nil
		}
	}
	peerInfos := ss.findBestPeersWithPermit(int(inreq.MaxPeers))
	reply.Peers = make([]*typesproto.H512, len(peerInfos))
	for i, peerInfo := range peerInfos {
		ss.writePeer("[sentry] sendMessageByMinBlock", peerInfo, msgcode, inreq.Data.Data, 15*time.Second)
		reply.Peers[i] = gointerfaces.ConvertHashToH512(peerInfo.ID())
	}
	return reply, nil
}

func (ss *GrpcServer) SendMessageById(_ context.Context, inreq *sentryproto.SendMessageByIdRequest) (*sentryproto.SentPeers, error) {
	reply := &sentryproto.SentPeers{}

	peerID := ConvertH512ToPeerID(inreq.PeerId)
	peerInfo := ss.getPeer(peerID)
	if peerInfo == nil {
		// TODO: enable after support peer to sentry mapping
		// return reply, fmt.Errorf("peer not found: %s", peerID)
		return reply, nil
	}

	msgcode, protocolVersions := ss.messageCode(inreq.Data.Id)
	if protocolVersions.Cardinality() == 0 {
		return reply, fmt.Errorf("msgcode not found for message Id: %s (peer protocol %d)", inreq.Data.Id, peerInfo.EthProtocol())
	}

	// With a shared PeerStore every sentry resolves the same PeerInfo, so only
	// the sentry matching the peer's negotiated eth version may write — same
	// rule as SendMessageToAll — or the peer receives one copy per sentry.
	if !protocolVersions.Contains(peerInfo.EthProtocol()) {
		return reply, nil
	}

	ss.writePeer("[sentry] sendMessageById", peerInfo, msgcode, inreq.Data.Data, 0)
	reply.Peers = []*typesproto.H512{inreq.PeerId}
	return reply, nil
}

func (ss *GrpcServer) messageCode(id sentryproto.MessageId) (code uint64, protocolVersions mapset.Set[uint]) {
	protocolVersions = mapset.NewSet[uint]()
	for i := 0; i < len(ss.Protocols); i++ {
		version := ss.Protocols[i].Version
		if val, ok := eth.FromProto[version][id]; ok {
			code = val // assuming that the code doesn't change between protocol versions
			protocolVersions.Add(version)
		}
	}
	return
}

func (ss *GrpcServer) SendMessageToRandomPeers(ctx context.Context, req *sentryproto.SendMessageToRandomPeersRequest) (*sentryproto.SentPeers, error) {
	reply := &sentryproto.SentPeers{}

	msgcode, protocolVersions := ss.messageCode(req.Data.Id)
	if protocolVersions.Cardinality() == 0 ||
		(msgcode != eth.NewBlockMsg &&
			msgcode != eth.NewBlockHashesMsg &&
			msgcode != eth.NewPooledTransactionHashesMsg &&
			msgcode != eth.TransactionsMsg) {
		return reply, fmt.Errorf("sendMessageToRandomPeers not implemented for message Id: %s", req.Data.Id)
	}

	peerInfos := make([]*PeerInfo, 0, 100)
	ss.rangePeers(func(peerInfo *PeerInfo) bool {
		if protocolVersions.Contains(peerInfo.EthProtocol()) {
			peerInfos = append(peerInfos, peerInfo)
		}
		return true
	})
	rand.Shuffle(len(peerInfos), func(i int, j int) {
		peerInfos[i], peerInfos[j] = peerInfos[j], peerInfos[i]
	})

	var peersToSendCount int
	if req.MaxPeers > 0 {
		peersToSendCount = int(math.Min(float64(req.MaxPeers), float64(len(peerInfos))))
	} else {
		// MaxPeers == 0 means send to all
		peersToSendCount = len(peerInfos)
	}

	// Send the block to a subset of our peers at random
	for _, peerInfo := range peerInfos[:peersToSendCount] {
		ss.writePeer("[sentry] sendMessageToRandomPeers", peerInfo, msgcode, req.Data.Data, 0)
		reply.Peers = append(reply.Peers, gointerfaces.ConvertHashToH512(peerInfo.ID()))
	}
	return reply, nil
}

func (ss *GrpcServer) SendMessageToAll(ctx context.Context, req *sentryproto.OutboundMessageData) (*sentryproto.SentPeers, error) {
	reply := &sentryproto.SentPeers{}

	allowedMsgCodes := []uint64{
		eth.NewBlockMsg,
		eth.NewPooledTransactionHashesMsg, // to broadcast new local transactions
		eth.NewBlockHashesMsg,
		eth.BlockRangeUpdateMsg,
	}

	msgcode, protocolVersions := ss.messageCode(req.Id)
	if protocolVersions.Cardinality() == 0 || !slices.Contains(allowedMsgCodes, msgcode) { // this message is not enabled for this protocol, do nothing
		return reply, fmt.Errorf("sendMessageToAll not implemented for message Id: %s", req.Id)
	}

	var lastErr error
	ss.rangePeers(func(peerInfo *PeerInfo) bool {
		if protocolVersions.Contains(peerInfo.EthProtocol()) {
			ss.writePeer("[sentry] SendMessageToAll", peerInfo, msgcode, req.Data, 0)
			reply.Peers = append(reply.Peers, gointerfaces.ConvertHashToH512(peerInfo.ID()))
		}
		return true
	})
	return reply, lastErr
}

func (ss *GrpcServer) HandShake(context.Context, *emptypb.Empty) (*sentryproto.HandShakeReply, error) {
	return &sentryproto.HandShakeReply{Protocol: direct.UintToProtocolMap[ss.Protocols[0].Version]}, nil
}

func (ss *GrpcServer) startP2PServer() (*p2p.Server, error) {
	if !ss.p2p.NoDiscovery {
		if len(ss.p2p.DiscoveryDNS) == 0 {
			if url := ss.dnsNetwork; url != "" {
				ss.p2p.DiscoveryDNS = []string{url}
			}

			for i := range ss.Protocols {
				dialCandidates, err := setupDiscovery(ss.p2p.DiscoveryDNS)
				if err != nil {
					return nil, err
				}
				ss.Protocols[i].DialCandidates = dialCandidates
			}
		}
	}

	srv, err := makeP2PServer(*ss.p2p, ss.bootnodes, ss.Protocols)
	if err != nil {
		return nil, err
	}

	if err = srv.Start(ss.ctx, ss.logger); err != nil {
		srv.Stop()
		return nil, fmt.Errorf("could not start server: %w", err)
	}

	// Hand off to the sentry component (or any other registered hook).
	// The component owns the bonding goroutine under its errgroup so
	// shutdown is component-driven rather than orphaned to ss.ctx.
	// Fallback: when no hook is installed (legacy callers, tests),
	// launch ForceDiscv5Bonding directly on ss.ctx — same behaviour as
	// before the component refactor.
	if ss.onP2PServerStarted != nil {
		ss.onP2PServerStarted(srv)
	} else {
		go ForceDiscv5Bonding(ss.ctx, srv, ss.logger)
	}

	return srv, nil
}

// ForceDiscv5Bonding periodically Pings every connected peer, static
// peer, and bootnode; on ENR-seq change (or no cached seq) it Resolves
// the rich ENR and AddKnownNode-injects it. Snapshot-flow's chain.toml
// info-hashes ride discv5 ENR entries, so consumers need every ENR
// bump propagated fast — random-walk discovery is minutes-scale on
// sparse networks.
//
// Uses Resolve+AddKnownNode on the refresh path (not Ping alone)
// because the table-side add via Ping's addInboundNode is dropped
// while Table.isInitDone is false, and because bootnodes / snapshot
// publishers often refuse the devp2p dial (peer-slot cap) — Ping
// alone via UDP still works.
func ForceDiscv5Bonding(ctx context.Context, srv *p2p.Server, logger log.Logger) {
	var mu sync.Mutex
	lastSeq := make(map[enode.ID]uint64) // last successfully-injected ENR seq per id
	inFlight := make(map[enode.ID]bool)  // ids currently being bonded
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		dv5 := srv.DiscV5()
		if dv5 == nil {
			continue
		}
		// Dedup nodes across the four source lists for this tick.
		candidates := make(map[enode.ID]*enode.Node)
		for _, peer := range srv.Peers() {
			candidates[peer.Node().ID()] = peer.Node()
		}
		for _, n := range srv.StaticNodes {
			candidates[n.ID()] = n
		}
		for _, n := range srv.BootstrapNodesV5 {
			candidates[n.ID()] = n
		}
		for _, n := range srv.BootstrapNodes {
			candidates[n.ID()] = n
		}
		for id, n := range candidates {
			mu.Lock()
			if inFlight[id] {
				mu.Unlock()
				continue
			}
			inFlight[id] = true
			cached, hadCache := lastSeq[id]
			mu.Unlock()
			go func(n *enode.Node, cached uint64, hadCache bool) {
				id := n.ID()
				defer func() {
					mu.Lock()
					delete(inFlight, id)
					mu.Unlock()
				}()
				pong, err := dv5.Ping(n)
				if err != nil {
					logger.Debug("[discv5] forced bond: ping failed",
						"peer", id.TerminalString(), "err", err)
					return
				}
				if hadCache && pong.ENRSeq == cached {
					return // same node, unchanged metadata: nothing to refresh
				}
				resolved := dv5.Resolve(n)
				if resolved == nil {
					logger.Debug("[discv5] forced bond: resolve returned nil",
						"peer", id.TerminalString())
					return
				}
				// AddKnownNode returns false both when the node can't be
				// admitted and when it was already in the bucket (in which
				// case bumpInBucket updates the record in place). Either way
				// the table is now consistent with the resolved record, so
				// we treat this as a successful refresh.
				dv5.AddKnownNode(resolved)
				mu.Lock()
				lastSeq[id] = resolved.Seq()
				mu.Unlock()
			}(n, cached, hadCache)
		}
	}
}

func (ss *GrpcServer) getP2PServer() *p2p.Server {
	ss.p2pServerLock.RLock()
	defer ss.p2pServerLock.RUnlock()
	return ss.p2pServer
}

// GetP2PServer returns the P2P server if it has been started, nil otherwise.
func (ss *GrpcServer) GetP2PServer() *p2p.Server {
	return ss.getP2PServer()
}

func (ss *GrpcServer) SetStatus(ctx context.Context, statusData *sentryproto.StatusData) (*sentryproto.SetStatusReply, error) {
	reply := &sentryproto.SetStatusReply{}
	// Defensive: SetStatus is a gRPC entrypoint (cmd/sentry exposes it over
	// the wire), so a malformed StatusData with nil ForkData must not panic
	// the sentry — return an error instead.
	if statusData == nil || statusData.ForkData == nil {
		return reply, errors.New("sentry.SetStatus: statusData and statusData.ForkData must be non-nil")
	}
	genesisHash := gointerfaces.ConvertH256ToHash(statusData.ForkData.Genesis)

	ss.p2pServerLock.Lock()
	defer ss.p2pServerLock.Unlock()
	if ss.p2pServer == nil {
		srv, err := ss.startP2PServer()
		if err != nil {
			return reply, err
		}
		ss.p2pServer = srv
	}

	ss.statusDataLock.Lock()
	defer ss.statusDataLock.Unlock()

	ss.p2pServer.LocalNode().Set(eth.CurrentENREntryFromForks(statusData.ForkData.HeightForks, statusData.ForkData.TimeForks, genesisHash, statusData.MaxBlockHeight, statusData.MaxBlockTime))
	if ss.statusData == nil || statusData.MaxBlockHeight != 0 {
		// Not overwrite statusData if the message contains zero MaxBlock (comes from standalone transaction pool)
		ss.statusData = statusData
	}
	// Unblock awaitStatus once we have a status the eth handshake can
	// actually use (statusUsable). A partial first SetStatus (e.g. an early
	// standalone-txpool update) must not wake waiters — Protocol.Run would
	// proceed with garbage, defeating the startup-gap fix. nil-guarded for
	// callers that construct GrpcServer outside NewGrpcServer (close(nil)
	// would panic).
	if statusUsable(ss.statusData) {
		ss.statusReadyOnce.Do(func() {
			if ss.statusReady != nil {
				close(ss.statusReady)
			}
		})
	}
	return reply, nil
}

func (ss *GrpcServer) Peers(_ context.Context, _ *emptypb.Empty) (*sentryproto.PeersReply, error) {
	if ss.getP2PServer() == nil {
		return nil, errors.New("p2p server was not started")
	}

	// A shared store contains peers from every negotiated ETH version.
	var reply sentryproto.PeersReply
	ss.rangePeers(func(peerInfo *PeerInfo) bool {
		if peerInfo.EthProtocol() != ss.ethVersion {
			return true
		}
		peer := peerInfo.peer.Info()
		reply.Peers = append(reply.Peers, &typesproto.PeerInfo{
			Id:             peer.ID,
			Name:           peer.Name,
			Enode:          peer.Enode,
			Enr:            peer.ENR,
			Caps:           peer.Caps,
			ConnLocalAddr:  peer.Network.LocalAddress,
			ConnRemoteAddr: peer.Network.RemoteAddress,
			ConnIsInbound:  peer.Network.Inbound,
			ConnIsTrusted:  peer.Network.Trusted,
			ConnIsStatic:   peer.Network.Static,
		})
		return true
	})

	return &reply, nil
}

func (ss *GrpcServer) SimplePeerCount() map[uint]int {
	counts := map[uint]int{}
	ss.rangePeers(func(peerInfo *PeerInfo) bool {
		// Per-sentry counting: each sentry reports only the peers whose
		// negotiated eth version matches its own. Mirrors Peers(). Without
		// this filter the Provider's runPeerCountLogger would aggregate
		// every peer once per sentry (shared PeerStore makes the map
		// visible to all sentries). Snapshot via the locked accessor and
		// use the local for both filter and increment.
		pv := peerInfo.EthProtocol()
		if pv != ss.ethVersion {
			return true
		}
		counts[pv]++
		return true
	})
	return counts
}

func (ss *GrpcServer) PeerCount(_ context.Context, req *sentryproto.PeerCountRequest) (*sentryproto.PeerCountReply, error) {
	counts := ss.SimplePeerCount()
	reply := &sentryproto.PeerCountReply{}
	for protocol, count := range counts {
		reply.Count += uint64(count)
		reply.CountsPerProtocol = append(reply.CountsPerProtocol, &sentryproto.PeerCountPerProtocol{Protocol: sentryproto.Protocol(protocol), Count: uint64(count)})
	}
	return reply, nil
}

func (ss *GrpcServer) PeerById(_ context.Context, req *sentryproto.PeerByIdRequest) (*sentryproto.PeerByIdReply, error) {
	peerID := ConvertH512ToPeerID(req.PeerId)

	var rpcPeer *typesproto.PeerInfo
	sentryPeer := ss.getPeer(peerID)

	if sentryPeer != nil {
		peer := sentryPeer.peer.Info()
		rpcPeer = &typesproto.PeerInfo{
			Id:             peer.ID,
			Name:           peer.Name,
			Enode:          peer.Enode,
			Enr:            peer.ENR,
			Caps:           peer.Caps,
			ConnLocalAddr:  peer.Network.LocalAddress,
			ConnRemoteAddr: peer.Network.RemoteAddress,
			ConnIsInbound:  peer.Network.Inbound,
			ConnIsTrusted:  peer.Network.Trusted,
			ConnIsStatic:   peer.Network.Static,
		}
	}

	return &sentryproto.PeerByIdReply{Peer: rpcPeer}, nil
}

// setupDiscovery creates the node discovery source for the `eth` protocol.
func setupDiscovery(urls []string) (enode.Iterator, error) {
	return SetupDNSDiscovery(urls)
}

// SetupDNSDiscovery exposes the DNS-discovery iterator constructor so outer
// coordinators (e.g. node/components/sentry.Provider) can attach DialCandidates
// to Protocols before handing them to a shared p2p.Server.
func SetupDNSDiscovery(urls []string) (enode.Iterator, error) {
	if len(urls) == 0 {
		return nil, nil
	}
	client := dnsdisc.NewClient(dnsdisc.Config{})
	return client.NewIterator(urls...)
}

func (ss *GrpcServer) GetStatus() *sentryproto.StatusData {
	ss.statusDataLock.RLock()
	defer ss.statusDataLock.RUnlock()
	return ss.statusData
}

// statusUsable reports whether a stored statusData is complete enough for
// Protocol.Run to use as the local side of the eth handshake. A partial
// payload (e.g. an early standalone-txpool update with NetworkId still 0)
// must NOT wake awaitStatus or be returned to handshakers.
func statusUsable(s *sentryproto.StatusData) bool {
	return s != nil && s.NetworkId != 0 && s.ForkData != nil
}

// awaitStatus returns the current statusData, waiting up to maxWait for the
// first usable SetStatus to land if it hasn't yet. The wait absorbs the
// startup gap when a shared p2p.Server's listener is already accepting
// connections but the multi-client hasn't broadcast status to this sentry
// yet. Returns nil if no usable status is available before the deadline
// (or before ss.ctx is cancelled) so the caller can disconnect the peer
// with PeerErrorLocalStatusNeeded.
//
// A debug log fires on timeout to help an operator tell "core didn't send
// status in time" from "core never tried."
func (ss *GrpcServer) awaitStatus(maxWait time.Duration) *sentryproto.StatusData {
	if status := ss.GetStatus(); statusUsable(status) {
		return status
	}
	// Use NewTimer (not time.After) so heavy inbound churn during the
	// startup window doesn't accumulate one Timer-backed goroutine per
	// connection until maxWait elapses.
	timer := time.NewTimer(maxWait)
	defer timer.Stop()
	select {
	case <-ss.statusReady:
	case <-timer.C:
		if ss.logger != nil {
			ss.logger.Debug("[p2p] sentry timed out waiting for first SetStatus; inbound peer will be disconnected", "after", maxWait)
		}
	case <-ss.ctx.Done():
	}
	status := ss.GetStatus()
	if !statusUsable(status) {
		return nil
	}
	return status
}

func (ss *GrpcServer) send(msgID sentryproto.MessageId, peerID [64]byte, b []byte) {
	ss.messageStreamsLock.RLock()
	defer ss.messageStreamsLock.RUnlock()
	req := &sentryproto.InboundMessage{
		PeerId: gointerfaces.ConvertHashToH512(peerID),
		Id:     msgID,
		Data:   b,
	}
	// Only enqueue here: transport sends must stay outside messageStreamsLock
	// so slow subscribers cannot block peer handlers or subscription changes.
	for i := range ss.messageStreams[msgID] {
		_ = ss.messageStreams[msgID][i].Send(req)
	}
}

func (ss *GrpcServer) hasSubscribers(msgID sentryproto.MessageId) bool {
	ss.messageStreamsLock.RLock()
	defer ss.messageStreamsLock.RUnlock()
	return len(ss.messageStreams[msgID]) > 0
	//	log.Error("Sending msg to core P2P failed", "msg", sentryproto.MessageId_name[int32(streamMsg.msgId)], "err", err)
}

func (ss *GrpcServer) addMessagesStream(ids []sentryproto.MessageId, stream *libsentry.SentryStreamS[*sentryproto.InboundMessage]) func() {
	ss.messageStreamsLock.Lock()
	defer ss.messageStreamsLock.Unlock()
	if ss.messageStreams == nil {
		ss.messageStreams = map[sentryproto.MessageId]map[uint64]*libsentry.SentryStreamS[*sentryproto.InboundMessage]{}
	}

	ss.messagesSubscriberID++
	for _, id := range ids {
		m, ok := ss.messageStreams[id]
		if !ok {
			m = map[uint64]*libsentry.SentryStreamS[*sentryproto.InboundMessage]{}
			ss.messageStreams[id] = m
		}
		m[ss.messagesSubscriberID] = stream
	}

	sID := ss.messagesSubscriberID
	return func() {
		ss.messageStreamsLock.Lock()
		defer ss.messageStreamsLock.Unlock()
		for _, id := range ids {
			delete(ss.messageStreams[id], sID)
		}
	}
}

func (ss *GrpcServer) Messages(req *sentryproto.MessagesRequest, server sentryproto.Sentry_MessagesServer) error {
	ss.logger.Trace("[Messages] new subscriber", "to", req.Ids)
	ctx, cancel := context.WithCancel(server.Context())
	defer cancel()
	stop := context.AfterFunc(ss.ctx, cancel)
	defer stop()
	streamServer, streamClient := libsentry.NewSentryStream[*sentryproto.InboundMessage](ctx)
	defer streamServer.Close()
	clean := ss.addMessagesStream(req.Ids, streamServer)
	defer clean()

	for {
		in, err := streamClient.Recv()
		if err != nil {
			return nil
		}
		if err := server.Send(in); err != nil {
			ss.logger.Warn("Sending msg to core P2P failed", "msg", in.Id.String(), "err", err)
			return err
		}
	}
}

// Close performs cleanup operations for the sentry. When the p2p.Server is
// externally owned (SetP2PServer was used), the coordinator owns lifecycle
// and we must not stop it here — doing so would tear down the listener for
// every other GrpcServer sharing the same Server.
func (ss *GrpcServer) Close() {
	ss.p2pServerLock.RLock()
	srv, external := ss.p2pServer, ss.external
	ss.p2pServerLock.RUnlock()
	if srv != nil && !external {
		srv.Stop()
	}
}

var (
	peerEventOverflows   = metrics.GetOrCreateCounter("p2p_sentry_peer_event_overflows_total")
	errPeerEventOverflow = status.Error(codes.ResourceExhausted, "sentry peer event queue overflow")
)

type peerSubscription struct {
	events chan *sentryproto.PeerEvent
	cancel context.CancelCauseFunc
}

// notify runs under store.mu with the membership change. Only enqueue here.
// Each subscription has one transport writer.
func (store *PeerStore) notify(pi *PeerInfo, kind sentryproto.PeerEvent_PeerEventId) {
	version := pi.EthProtocol()
	if len(store.subscribers) == 0 {
		return
	}
	event := &sentryproto.PeerEvent{PeerId: gointerfaces.ConvertHashToH512(pi.ID()), EventId: kind}
	for stream, v := range store.subscribers {
		if v != version {
			continue
		}
		select {
		case stream.events <- event:
		default:
			delete(store.subscribers, stream)
			stream.cancel(errPeerEventOverflow)
			peerEventOverflows.Inc()
		}
	}
}

func (ss *GrpcServer) PeerEvents(_ *sentryproto.PeerEventsRequest, server sentryproto.Sentry_PeerEventsServer) error {
	ctx, cancel := context.WithCancelCause(server.Context())
	defer cancel(nil)
	stop := context.AfterFunc(ss.ctx, func() { cancel(nil) })
	defer stop()
	updates := &peerSubscription{
		events: make(chan *sentryproto.PeerEvent, libsentry.MessagesQueueSize/2),
		cancel: cancel,
	}
	store := ss.peers.Load()

	// Snapshot and subscribe under one lock so every transition is either
	// reflected in the snapshot or queued behind it.
	store.mu.Lock()
	var replay [][64]byte
	for _, pi := range store.peers {
		if pi.EthProtocol() == ss.ethVersion {
			replay = append(replay, pi.ID())
		}
	}
	store.subscribers[updates] = ss.ethVersion
	store.mu.Unlock()
	defer func() {
		store.mu.Lock()
		delete(store.subscribers, updates)
		store.mu.Unlock()
	}()

	// Send can block on flow control until the RPC returns and the
	// transport closes the stream. Keep a single writer per subscription.
	done := make(chan error, 1)
	go func() { done <- updates.send(ctx, server, replay) }()
	var err error
	select {
	case err = <-done:
	case <-ctx.Done():
	}
	if errors.Is(context.Cause(ctx), errPeerEventOverflow) {
		return errPeerEventOverflow
	}
	return err
}

func (sub *peerSubscription) send(ctx context.Context, server sentryproto.Sentry_PeerEventsServer, replay [][64]byte) error {
	for _, id := range replay {
		if ctx.Err() != nil {
			return nil
		}
		if err := server.Send(&sentryproto.PeerEvent{PeerId: gointerfaces.ConvertHashToH512(id), EventId: sentryproto.PeerEvent_Connect}); err != nil {
			return err
		}
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case event := <-sub.events:
			if ctx.Err() != nil {
				return nil
			}
			if err := server.Send(event); err != nil {
				return err
			}
		}
	}
}

func (ss *GrpcServer) AddPeer(_ context.Context, req *sentryproto.AddPeerRequest) (*sentryproto.AddPeerReply, error) {
	node, err := enode.Parse(enode.ValidSchemes, req.Url)
	if err != nil {
		return nil, err
	}

	p2pServer := ss.getP2PServer()
	if p2pServer == nil {
		return nil, errors.New("p2p server was not started")
	}
	p2pServer.AddPeer(node)

	return &sentryproto.AddPeerReply{Success: true}, nil
}

func (ss *GrpcServer) RemovePeer(_ context.Context, req *sentryproto.RemovePeerRequest) (*sentryproto.RemovePeerReply, error) {
	node, err := enode.Parse(enode.ValidSchemes, req.Url)
	if err != nil {
		return nil, err
	}

	p2pServer := ss.getP2PServer()
	if p2pServer == nil {
		return nil, errors.New("p2p server was not started")
	}
	p2pServer.RemovePeer(node)

	return &sentryproto.RemovePeerReply{Success: true}, nil
}

func (ss *GrpcServer) AddTrustedPeer(_ context.Context, req *sentryproto.AddPeerRequest) (*sentryproto.AddPeerReply, error) {
	node, err := enode.Parse(enode.ValidSchemes, req.Url)
	if err != nil {
		return nil, err
	}

	p2pServer := ss.getP2PServer()
	if p2pServer == nil {
		return nil, errors.New("p2p server was not started")
	}
	p2pServer.AddTrustedPeer(node)

	return &sentryproto.AddPeerReply{Success: true}, nil
}

func (ss *GrpcServer) RemoveTrustedPeer(_ context.Context, req *sentryproto.RemovePeerRequest) (*sentryproto.RemovePeerReply, error) {
	node, err := enode.Parse(enode.ValidSchemes, req.Url)
	if err != nil {
		return nil, err
	}

	p2pServer := ss.getP2PServer()
	if p2pServer == nil {
		return nil, errors.New("p2p server was not started")
	}
	p2pServer.RemoveTrustedPeer(node)

	return &sentryproto.RemovePeerReply{Success: true}, nil
}

func (ss *GrpcServer) NodeInfo(_ context.Context, _ *emptypb.Empty) (*typesproto.NodeInfoReply, error) {
	p2pServer := ss.getP2PServer()
	if p2pServer == nil {
		return nil, errors.New("p2p server was not started")
	}

	// With a shared p2p.Server every sentry returns the same node info
	// (same Node ID, same enode, same listener port). The multi-sentry
	// aggregator in node/eth.NodesInfo deduplicates the resulting list.
	info := p2pServer.NodeInfo()
	ret := &typesproto.NodeInfoReply{
		Id:    info.ID,
		Name:  info.Name,
		Enode: info.Enode,
		Enr:   info.ENR,
		Ports: &typesproto.NodeInfoPorts{
			Discovery: uint32(info.Ports.Discovery),
			Listener:  uint32(info.Ports.Listener),
		},
		ListenerAddr: info.ListenAddr,
	}

	protos, err := json.Marshal(info.Protocols)
	if err != nil {
		return nil, fmt.Errorf("cannot encode protocols map: %w", err)
	}

	ret.Protocols = protos
	return ret, nil
}
