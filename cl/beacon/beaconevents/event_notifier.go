package beaconevents

import (
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common"
)

// Sized for every column of two blocks.
const dataColumnStoredBufferSize = 256

// A full buffer drops the notification, which only skips that block's retry.
const envelopeArrivedBufferSize = 64

// broadcast wakes every current waiter at once. Capture the channel before reading the awaited condition, so a signal
// between checking and waiting cannot be missed.
type broadcast struct {
	mu sync.Mutex
	ch chan struct{}
}

func (b *broadcast) wait() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ch == nil {
		b.ch = make(chan struct{})
	}
	return b.ch
}

func (b *broadcast) signal() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ch != nil {
		close(b.ch)
		b.ch = nil
	}
}

type EventEmitter struct {
	stateFeed                    *stateFeed     // block state feed
	operationFeed                *operationFeed // block operation feed
	headEventMu                  sync.Mutex
	lastHeadRoot                 common.Hash
	lastHeadV2Root               common.Hash
	lastHeadV2PayloadStatus      string
	hasHeadEvent                 bool
	hasHeadV2Event               bool
	payloadAttributesSubscribers atomic.Int64
	blockIndices                 broadcast
	blockAccepted                broadcast
	lastAcceptedBlock            atomic.Pointer[common.Hash]
	dataColumnStored             chan common.Hash
	envelopeRetryWake            chan struct{}
	envelopeArrived              chan common.Hash
}

// BlockIndicesChanged returns a channel that closes when an import commits block
// indices. Capture it before reading so a commit between checking and waiting
// cannot be missed.
func (e *EventEmitter) BlockIndicesChanged() <-chan struct{} {
	if e == nil {
		return nil
	}
	return e.blockIndices.wait()
}

// NotifyBlockIndicesChanged must be called after the index transaction commits.
func (e *EventEmitter) NotifyBlockIndicesChanged() {
	if e == nil {
		return
	}
	e.blockIndices.signal()
}

// BlockAccepted returns a channel that closes when a block from gossip is accepted. It may not be written yet.
func (e *EventEmitter) BlockAccepted() <-chan struct{} {
	if e == nil {
		return nil
	}
	return e.blockAccepted.wait()
}

// NotifyBlockAccepted is for a gossip block only, after fork choice accepted it.
func (e *EventEmitter) NotifyBlockAccepted(root common.Hash) {
	if e == nil {
		return
	}
	e.lastAcceptedBlock.Store(&root)
	e.blockAccepted.signal()
}

// LastAcceptedBlock returns the root of the last block that NotifyBlockAccepted got, or zero.
func (e *EventEmitter) LastAcceptedBlock() common.Hash {
	if root := e.lastAcceptedBlock.Load(); root != nil {
		return *root
	}
	return common.Hash{}
}

func (e *EventEmitter) TrackPayloadAttributesSubscriber() func() {
	e.payloadAttributesSubscribers.Add(1)
	return func() { e.payloadAttributesSubscribers.Add(-1) }
}

func (e *EventEmitter) HasPayloadAttributesSubscribers() bool {
	return e.payloadAttributesSubscribers.Load() > 0
}

func (e *EventEmitter) WithHeadEventLock(fn func()) {
	e.headEventMu.Lock()
	defer e.headEventMu.Unlock()
	fn()
}

func (e *EventEmitter) EmitHeadEventsIfCurrent(head *HeadData, headV2 *HeadV2Data, current func() bool) bool {
	e.headEventMu.Lock()
	defer e.headEventMu.Unlock()
	if !current() {
		return false
	}
	if !e.hasHeadEvent || e.lastHeadRoot != head.Block {
		e.stateFeed.TrySendHead(head)
		e.lastHeadRoot = head.Block
		e.hasHeadEvent = true
	}
	e.sendHeadV2IfChanged(headV2)
	return true
}

func (e *EventEmitter) EmitHeadV2IfCurrent(headV2 *HeadV2Data, current func() bool) bool {
	e.headEventMu.Lock()
	defer e.headEventMu.Unlock()
	if !current() {
		return false
	}
	e.sendHeadV2IfChanged(headV2)
	return true
}

// SendChainReorg also forgets the last head if it is not the new one, so that going back to it sends its events again.
func (e *EventEmitter) SendChainReorg(data *ChainReorgData) {
	// Held over the send, so heads and reorgs reach subscribers in one order.
	e.headEventMu.Lock()
	defer e.headEventMu.Unlock()
	e.stateFeed.SendChainReorg(data)
	e.hasHeadEvent = e.hasHeadEvent && e.lastHeadRoot == data.NewHeadBlock
	e.hasHeadV2Event = e.hasHeadV2Event && e.lastHeadV2Root == data.NewHeadBlock
}

func (e *EventEmitter) sendHeadV2IfChanged(headV2 *HeadV2Data) {
	if !e.hasHeadV2Event || e.lastHeadV2Root != headV2.Data.Block || e.lastHeadV2PayloadStatus != headV2.Data.PayloadStatus {
		e.stateFeed.SendHeadV2(headV2)
		e.lastHeadV2Root = headV2.Data.Block
		e.lastHeadV2PayloadStatus = headV2.Data.PayloadStatus
		e.hasHeadV2Event = true
	}
}

func NewEventEmitter() *EventEmitter {
	return &EventEmitter{
		operationFeed:     newOpFeed(),
		stateFeed:         newStateFeed(),
		dataColumnStored:  make(chan common.Hash, dataColumnStoredBufferSize),
		envelopeRetryWake: make(chan struct{}, 1),
		envelopeArrived:   make(chan common.Hash, envelopeArrivedBufferSize),
	}
}

func (e *EventEmitter) DataColumnStored() <-chan common.Hash {
	if e == nil {
		return nil
	}
	return e.dataColumnStored
}

func (e *EventEmitter) NotifyDataColumnStored(blockRoot common.Hash) {
	if e == nil {
		return
	}
	select {
	case e.dataColumnStored <- blockRoot:
	default:
	}
	e.WakePendingEnvelopeRetry()
}

// WakePendingEnvelopeRetry signals the waiting retry loop that a parked envelope may be attemptable now. Signals
// coalesce, so the loop checks every parked envelope on each signal.
func (e *EventEmitter) WakePendingEnvelopeRetry() {
	if e == nil {
		return
	}
	select {
	case e.envelopeRetryWake <- struct{}{}:
	default:
	}
}

func (e *EventEmitter) PendingEnvelopeRetryWake() <-chan struct{} {
	if e == nil {
		return nil
	}
	return e.envelopeRetryWake
}

func (e *EventEmitter) EnvelopeArrived() <-chan common.Hash {
	if e == nil {
		return nil
	}
	return e.envelopeArrived
}

func (e *EventEmitter) NotifyEnvelopeArrived(blockRoot common.Hash) {
	if e == nil {
		return
	}
	select {
	case e.envelopeArrived <- blockRoot:
	default:
	}
}

func (e *EventEmitter) State() *stateFeed {
	return e.stateFeed
}

func (e *EventEmitter) Operation() *operationFeed {
	return e.operationFeed
}
