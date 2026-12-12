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

package shards

import (
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/notifications"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

// RecentReceipts re-exports the type from execution/notifications.
type RecentReceipts = notifications.RecentReceipts

func NewRecentReceipts(limit uint64) *RecentReceipts {
	return notifications.NewRecentReceipts(limit)
}

type (
	NewSnapshotSubscription  func() error
	HeaderSubscription       func(headerRLP []byte) error
	PendingLogsSubscription  func(types.Logs) error
	PendingBlockSubscription func(*types.Block) error
	PendingTxsSubscription   func([]types.Transaction) error
)

// Events manages event subscriptions and dissemination. Thread-safe.
type Events struct {
	id                          int
	headerSubscriptions         map[int]chan [][]byte
	overlaySubscriptions        map[int]chan *execctx.SharedDomains
	newSnapshotSubscription     map[int]chan struct{}
	syncStateSubscriptions      map[int]chan *remoteproto.SyncingReply
	retirementStartSubscription map[int]chan bool
	retirementDoneSubscription  map[int]chan struct{}
	stateRetirementStartSubs    map[int]chan bool
	stateRetirementDoneSubs     map[int]chan struct{}
	pendingLogsSubscriptions    map[int]PendingLogsSubscription
	pendingBlockSubscriptions   map[int]PendingBlockSubscription
	pendingTxsSubscriptions     map[int]PendingTxsSubscription
	logsSubscriptions           map[int]chan []*notifications.LogNotification
	hasLogSubscriptions         bool
	// Set by the in-process RPC filters apart from hasLogSubscriptions, which the gRPC ones set, so neither clears the other.
	hasInProcessLogSubscriptions bool
	receiptsSubscriptions        map[int]chan []*notifications.ReceiptNotification
	hasReceiptSubscriptions      bool
	lock                         sync.RWMutex

	// latestPub holds the most recently published SharedDomains from FCU
	// together with its publish sequence number, as one atomic snapshot so
	// readers can never observe the SD and the sequence out of step.
	// Reads are lock-free; the store is a load-modify-store (seq increments
	// from the previous value), so publishers must hold e.lock to keep the
	// sequence monotonic.
	latestPub atomic.Pointer[overlayPub]
}

// overlayPub pairs a published SharedDomains with a monotonic publish
// sequence number. The first publish gets seq 1, so seq 0 uniquely means
// "nothing was ever published".
type overlayPub struct {
	sd  *execctx.SharedDomains
	seq uint64
}

func NewEvents() *Events {
	return &Events{
		headerSubscriptions:         map[int]chan [][]byte{},
		overlaySubscriptions:        map[int]chan *execctx.SharedDomains{},
		receiptsSubscriptions:       map[int]chan []*notifications.ReceiptNotification{},
		pendingLogsSubscriptions:    map[int]PendingLogsSubscription{},
		pendingBlockSubscriptions:   map[int]PendingBlockSubscription{},
		pendingTxsSubscriptions:     map[int]PendingTxsSubscription{},
		logsSubscriptions:           map[int]chan []*notifications.LogNotification{},
		newSnapshotSubscription:     map[int]chan struct{}{},
		syncStateSubscriptions:      map[int]chan *remoteproto.SyncingReply{},
		retirementStartSubscription: map[int]chan bool{},
		retirementDoneSubscription:  map[int]chan struct{}{},
		stateRetirementStartSubs:    map[int]chan bool{},
		stateRetirementDoneSubs:     map[int]chan struct{}{},
	}
}

func (e *Events) AddHeaderSubscription() (chan [][]byte, func()) {
	e.lock.Lock()
	defer e.lock.Unlock()
	ch := make(chan [][]byte, 8)
	e.id++
	id := e.id
	e.headerSubscriptions[id] = ch
	return ch, func() {
		e.lock.Lock()
		defer e.lock.Unlock()
		delete(e.headerSubscriptions, id)
		close(ch)
	}
}

func (e *Events) AddReceiptsSubscription() (chan []*notifications.ReceiptNotification, func()) {
	e.lock.Lock()
	defer e.lock.Unlock()
	ch := make(chan []*notifications.ReceiptNotification, 8)
	e.id++
	id := e.id
	e.receiptsSubscriptions[id] = ch
	return ch, func() {
		e.lock.Lock()
		defer e.lock.Unlock()
		delete(e.receiptsSubscriptions, id)
		close(ch)
	}
}

func (e *Events) EmptyReceiptSubscription(empty bool) {
	e.lock.Lock()
	defer e.lock.Unlock()
	e.hasReceiptSubscriptions = !empty
}

// HasReceiptOrLogSubscribers reports whether anyone reads RecentReceipts.
func (e *Events) HasReceiptOrLogSubscribers() bool {
	return e.HasLogSubscriptions() || e.HasReceiptSubscriptions()
}

func (e *Events) HasReceiptSubscriptions() bool {
	e.lock.RLock()
	defer e.lock.RUnlock()
	return e.hasReceiptSubscriptions
}

func (e *Events) AddNewSnapshotSubscription() (chan struct{}, func()) {
	e.lock.Lock()
	defer e.lock.Unlock()
	ch := make(chan struct{}, 8)
	e.id++
	id := e.id
	e.newSnapshotSubscription[id] = ch
	return ch, func() {
		e.lock.Lock()
		defer e.lock.Unlock()
		delete(e.newSnapshotSubscription, id)
		close(ch)
	}
}

func (e *Events) AddSyncStateSubscription() (chan *remoteproto.SyncingReply, func()) {
	e.lock.Lock()
	defer e.lock.Unlock()
	ch := make(chan *remoteproto.SyncingReply, 8)
	e.id++
	id := e.id
	e.syncStateSubscriptions[id] = ch
	return ch, func() {
		e.lock.Lock()
		defer e.lock.Unlock()
		delete(e.syncStateSubscriptions, id)
		close(ch)
	}
}

func (e *Events) OnNewSyncState(reply *remoteproto.SyncingReply) {
	e.lock.Lock()
	defer e.lock.Unlock()
	for _, ch := range e.syncStateSubscriptions {
		common.PrioritizedSend(ch, reply)
	}
}

func (e *Events) AddRetirementStartSubscription() (chan bool, func()) {
	e.lock.Lock()
	defer e.lock.Unlock()
	ch := make(chan bool, 8)
	e.id++
	id := e.id
	e.retirementStartSubscription[id] = ch
	return ch, func() {
		e.lock.Lock()
		defer e.lock.Unlock()
		delete(e.retirementStartSubscription, id)
		close(ch)
	}
}

func (e *Events) AddRetirementDoneSubscription() (chan struct{}, func()) {
	e.lock.Lock()
	defer e.lock.Unlock()
	ch := make(chan struct{}, 8)
	e.id++
	id := e.id
	e.retirementDoneSubscription[id] = ch
	return ch, func() {
		e.lock.Lock()
		defer e.lock.Unlock()
		delete(e.retirementDoneSubscription, id)
		close(ch)
	}
}

func (e *Events) AddStateRetirementStartSubscription() (chan bool, func()) {
	e.lock.Lock()
	defer e.lock.Unlock()
	ch := make(chan bool, 8)
	e.id++
	id := e.id
	e.stateRetirementStartSubs[id] = ch
	return ch, func() {
		e.lock.Lock()
		defer e.lock.Unlock()
		delete(e.stateRetirementStartSubs, id)
		close(ch)
	}
}

func (e *Events) AddStateRetirementDoneSubscription() (chan struct{}, func()) {
	e.lock.Lock()
	defer e.lock.Unlock()
	ch := make(chan struct{}, 8)
	e.id++
	id := e.id
	e.stateRetirementDoneSubs[id] = ch
	return ch, func() {
		e.lock.Lock()
		defer e.lock.Unlock()
		delete(e.stateRetirementDoneSubs, id)
		close(ch)
	}
}

func (e *Events) AddLogsSubscription() (chan []*notifications.LogNotification, func()) {
	e.lock.Lock()
	defer e.lock.Unlock()
	ch := make(chan []*notifications.LogNotification, 8)
	e.id++
	id := e.id
	e.logsSubscriptions[id] = ch
	return ch, func() {
		e.lock.Lock()
		defer e.lock.Unlock()
		delete(e.logsSubscriptions, id)
		close(ch)
	}
}

func (e *Events) EmptyLogSubscription(empty bool) {
	e.lock.Lock()
	defer e.lock.Unlock()
	e.hasLogSubscriptions = !empty
}

func (e *Events) EmptyInProcessLogSubscription(empty bool) {
	e.lock.Lock()
	defer e.lock.Unlock()
	e.hasInProcessLogSubscriptions = !empty
}

func (e *Events) HasLogSubscriptions() bool {
	e.lock.RLock()
	defer e.lock.RUnlock()
	return e.hasLogSubscriptions || e.hasInProcessLogSubscriptions
}

func (e *Events) AddPendingLogsSubscription(s PendingLogsSubscription) {
	e.lock.Lock()
	defer e.lock.Unlock()
	e.pendingLogsSubscriptions[len(e.pendingLogsSubscriptions)] = s
}

func (e *Events) AddPendingBlockSubscription(s PendingBlockSubscription) {
	e.lock.Lock()
	defer e.lock.Unlock()
	e.pendingBlockSubscriptions[len(e.pendingBlockSubscriptions)] = s
}

func (e *Events) OnNewSnapshot() {
	e.lock.Lock()
	defer e.lock.Unlock()
	for _, ch := range e.newSnapshotSubscription {
		common.PrioritizedSend(ch, struct{}{})
	}
}

func (e *Events) OnNewHeader(newHeadersRlp [][]byte) {
	e.lock.Lock()
	defer e.lock.Unlock()
	for _, ch := range e.headerSubscriptions {
		common.PrioritizedSend(ch, newHeadersRlp)
	}
}

// AddOverlaySubscription subscribes to SharedDomains publications. The SD
// holds both the block overlay (table data) and domain state (accounts,
// storage, code). In-process consumers (RPC, builder) use this to read
// uncommitted data during background FCU commits.
func (e *Events) AddOverlaySubscription() (chan *execctx.SharedDomains, func()) {
	e.lock.Lock()
	defer e.lock.Unlock()
	ch := make(chan *execctx.SharedDomains, 2)
	e.id++
	id := e.id
	e.overlaySubscriptions[id] = ch
	return ch, func() {
		e.lock.Lock()
		defer e.lock.Unlock()
		delete(e.overlaySubscriptions, id)
		close(ch)
	}
}

// PublishOverlay sends the SharedDomains to all in-process subscribers.
// The SD is shared read-only; the background commit goroutine owns its lifecycle.
func (e *Events) PublishOverlay(sd *execctx.SharedDomains) {
	e.lock.Lock()
	defer e.lock.Unlock()
	seq := uint64(1)
	if prev := e.latestPub.Load(); prev != nil {
		seq = prev.seq + 1
	}
	e.latestPub.Store(&overlayPub{sd: sd, seq: seq})
	for _, ch := range e.overlaySubscriptions {
		common.PrioritizedSend(ch, sd)
	}
}

// LatestSD returns the most recently published SharedDomains, or nil.
func (e *Events) LatestSD() *execctx.SharedDomains {
	sd, _ := e.OverlaySnapshot()
	return sd
}

// OverlaySnapshot returns the published SharedDomains together with its
// publish sequence number as one coherent pair. Comparing the sequence around
// a tx open detects any publish landing in between — including a
// publish/unpublish cycle that leaves the SD pointer unchanged.
func (e *Events) OverlaySnapshot() (*execctx.SharedDomains, uint64) {
	p := e.latestPub.Load()
	if p == nil {
		return nil, 0
	}
	return p.sd, p.seq
}

func (e *Events) OnNewPendingLogs(logs types.Logs) {
	e.lock.Lock()
	defer e.lock.Unlock()
	for i, sub := range e.pendingLogsSubscriptions {
		if err := sub(logs); err != nil {
			delete(e.pendingLogsSubscriptions, i)
		}
	}
}

func (e *Events) OnLogs(logs []*notifications.LogNotification) {
	e.lock.Lock()
	defer e.lock.Unlock()
	for _, ch := range e.logsSubscriptions {
		common.PrioritizedSend(ch, logs)
	}
}

func (e *Events) OnReceipts(receipts []*notifications.ReceiptNotification) {
	e.lock.Lock()
	defer e.lock.Unlock()
	for _, ch := range e.receiptsSubscriptions {
		common.PrioritizedSend(ch, receipts)
	}
}

func (e *Events) OnRetirementStart(started bool) {
	e.lock.Lock()
	defer e.lock.Unlock()
	for _, ch := range e.retirementStartSubscription {
		common.PrioritizedSend(ch, started)
	}
}

func (e *Events) OnRetirementDone() {
	e.lock.Lock()
	defer e.lock.Unlock()
	for _, ch := range e.retirementDoneSubscription {
		common.PrioritizedSend(ch, struct{}{})
	}
}

func (e *Events) OnStateRetirementStart(started bool) {
	e.lock.Lock()
	defer e.lock.Unlock()
	for _, ch := range e.stateRetirementStartSubs {
		common.PrioritizedSend(ch, started)
	}
}

func (e *Events) OnStateRetirementDone() {
	e.lock.Lock()
	defer e.lock.Unlock()
	for _, ch := range e.stateRetirementDoneSubs {
		common.PrioritizedSend(ch, struct{}{})
	}
}

type Notifications struct {
	Events               *Events
	Accumulator          *Accumulator // StateAccumulator
	StateChangesConsumer StateChangeConsumer
	RecentReceipts       *RecentReceipts
	LastNewBlockSeen     atomic.Uint64 // This is used by eth_syncing as an heuristic to determine if the node is syncing or not.

	// Snapshot download progress. Nil means no download is in progress;
	// eth_syncing then reports block-based progress.
	snapDownload atomic.Pointer[snapDownloadState]

	syncStateLock sync.Mutex
	lastSyncState *remoteproto.SyncingReply

	// Pinned by the first publish. Nil until then: the RPC path serves replies
	// before the stage loop starts a session, and a zero pin would report
	// progress from genesis.
	startingBlock atomic.Pointer[uint64]
}

func (n *Notifications) NewLastBlockSeen(blockNum uint64) {
	n.LastNewBlockSeen.Store(blockNum)
}

// snapDownloadState is published as a whole: the byte total is recomputed by
// the downloader every cycle and grows as torrent metadata arrives, so mixing
// fields from two samples can report more progress than was downloaded.
type snapDownloadState struct {
	phase       snapDownloadPhase
	done, total uint64
	targetBlock uint64 // highest block covered by the snapshots being downloaded
	commitBlock uint64 // block where execution resumes once the download is done
}

type snapDownloadPhase uint8

const (
	snapDownloading snapDownloadPhase = iota
	snapHandoff
)

// SetSnapshotDownloading records an in-flight snapshot-download sample in bytes
// so eth_syncing can report it as block-based progress.
func (n *Notifications) SetSnapshotDownloading(done, total, targetBlock uint64) {
	n.snapDownload.Store(&snapDownloadState{done: done, total: total, targetBlock: targetBlock})
}

// SetSnapshotDownloadHandoff pins progress at the block where execution
// resumes, bridging the window between a finished download and the first
// committed execution progress.
func (n *Notifications) SetSnapshotDownloadHandoff(commitBlock uint64) {
	n.snapDownload.Store(&snapDownloadState{phase: snapHandoff, commitBlock: commitBlock})
}

// ClearSnapshotDownload drops the download state, so eth_syncing goes back to
// reporting block-based progress.
func (n *Notifications) ClearSnapshotDownload() {
	n.snapDownload.Store(nil)
}

// ClearSnapshotDownloadPin ends the handoff, reporting whether it dropped one.
// It is the only owner of that end: readers stop reporting the pin once they see
// execution at the commitment block, but must not drop it, since the tx they read
// can be ahead of the committed view. An in-flight sample is kept: after a failed
// download it is the last honest progress the node can report.
func (n *Notifications) ClearSnapshotDownloadPin() bool {
	s := n.snapDownload.Load()
	if s == nil || s.phase != snapHandoff {
		return false
	}
	return n.snapDownload.CompareAndSwap(s, nil)
}

// A subscriber that joins later starts from an incomplete batch, so execution
// may skip recording state changes while nobody subscribes.
func (n *Notifications) HasStateChangeSubscribers() bool {
	return n != nil && n.StateChangesConsumer != nil && n.StateChangesConsumer.HasStateChangeSubscribers()
}

func (n *Notifications) ForForkValidation() *Notifications {
	return NewNotifications(n.StateChangesConsumer)
}

func NewNotifications(stateChangesConsumer StateChangeConsumer) *Notifications {
	return &Notifications{
		Events:               NewEvents(),
		Accumulator:          NewAccumulator(),
		RecentReceipts:       NewRecentReceipts(notifications.MaxNotifiedBlocks),
		StateChangesConsumer: stateChangesConsumer,
	}
}
