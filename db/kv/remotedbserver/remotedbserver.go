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

package remotedbserver

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
)

// MaxTxTTL - kv interface provide high-consistancy guaranties: Serializable Isolations Level https://en.wikipedia.org/wiki/Isolation_(database_systems)
// But it comes with cost: DB will start grow if run too long read transactions (hours)
// We decided limit TTL of transaction to `MaxTxTTL`
//
// It means you sill have `Serializable` if tx living < `MaxTxTTL`
// You start have Read Committed Level if tx living > `MaxTxTTL`
//
// It's done by `renew` method: after `renew` call reader will see all changes committed after last `renew` call.
//
// Erigon has much Historical data - which is immutable: reading of historical data for hours still gives you consistent data.
const MaxTxTTL = 60 * time.Second

// KvServiceAPIVersion - use it to track changes in API
// 1.1.0 - added pending transactions, add methods eth_getRawTransactionByHash, eth_retRawTransactionByBlockHashAndIndex, eth_retRawTransactionByBlockNumberAndIndex| Yes     |                                            |
// 1.2.0 - Added separated services for mining and txpool methods
// 2.0.0 - Rename all buckets
// 3.0.0 - ??
// 4.0.0 - Server send tx.ViewID() after open tx
// 5.0 - BlockTransaction table now has canonical ids (txs of non-canonical blocks moving to NonCanonicalTransaction table)
// 5.1.0 - Added blockGasLimit to the StateChangeBatch
// 6.0.0 - Blocks now have system-txs - in the begin/end of block
// 6.1.0 - Add methods Range, IndexRange, HistorySeek, HistoryRange
// 6.2.0 - Add HistoryFiles to reply of Snapshots() method
// 7.1.0 - Add maximum-step and branch-cache options to GetLatest
// 7.2.0 - Add MaxPrunableStepsBacklog
// 7.3.0 - Remove HasPrefix from the remote KV service
// 7.3.1 - Include pinned history-file generations in transaction replies
// 7.3.2 - Add IndexJoin
// 7.4.0 - Include block slots and completeness in state-change notifications
// 7.5.0 - kv.TxLookup is keyed by ^(blockNum/1000) + txnHash
var KvServiceAPIVersion = &typesproto.VersionReply{Major: 7, Minor: 5, Patch: 0}

type KvServer struct {
	remoteproto.UnimplementedKVServer // must be embedded to have forward compatible implementations.

	kv                   kv.TemporalRoDB
	stateChangeStreams   *StateChangePubSub
	stateChangesSnapshot func(context.Context) (*remoteproto.StateChangeBatch, error)
	blockSnapshots       Snapshots
	historySnapshots     Snapshots
	ctx                  context.Context

	// v3 fields
	txIdGen    atomic.Uint64
	txsMapLock *sync.RWMutex
	txs        map[uint64]*threadSafeTx

	trace     bool
	rangeStep int // make sure `s.with` has limited time
	logger    log.Logger
}

type threadSafeTx struct {
	kv.TemporalTx
	sync.Mutex
}

//go:generate mockgen -typed=true -destination=./snapshots_mock.go -package=remotedbserver . Snapshots
type Snapshots interface {
	Files() []string
}

func NewKvServer(ctx context.Context, db kv.TemporalRoDB, snapshots Snapshots, historySnapshots Snapshots, logger log.Logger) *KvServer {
	return &KvServer{
		trace:              false,
		rangeStep:          1024,
		kv:                 db,
		stateChangeStreams: newStateChangeStreams(),
		ctx:                ctx,
		blockSnapshots:     snapshots,
		historySnapshots:   historySnapshots,
		txs:                map[uint64]*threadSafeTx{},
		txsMapLock:         &sync.RWMutex{},
		logger:             logger,
	}
}

// Version returns the service-side interface version number
func (s *KvServer) Version(context.Context, *emptypb.Empty) (*typesproto.VersionReply, error) {
	dbSchemaVersion := &kv.DBSchemaVersion
	if KvServiceAPIVersion.Major > dbSchemaVersion.Major {
		return KvServiceAPIVersion, nil
	}
	if dbSchemaVersion.Major > KvServiceAPIVersion.Major {
		return dbSchemaVersion, nil
	}
	if KvServiceAPIVersion.Minor > dbSchemaVersion.Minor {
		return KvServiceAPIVersion, nil
	}
	if dbSchemaVersion.Minor > KvServiceAPIVersion.Minor {
		return dbSchemaVersion, nil
	}
	return dbSchemaVersion, nil
}

func (s *KvServer) begin(ctx context.Context) (id uint64, err error) {
	if s.trace {
		s.logger.Info(fmt.Sprintf("[kv_server] begin %d %s\n", id, dbg.Stack()))
	}
	tx, errBegin := s.kv.BeginTemporalRo(ctx) //nolint:gocritic // tx is stored in s.txs and rolled back by rollback(); defer would close it prematurely
	if errBegin != nil {
		return 0, errBegin
	}
	id = s.txIdGen.Add(1)
	s.txsMapLock.Lock()
	defer s.txsMapLock.Unlock()
	s.txs[id] = &threadSafeTx{TemporalTx: tx}
	return id, nil
}

// renew - rollback and begin tx without changing it's `id`
func (s *KvServer) renew(ctx context.Context, id uint64) (err error) {
	if s.trace {
		s.logger.Info(fmt.Sprintf("[kv_server] renew %d %s\n", id, dbg.Stack()[:2]))
	}
	tx, ok := s.lookupTx(id)
	if ok {
		tx.Lock()
		defer tx.Unlock()
		tx.Rollback()
	}
	newTx, errBegin := s.kv.BeginTemporalRo(ctx) //nolint:gocritic // tx is stored in s.txs and rolled back by rollback(); defer would close it prematurely
	if errBegin != nil {
		return fmt.Errorf("kvserver: %w", errBegin)
	}
	if ok {
		tx.TemporalTx = newTx
		return nil
	}
	s.txsMapLock.Lock()
	defer s.txsMapLock.Unlock()
	s.txs[id] = &threadSafeTx{TemporalTx: newTx}
	return nil
}

func (s *KvServer) rollback(id uint64) {
	if s.trace {
		s.logger.Info(fmt.Sprintf("[kv_server] rollback %d %s\n", id, dbg.Stack()[:2]))
	}
	tx, ok := s.takeTx(id)
	if ok {
		tx.Lock()
		defer tx.Unlock()
		tx.Rollback() //nolint
	}
}

func (s *KvServer) lookupTx(id uint64) (*threadSafeTx, bool) {
	s.txsMapLock.RLock()
	defer s.txsMapLock.RUnlock()
	tx, ok := s.txs[id]
	return tx, ok
}

func (s *KvServer) takeTx(id uint64) (*threadSafeTx, bool) {
	s.txsMapLock.Lock()
	defer s.txsMapLock.Unlock()
	tx, ok := s.txs[id]
	delete(s.txs, id)
	return tx, ok
}

// with - provides exclusive access to `tx` object. Use it if you need open Cursor or run another method of `tx` object.
// it's ok to use same `kv.RoTx` from different goroutines, but such use must be guarded by `with` method.
//
//	!Important: client may open multiple Cursors and multiple Streams on same `tx` in same time
//	it means server must do limited amount of work inside `with` method (periodically release `tx` for other streams)
//	long-living server-side streams must read limited-portion of data inside `with`, send this portion to
//	client, portion of data it to client, then read next portion in another `with` call.
//	It will allow cooperative access to `tx` object
func (s *KvServer) with(id uint64, f func(kv.TemporalTx) error) error {
	tx, ok := s.lookupTx(id)
	if !ok {
		return fmt.Errorf("txn %d already rollback", id)
	}

	if s.trace {
		s.logger.Info(fmt.Sprintf("[kv_server] with %d try lock %s\n", id, dbg.Stack()[:2]))
	}
	tx.Lock()
	if s.trace {
		s.logger.Info(fmt.Sprintf("[kv_server] with %d can lock %s\n", id, dbg.Stack()[:2]))
	}
	defer func() {
		tx.Unlock()
		if s.trace {
			s.logger.Info(fmt.Sprintf("[kv_server] with %d unlock %s\n", id, dbg.Stack()[:2]))
		}
	}()
	return f(tx.TemporalTx)
}

type txViewStream struct {
	remoteproto.KV_TxServer
	viewID                 uint64
	historyFilesGeneration *uint64
}

func (s *txViewStream) setView(tx kv.TemporalTx) {
	s.viewID = tx.ViewID()
	s.historyFilesGeneration = nil
	if files, ok := tx.Debug().(interface{ HistoryFilesGeneration() uint64 }); ok {
		s.historyFilesGeneration = new(files.HistoryFilesGeneration())
	}
}

func (s *txViewStream) Send(pair *remoteproto.Pair) error {
	pair.ViewId = s.viewID
	pair.HistoryFilesGeneration = s.historyFilesGeneration
	return s.KV_TxServer.Send(pair)
}

func (s *KvServer) Tx(stream remoteproto.KV_TxServer) error {
	viewStream := &txViewStream{KV_TxServer: stream}
	stream = viewStream
	id, errBegin := s.begin(stream.Context())
	if errBegin != nil {
		return fmt.Errorf("server-side error: %w", errBegin)
	}
	defer s.rollback(id)

	if err := s.with(id, func(tx kv.TemporalTx) error {
		viewStream.setView(tx)
		return nil
	}); err != nil {
		return fmt.Errorf("kvserver: %w", err)
	}
	if err := stream.Send(&remoteproto.Pair{TxId: id}); err != nil {
		return fmt.Errorf("server-side error: %w", err)
	}

	var CursorID uint32
	cursors := map[uint32]*cursorInfo{}

	txTicker := time.NewTicker(MaxTxTTL)
	defer txTicker.Stop()

	// send all items to client, if k==nil - still send it to client and break loop
	for {
		in, recvErr := stream.Recv()
		if recvErr != nil {
			if errors.Is(recvErr, io.EOF) { // termination
				return nil
			}
			return fmt.Errorf("server-side error: %w", recvErr)
		}

		// TODO: protect against client - which doesn't send any requests
		select {
		default:
		case <-txTicker.C:
			for _, c := range cursors { // save positions of cursor, will restore after Tx reopening
				if err := c.save(); err != nil {
					return fmt.Errorf("kvserver: %w", err)
				}
			}

			if err := s.renew(stream.Context(), id); err != nil {
				return err
			}
			if err := s.with(id, func(tx kv.TemporalTx) error {
				viewStream.setView(tx)
				for _, c := range cursors { // restore all cursors position
					if err := c.restore(tx); err != nil {
						return fmt.Errorf("server-side error: %w", err)
					}
				}
				return nil
			}); err != nil {
				return err
			}
		}

		var c *cursorInfo
		if in.BucketName == "" {
			var ok bool
			c, ok = cursors[in.Cursor]
			if !ok {
				return fmt.Errorf("server-side error: unknown Cursor=%d, Op=%s", in.Cursor, in.Op)
			}
		}
		switch in.Op {
		case remoteproto.Op_OPEN:
			CursorID++
			var opened kv.Cursor
			if err := s.with(id, func(tx kv.TemporalTx) error {
				var err error
				opened, err = tx.Cursor(in.BucketName) //nolint:gocritic
				if err != nil {
					return err
				}
				return nil
			}); err != nil {
				return fmt.Errorf("kvserver: %w", err)
			}
			cursors[CursorID] = &cursorInfo{
				bucket: in.BucketName,
				c:      opened,
			}
			if err := stream.Send(&remoteproto.Pair{CursorId: CursorID}); err != nil {
				return fmt.Errorf("kvserver: %w", err)
			}
			continue
		case remoteproto.Op_OPEN_DUP_SORT:
			CursorID++
			var opened kv.Cursor
			if err := s.with(id, func(tx kv.TemporalTx) error {
				var err error
				opened, err = tx.CursorDupSort(in.BucketName) //nolint:gocritic
				if err != nil {
					return err
				}
				return nil
			}); err != nil {
				return fmt.Errorf("kvserver: %w", err)
			}
			cursors[CursorID] = &cursorInfo{
				bucket: in.BucketName,
				c:      opened,
			}
			if err := stream.Send(&remoteproto.Pair{CursorId: CursorID}); err != nil {
				return fmt.Errorf("kvserver: %w", err)
			}
			continue
		case remoteproto.Op_CLOSE:
			cInfo, ok := cursors[in.Cursor]
			if !ok {
				return fmt.Errorf("server-side error: unknown Cursor=%d, Op=%s", in.Cursor, in.Op)
			}
			cInfo.c.Close()
			delete(cursors, in.Cursor)
			if err := stream.Send(&remoteproto.Pair{}); err != nil {
				return fmt.Errorf("server-side error: %w", err)
			}
			continue
		default:
		}

		if err := handleOp(c, stream, in); err != nil {
			return fmt.Errorf("server-side error: %w", err)
		}
	}
}

type cursorInfo struct {
	bucket   string
	c        kv.Cursor
	k, v     []byte // fields to save current position of cursor - used when Tx reopen
	seekPast []byte
	gone     bool
}

func (ci *cursorInfo) save() error {
	if ci.seekPast != nil {
		ci.k, ci.v, ci.seekPast, ci.gone = ci.seekPast, nil, nil, true
	}
	if ci.gone {
		return nil
	}
	k, v, err := ci.c.Current()
	ci.k, ci.v = bytes.Clone(k), bytes.Clone(v)
	return err
}

func (ci *cursorInfo) restore(tx kv.TemporalTx) error {
	c, err := tx.Cursor(ci.bucket) //nolint:gocritic
	if err != nil {
		return err
	}
	ci.c = c
	if ci.gone || ci.k == nil {
		return nil
	}
	k, v, err := seekPosition(c, ci.k, ci.v)
	_, dupSort := c.(kv.CursorDupSort)
	ci.gone = !bytes.Equal(k, ci.k) || dupSort && !bytes.Equal(v, ci.v)
	return err
}

func seekPosition(c kv.Cursor, k, v []byte) ([]byte, []byte, error) {
	foundK, foundV, err := c.Seek(k)
	dup, ok := c.(kv.CursorDupSort)
	if err != nil || !ok || len(v) == 0 || !bytes.Equal(foundK, k) {
		return foundK, foundV, err
	}
	dupV, err := dup.SeekBothRange(k, v)
	if err != nil || dupV != nil {
		return foundK, dupV, err
	}
	if _, _, err := c.Seek(k); err != nil {
		return nil, nil, err
	}
	return dup.NextNoDup()
}

func handleOp(ci *cursorInfo, stream remoteproto.KV_TxServer, in *remoteproto.Cursor) error {
	var k, v []byte
	var err error
	switch in.Op {
	case remoteproto.Op_FIRST, remoteproto.Op_LAST, remoteproto.Op_SEEK, remoteproto.Op_SEEK_EXACT,
		remoteproto.Op_SEEK_BOTH, remoteproto.Op_SEEK_BOTH_EXACT:
		ci.gone = false
	}
	if ci.gone {
		k, v, err = ci.applyFromGone(in)
	} else {
		k, v, err = cursorOp(ci.c, in)
	}
	if in.Op != remoteproto.Op_CURRENT && in.Op != remoteproto.Op_PREV_DUP {
		ci.seekPast = nil
	}
	if in.Op == remoteproto.Op_SEEK && k == nil {
		ci.seekPast = bytes.Clone(in.K)
	}
	if err != nil {
		return err
	}

	if err := stream.Send(&remoteproto.Pair{K: k, V: v}); err != nil {
		return err
	}

	return nil
}

func (ci *cursorInfo) applyFromGone(in *remoteproto.Cursor) (k, v []byte, err error) {
	nextK, nextV, err := seekPosition(ci.c, ci.k, ci.v)
	if err != nil {
		return nil, nil, err
	}
	sameKey := nextK != nil && bytes.Equal(nextK, ci.k)
	switch in.Op {
	case remoteproto.Op_CURRENT:
		if nextK == nil {
			return ci.c.Last()
		}
		k, v = nextK, nextV
	case remoteproto.Op_NEXT:
		k, v = nextK, nextV
	case remoteproto.Op_NEXT_DUP:
		if sameKey {
			k, v = nextK, nextV
		}
	case remoteproto.Op_NEXT_NO_DUP:
		if sameKey {
			k, v, err = ci.c.(kv.CursorDupSort).NextNoDup()
		} else {
			k, v = nextK, nextV
		}
	case remoteproto.Op_PREV, remoteproto.Op_PREV_DUP, remoteproto.Op_PREV_NO_DUP:
		if nextK == nil {
			k, v, err = ci.c.Last()
		} else {
			k, v, err = ci.c.Prev()
		}
		sameKey = k != nil && bytes.Equal(k, ci.k)
		if in.Op == remoteproto.Op_PREV_DUP && !sameKey {
			k, v = nil, nil
		}
		if in.Op == remoteproto.Op_PREV_NO_DUP && sameKey && err == nil {
			k, v, err = ci.c.(kv.CursorDupSort).PrevNoDup()
		}
	default:
		k, v, err = cursorOp(ci.c, in)
	}
	ci.gone = k == nil && v == nil
	return k, v, err
}

func cursorOp(c kv.Cursor, in *remoteproto.Cursor) (k, v []byte, err error) {
	switch in.Op {
	case remoteproto.Op_FIRST:
		k, v, err = c.First()
	case remoteproto.Op_FIRST_DUP:
		v, err = c.(kv.CursorDupSort).FirstDup()
	case remoteproto.Op_SEEK:
		k, v, err = c.Seek(in.K)
	case remoteproto.Op_SEEK_BOTH:
		v, err = c.(kv.CursorDupSort).SeekBothRange(in.K, in.V)
	case remoteproto.Op_CURRENT:
		k, v, err = c.Current()
	case remoteproto.Op_LAST:
		k, v, err = c.Last()
	case remoteproto.Op_LAST_DUP:
		v, err = c.(kv.CursorDupSort).LastDup()
	case remoteproto.Op_NEXT:
		k, v, err = c.Next()
	case remoteproto.Op_NEXT_DUP:
		k, v, err = c.(kv.CursorDupSort).NextDup()
	case remoteproto.Op_NEXT_NO_DUP:
		k, v, err = c.(kv.CursorDupSort).NextNoDup()
	case remoteproto.Op_PREV:
		k, v, err = c.Prev()
	case remoteproto.Op_PREV_DUP:
		k, v, err = c.(kv.CursorDupSort).PrevDup()
	case remoteproto.Op_PREV_NO_DUP:
		k, v, err = c.(kv.CursorDupSort).PrevNoDup()
	case remoteproto.Op_SEEK_EXACT:
		k, v, err = c.SeekExact(in.K)
	case remoteproto.Op_SEEK_BOTH_EXACT:
		k, v, err = c.(kv.CursorDupSort).SeekBothExact(in.K, in.V)
	default:
		return nil, nil, fmt.Errorf("unknown operation: %s", in.Op)
	}
	return k, v, err
}

// SubscriptionReadyNotifier is an optional interface that KV_StateChangesServer
// implementations can satisfy to be notified when their pub/sub subscription
// is fully registered. This eliminates the timing hole between starting the
// server goroutine and the subscription becoming active.
type SubscriptionReadyNotifier interface {
	NotifySubscribed()
}

func (s *KvServer) StateChanges(_ *remoteproto.StateChangeRequest, server remoteproto.KV_StateChangesServer) error {
	var ch chan stateChangeEvent
	var remove func()
	for {
		if err := server.Context().Err(); err != nil {
			return err
		}
		snapshotSequence := s.stateChangeStreams.Sequence()
		var reset *remoteproto.StateChangeBatch
		if s.stateChangesSnapshot != nil {
			var err error
			reset, err = s.stateChangesSnapshot(server.Context())
			if err != nil {
				return err
			}
		}
		var retry bool
		ch, remove, retry = s.stateChangeStreams.Sub(reset, snapshotSequence)
		if !retry {
			break
		}
	}
	defer remove()
	var lastSequence uint64
	first := true
	if n, ok := server.(SubscriptionReadyNotifier); ok {
		n.NotifySubscribed()
	}
	for {
		select {
		case event := <-ch:
			reply := event.batch
			// A new subscription or a queue gap may leave earlier changes unseen.
			// Batches are shared, so mark only this subscriber's response incomplete.
			if !reply.StateChangesIncomplete && (first || event.sequence != lastSequence+1) {
				reply = proto.Clone(reply).(*remoteproto.StateChangeBatch)
				reply.StateChangesIncomplete = true
			}
			lastSequence = event.sequence
			first = false
			if err := server.Send(reply); err != nil {
				return err
			}
		case <-s.ctx.Done():
			return nil
		case <-server.Context().Done():
			return nil
		}
	}
}

// SetStateChangesSnapshot installs the committed-head reader before serving subscriptions.
func (s *KvServer) SetStateChangesSnapshot(snapshot func(context.Context) (*remoteproto.StateChangeBatch, error)) {
	s.stateChangesSnapshot = snapshot
}

func (s *KvServer) SendStateChanges(_ context.Context, sc *remoteproto.StateChangeBatch) {
	s.stateChangeStreams.Pub(sc)
}

func (s *KvServer) HasStateChangeSubscribers() bool {
	return s.stateChangeStreams.Len() > 0
}

func (s *KvServer) Snapshots(_ context.Context, _ *remoteproto.SnapshotsRequest) (reply *remoteproto.SnapshotsReply, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("%v, %s", rec, dbg.Stack())
		}
	}()
	if s.blockSnapshots == nil || reflect.ValueOf(s.blockSnapshots).IsNil() { // nolint
		return &remoteproto.SnapshotsReply{BlocksFiles: []string{}, HistoryFiles: []string{}}, nil
	}

	blockFiles := s.blockSnapshots.Files()

	reply = &remoteproto.SnapshotsReply{BlocksFiles: blockFiles}
	if s.historySnapshots != nil && !reflect.ValueOf(s.historySnapshots).IsNil() { // nolint
		reply.HistoryFiles = s.historySnapshots.Files()
	}

	return reply, nil
}

func (s *KvServer) MaxPrunableStepsBacklog(context.Context, *emptypb.Empty) (*remoteproto.MaxPrunableStepsBacklogReply, error) {
	if s.kv == nil {
		return nil, errors.New("temporal db is not configured")
	}
	return &remoteproto.MaxPrunableStepsBacklogReply{Steps: s.kv.MaxPrunableStepsBacklog()}, nil
}

func (s *KvServer) Sequence(_ context.Context, req *remoteproto.SequenceReq) (reply *remoteproto.SequenceReply, _ error) {
	reply = &remoteproto.SequenceReply{}
	if err := s.with(req.TxId, func(tx kv.TemporalTx) error {
		var err error
		reply.Value, err = tx.ReadSequence(req.Table)
		return err
	}); err != nil {
		return nil, err
	}
	return reply, nil
}

// Sequence numbers detect queue drops; block heights and state versions can repeat.
type stateChangeEvent struct {
	sequence uint64
	batch    *remoteproto.StateChangeBatch
}

type StateChangePubSub struct {
	chans    map[uint]chan stateChangeEvent
	id       uint
	sequence uint64
	reset    stateChangeEvent
	mu       sync.RWMutex
}

func newStateChangeStreams() *StateChangePubSub {
	return &StateChangePubSub{}
}

func (s *StateChangePubSub) Sequence() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sequence
}

func (s *StateChangePubSub) Sub(reset *remoteproto.StateChangeBatch, snapshotSequence uint64) (ch chan stateChangeEvent, remove func(), retry bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	published := s.reset.batch
	// Finality can change without advancing the state version. If a publication
	// races a snapshot read at the same version, read a fresh committed snapshot
	// before choosing the subscription reset.
	if reset != nil && published != nil && published.StateVersionId == reset.StateVersionId && s.reset.sequence > snapshotSequence {
		return nil, nil, true
	}
	if s.chans == nil {
		s.chans = make(map[uint]chan stateChangeEvent)
	}
	s.id++
	id := s.id
	ch = make(chan stateChangeEvent, 8)
	if published != nil && (reset == nil || published.StateVersionId > reset.StateVersionId) {
		reset = published
	}
	if reset != nil {
		ch <- stateChangeEvent{sequence: s.sequence, batch: reset}
	}
	s.chans[id] = ch
	return ch, func() { s.remove(id) }, false
}

func (s *StateChangePubSub) Pub(reply *remoteproto.StateChangeBatch) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sequence++
	if len(reply.ChangeBatch) > 0 {
		head := reply.ChangeBatch[len(reply.ChangeBatch)-1]
		// Retain only head metadata: replaying old deltas could restore orphaned
		// transactions or overwrite state that has already been committed.
		reset := &remoteproto.StateChangeBatch{
			StateVersionId:         reply.StateVersionId,
			StateChangesIncomplete: true,
			PendingBlockBaseFee:    reply.PendingBlockBaseFee,
			PendingBlobFeePerGas:   reply.PendingBlobFeePerGas,
			BlockGasLimit:          reply.BlockGasLimit,
			FinalizedBlock:         reply.FinalizedBlock,
			ChangeBatch: []*remoteproto.StateChange{{
				BlockHeight: head.BlockHeight,
				BlockHash:   head.BlockHash,
				BlockTime:   head.BlockTime,
				SlotNumber:  head.SlotNumber,
			}},
		}
		s.reset = stateChangeEvent{sequence: s.sequence, batch: reset}
	}
	event := stateChangeEvent{sequence: s.sequence, batch: reply}
	for _, ch := range s.chans {
		common.PrioritizedSend(ch, event)
	}
}

func (s *StateChangePubSub) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.chans)
}

func (s *StateChangePubSub) remove(id uint) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch, ok := s.chans[id]
	if !ok { // double-unsubscribe support
		return
	}
	close(ch)
	delete(s.chans, id)
}

//
// Temporal methods
//

func (s *KvServer) GetLatest(_ context.Context, req *remoteproto.GetLatestReq) (reply *remoteproto.GetLatestReply, _ error) {
	domainName, err := kv.String2Domain(req.Table)
	if err != nil {
		return nil, err
	}
	reply = &remoteproto.GetLatestReply{}
	if err := s.with(req.TxId, func(tx kv.TemporalTx) error {
		var err error
		if req.Latest {
			opts := kv.GetLatestOptions{}
			if req.MaxStep != nil {
				opts = opts.WithMaxStep(kv.Step(req.GetMaxStep()))
			}
			if req.BranchCache {
				opts = opts.WithBranchCache()
			}
			reply.V, _, err = tx.GetLatest(domainName, req.K, opts)
			if err != nil {
				return err
			}
		} else {
			reply.V, reply.Ok, err = tx.GetAsOf(domainName, req.K, req.Ts)
			if err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return reply, nil
}

func (s *KvServer) HistorySeek(_ context.Context, req *remoteproto.HistorySeekReq) (reply *remoteproto.HistorySeekReply, err error) {
	reply = &remoteproto.HistorySeekReply{}
	if err := s.with(req.TxId, func(tx kv.TemporalTx) error {
		domain, err := kv.String2Domain(req.Table)
		if err != nil {
			return err
		}
		reply.V, reply.Ok, err = tx.HistorySeek(domain, req.K, req.Ts)
		if err != nil {
			return err
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return reply, nil
}

const PageSizeLimit = 4 * 4096

func (s *KvServer) IndexRange(_ context.Context, req *remoteproto.IndexRangeReq) (*remoteproto.IndexRangeReply, error) {
	reply := &remoteproto.IndexRangeReply{}
	from, limit := int(req.FromTs), int(req.Limit)
	if req.PageToken != "" {
		var pagination remoteproto.IndexPagination
		if err := unmarshalPagination(req.PageToken, &pagination); err != nil {
			return nil, err
		}
		from, limit = int(pagination.NextTimeStamp), int(pagination.Limit)
	}
	if req.PageSize <= 0 || req.PageSize > PageSizeLimit {
		req.PageSize = PageSizeLimit
	}

	if err := s.with(req.TxId, func(tx kv.TemporalTx) error {
		ii, err := kv.String2InvertedIdx(req.Table)
		if err != nil {
			return err
		}
		it, err := tx.IndexRange(ii, req.K, from, int(req.ToTs), order.By(req.OrderAscend), limit)
		if err != nil {
			return err
		}
		defer it.Close()
		for it.HasNext() {
			v, err := it.Next()
			if err != nil {
				return err
			}
			reply.Timestamps = append(reply.Timestamps, v)
			limit--

			if len(reply.Timestamps) == int(req.PageSize) && it.HasNext() {
				next, err := it.Next()
				if err != nil {
					return err
				}
				reply.NextPageToken, err = marshalPagination(&remoteproto.IndexPagination{NextTimeStamp: int64(next), Limit: int64(limit)})
				if err != nil {
					return err
				}
				break
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return reply, nil
}

func (s *KvServer) IndexJoin(ctx context.Context, req *remoteproto.IndexJoinReq) (*remoteproto.IndexRangeReply, error) {
	q := kv.IndexQuery{Clauses: make([][]kv.IndexKey, len(req.Clauses)), FromTs: int(req.FromTs), ToTs: int(req.ToTs), Asc: order.By(req.OrderAscend)}
	for i, clause := range req.Clauses {
		q.Clauses[i] = make([]kv.IndexKey, len(clause.Keys))
		for j, k := range clause.Keys {
			ii, err := kv.String2InvertedIdx(k.Table)
			if err != nil {
				return nil, err
			}
			q.Clauses[i][j] = kv.IndexKey{Idx: ii, Key: k.K}
		}
	}
	if req.PageToken != "" {
		var pagination remoteproto.IndexPagination
		if err := unmarshalPagination(req.PageToken, &pagination); err != nil {
			return nil, err
		}
		q.FromTs = int(pagination.NextTimeStamp)
	}
	if req.PageSize <= 0 || req.PageSize > PageSizeLimit {
		req.PageSize = PageSizeLimit
	}

	reply := &remoteproto.IndexRangeReply{}
	if err := s.with(req.TxId, func(tx kv.TemporalTx) error {
		it, err := kv.JoinIndexRanges(q, func(name kv.InvertedIdx, k []byte, fromTs, toTs int, asc order.By, limit int) (stream.U64, error) {
			it, err := tx.IndexRange(name, k, fromTs, toTs, asc, limit)
			return &ctxU64{U64: it, ctx: ctx}, err
		})
		if err != nil {
			return err
		}
		defer it.Close()
		for it.HasNext() {
			v, err := it.Next()
			if err != nil {
				return err
			}
			if len(reply.Timestamps) == int(req.PageSize) {
				reply.NextPageToken, err = marshalPagination(&remoteproto.IndexPagination{NextTimeStamp: int64(v)})
				return err
			}
			reply.Timestamps = append(reply.Timestamps, v)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return reply, nil
}

// ctxU64 stops a stream once ctx is done: a join can scan far more entries than it returns.
type ctxU64 struct {
	stream.U64
	ctx context.Context
}

func (it *ctxU64) Next() (uint64, error) {
	if err := it.ctx.Err(); err != nil {
		return 0, err
	}
	return it.U64.Next()
}

func (it *ctxU64) CanSeek() bool {
	s, ok := it.U64.(stream.Seeker[uint64])
	return ok && s.CanSeek()
}

func (it *ctxU64) Seek(v uint64) error {
	if err := it.ctx.Err(); err != nil {
		return err
	}
	return it.U64.(stream.Seeker[uint64]).Seek(v)
}

func (s *KvServer) HistoryRange(_ context.Context, req *remoteproto.HistoryRangeReq) (*remoteproto.Pairs, error) {
	reply := &remoteproto.Pairs{}
	fromTs, limit := int(req.FromTs), int(req.Limit)
	if err := s.with(req.TxId, func(tx kv.TemporalTx) error {
		domain, err := kv.String2Domain(req.Table)
		if err != nil {
			return err
		}
		it, err := tx.HistoryRange(domain, fromTs, int(req.ToTs), order.By(req.OrderAscend), limit)
		if err != nil {
			return err
		}
		defer it.Close()
		for it.HasNext() {
			k, v, err := it.Next()
			if err != nil {
				return err
			}
			key := bytes.Clone(k)
			value := bytes.Clone(v)
			reply.Keys = append(reply.Keys, key)
			reply.Values = append(reply.Values, value)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return reply, nil
}

func (s *KvServer) RangeAsOf(_ context.Context, req *remoteproto.RangeAsOfReq) (*remoteproto.Pairs, error) {
	domainName, err := kv.String2Domain(req.Table)
	if err != nil {
		return nil, err
	}
	reply := &remoteproto.Pairs{}
	fromKey, toKey, limit := req.FromKey, req.ToKey, int(req.Limit)
	if req.PageToken != "" {
		var pagination remoteproto.PairsPagination
		if err := unmarshalPagination(req.PageToken, &pagination); err != nil {
			return nil, err
		}
		fromKey, limit = pagination.NextKey, int(pagination.Limit)
	}
	if req.PageSize <= 0 || req.PageSize > PageSizeLimit {
		req.PageSize = PageSizeLimit
	}

	if err := s.with(req.TxId, func(tx kv.TemporalTx) error {
		it, err := tx.RangeAsOf(domainName, fromKey, toKey, req.Ts, order.By(req.OrderAscend), limit)
		if err != nil {
			return err
		}
		defer it.Close()
		for it.HasNext() {
			k, v, err := it.Next()
			if err != nil {
				return err
			}
			key := bytes.Clone(k)
			value := bytes.Clone(v)
			reply.Keys = append(reply.Keys, key)
			reply.Values = append(reply.Values, value)
			limit--

			if len(reply.Keys) == int(req.PageSize) && it.HasNext() {
				nextK, _, err := it.Next()
				if err != nil {
					return err
				}
				reply.NextPageToken, err = marshalPagination(&remoteproto.PairsPagination{NextKey: nextK, Limit: int64(limit)})
				if err != nil {
					return err
				}
				break
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return reply, nil
}

func (s *KvServer) Range(_ context.Context, req *remoteproto.RangeReq) (*remoteproto.Pairs, error) {
	reply := &remoteproto.Pairs{}
	if err := s.with(req.TxId, func(tx kv.TemporalTx) error {
		it, err := tx.Range(req.Table, req.FromPrefix, req.ToPrefix, order.FromBool(req.OrderAscend), int(req.Limit))
		if err != nil {
			return err
		}
		defer it.Close()
		for it.HasNext() {
			k, v, err := it.Next()
			if err != nil {
				return err
			}
			reply.Keys = append(reply.Keys, bytes.Clone(k))
			reply.Values = append(reply.Values, bytes.Clone(v))
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return reply, nil
}

func (s *KvServer) HistoryStartFrom(_ context.Context, req *remoteproto.HistoryStartFromReq) (reply *remoteproto.HistoryStartFromReply, err error) {
	reply = &remoteproto.HistoryStartFromReply{}
	if err := s.with(req.TxId, func(tx kv.TemporalTx) error {
		var err error
		reply.StartFrom, err = tx.Debug().HistoryStartFrom(kv.Domain(req.Domain))
		return err
	}); err != nil {
		return nil, err
	}

	return reply, nil
}

func (s *KvServer) CurrentDomainVersion(_ context.Context, req *remoteproto.CurrentDomainVersionReq) (reply *remoteproto.CurrentDomainVersionReply, err error) {
	reply = &remoteproto.CurrentDomainVersionReply{}
	if err := s.with(req.TxId, func(tx kv.TemporalTx) error {
		version := tx.Debug().CurrentDomainVersion(kv.Domain(req.Domain))
		reply.Major = version.Major
		reply.Minor = version.Minor
		return nil
	}); err != nil {
		return nil, err
	}

	return reply, nil
}

func (s *KvServer) StepSize(_ context.Context, req *remoteproto.StepSizeReq) (reply *remoteproto.StepSizeReply, err error) {
	reply = &remoteproto.StepSizeReply{}
	if err := s.with(req.TxId, func(tx kv.TemporalTx) error {
		reply.Step = tx.Debug().StepSize()
		return nil
	}); err != nil {
		return nil, err
	}

	return reply, nil
}

// see: https://cloud.google.com/apis/design/design_patterns
func marshalPagination(m proto.Message) (string, error) {
	pageToken, err := proto.Marshal(m)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(pageToken), nil
}

func unmarshalPagination(pageToken string, m proto.Message) error {
	token, err := base64.StdEncoding.DecodeString(pageToken)
	if err != nil {
		return err
	}
	if err := proto.Unmarshal(token, m); err != nil {
		return err
	}
	return nil
}
