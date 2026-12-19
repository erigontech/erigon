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

package remotedb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"unsafe"

	"github.com/c2h5oh/datasize"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

// generate the messages and services
type remoteOpts struct {
	remoteKV    remoteproto.KVClient
	log         log.Logger
	bucketsCfg  kv.TableCfg
	DialAddress string
	version     gointerfaces.Version
}

var (
	_ kv.TemporalTx   = (*tx)(nil)
	_ kv.TemporalRoDB = (*DB)(nil)
)

type DB struct {
	remoteKV     remoteproto.KVClient
	log          log.Logger
	buckets      kv.TableCfg
	roTxsLimiter *semaphore.Weighted
	opts         remoteOpts
}

type tx struct {
	stream                 remoteproto.KV_TxClient
	ctx                    context.Context
	streamCancelFn         context.CancelFunc
	db                     *DB
	statelessCursors       map[string]kv.Cursor
	cursors                []*remoteCursor
	streams                []kv.Closer
	viewID, id             uint64
	historyFilesGeneration *uint64
	streamingRequested     bool
}

type remoteCursor struct {
	ctx        context.Context
	stream     remoteproto.KV_TxClient
	tx         *tx
	bucketName string
	bucketCfg  kv.TableCfgItem
	id         uint32
}

type remoteCursorDupSort struct {
	*remoteCursor
}

func (opts remoteOpts) ReadOnly() remoteOpts {
	return opts
}

func (opts remoteOpts) WithBucketsConfig(c kv.TableCfg) remoteOpts {
	opts.bucketsCfg = c
	return opts
}

func (opts remoteOpts) Open() (*DB, error) {
	targetSemCount := int64(runtime.GOMAXPROCS(-1)) - 1
	if targetSemCount <= 1 {
		targetSemCount = 2
	}

	db := &DB{
		opts:         opts,
		remoteKV:     opts.remoteKV,
		log:          log.New("remote_db", opts.DialAddress),
		buckets:      kv.TableCfg{},
		roTxsLimiter: semaphore.NewWeighted(targetSemCount), // 1 less than max to allow unlocking
	}
	customBuckets := opts.bucketsCfg
	// copy map to avoid changing global variable
	maps.Copy(db.buckets, customBuckets)

	return db, nil
}

func (opts remoteOpts) MustOpen() kv.RwDB {
	db, err := opts.Open()
	if err != nil {
		panic(err)
	}
	return db
}

// NewRemote defines new remove KV connection (without actually opening it)
// version parameters represent the version the KV client is expecting,
// compatibility check will be performed when the KV connection opens
func NewRemote(v gointerfaces.Version, logger log.Logger, remoteKV remoteproto.KVClient) remoteOpts {
	return remoteOpts{bucketsCfg: kv.ChaindataTablesCfg, version: v, log: logger, remoteKV: remoteKV}
}

func (db *DB) PageSize() datasize.ByteSize {
	panic("not implemented")
}

func (db *DB) Path() string {
	panic("not implemented")
}

func (db *DB) ReadOnly() bool {
	return true
}

func (db *DB) AllTables() kv.TableCfg {
	return db.buckets
}

func (db *DB) EnsureVersionCompatibility() bool {
	versionReply, err := db.remoteKV.Version(context.Background(), &emptypb.Empty{}, grpc.WaitForReady(true))
	if err != nil {
		db.log.Error("getting Version", "error", err)
		return false
	}
	if !gointerfaces.EnsureVersion(db.opts.version, versionReply) {
		db.log.Error("incompatible interface versions", "client", db.opts.version.String(),
			"server", fmt.Sprintf("%d.%d.%d", versionReply.Major, versionReply.Minor, versionReply.Patch))
		return false
	}
	db.log.Info("interfaces compatible", "client", db.opts.version.String(),
		"server", fmt.Sprintf("%d.%d.%d", versionReply.Major, versionReply.Minor, versionReply.Patch))
	return true
}

func (db *DB) Close() {
}

func (db *DB) CHandle() unsafe.Pointer {
	panic("CHandle not implemented")
}

func (db *DB) BeginRo(ctx context.Context) (txn kv.Tx, err error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	if kv.IsNonBlockingAcquire(ctx) {
		if !db.roTxsLimiter.TryAcquire(1) {
			return nil, kv.ErrReadTxLimitExceeded
		}
	} else if semErr := db.roTxsLimiter.Acquire(ctx, 1); semErr != nil {
		return nil, fmt.Errorf("remotedb.DB.BeginRo: roTxsLimiter error %w", semErr)
	}

	defer func() {
		// ensure we release the semaphore on error
		if txn == nil {
			db.roTxsLimiter.Release(1)
		}
	}()

	streamCtx, streamCancelFn := context.WithCancel(ctx) // We create child context for the stream so we can cancel it to prevent leak
	stream, err := db.remoteKV.Tx(streamCtx)
	if err != nil {
		streamCancelFn()
		return nil, err
	}
	msg, err := stream.Recv()
	if err != nil {
		streamCancelFn()
		return nil, err
	}
	remoteTx := &tx{ctx: ctx, db: db, streamCancelFn: streamCancelFn, viewID: msg.ViewId, id: msg.TxId, historyFilesGeneration: msg.HistoryFilesGeneration}
	remoteTx.stream = &txViewStream{KV_TxClient: stream, tx: remoteTx}
	return remoteTx, nil
}

type txViewStream struct {
	remoteproto.KV_TxClient
	tx *tx
}

func (s *txViewStream) Recv() (*remoteproto.Pair, error) {
	pair, err := s.KV_TxClient.Recv()
	// Legacy replies omit both fields; do not replace their initial view ID with zero.
	if err == nil && pair.ViewId != 0 {
		s.tx.viewID = pair.ViewId
		s.tx.historyFilesGeneration = pair.HistoryFilesGeneration
	}
	return pair, err
}

func (db *DB) Debug() kv.TemporalDebugDB {
	return kv.TemporalDebugDB(db)
}

func (db *DB) NewMemBatch(ioMetrics any) kv.TemporalMemBatch {
	panic("not implemented")
}

func (db *DB) DomainTables(domain ...kv.Domain) []string {
	panic("not implemented")
}

func (db *DB) InvertedIdxTables(domain ...kv.InvertedIdx) []string {
	panic("not implemented")
}

func (db *DB) ReloadFiles() error {
	panic("not implemented")
}

func (db *DB) BuildMissedAccessors(_ context.Context, _ int, _ ...kv.BuildAccessorsOption) error {
	panic("not implemented")
}

func (db *DB) EnableReadAhead() kv.TemporalDebugDB {
	panic("not implemented")
}

func (db *DB) DisableReadAhead() {
	panic("not implemented")
}

func (db *DB) Files() []string {
	panic("not implemented")
}

func (db *DB) MergeLoop(ctx context.Context) error {
	panic("not implemented")
}

func (db *DB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	t, err := db.BeginRo(ctx) //nolint:gocritic
	if err != nil {
		return nil, err
	}
	return t.(kv.TemporalTx), nil
}

func (db *DB) BeginRw(ctx context.Context) (kv.RwTx, error) {
	return nil, errors.New("remote db provider doesn't support .BeginRw method")
}

func (db *DB) BeginRwNosync(ctx context.Context) (kv.RwTx, error) {
	return nil, errors.New("remote db provider doesn't support .BeginRw method")
}

func (db *DB) BeginTemporalRw(ctx context.Context) (kv.RwTx, error) {
	return nil, errors.New("remote db provider doesn't support .BeginTemporalRw method")
}

func (db *DB) BeginTemporalRwNosync(ctx context.Context) (kv.RwTx, error) {
	return nil, errors.New("remote db provider doesn't support .BeginTemporalRwNosync method")
}

func (db *DB) View(ctx context.Context, f func(tx kv.Tx) error) (err error) {
	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	return f(tx)
}

func (db *DB) ViewTemporal(ctx context.Context, f func(tx kv.TemporalTx) error) (err error) {
	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	return f(tx)
}

func (db *DB) Update(ctx context.Context, f func(tx kv.RwTx) error) (err error) {
	return errors.New("remote db provider doesn't support .Update method")
}

func (db *DB) UpdateNosync(ctx context.Context, f func(tx kv.RwTx) error) (err error) {
	return errors.New("remote db provider doesn't support .UpdateNosync method")
}

func (tx *tx) NewMemBatch(ioMetrics any) kv.TemporalMemBatch {
	return nil
}

func (tx *tx) AggTx() any {
	panic("not implemented")
}

func (tx *tx) Debug() kv.TemporalDebugTx {
	// A missing generation is not generation zero: older servers cannot identify
	// pinned history files, so their reads must not enter a shared cache.
	if tx.historyFilesGeneration != nil {
		return historyFilesDebugTx{tx}
	}
	return kv.TemporalDebugTx(tx)
}

type historyFilesDebugTx struct{ *tx }

func (tx historyFilesDebugTx) HistoryFilesGeneration() uint64 {
	return *tx.historyFilesGeneration
}

func (tx *tx) FreezeInfo() kv.FreezeInfo {
	panic("not implemented")
}

func (tx *tx) StepsInFiles(entitySet ...kv.Domain) kv.Step {
	panic("not implemented")
}

func (tx *tx) Retire(ctx context.Context, cutoffs kv.RetireCutoffs) (int, error) {
	return 0, errors.New("remote db provider doesn't support .Retire method")
}

func (tx *tx) DomainFiles(domain ...kv.Domain) kv.VisibleFiles {
	panic("not implemented")
}

func (tx *tx) DomainProgress(domain kv.Domain) uint64 {
	panic("not implemented")
}

func (tx *tx) DomainVisibleEnd(domain kv.Domain) (uint64, bool) {
	return 0, false
}

func (tx *tx) GetLatestFromDB(domain kv.Domain, k []byte) (v []byte, step kv.Step, found bool, err error) {
	panic("not implemented")
}

func (tx *tx) GetLatestFromDBUpToStep(domain kv.Domain, k []byte, maxStep kv.Step) (v []byte, step kv.Step, found bool, err error) {
	panic("not implemented")
}

func (tx *tx) GetLatestFromFiles(domain kv.Domain, k []byte, maxTxNum uint64) (v []byte, found bool, fileStartTxNum uint64, fileEndTxNum uint64, err error) {
	panic("not implemented")
}

func (tx *tx) GetLatestFromFilesUpToStep(domain kv.Domain, k []byte, maxStep kv.Step) (v []byte, fileEndStep kv.Step, found bool, err error) {
	panic("not implemented")
}

func (tx *tx) TraceKey(domain kv.Domain, k []byte, fromTxNum, toTxNum uint64) (stream.U64V, error) {
	panic("not implemented")
}

func (tx *tx) HistoryKeyTxNumRange(name kv.Domain, fromTs, toTs int, asc order.By, limit int) (stream.KU64, error) {
	panic("not implemented")
}

func (tx *tx) HistoryCoverageStart(name kv.Domain) uint64 {
	panic("not implemented")
}

func (tx *tx) HistoryRecordedInDB(name kv.Domain, fromTxNum, toTxNum uint64) (bool, error) {
	panic("not implemented")
}

func (tx *tx) IIProgress(domain kv.InvertedIdx) uint64 {
	panic("not implemented")
}

func (tx *tx) RangeLatest(domain kv.Domain, from, to []byte, limit int) (stream.KV, error) {
	panic("not implemented")
}

func (db *DB) OnFilesChange(onChange, onDel kv.OnFilesChange) { panic("not implemented") }
func (db *DB) NotifyOnFilesChange(names []string)             { panic("not implemented") }
func (db *DB) NotifyOnFilesDelete(names []string)             { panic("not implemented") }
func (tx *tx) Dirs() datadir.Dirs {
	panic("not implemented")
}

func (tx *tx) TxNumsInFiles(domains ...kv.Domain) (minTxNum uint64) {
	panic("not implemented")
}

func (db *DB) StepSize() uint64 {
	var stepSize uint64
	_ = db.ViewTemporal(context.Background(), func(tx kv.TemporalTx) error {
		stepSize = tx.Debug().StepSize()
		return nil
	})
	return stepSize
}

func (db *DB) MaxPrunableStepsBacklog() uint64 {
	reply, err := db.remoteKV.MaxPrunableStepsBacklog(context.Background(), &emptypb.Empty{}, grpc.WaitForReady(true))
	if err != nil {
		return 0
	}
	return reply.Steps
}

func (tx *tx) ViewID() uint64 {
	return tx.viewID
}

func (tx *tx) CollectMetrics() {
}

func (tx *tx) IncrementSequence(bucket string, amount uint64) (uint64, error) {
	panic("not implemented yet")
}

func (tx *tx) ReadSequence(table string) (uint64, error) {
	reply, err := tx.db.remoteKV.Sequence(tx.ctx, &remoteproto.SequenceReq{TxId: tx.id, Table: table})
	if err != nil {
		return 0, err
	}
	return reply.Value, nil
}

func (tx *tx) Append(bucket string, k, v []byte) error {
	panic("no write methods")
}

func (tx *tx) AppendDup(bucket string, k, v []byte) error {
	panic("no write methods")
}

func (tx *tx) Commit() error {
	panic("remote db is read-only")
}

func (tx *tx) Rollback() {
	// don't close opened cursors - just close stream, server will cleanup everything well
	tx.closeGrpcStream()
	tx.db.roTxsLimiter.Release(1)
	for _, c := range tx.streams {
		c.Close()
	}
}

func (tx *tx) Apply(ctx context.Context, f func(tx kv.Tx) error) error {
	return f(tx)
}

func (tx *tx) DBSize() (uint64, error) {
	panic("not implemented")
}

func (tx *tx) statelessCursor(bucket string) (kv.Cursor, error) {
	if tx.statelessCursors == nil {
		tx.statelessCursors = make(map[string]kv.Cursor)
	}
	c, ok := tx.statelessCursors[bucket]
	if !ok {
		var err error
		c, err = tx.Cursor(bucket) // nolint:gocritic
		if err != nil {
			return nil, err
		}
		tx.statelessCursors[bucket] = c
	}
	return c, nil
}

func (tx *tx) Count(bucket string) (uint64, error) {
	panic("not implemented")
}

func (tx *tx) BucketSize(name string) (uint64, error) {
	panic("not implemented")
}

func (tx *tx) ForEach(bucket string, fromPrefix []byte, walker func(k, v []byte) error) error {
	it, err := tx.Range(bucket, fromPrefix, nil, order.Asc, kv.Unlim)
	if err != nil {
		return err
	}
	defer it.Close()
	for it.HasNext() {
		k, v, err := it.Next()
		if err != nil {
			return err
		}
		if err := walker(k, v); err != nil {
			return err
		}
	}
	return nil
}

// TODO: this must be deprecated
func (tx *tx) ForAmount(bucket string, fromPrefix []byte, amount uint32, walker func(k, v []byte) error) error {
	if amount == 0 {
		return nil
	}
	c, err := tx.Cursor(bucket)
	if err != nil {
		return err
	}
	defer c.Close()

	for k, v, err := c.Seek(fromPrefix); k != nil && amount > 0; k, v, err = c.Next() {
		if err != nil {
			return err
		}
		if err := walker(k, v); err != nil {
			return err
		}
		amount--
	}
	return nil
}

func (tx *tx) GetOne(bucket string, k []byte) (val []byte, err error) {
	c, err := tx.statelessCursor(bucket)
	if err != nil {
		return nil, err
	}
	_, val, err = c.SeekExact(k)
	return val, err
}

func (tx *tx) Has(bucket string, k []byte) (bool, error) {
	c, err := tx.statelessCursor(bucket)
	if err != nil {
		return false, err
	}
	kk, _, err := c.Seek(k)
	if err != nil {
		return false, err
	}
	return bytes.Equal(k, kk), nil
}

func (c *remoteCursor) SeekExact(k []byte) (key, val []byte, err error) {
	return c.seekExact(k)
}

func (c *remoteCursor) Prev() ([]byte, []byte, error) {
	return c.prev()
}

func (tx *tx) Cursor(bucket string) (kv.Cursor, error) {
	b := tx.db.buckets[bucket]
	c := &remoteCursor{tx: tx, ctx: tx.ctx, bucketName: bucket, bucketCfg: b, stream: tx.stream}
	tx.cursors = append(tx.cursors, c)
	if err := c.stream.Send(&remoteproto.Cursor{Op: remoteproto.Op_OPEN, BucketName: c.bucketName}); err != nil {
		return nil, err
	}
	msg, err := c.stream.Recv()
	if err != nil {
		return nil, err
	}
	c.id = msg.CursorId
	return c, nil
}

func (tx *tx) ListTables() ([]string, error) {
	return nil, errors.New("function ListTables is not implemented for remoteTx")
}

// func (c *remoteCursor) Put(k []byte, v []byte) error            { panic("not supported") }
// func (c *remoteCursor) PutNoOverwrite(k []byte, v []byte) error { panic("not supported") }
// func (c *remoteCursor) Append(k []byte, v []byte) error         { panic("not supported") }
// func (c *remoteCursor) Delete(k []byte) error                   { panic("not supported") }
// func (c *remoteCursor) DeleteCurrent() error                    { panic("not supported") }

func (c *remoteCursor) first() ([]byte, []byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_FIRST}); err != nil {
		return []byte{}, nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return []byte{}, nil, err
	}
	return pair.K, pair.V, nil
}

func (c *remoteCursor) next() ([]byte, []byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_NEXT}); err != nil {
		return []byte{}, nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return []byte{}, nil, err
	}
	return pair.K, pair.V, nil
}

func (c *remoteCursor) nextDup() ([]byte, []byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_NEXT_DUP}); err != nil {
		return []byte{}, nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return []byte{}, nil, err
	}
	return pair.K, pair.V, nil
}

func (c *remoteCursor) nextNoDup() ([]byte, []byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_NEXT_NO_DUP}); err != nil {
		return []byte{}, nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return []byte{}, nil, err
	}
	return pair.K, pair.V, nil
}

func (c *remoteCursor) prev() ([]byte, []byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_PREV}); err != nil {
		return []byte{}, nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return []byte{}, nil, err
	}
	return pair.K, pair.V, nil
}

func (c *remoteCursor) prevDup() ([]byte, []byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_PREV_DUP}); err != nil {
		return []byte{}, nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return []byte{}, nil, err
	}
	return pair.K, pair.V, nil
}

func (c *remoteCursor) prevNoDup() ([]byte, []byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_PREV_NO_DUP}); err != nil {
		return []byte{}, nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return []byte{}, nil, err
	}
	return pair.K, pair.V, nil
}

func (c *remoteCursor) last() ([]byte, []byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_LAST}); err != nil {
		return []byte{}, nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return []byte{}, nil, err
	}
	return pair.K, pair.V, nil
}

func (c *remoteCursor) setRange(k []byte) ([]byte, []byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_SEEK, K: k}); err != nil {
		return []byte{}, nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return []byte{}, nil, err
	}
	return pair.K, pair.V, nil
}

func (c *remoteCursor) seekExact(k []byte) ([]byte, []byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_SEEK_EXACT, K: k}); err != nil {
		return []byte{}, nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return []byte{}, nil, err
	}
	return pair.K, pair.V, nil
}

func (c *remoteCursor) getBothRange(k, v []byte) ([]byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_SEEK_BOTH, K: k, V: v}); err != nil {
		return nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return nil, err
	}
	return pair.V, nil
}

func (c *remoteCursor) seekBothExact(k, v []byte) ([]byte, []byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_SEEK_BOTH_EXACT, K: k, V: v}); err != nil {
		return []byte{}, nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return []byte{}, nil, err
	}
	return pair.K, pair.V, nil
}

func (c *remoteCursor) firstDup() ([]byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_FIRST_DUP}); err != nil {
		return nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return nil, err
	}
	return pair.V, nil
}

func (c *remoteCursor) lastDup() ([]byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_LAST_DUP}); err != nil {
		return nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return nil, err
	}
	return pair.V, nil
}

func (c *remoteCursor) getCurrent() ([]byte, []byte, error) {
	if err := c.stream.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_CURRENT}); err != nil {
		return []byte{}, nil, err
	}
	pair, err := c.stream.Recv()
	if err != nil {
		return []byte{}, nil, err
	}
	return pair.K, pair.V, nil
}

func (c *remoteCursor) Current() ([]byte, []byte, error) {
	return c.getCurrent()
}

// Seek - doesn't start streaming (because much of code does only several .seekInFiles calls without reading sequence of data)
// .Next() - does request streaming (if configured by user)
func (c *remoteCursor) Seek(seek []byte) ([]byte, []byte, error) {
	return c.setRange(seek)
}

func (c *remoteCursor) First() ([]byte, []byte, error) {
	return c.first()
}

// Next - returns next data element from server, request streaming (if configured by user)
func (c *remoteCursor) Next() ([]byte, []byte, error) {
	return c.next()
}

func (c *remoteCursor) Last() ([]byte, []byte, error) {
	return c.last()
}

func (tx *tx) closeGrpcStream() {
	if tx.stream == nil {
		return
	}
	defer tx.streamCancelFn() // hard cancel stream if graceful wasn't successful

	if tx.streamingRequested {
		// if streaming is in progress, can't use `CloseSend` - because
		// server will not read it right not - it busy with streaming data
		// TODO: set flag 'tx.streamingRequested' to false when got terminator from server (nil key or os.EOF)
		tx.streamCancelFn()
	} else {
		// try graceful close stream
		err := tx.stream.CloseSend()
		if err != nil {
			doLog := !grpcutil.IsEndOfStream(err)
			if doLog {
				log.Warn("couldn't send msg CloseSend to server", "err", err)
			}
		} else {
			_, err = tx.stream.Recv()
			if err != nil {
				doLog := !grpcutil.IsEndOfStream(err)
				if doLog {
					log.Warn("received unexpected error from server after CloseSend", "err", err)
				}
			}
		}
	}
	tx.stream = nil
	tx.streamingRequested = false
}

func (c *remoteCursor) Close() {
	if c.stream == nil {
		return
	}
	st := c.stream
	c.stream = nil
	if err := st.Send(&remoteproto.Cursor{Cursor: c.id, Op: remoteproto.Op_CLOSE}); err == nil {
		_, _ = st.Recv()
	}
}

func (tx *tx) CursorDupSort(bucket string) (kv.CursorDupSort, error) {
	b := tx.db.buckets[bucket]
	c := &remoteCursor{tx: tx, ctx: tx.ctx, bucketName: bucket, bucketCfg: b, stream: tx.stream}
	tx.cursors = append(tx.cursors, c)
	if err := c.stream.Send(&remoteproto.Cursor{Op: remoteproto.Op_OPEN_DUP_SORT, BucketName: c.bucketName}); err != nil {
		return nil, err
	}
	msg, err := c.stream.Recv()
	if err != nil {
		return nil, err
	}
	c.id = msg.CursorId
	return &remoteCursorDupSort{remoteCursor: c}, nil
}

func (c *remoteCursorDupSort) SeekBothExact(k, v []byte) ([]byte, []byte, error) {
	return c.seekBothExact(k, v)
}

func (c *remoteCursorDupSort) SeekBothRange(k, v []byte) ([]byte, error) {
	return c.getBothRange(k, v)
}

func (c *remoteCursorDupSort) DeleteExact(k1, k2 []byte) error {
	panic("not supported")
}

func (c *remoteCursorDupSort) AppendDup(k []byte, v []byte) error {
	panic("not supported")
}

func (c *remoteCursorDupSort) PutNoDupData(k, v []byte) error {
	panic("not supported")
}

func (c *remoteCursorDupSort) PutCurrent(k, v []byte) error {
	panic("not supported")
}

func (c *remoteCursorDupSort) DeleteCurrentDuplicates() error {
	panic("not supported")
}

func (c *remoteCursorDupSort) CountDuplicates() (uint64, error) {
	panic("not supported")
}

func (c *remoteCursorDupSort) FirstDup() ([]byte, error) {
	return c.firstDup()
}

func (c *remoteCursorDupSort) NextDup() ([]byte, []byte, error) {
	return c.nextDup()
}

func (c *remoteCursorDupSort) NextNoDup() ([]byte, []byte, error) {
	return c.nextNoDup()
}

func (c *remoteCursorDupSort) PrevDup() ([]byte, []byte, error) {
	return c.prevDup()
}

func (c *remoteCursorDupSort) PrevNoDup() ([]byte, []byte, error) {
	return c.prevNoDup()
}

func (c *remoteCursorDupSort) LastDup() ([]byte, error) {
	return c.lastDup()
}

// Temporal Methods

// HistoryStartFrom preserves remote lookup errors. Returning (0, nil) on failure
// would remove the on-disk lower bound from history availability checks.
func (tx *tx) HistoryStartFrom(name kv.Domain) (uint64, error) {
	reply, err := tx.db.remoteKV.HistoryStartFrom(tx.ctx, &remoteproto.HistoryStartFromReq{TxId: tx.id, Domain: uint32(name)})
	if err != nil {
		return 0, err
	}
	return reply.StartFrom, nil
}

func (tx *tx) StepSize() uint64 {
	reply, err := tx.db.remoteKV.StepSize(tx.ctx, &remoteproto.StepSizeReq{TxId: tx.id})
	if err != nil {
		return 0
	}
	return reply.Step
}

func (tx *tx) CurrentDomainVersion(name kv.Domain) version.Version {
	reply, err := tx.db.remoteKV.CurrentDomainVersion(tx.ctx, &remoteproto.CurrentDomainVersionReq{TxId: tx.id, Domain: uint32(name)})
	if err != nil {
		return version.Version{}
	}
	var v version.Version
	v.Major = reply.Major
	v.Minor = reply.Minor
	return v
}

func (tx *tx) GetAsOf(name kv.Domain, k []byte, ts uint64) (v []byte, ok bool, err error) {
	reply, err := tx.db.remoteKV.GetLatest(tx.ctx, &remoteproto.GetLatestReq{TxId: tx.id, Table: name.String(), K: k, Ts: ts})
	if err != nil {
		return nil, false, err
	}
	return reply.V, reply.Ok, nil
}

func (tx *tx) GetLatest(name kv.Domain, k []byte, opts kv.GetLatestOptions) (v []byte, step kv.Step, err error) {
	req := &remoteproto.GetLatestReq{TxId: tx.id, Table: name.String(), K: k, Latest: true, BranchCache: opts.BranchCache()}
	if maxStep := opts.MaxStep(); maxStep != kv.NoStepBound {
		maxStepValue := uint64(maxStep)
		req.MaxStep = &maxStepValue
	}
	reply, err := tx.db.remoteKV.GetLatest(tx.ctx, req)
	if err != nil {
		return nil, 0, err
	}
	return reply.V, 0, nil
}

func (tx *tx) GetLatestValSize(name kv.Domain, k []byte) (size int, found bool, err error) {
	v, _, err := tx.GetLatest(name, k, kv.GetLatestOptions{})
	return len(v), len(v) > 0, err
}

func (tx *tx) RangeAsOf(name kv.Domain, fromKey, toKey []byte, ts uint64, asc order.By, limit int) (it stream.KV, err error) {
	return stream.PaginateKV(func(pageToken string) (keys, vals [][]byte, nextPageToken string, err error) {
		reply, err := tx.db.remoteKV.RangeAsOf(tx.ctx, &remoteproto.RangeAsOfReq{TxId: tx.id, Table: name.String(), FromKey: fromKey, ToKey: toKey, Ts: ts, OrderAscend: bool(asc), Limit: int64(limit), PageToken: pageToken})
		if err != nil {
			return nil, nil, "", err
		}
		return reply.Keys, reply.Values, reply.NextPageToken, nil
	}), nil
}

func (tx *tx) HistorySeek(name kv.Domain, k []byte, ts uint64) (v []byte, ok bool, err error) {
	reply, err := tx.db.remoteKV.HistorySeek(tx.ctx, &remoteproto.HistorySeekReq{TxId: tx.id, Table: name.String(), K: k, Ts: ts})
	if err != nil {
		return nil, false, err
	}
	return reply.V, reply.Ok, nil
}

func (tx *tx) HistoryRange(name kv.Domain, fromTs, toTs int, asc order.By, limit int) (it stream.KV, err error) {
	return stream.PaginateKV(func(pageToken string) (keys, vals [][]byte, nextPageToken string, err error) {
		reply, err := tx.db.remoteKV.HistoryRange(tx.ctx, &remoteproto.HistoryRangeReq{TxId: tx.id, Table: name.String(), FromTs: int64(fromTs), ToTs: int64(toTs), OrderAscend: bool(asc), Limit: int64(limit), PageToken: pageToken})
		if err != nil {
			return nil, nil, "", err
		}
		return reply.Keys, reply.Values, reply.NextPageToken, nil
	}), nil
}

func (tx *tx) IndexRange(name kv.InvertedIdx, k []byte, fromTs, toTs int, asc order.By, limit int) (timestamps stream.U64, err error) {
	return stream.PaginateU64(func(pageToken string) (arr []uint64, nextPageToken string, err error) {
		req := &remoteproto.IndexRangeReq{TxId: tx.id, Table: name.String(), K: k, FromTs: int64(fromTs), ToTs: int64(toTs), OrderAscend: bool(asc), Limit: int64(limit), PageToken: pageToken}
		reply, err := tx.db.remoteKV.IndexRange(tx.ctx, req)
		if err != nil {
			return nil, "", err
		}
		return reply.Timestamps, reply.NextPageToken, nil
	}), nil
}

func (tx *tx) IndexJoin(q kv.IndexQuery) (stream.U64, error) {
	req := &remoteproto.IndexJoinReq{TxId: tx.id, Clauses: make([]*remoteproto.IndexJoinClause, len(q.Clauses)), FromTs: int64(q.FromTs), ToTs: int64(q.ToTs), OrderAscend: bool(q.Asc)}
	for i, clause := range q.Clauses {
		keys := make([]*remoteproto.IndexJoinKey, len(clause))
		for j, k := range clause {
			keys[j] = &remoteproto.IndexJoinKey{Table: k.Idx.String(), K: k.Key}
		}
		req.Clauses[i] = &remoteproto.IndexJoinClause{Keys: keys}
	}
	// The first page is fetched eagerly to detect servers older than IndexJoin before returning a stream.
	first, err := tx.db.remoteKV.IndexJoin(tx.ctx, req)
	if status.Code(err) == codes.Unimplemented {
		return kv.JoinIndexRanges(q, tx.IndexRange)
	}
	if err != nil {
		return nil, err
	}
	return stream.PaginateU64(func(pageToken string) (arr []uint64, nextPageToken string, err error) {
		reply := first
		first = nil
		if reply == nil {
			req.PageToken = pageToken
			if reply, err = tx.db.remoteKV.IndexJoin(tx.ctx, req); err != nil {
				return nil, "", err
			}
		}
		return reply.Timestamps, reply.NextPageToken, nil
	}), nil
}

func (tx *tx) Prefix(table string, prefix []byte) (stream.KV, error) {
	nextPrefix, ok := kv.NextSubtree(prefix)
	if !ok {
		return tx.Range(table, prefix, nil, order.Asc, kv.Unlim) //nolint:gocritic
	}
	return tx.Range(table, prefix, nextPrefix, order.Asc, kv.Unlim) //nolint:gocritic
}

func (tx *tx) rangeOrderLimit(table string, fromPrefix, toPrefix []byte, asc order.By, limit int) (stream.KV, error) {
	return stream.PaginateKV(func(pageToken string) (keys [][]byte, values [][]byte, nextPageToken string, err error) {
		req := &remoteproto.RangeReq{TxId: tx.id, Table: table, FromPrefix: fromPrefix, ToPrefix: toPrefix, OrderAscend: bool(asc), Limit: int64(limit)}
		reply, err := tx.db.remoteKV.Range(tx.ctx, req)
		if err != nil {
			return nil, nil, "", err
		}
		return reply.Keys, reply.Values, reply.NextPageToken, nil
	}), nil
}

func (tx *tx) Range(table string, fromPrefix, toPrefix []byte, asc order.By, limit int) (stream.KV, error) {
	return tx.rangeOrderLimit(table, fromPrefix, toPrefix, asc, limit)
}

func (tx *tx) RangeDupSort(table string, key []byte, fromPrefix, toPrefix []byte, asc order.By, limit int) (stream.KV, error) {
	panic("not implemented yet")
}

func (tx *tx) CHandle() unsafe.Pointer {
	panic("CHandle not implemented")
}
