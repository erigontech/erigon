// Copyright 2022 The Erigon Authors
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

package kv

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/diagnostics/metrics"
)

/*
Naming:
 tx - Database Transaction
 txn - Ethereum Transaction (and TxNum - is also number of Ethereum Transaction)
 blockNum - Ethereum block number - same across all nodes. blockID - auto-increment ID - which can be different across all nodes
 txNum/txID - same
 RoTx - Read-Only Database Transaction. RwTx - read-write
 k, v - key, value
 ts - TimeStamp. Usually it's Ethereum's TransactionNumber (auto-increment ID). Or BlockNumber
 step - amount of txNums in the smallest file
 Table - collection of key-value pairs. In LMDB - it's `dbi`. Analog of SQL's Table. Keys are sorted and unique
 DupSort - if table created `Sorted Duplicates` option: then 1 key can have multiple (sorted and unique) values
 Cursor - low-level mdbx-tide api to navigate over Table
 Stream - high-level iterator-like api over Table/InvertedIndex/History/Domain. Server-side-streaming-friendly. See package `stream`

Methods Naming:
 Prune: delete old data from DB (db rows already written to files)
 Unwind: delete recent data
 Collate: read one step of data out of the db, ready to write into a file
 BuildFiles: write (and index) collated steps into new immutable files
 Merge: fold adjacent visible files into a bigger one - only produces a new file; the small inputs become garbage
 Retire: drop old visible files past the prune window; unlink deferred until no reader references them
   Merge reads and deletes only visible files. Retire also detaches invisible files that end at or before its
   boundary. Other invisible garbage (subsumed/overlapping) is dropped by a separate clean-up:
   RemoveOverlaps / cleanAfterMerge (also the "clean garbage" CLI tools).
 Get: exact match of criteria
 Range: [from, to). from=nil means StartOfTable, to=nil means EndOfTable, rangeLimit=-1 means Unlimited
     Range is analog of SQL's: SELECT * FROM Table WHERE k>=from AND k<to ORDER BY k ASC/DESC LIMIT n
 Prefix: `Range(Table, prefix, kv.NextSubtree(prefix))`

Abstraction Layers:
LowLevel:
   1. DB/Tx - low-level key-value database
   2. Snapshots/FrozenData - immutable files with historical data. May be downloaded at first App
        start or auto-generate by moving old data from DB to Snapshots.
        Most important difference between DB and Snapshots: creation of
        snapshot files (build/merge) doesn't mutate any existing files - only producing new one!
        It means we don't need concept of "RwTx" for Snapshots.
        Files can become useless/garbage (merged to bigger file) - last reader of this file will
        remove it from FileSystem on tx.Rollback().
        Invariant: existing readers can't see new files, new readers can't see garbage files

MediumLevel:
   1. TemporalDB - abstracting DB+Snapshots. Target is:
        - provide 'time-travel' API for data: consistent snapshot of data as of given Timestamp.
        - auto-close streams on Commit/Rollback
        - auto-open/close agg.BeginRo() on Begin/Commit/Rollback
        - to keep DB small - only for Hot/Recent data (can be update/delete by re-org).
        - And TemporalRoTx/TemporalRwTx actually open Read-Only files view (BeginRo) - no concept of "Read-Write view of snapshot files".
        - using next entities:
              - InvertedIndex: supports range-scans
              - History: can return value of key K as of given TimeStamp. Doesn't know about latest/current
                  value of key K. Returns NIL if K not changed after TimeStamp.
              - Domain: as History but also aware about latest/current value of key K. Can move
                  cold (updated long time ago) parts of state from db to snapshots.

HighLevel:
     1. Application - rely on TemporalDB (Ex: ExecutionLayer) or just DB (Ex: TxPool, Sentry, Downloader).

General advise: for deeper understanding read `mdbx.h`
*/

/*
RoDB low-level interface - main target is - to provide common abstraction over top of MDBX and RemoteKV.
See Tx and RwTx for transaction and cursor ownership rules.
Lifetime: read data valid until end of transaction.
Example:

	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	... application logic using `tx`
*/
type RoDB interface {
	Closer
	BeginRo(ctx context.Context) (Tx, error)

	// View like BeginRo but for short-living transactions. Example:
	//	 if err := db.View(ctx, func(tx ethdb.Tx) error {
	//	    ... code which uses database in transaction
	//	 }); err != nil {
	//			return err
	//	}
	View(ctx context.Context, f func(tx Tx) error) error

	ReadOnly() bool
	AllTables() TableCfg
	PageSize() datasize.ByteSize

	// CHandle pointer to the underlying C environment handle, if applicable (e.g. *C.MDBX_env)
	CHandle() unsafe.Pointer
	Path() string
}

type RwDB interface {
	RoDB

	Update(ctx context.Context, f func(tx RwTx) error) error
	UpdateNosync(ctx context.Context, f func(tx RwTx) error) error

	// BeginRw creates a write transaction. MDBX pins the creating goroutine to
	// an OS thread; see RwTx for access and completion rules.
	BeginRw(ctx context.Context) (RwTx, error)
	BeginRwNosync(ctx context.Context) (RwTx, error)
}

// Tx and all of its cursors require serialized access. MDBX allows access
// from different goroutines in turn (MDBX_NOSTICKYTHREADS); see RwTx for
// write transaction ownership.
type Tx interface {
	Getter

	// Cursor - creates cursor object on top of given table. Type of cursor - depends on table configuration.
	// If table was created with mdbx.DupSort flag, then cursor with interface CursorDupSort created
	// Otherwise - object of interface Cursor created
	//
	// Cursor, also provides a grain of magic - it can use a declarative configuration - and automatically break
	// long keys into DupSort key/values. See docs for `tables.go:TableCfgItem`
	Cursor(table string) (Cursor, error)
	CursorDupSort(table string) (CursorDupSort, error) // CursorDupSort - can be used if bucket has mdbx.DupSort flag

	// --- High-Level methods: 1request -> stream of server-side pushes ---

	// Range [from, to)
	// Range(from, nil) means [from, EndOfTable)
	// Range(nil, to)   means [StartOfTable, to)
	// if `order.Desc` expecting `from`<`to`
	// Limit -1 means Unlimited
	// Designed for requesting huge data (Example: full table scan). Client can't stop it.
	// Example: RangeDescend("Table", "B", "A", order.Asc, -1)
	Range(table string, fromPrefix, toPrefix []byte, asc order.By, limit int) (stream.KV, error)
	// StreamDescend(table string, fromPrefix, toPrefix []byte, limit int) (stream.KV, error)

	// Prefix - is exactly Range(Table, prefix, kv.NextSubtree(prefix))
	Prefix(table string, prefix []byte) (stream.KV, error)

	// RangeDupSort - like Range but for fixed single key and iterating over range of values
	RangeDupSort(table string, key []byte, fromPrefix, toPrefix []byte, asc order.By, limit int) (stream.KV, error)

	// --- High-Level methods: 1request -> 1page of values in response -> send next page request ---
	// Paginate(table string, fromPrefix, toPrefix []byte) (PairsStream, error)

	BucketSize(table string) (uint64, error)
	Count(bucket string) (uint64, error)

	ListTables() ([]string, error)

	// ViewID returns the identifier associated with this transaction. For a
	// read-only transaction, this corresponds to the snapshot being read;
	// concurrent readers will frequently have the same transaction ID.
	ViewID() uint64
	// CHandle pointer to the underlying C transaction handle (e.g. *C.MDBX_txn)
	CHandle() unsafe.Pointer

	Apply(ctx context.Context, f func(tx Tx) error) error
}

// RwTx follows Tx's serialization rules. For MDBX, BeginRw pins the creating
// goroutine to its OS thread, and Commit or Rollback must run on that goroutine.
// Do not change that goroutine's OS-thread lock while the transaction is open.
type RwTx interface {
	Tx
	Putter
	BucketMigrator

	RwCursor(table string) (RwCursor, error)
	RwCursorDupSort(table string) (RwCursorDupSort, error)

	// DeleteRange deletes all keys in [from, to) and returns the number of removed key/value pairs.
	// to==nil deletes through the last key. A non-zero limit deletes at most that many keys, the first ones of the range.
	DeleteRange(table string, from, to []byte, limit int) (uint64, error)

	Commit() error // Commit all the operations of a transaction into the database.
}

/*
Cursor - low-level api to navigate through a db table
If methods (like First/Next/seekInFiles) return error, then returned key SHOULD not be nil (can be []byte{} for example).
Exmaple iterate table:

	c := db.Cursor(tableName)
	defer c.Close()
	for k, v, err := c.First(); k != nil; k, v, err = c.Next() {
	   if err != nil {
		   return err
	   }
	   ... logic using `k` and `v` (key and value)
	}
*/
type Cursor interface {
	First() ([]byte, []byte, error)               // First - position at first key/data item
	Seek(seek []byte) ([]byte, []byte, error)     // Seek - position at first key greater than or equal to specified key
	SeekExact(key []byte) ([]byte, []byte, error) // SeekExact - position at exact matching key if exists
	Next() ([]byte, []byte, error)                // Next - position at next key/value (can iterate over DupSort key/values automatically)
	Prev() ([]byte, []byte, error)                // Prev - position at previous key
	Last() ([]byte, []byte, error)                // Last - position at last key and last possible value
	Current() ([]byte, []byte, error)             // Current - return key/data at current cursor position

	Close()
}

type RwCursor interface {
	Cursor

	Put(k, v []byte) error           // Put - based on order
	Append(k []byte, v []byte) error // Append - append the given key/data pair to the end of the database. This option allows fast bulk loading when keys are already known to be in the correct order.
	Delete(k []byte) error           // Delete - short version of SeekExact+DeleteCurrent or SeekBothExact+DeleteCurrent

	// DeleteCurrent This function deletes the key/data pair to which the cursor refers.
	// This does not invalidate the cursor, so operations such as MDB_NEXT
	// can still be used on it.
	// Both MDB_NEXT and MDB_GET_CURRENT will return the same record after
	// this operation.
	DeleteCurrent() error
}

/*
CursorDupSort
Example iterate over DupSort table:

	for k, v, err = cursor.First(); k != nil; k, v, err = cursor.NextNoDup() {
		if err != nil {
			return err
		}
		// iterate over all values of key `k`
		for ; v != nil; _, v, err = cursor.NextDup() {
			if err != nil {
				return err
			}
			// use
		}
	}
*/
type CursorDupSort interface {
	Cursor

	// SeekBothExact -
	// second parameter can be nil only if searched key has no duplicates, or return error
	SeekBothExact(key, value []byte) ([]byte, []byte, error)
	SeekBothRange(key, value []byte) ([]byte, error) // SeekBothRange - exact match of the key, but range match of the value
	FirstDup() ([]byte, error)                       // FirstDup - position at first data item of current key
	NextDup() ([]byte, []byte, error)                // NextDup - position at next data item of current key
	NextNoDup() ([]byte, []byte, error)              // NextNoDup - position at first data item of next key
	PrevDup() ([]byte, []byte, error)
	PrevNoDup() ([]byte, []byte, error)
	LastDup() ([]byte, error) // LastDup - position at last data item of current key

	CountDuplicates() (uint64, error) // CountDuplicates - number of duplicates for the current key
}

type RwCursorDupSort interface {
	CursorDupSort
	RwCursor

	PutNoDupData(key, value []byte) error // PutNoDupData - inserts key without dupsort
	PutCurrent(key, value []byte) error   // PutCurrent - replaces the current dup entry in-place (cursor must be positioned); saves Del+Put round-trip
	DeleteCurrentDuplicates() error       // DeleteCurrentDuplicates - deletes all values of the current key
	DeleteExact(k1, k2 []byte) error      // DeleteExact - delete 1 value from given key
	AppendDup(key, value []byte) error    // AppendDup - same as Append, but for sorted dup data
}

type PseudoDupSortRwCursor interface { // For both DupSort and usual cursors (usual imitates functionality of ds)
	RwCursor
	DeleteCurrentDuplicates() error     // DeleteCurrentDuplicates - deletes all values of the current key
	DeleteExact(k1, k2 []byte) error    // DeleteExact - delete 1 value from given key
	FirstDup() ([]byte, error)          // FirstDup - position at first data item of current key
	NextDup() ([]byte, []byte, error)   // NextDup - position at next data item of current key
	NextNoDup() ([]byte, []byte, error) // NextNoDup - position at first data item of next key
	LastDup() ([]byte, error)           // LastDup - position at last data item of current key

	CountDuplicates() (uint64, error) // CountDuplicates - number of duplicates for the current key
}

// RwCursorPseudoDupSort wraps any RwCursor to satisfy PseudoDupSortRwCursor
// for non-DupSort tables. Each key has exactly one value, so dup operations
// are trivial: CountDuplicates returns 1, NextDup returns nil, etc.
type RwCursorPseudoDupSort struct {
	RwCursor
}

func (c *RwCursorPseudoDupSort) DeleteExact(k1, k2 []byte) error {
	return c.Delete(k1)
}

func (c *RwCursorPseudoDupSort) NextNoDup() ([]byte, []byte, error) {
	return c.Next()
}

func (c *RwCursorPseudoDupSort) NextDup() ([]byte, []byte, error) {
	return nil, nil, nil
}

func (c *RwCursorPseudoDupSort) FirstDup() ([]byte, error) {
	_, v, err := c.Current()
	return v, err
}

func (c *RwCursorPseudoDupSort) LastDup() ([]byte, error) {
	_, v, err := c.Current()
	return v, err
}

func (c *RwCursorPseudoDupSort) DeleteCurrentDuplicates() error {
	return c.DeleteCurrent()
}

func (c *RwCursorPseudoDupSort) CountDuplicates() (uint64, error) {
	return 1, nil
}

const Unlim int = -1 // const Unbounded/EOF/EndOfTable []byte = nil

type GetPut interface {
	Getter
	Putter
}
type Getter interface {
	// Has indicates whether a key exists in the database.
	Has(table string, key []byte) (bool, error)

	// GetOne references a readonly section of memory that must not be accessed after txn has terminated
	GetOne(table string, key []byte) (val []byte, err error)

	Rollback() // Rollback - abandon all the operations of the transaction instead of saving them.

	// ReadSequence - allows to create a linear sequence of unique positive integers for each table (AutoIncrement).
	// Can be called for a read transaction to retrieve the current sequence value, and the increment must be zero.
	// Sequence changes become visible outside the current write transaction after it is committed, and discarded on abort.
	// Starts from 0.
	ReadSequence(table string) (uint64, error)

	// --- High-Level deprecated methods ---

	// ForEach iterates over entries with keys greater or equal to fromPrefix.
	// walker is called for each eligible entry.
	// If walker returns an error:
	//   - implementations of local db - stop
	//   - implementations of remote db - do not handle this error and may finish (send all entries to client) before error happen.
	ForEach(table string, fromPrefix []byte, walker func(k, v []byte) error) error
	ForAmount(table string, prefix []byte, amount uint32, walker func(k, v []byte) error) error
}

// Putter wraps the database write operations.
type Putter interface {
	// Put inserts or updates a single entry.
	Put(table string, k, v []byte) error

	// Delete removes a single entry.
	Delete(table string, k []byte) error

	/*
		IncrementSequence - AutoIncrement generator.
		Example reserve 1 ID:
		id, err := tx.IncrementSequence(table, 1)
		if err != nil {
			return err
		}
		// use id

		Example reserving N ID's:
		baseId, err := tx.IncrementSequence(table, N)
		if err != nil {
		   return err
		}
		for i := 0; i < N; i++ {    // if N == 0, it will work as expected
			id := baseId + i
			// use id
		}
	*/
	IncrementSequence(table string, amount uint64) (uint64, error)

	// ResetSequence allow set arbitrary value to sequence (for example to decrement it to exact value)
	ResetSequence(table string, newValue uint64) error
	Append(table string, k, v []byte) error
	AppendDup(table string, k, v []byte) error

	// CollectMetrics - does collect all DB-related and Tx-related metrics
	// this method exists only in RwTx to avoid concurrency
	CollectMetrics()
}

// ---- Temporal part

// A Step is the smallest batch of txs; the amount of txs it contains is defined by StepSize and it depends on
// how the node was synced.
//
// This type represents a step in time across the chain history or an amount of steps.
type Step uint64

// NoStepBound marks the absence of a per-key step bound: every step is
// servable. Distinct from a bound at step 0, which admits only step 0.
const NoStepBound = Step(math.MaxUint64)

// Returns the txNum of the first tx in the step.
func (s Step) ToTxNum(stepSize uint64) uint64 { return uint64(s) * stepSize }

// LastTxNum returns the txNum at the end of the step.
func (s Step) LastTxNum(stepSize uint64) uint64 { return (uint64(s)+1)*stepSize - 1 }

type (
	Domain      uint16
	InvertedIdx uint16
)

type GetLatestMetrics interface {
	UpdateCacheReads(domain Domain, start time.Time)
	UpdateDbReads(domain Domain, start time.Time)
	UpdateStateCacheHit(domain Domain, start time.Time)
	UpdateStateCacheMiss(domain Domain)
	UpdateFileReadsUnique(domain Domain, key []byte, start time.Time)
}

type GetLatestOptions struct {
	metrics     GetLatestMetrics
	start       time.Time
	maxStep     Step
	hasMaxStep  bool
	branchCache bool
	buf         []byte
}

// WithBuf to decode a value into
// `GetLatest` returning `v` - is not that buffer
func (opts GetLatestOptions) WithBuf(buf []byte) GetLatestOptions {
	opts.buf = buf
	return opts
}

func (opts GetLatestOptions) Buf() []byte { return opts.buf }

func (opts GetLatestOptions) WithMetrics(metrics GetLatestMetrics, start time.Time) GetLatestOptions {
	opts.metrics, opts.start = metrics, start
	return opts
}

func (opts GetLatestOptions) WithMaxStep(maxStep Step) GetLatestOptions {
	if !opts.hasMaxStep || maxStep < opts.maxStep {
		opts.maxStep, opts.hasMaxStep = maxStep, true
	}
	return opts
}

func (opts GetLatestOptions) WithBranchCache() GetLatestOptions {
	opts.branchCache = true
	return opts
}

func (opts GetLatestOptions) Metrics() (GetLatestMetrics, time.Time) {
	return opts.metrics, opts.start
}

func (opts GetLatestOptions) MaxStep() Step {
	if !opts.hasMaxStep {
		return NoStepBound
	}
	return opts.maxStep
}

func (opts GetLatestOptions) BranchCache() bool {
	return opts.branchCache
}

type TemporalGetter interface {
	GetLatest(name Domain, k []byte, opts GetLatestOptions) (v []byte, step Step, err error)
	StepsInFiles(entitySet ...Domain) Step
}

// UnderlyingTx peels table overlays off tx down to the transaction they are
// layered on. An overlay owns its own sequence metadata, but snapshot identity
// and temporal domain reads belong to the tx underneath it.
func UnderlyingTx(tx TemporalTx) TemporalTx {
	for tx != nil {
		wrapper, ok := tx.(interface{ UnderlyingTx() TemporalTx })
		if !ok {
			return tx
		}
		tx = wrapper.UnderlyingTx()
	}
	return nil
}

// UnderlyingTxIsWritable checks the transaction returned by UnderlyingTx, not
// the wrapper's method set.
func UnderlyingTxIsWritable(tx TemporalTx) bool {
	_, writable := UnderlyingTx(tx).(TemporalRwTx)
	return writable
}

// AsOfGetter reads state as of a txNum.
type AsOfGetter interface {
	// GetAsOf - state as of given `ts`
	// Example: GetAsOf(Account, key, txNum) - returns account's value before `txNum` transaction changed it
	// To re-execute `txNum` on historical state - do `DomainGetAsOf(key, txNum)` to read state
	// `ok = false` means: key not found. or "future txNum" passed.
	GetAsOf(name Domain, k []byte, ts uint64) (v []byte, ok bool, err error)
}

type TemporalTx interface {
	Tx
	TemporalGetter
	AsOfGetter
	WithFreezeInfo
	GetLatestValSize(name Domain, k []byte) (size int, found bool, err error)

	RangeAsOf(name Domain, fromKey, toKey []byte, ts uint64, asc order.By, limit int) (it stream.KV, err error)

	// IndexRange - return iterator over range of inverted index for given key `k`
	// Asc semantic:  [from, to) AND from > to
	// Desc semantic: [from, to) AND from < to
	// Limit -1 means Unlimited
	// from -1, to -1 means unbounded (StartOfTable, EndOfTable)
	// Example: IndexRange("IndexName", 10, 5, order.Desc, -1)
	// Example: IndexRange("IndexName", -1, -1, order.Asc, 10)
	IndexRange(name InvertedIdx, k []byte, fromTs, toTs int, asc order.By, limit int) (timestamps stream.U64, err error)

	// IndexJoin - return iterator over the timestamps that match query `q`, see IndexQuery
	IndexJoin(q IndexQuery) (timestamps stream.U64, err error)

	// HistorySeek - like `GetAsOf` but without latest state - only for `History`
	// `ok == true && v != nil && len(v) == 0` means key-creation even
	HistorySeek(name Domain, k []byte, ts uint64) (v []byte, ok bool, err error)

	// HistoryRange - producing "state patch": sorted and deduplicated list of keys updated at [fromTs,toTs) with their most-recent value
	HistoryRange(name Domain, fromTs, toTs int, asc order.By, limit int) (it stream.KV, err error)

	Debug() TemporalDebugTx
	AggTx() any
}

// TemporalFilesPin holds a consistent aggregator file snapshot so that multiple
// read txns opened from it (BeginTemporalRo) all observe the same file
// generation, even after newer generations are published. Concurrent readers
// spawned from one commitment tx use this to avoid reading a domain from a file
// generation inconsistent with the in-memory overlay that tx was built against.
// Release with Close. A temporal tx exposes it via an optional `Pin()
// TemporalFilesPin` method (type-asserted; not all backends can pin files).
type TemporalFilesPin interface {
	BeginTemporalRo(ctx context.Context) (TemporalTx, error)
	Close()
}

// TemporalDebugTx - set of slow low-level funcs for debug purposes
type TemporalDebugTx interface {
	RangeLatest(domain Domain, from, to []byte, limit int) (stream.KV, error)
	GetLatestFromDB(domain Domain, k []byte) (v []byte, step Step, found bool, err error)
	// GetLatestFromDBUpToStep is the step-bounded variant of
	// GetLatestFromDB. A row's step is the step it completes, so its bound
	// sits one below the bound a file entry's end step carries for the same
	// horizon - the two stores key by different things.
	GetLatestFromDBUpToStep(domain Domain, k []byte, maxStep Step) (v []byte, step Step, found bool, err error)
	GetLatestFromFiles(domain Domain, k []byte, maxTxNum uint64) (v []byte, found bool, fileStartTxNum uint64, fileEndTxNum uint64, err error)
	// GetLatestFromFilesUpToStep is the step-bounded variant of
	// GetLatestFromFiles: returns the latest file-side value whose
	// containing file's END step is ≤ maxStep. Used by admin SetHead
	// mode B to find a commitment baseline at-or-before toBlock's
	// step boundary on the commitment domain (which has history
	// disabled, so GetAsOf can't time-travel there).
	GetLatestFromFilesUpToTxNum(domain Domain, k []byte, maxTxNum uint64) (v []byte, fileEndStep Step, found bool, err error)

	// TraceKey returns stream of <txNum->value_after_txnum_change> for a given key
	TraceKey(domain Domain, k []byte, fromTxNum, toTxNum uint64) (stream.U64V, error)

	// HistoryKeyTxNumRange returns (key, txNum) pairs for every txNum at which a key changed in [fromTs, toTs)
	HistoryKeyTxNumRange(name Domain, fromTs, toTs int, asc order.By, limit int) (it stream.KU64, err error)

	DomainFiles(domain ...Domain) VisibleFiles
	CurrentDomainVersion(domain Domain) version.Version
	TxNumsInFiles(domains ...Domain) (minTxNum uint64)

	// HistoryStartFrom returns the earliest known txNum in a domain's history.
	HistoryStartFrom(domainName Domain) (uint64, error)
	// HistoryCoverageStart returns the first txNum the history of a given domain covers: the later start of its values and index files, or the end of the domain's frozen files when history lives only in the DB
	HistoryCoverageStart(domainName Domain) uint64
	// HistoryCoverageEnd returns the first txNum the history of a given domain no longer covers: the earlier end of its values and index files, carried on by the DB above them
	HistoryCoverageEnd(domainName Domain) uint64
	// HistoryRecordedInDB reports whether the DB (not the files) holds history records of a given domain for any txNum in [fromTxNum, toTxNum)
	HistoryRecordedInDB(domainName Domain, fromTxNum, toTxNum uint64) (bool, error)

	// DomainProgress is a best-effort progress number for reporting: it mixes
	// an exclusive files end with an inclusive DB txNum (so it is ±1 depending
	// on which side wins) and falls back to step granularity when history is
	// disabled. For an exact bound use DomainVisibleEnd.
	DomainProgress(domain Domain) (txNum uint64)
	// DomainVisibleEnd returns the exact exclusive txNum bound of the tx's
	// domain read view. ok is false when the backend cannot provide an exact bound.
	DomainVisibleEnd(domain Domain) (visibleEnd uint64, ok bool)
	IIProgress(name InvertedIdx) (txNum uint64)
	StepSize() uint64
	// Retire retires frozen history files entirely below their
	// per-domain cutoff (deferred deletion).
	Retire(ctx context.Context, cutoffs RetireCutoffs) (retiredCount int, err error)
	Dirs() datadir.Dirs

	// NewMemBatch returns nil when the transaction reads a remote database.
	NewMemBatch(ioMetrics any) TemporalMemBatch
}

type BuildAccessorsOption uint8

// SkipCoveredAccessors skips files whose range is covered by other visible
// sub-files; those self-heal via the background merge cycle.
const SkipCoveredAccessors BuildAccessorsOption = 1

type TemporalDebugDB interface {
	DomainTables(names ...Domain) []string
	InvertedIdxTables(names ...InvertedIdx) []string
	BuildMissedAccessors(ctx context.Context, workers int, opts ...BuildAccessorsOption) error
	EnableReadAhead() TemporalDebugDB
	DisableReadAhead()

	Files() []string
	MergeLoop(ctx context.Context) error
}

// FlushConfig holds optional behaviour for TemporalMemBatch.Flush, populated by
// FlushOption values.
type FlushConfig struct {
	// DomainCallbacks, if set for a domain, is invoked per (key,value,step,txNum)
	// tuple during Flush so a downstream cache (e.g. the BranchCache) can stay in
	// sync. txNum is the value's write txNum, for tx-precise unwind invalidation.
	//
	// k belongs to the callback; v is the batch's own storage, which is never
	// rewritten in place, so a consumer may retain it.
	DomainCallbacks map[Domain]func(k []byte, v []byte, step Step, txNum uint64)
}

// FlushOption configures a TemporalMemBatch.Flush call.
type FlushOption func(*FlushConfig)

// WithFlushCallback registers cb to receive every (key, value, step, txNum)
// tuple of the given domain during Flush.
func WithFlushCallback(domain Domain, cb func(k []byte, v []byte, step Step, txNum uint64)) FlushOption {
	return func(c *FlushConfig) {
		if c.DomainCallbacks == nil {
			c.DomainCallbacks = make(map[Domain]func(k []byte, v []byte, step Step, txNum uint64))
		}
		c.DomainCallbacks[domain] = cb
	}
}

type TemporalMemBatch interface {
	DomainPut(domain Domain, k string, v []byte, txNum uint64, preval []byte) error
	// DomainPutOwned is DomainPut that keeps v instead of a copy: v must be heap
	// memory that nobody changes after the call.
	DomainPutOwned(domain Domain, k string, v []byte, txNum uint64, preval []byte) error
	DomainDel(domain Domain, k string, txNum uint64, preval []byte) error
	// GetLatest returns the key's latest in-mem value. On a miss, step carries
	// the key's in-flight-unwind bound — NoStepBound when none — so callers
	// can bound their fall-through read.
	GetLatest(domain Domain, key []byte) (v []byte, step Step, ok bool)
	GetDiffset(tx RwTx, blockHash common.Hash, blockNumber uint64) ([DomainLen][]DomainEntryDiff, bool, error)
	DiffsetHashes(blockNumber uint64) []common.Hash
	Merge(other TemporalMemBatch) error
	IndexAdd(table InvertedIdx, key []byte, txNum uint64) (err error)
	// IteratePrefix with a nil roTx visits only the keys written in memory; only the storage domain supports it.
	IteratePrefix(domain Domain, prefix []byte, roTx Tx, it func(k []byte, v []byte) (cont bool, err error)) error
	SizeEstimate() uint64
	Flush(ctx context.Context, tx RwTx, opts ...FlushOption) error
	Close()
	DiscardWrites(domain Domain)
	Unwind(txNumUnwindTo uint64, changeset *[DomainLen][]DomainEntryDiff)
	GetAsOf(domain Domain, key []byte, ts uint64) (v []byte, ok bool, err error)
	HistorySeek(domain Domain, key []byte, ts uint64) (v []byte, ok bool, err error)
	SetInMemHistoryReads(v bool)
	InMemHistoryReads() bool
}

// BufferedWrites are writes detached from a TemporalMemBatch. Flush them before the batch's own Flush: the batch holds
// newer values. Flush releases the writes, also when it fails; Close releases writes that are not flushed.
type BufferedWrites interface {
	Flush(ctx context.Context, tx RwTx) error
	Close()
}

type WithFreezeInfo interface {
	FreezeInfo() FreezeInfo
}

type FreezeInfo interface {
	AllFiles() VisibleFiles
	Files(domainName Domain) VisibleFiles
}

type TemporalRwTx interface {
	RwTx
	TemporalTx
	TemporalPutDel

	PruneSmallBatches(ctx context.Context, timeout time.Duration) (haveMore bool, err error)
	Unwind(ctx context.Context, txNumUnwindTo uint64, changeset *[DomainLen][]DomainEntryDiff) error
}

// CanReopenUnderlyingFilesTx is implemented by temporal txs (and wrappers over
// them) that pin aggregator/block-files views at begin-time and can refresh
// those views to pick up files opened later in the same tx.
type CanReopenUnderlyingFilesTx interface {
	ForceReopenUnderlyingFilesTx()
}

// TemporalPutDel does not borrow `k`/`v`/`prevVal` past the call: an
// implementation that keeps them must copy. Callers are free to hand it reused
// scratch, and some do.
type TemporalPutDel interface {
	// DomainPut
	// Optimizations:
	//   - user can prvide `prevVal != nil` - then it will not read prev value from storage
	//   - user can append k2 into k1, then underlying methods will not perform append
	DomainPut(domain Domain, k, v []byte, txNum uint64, prevVal []byte) error
	// DomainPut2(domain Domain, k1 []byte, val []byte, ts uint64) error

	// DomainDel
	// Optimizations:
	//   - user can prvide `prevVal != nil` - then it will not read prev value from storage
	//   - user can append k2 into k1, then underlying methods will not perform append
	//   - if `val == nil` it will call DomainDel
	DomainDel(domain Domain, k []byte, txNum uint64, prevVal []byte) error
	DomainDelPrefix(domain Domain, prefix []byte, txNum uint64) error
}

type TemporalRoDB interface {
	RoDB
	SnapshotNotifier
	MaxPrunableStepsBacklog() uint64
	StepSize() uint64
	ViewTemporal(ctx context.Context, f func(tx TemporalTx) error) error
	BeginTemporalRo(ctx context.Context) (TemporalTx, error)
	Debug() TemporalDebugDB
}
type TemporalRwDB interface {
	RwDB
	TemporalRoDB
	BeginTemporalRw(ctx context.Context) (TemporalRwTx, error)
	BeginTemporalRwNosync(ctx context.Context) (TemporalRwTx, error)
	UpdateTemporal(ctx context.Context, f func(tx TemporalRwTx) error) error
	OpenStateSnapshots(ctx context.Context) error
	// collateToTxNum is the last txnum no unwind can reach; only steps ending at or below it are collated.
	BuildFiles2(ctx context.Context, fromStep, toStep Step, collateToTxNum uint64, doMerge bool) error
	BuildFilesInBackground(collateToTxNum uint64) chan struct{}
	BuildMissedAccessors(ctx context.Context, workers int, opts ...BuildAccessorsOption) error
	CollateAndPrune(ctx context.Context, pruneFn func(tx TemporalRwTx) (collateToTxNum uint64, err error)) (bool, <-chan struct{}, error)
}

// ---- non-important utilities

type TxnId uint64 // internal auto-increment ID. can't cast to eth-network canonical blocks txNum

type HasSpaceDirty interface {
	SpaceDirty() (uint64, uint64, error)
}

// BucketMigrator used for buckets migration, don't use it in usual app code
type BucketMigrator interface {
	ListTables() ([]string, error)
	DropTable(string) error
	CreateTable(string) error
	ExistsTable(string) (bool, error)
	ClearTable(string) error
}

type (
	DBVerbosityLvl int8
	Label          string
)

const (
	ReadersLimit = 32000 // MDBX_READERS_LIMIT=32767
	dbLabelName  = "db"
)

type DBGauges struct { // these gauges are shared by all MDBX instances, but need to be filtered by label
	DbSize        *metrics.GaugeVec
	TxLimit       *metrics.GaugeVec
	TxSpill       *metrics.GaugeVec
	TxUnspill     *metrics.GaugeVec
	TxDirty       *metrics.GaugeVec
	TxRetired     *metrics.GaugeVec
	UnsyncedBytes *metrics.GaugeVec

	DbPgopsNewly   *metrics.GaugeVec
	DbPgopsCow     *metrics.GaugeVec
	DbPgopsClone   *metrics.GaugeVec
	DbPgopsSplit   *metrics.GaugeVec
	DbPgopsMerge   *metrics.GaugeVec
	DbPgopsSpill   *metrics.GaugeVec
	DbPgopsUnspill *metrics.GaugeVec
	DbPgopsWops    *metrics.GaugeVec

	GcLeafMetric     *metrics.GaugeVec
	GcOverflowMetric *metrics.GaugeVec
	GcPagesMetric    *metrics.GaugeVec
}

type DBSummaries struct { // the summaries are particular to a DB instance
	DbCommitPreparation metrics.Summary
	DbCommitWrite       metrics.Summary
	DbCommitSync        metrics.Summary
	DbCommitEnding      metrics.Summary
	DbCommitTotal       metrics.Summary
}

// InitMDBXMGauges this only needs to be called once during startup
func InitMDBXMGauges() *DBGauges {
	return &DBGauges{
		DbSize:         metrics.GetOrCreateGaugeVec(`db_size`, []string{dbLabelName}),
		TxLimit:        metrics.GetOrCreateGaugeVec(`tx_limit`, []string{dbLabelName}),
		TxSpill:        metrics.GetOrCreateGaugeVec(`tx_spill`, []string{dbLabelName}),
		TxUnspill:      metrics.GetOrCreateGaugeVec(`tx_unspill`, []string{dbLabelName}),
		TxDirty:        metrics.GetOrCreateGaugeVec(`tx_dirty`, []string{dbLabelName}),
		UnsyncedBytes:  metrics.GetOrCreateGaugeVec(`unsynced_bytes`, []string{dbLabelName}),
		TxRetired:      metrics.GetOrCreateGaugeVec(`tx_retired`, []string{dbLabelName}),
		DbPgopsNewly:   metrics.GetOrCreateGaugeVec(`db_pgops{phase="newly"}`, []string{dbLabelName}),
		DbPgopsCow:     metrics.GetOrCreateGaugeVec(`db_pgops{phase="cow"}`, []string{dbLabelName}),
		DbPgopsClone:   metrics.GetOrCreateGaugeVec(`db_pgops{phase="clone"}`, []string{dbLabelName}),
		DbPgopsSplit:   metrics.GetOrCreateGaugeVec(`db_pgops{phase="split"}`, []string{dbLabelName}),
		DbPgopsMerge:   metrics.GetOrCreateGaugeVec(`db_pgops{phase="merge"}`, []string{dbLabelName}),
		DbPgopsSpill:   metrics.GetOrCreateGaugeVec(`db_pgops{phase="spill"}`, []string{dbLabelName}),
		DbPgopsUnspill: metrics.GetOrCreateGaugeVec(`db_pgops{phase="unspill"}`, []string{dbLabelName}),
		DbPgopsWops:    metrics.GetOrCreateGaugeVec(`db_pgops{phase="wops"}`, []string{dbLabelName}),

		GcLeafMetric:     metrics.GetOrCreateGaugeVec(`db_gc_leaf`, []string{dbLabelName}),
		GcOverflowMetric: metrics.GetOrCreateGaugeVec(`db_gc_overflow`, []string{dbLabelName}),
		GcPagesMetric:    metrics.GetOrCreateGaugeVec(`db_gc_pages`, []string{dbLabelName}),
	}
}

func InitSummaries(dbLabel Label) {
	_, ok := MDBXSummaries.Load(dbLabel)
	if !ok {
		dbName := string(dbLabel)
		MDBXSummaries.Store(dbName, &DBSummaries{
			DbCommitPreparation: metrics.GetOrCreateSummaryWithLabels(`db_commit_seconds`, []string{dbLabelName, "phase"}, []string{dbName, "preparation"}),
			DbCommitWrite:       metrics.GetOrCreateSummaryWithLabels(`db_commit_seconds`, []string{dbLabelName, "phase"}, []string{dbName, "write"}),
			DbCommitSync:        metrics.GetOrCreateSummaryWithLabels(`db_commit_seconds`, []string{dbLabelName, "phase"}, []string{dbName, "sync"}),
			DbCommitEnding:      metrics.GetOrCreateSummaryWithLabels(`db_commit_seconds`, []string{dbLabelName, "phase"}, []string{dbName, "ending"}),
			DbCommitTotal:       metrics.GetOrCreateSummaryWithLabels(`db_commit_seconds`, []string{dbLabelName, "phase"}, []string{dbName, "total"}),
		})
	}
}

var (
	MDBXGauges    = InitMDBXMGauges() // global mdbx gauges. each gauge can be filtered by db name
	MDBXSummaries sync.Map            // dbName => Summaries mapping
)

var ErrAttemptToDeleteNonDeprecatedBucket = errors.New("only buckets from dbutils.ChaindataDeprecatedTables can be deleted")

/*
	DbPgopsPrefault = metrics.NewCounter(`db_pgops{phase="prefault"}`) //nolint
	DbPgopsMinicore = metrics.NewCounter(`db_pgops{phase="minicore"}`) //nolint
	DbPgopsMsync    = metrics.NewCounter(`db_pgops{phase="msync"}`)    //nolint
	DbPgopsFsync    = metrics.NewCounter(`db_pgops{phase="fsync"}`)    //nolint
	DbMiLastPgNo    = metrics.NewCounter(`db_mi_last_pgno`)            //nolint

	DbGcWorkRtime    = metrics.GetOrCreateSummary(`db_gc_seconds{phase="work_rtime"}`) //nolint
	DbGcWorkRsteps   = metrics.NewCounter(`db_gc{phase="work_rsteps"}`)                //nolint
	DbGcWorkRxpages  = metrics.NewCounter(`db_gc{phase="work_rxpages"}`)               //nolint
	DbGcSelfRtime    = metrics.GetOrCreateSummary(`db_gc_seconds{phase="self_rtime"}`) //nolint
	DbGcSelfXtime    = metrics.GetOrCreateSummary(`db_gc_seconds{phase="self_xtime"}`) //nolint
	DbGcWorkXtime    = metrics.GetOrCreateSummary(`db_gc_seconds{phase="work_xtime"}`) //nolint
	DbGcSelfRsteps   = metrics.NewCounter(`db_gc{phase="self_rsteps"}`)                //nolint
	DbGcWloops       = metrics.NewCounter(`db_gc{phase="wloop"}`)                      //nolint
	DbGcCoalescences = metrics.NewCounter(`db_gc{phase="coalescences"}`)               //nolint
	DbGcWipes        = metrics.NewCounter(`db_gc{phase="wipes"}`)                      //nolint
	DbGcFlushes      = metrics.NewCounter(`db_gc{phase="flushes"}`)                    //nolint
	DbGcKicks        = metrics.NewCounter(`db_gc{phase="kicks"}`)                      //nolint
	DbGcWorkMajflt   = metrics.NewCounter(`db_gc{phase="work_majflt"}`)                //nolint
	DbGcSelfMajflt   = metrics.NewCounter(`db_gc{phase="self_majflt"}`)                //nolint
	DbGcWorkCounter  = metrics.NewCounter(`db_gc{phase="work_counter"}`)               //nolint
	DbGcSelfCounter  = metrics.NewCounter(`db_gc{phase="self_counter"}`)               //nolint
	DbGcSelfXpages   = metrics.NewCounter(`db_gc{phase="self_xpages"}`)                //nolint
*/ //DbGcWorkPnlMergeTime   = metrics.GetOrCreateSummary(`db_gc_pnl_seconds{phase="work_merge_time"}`) //nolint
//DbGcWorkPnlMergeVolume = metrics.NewCounter(`db_gc_pnl{phase="work_merge_volume"}`)               //nolint
//DbGcWorkPnlMergeCalls  = metrics.NewCounter(`db_gc{phase="work_merge_calls"}`)                    //nolint
//DbGcSelfPnlMergeTime   = metrics.GetOrCreateSummary(`db_gc_pnl_seconds{phase="slef_merge_time"}`) //nolint
//DbGcSelfPnlMergeVolume = metrics.NewCounter(`db_gc_pnl{phase="self_merge_volume"}`)               //nolint
//DbGcSelfPnlMergeCalls  = metrics.NewCounter(`db_gc_pnl{phase="slef_merge_calls"}`)                //nolint

// ErrReadTxLimitExceeded is returned by a non-blocking BeginRo that gets no read-tx permit: the limit
// is reached, another caller waits, or a free permit moved between shards during the scan.
// The RPC layer remaps this to HTTP 503 / JSON-RPC -32005.
var ErrReadTxLimitExceeded = errors.New("read-tx limit exceeded: too many concurrent read transactions")

// ErrPrefetchIncomplete reports a batch prefetch that stopped with key lookups still pending.
var ErrPrefetchIncomplete = errors.New("batch prefetch stopped with lookups pending")

// ErrInMemHistoryDisabled is returned by TemporalMemBatch history reads when the batch keeps only
// the latest value per key, so no historical answer exists in memory. Overlay read views treat it as
// a miss and fall through to their backing transaction; every other reader error stays fatal.
var ErrInMemHistoryDisabled = errors.New("GetAsOf called on TemporalMemBatch with inMemHistoryReads disabled")

// ErrDomainUnreadable is returned by a read of a domain this node does not
// hold. Such a domain loads no files, so nothing here consulted the chain and
// a not-found answer would be a claim the node is not entitled to make. A
// write whose get-before-put hits it has nowhere to land and is dropped.
var ErrDomainUnreadable = errors.New("domain not held on this node")

type nonBlockingAcquireKey struct{}

// WithNonBlockingAcquire tags ctx to request fail-fast semaphore acquisition in BeginRo.
// When set, BeginRo uses TryAcquire and returns ErrReadTxLimitExceeded immediately if it gets
// no read-tx permit, instead of blocking until one is free.
func WithNonBlockingAcquire(ctx context.Context) context.Context {
	return context.WithValue(ctx, nonBlockingAcquireKey{}, struct{}{})
}

// IsNonBlockingAcquire reports whether ctx was tagged by WithNonBlockingAcquire.
func IsNonBlockingAcquire(ctx context.Context) bool {
	return ctx.Value(nonBlockingAcquireKey{}) != nil
}

type requestAcquireKey struct{}

// WithRequestAcquire tags the ctx of a served request. At the read-tx limit a local database refuses it with
// ErrReadTxLimitExceeded; a remote one, whose limit is about one per core, lets it wait. A request that already holds
// a read tx must open another one with WithNonBlockingAcquire: requests that wait for each other never end.
func WithRequestAcquire(ctx context.Context) context.Context {
	return context.WithValue(ctx, requestAcquireKey{}, struct{}{})
}

// IsRequestAcquire reports whether ctx was tagged by WithRequestAcquire.
func IsRequestAcquire(ctx context.Context) bool {
	return ctx.Value(requestAcquireKey{}) != nil
}

type Closer interface {
	Close()
}

type (
	OnFilesChange    func(frozenFileNames []string)
	SnapshotNotifier interface {
		// OnFilesChange registers the two callbacks the notifier fires
		// when frozen files are added / removed. Registration is
		// idempotent; the last call wins.
		OnFilesChange(onChange OnFilesChange, onDelete OnFilesChange)
		// NotifyOnFilesChange / NotifyOnFilesDelete fire the registered
		// callback. One path shared by every producer of frozen-file
		// changes (Aggregator for state, BlockRetire for block files) so
		// the consumer sees a unified stream. nil-safe when unregistered.
		NotifyOnFilesChange(frozenFileNames []string)
		NotifyOnFilesDelete(frozenFileNames []string)
	}
)

// RetireCutoffs is the txNum below which frozen history files are retired,
// per domain (PerDomain, falling back to Default for other domains and standalone
// indices); a 0 cutoff keeps the entity. The aggregator floors each txNum to its
// file step — callers stay in txNum, the block↔txNum boundary's unit.
type RetireCutoffs struct {
	Default   uint64
	PerDomain map[Domain]uint64
}

// IsNoop reports whether every cutoff is 0, so nothing would be retired.
func (c RetireCutoffs) IsNoop() bool {
	if c.Default != 0 {
		return false
	}
	for _, txNum := range c.PerDomain {
		if txNum != 0 {
			return false
		}
	}
	return true
}

// String renders the cutoffs in steps (txNum/stepSize) for readable logs.
func (c RetireCutoffs) String(stepSize uint64) string {
	names := make([]Domain, 0, len(c.PerDomain))
	for name := range c.PerDomain {
		names = append(names, name)
	}
	slices.Sort(names)

	var sb strings.Builder
	fmt.Fprintf(&sb, "default=%d", Step(c.Default/stepSize))
	for _, name := range names {
		fmt.Fprintf(&sb, " %s=%d", name, Step(c.PerDomain[name]/stepSize))
	}
	return sb.String()
}
