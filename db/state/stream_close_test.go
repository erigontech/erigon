package state

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func TestHistoryRangeAsOfDBCloseClosesDupSortCursor(t *testing.T) {
	c := &testCursorDupSort{}
	hi := &HistoryRangeAsOfDB{valsCDup: c}

	hi.Close()

	require.Equal(t, 1, c.closed)
}

func TestHistoryRangeAsOfDBAdvanceSmallValsReturnsSeekError(t *testing.T) {
	seekErr := errors.New("cursor seek failed")
	seekCalls := 0
	c := &testCursorDupSort{}
	c.seekFn = func(seek []byte) ([]byte, []byte, error) {
		seekCalls++
		if seekCalls == 1 {
			require.Equal(t, []byte("a"), seek)
			return []byte("a"), nil, nil
		}
		require.Equal(t, []byte("a\x00"), seek)
		return nil, nil, seekErr
	}
	hi := &HistoryRangeAsOfDB{
		roTx: &testTx{dupCursor: c},
		from: []byte("a"),
	}
	defer hi.Close()

	err := hi.advanceSmallVals()

	require.ErrorIs(t, err, seekErr)
	require.Equal(t, 2, seekCalls)
}

func TestHistoryRangeAsOfDBAdvanceSmallValsNextNoDupAfterHit(t *testing.T) {
	nextErr := errors.New("cursor next failed")
	c := &testCursorDupSort{dupVal: historyKey(1, []byte("v"), nil), nextErr: nextErr}
	c.seekFn = func(seek []byte) ([]byte, []byte, error) {
		require.Equal(t, []byte("a"), seek)
		return []byte("a"), nil, nil
	}
	hi := &HistoryRangeAsOfDB{roTx: &testTx{dupCursor: c}, from: []byte("a")}
	defer hi.Close()

	require.NoError(t, hi.advanceSmallVals())
	require.Equal(t, []byte("a"), hi.nextKey)
	require.Equal(t, []byte("v"), hi.nextVal)
	require.ErrorIs(t, hi.advanceSmallVals(), nextErr)
}

func TestHistoryRangeAsOfDBAdvanceLargeValsReturnsSeekError(t *testing.T) {
	seekErr := errors.New("cursor seek failed")
	seekCalls := 0
	c := &testCursor{}
	c.seekFn = func(seek []byte) ([]byte, []byte, error) {
		seekCalls++
		if seekCalls == 1 {
			require.Equal(t, []byte("a"), seek)
			return binary.BigEndian.AppendUint64([]byte("a"), 1), nil, nil
		}
		require.Equal(t, binary.BigEndian.AppendUint64([]byte("a"), 2), seek)
		return nil, nil, seekErr
	}
	hi := &HistoryRangeAsOfDB{
		roTx:       &testTx{cursor: c},
		from:       []byte("a"),
		startTxNum: 2,
		startTxKey: [8]byte{7: 2},
	}
	defer hi.Close()

	require.ErrorIs(t, hi.advanceLargeVals(), seekErr)
	require.Equal(t, 2, seekCalls)
}

func TestHistoryChangesIterDBAdvanceLargeValsReturnsInitialSeekError(t *testing.T) {
	seekErr := errors.New("cursor seek failed")
	c := &testCursor{seekFn: func(seek []byte) ([]byte, []byte, error) {
		require.Nil(t, seek)
		return nil, nil, seekErr
	}}
	hi := &HistoryChangesIterDB{roTx: &testTx{cursor: c}}
	defer hi.Close()

	require.ErrorIs(t, hi.advanceLargeVals(), seekErr)
}

func TestDomainLatestIterFileCloseClosesHeldDbCursors(t *testing.T) {
	dup := &testCursorDupSort{}
	nonDup := &testCursor{}
	h := CursorHeap{
		&CursorItem{t: DB_CURSOR, key: []byte("a"), dbCursor: dup},
		&CursorItem{t: DB_CURSOR, key: []byte("b"), dbCursor: nonDup},
	}
	heap.Init(&h)
	hi := &DomainLatestIterFile{h: &h}

	hi.Close()

	require.Equal(t, 1, dup.closed)
	require.Equal(t, 1, nonDup.closed)
	require.Zero(t, h.Len())
}

func TestDomainPushDBCursorsClosesCursorOutsideRange(t *testing.T) {
	c := &testCursor{seekKey: valsKey(nil, []byte("b"), 0)}
	dt := &DomainRoTx{
		stepSize: 1,
		d:        &Domain{DomainCfg: statecfg.DomainCfg{ValuesTable: "vals"}},
	}
	h := &CursorHeap{}

	err := dt.pushDBCursors(h, &testTx{cursor: c}, nil, func(k []byte) bool { return bytes.Compare(k, []byte("b")) < 0 })

	require.NoError(t, err)
	require.Equal(t, 1, c.closed)
	require.Zero(t, h.Len())
}

type testTx struct {
	cursor    kv.Cursor
	dupCursor kv.CursorDupSort
}

func (tx *testTx) Has(table string, key []byte) (bool, error)      { return false, nil }
func (tx *testTx) GetOne(table string, key []byte) ([]byte, error) { return nil, nil }
func (tx *testTx) Rollback()                                       {}
func (tx *testTx) ReadSequence(table string) (uint64, error)       { return 0, nil }
func (tx *testTx) ForEach(table string, fromPrefix []byte, walker func(k, v []byte) error) error {
	return nil
}

func (tx *testTx) ForAmount(table string, prefix []byte, amount uint32, walker func(k, v []byte) error) error {
	return nil
}
func (tx *testTx) Cursor(table string) (kv.Cursor, error)               { return tx.cursor, nil }
func (tx *testTx) CursorDupSort(table string) (kv.CursorDupSort, error) { return tx.dupCursor, nil }
func (tx *testTx) Range(table string, fromPrefix, toPrefix []byte, asc order.By, limit int) (stream.KV, error) {
	return nil, nil
}

func (tx *testTx) Prefix(table string, prefix []byte) (stream.KV, error) {
	return nil, nil
}

func (tx *testTx) RangeDupSort(table string, key []byte, fromPrefix, toPrefix []byte, asc order.By, limit int) (stream.KV, error) {
	return nil, nil
}
func (tx *testTx) BucketSize(table string) (uint64, error) { return 0, nil }
func (tx *testTx) Count(bucket string) (uint64, error)     { return 0, nil }
func (tx *testTx) ListTables() ([]string, error)           { return nil, nil }
func (tx *testTx) ViewID() uint64                          { return 0 }
func (tx *testTx) CHandle() unsafe.Pointer                 { return nil }
func (tx *testTx) Apply(ctx context.Context, f func(tx kv.Tx) error) error {
	return f(tx)
}

type testCursor struct {
	seekKey []byte
	seekVal []byte
	seekFn  func([]byte) ([]byte, []byte, error)
	closed  int
}

func (c *testCursor) Seek(seek []byte) ([]byte, []byte, error) {
	if c.seekFn != nil {
		return c.seekFn(seek)
	}
	return c.seekKey, c.seekVal, nil
}

func (c *testCursor) First() ([]byte, []byte, error)               { return nil, nil, nil }
func (c *testCursor) SeekExact(key []byte) ([]byte, []byte, error) { return nil, nil, nil }
func (c *testCursor) Next() ([]byte, []byte, error)                { return nil, nil, nil }
func (c *testCursor) Prev() ([]byte, []byte, error)                { return nil, nil, nil }
func (c *testCursor) Last() ([]byte, []byte, error)                { return nil, nil, nil }
func (c *testCursor) Current() ([]byte, []byte, error)             { return nil, nil, nil }
func (c *testCursor) Close()                                       { c.closed++ }

type testCursorDupSort struct {
	testCursor
	dupVal  []byte
	nextErr error
}

func (c *testCursorDupSort) SeekBothExact(key, value []byte) ([]byte, []byte, error) {
	return nil, nil, nil
}

func (c *testCursorDupSort) SeekBothRange(key, value []byte) ([]byte, error) { return c.dupVal, nil }
func (c *testCursorDupSort) FirstDup() ([]byte, error)                       { return nil, nil }
func (c *testCursorDupSort) NextDup() ([]byte, []byte, error)                { return nil, nil, nil }

func (c *testCursorDupSort) NextNoDup() ([]byte, []byte, error) { return nil, nil, c.nextErr }

func (c *testCursorDupSort) PrevDup() ([]byte, []byte, error) { return nil, nil, nil }

func (c *testCursorDupSort) PrevNoDup() ([]byte, []byte, error) { return nil, nil, nil }
func (c *testCursorDupSort) LastDup() ([]byte, error)           { return nil, nil }
func (c *testCursorDupSort) CountDuplicates() (uint64, error)   { return 0, nil }
