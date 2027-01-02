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

package membatchwithdb

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
)

// --- memStore unit tests (behavior parity with MDBX) ---

func TestMemStore_PutGetDelete(t *testing.T) {
	s := newMemStore()

	// Empty table returns nil
	v, err := s.GetOne("test", []byte("key1"))
	require.NoError(t, err)
	require.Nil(t, v)

	has, err := s.Has("test", []byte("key1"))
	require.NoError(t, err)
	require.False(t, has)

	// Put and get
	require.NoError(t, s.Put("test", []byte("key1"), []byte("val1")))
	require.NoError(t, s.Put("test", []byte("key2"), []byte("val2")))
	require.NoError(t, s.Put("test", []byte("key3"), []byte("val3")))

	v, err = s.GetOne("test", []byte("key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("val1"), v)

	has, err = s.Has("test", []byte("key2"))
	require.NoError(t, err)
	require.True(t, has)

	// Overwrite
	require.NoError(t, s.Put("test", []byte("key1"), []byte("val1-updated")))
	v, err = s.GetOne("test", []byte("key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("val1-updated"), v)

	// Delete
	require.NoError(t, s.Delete("test", []byte("key2")))
	v, err = s.GetOne("test", []byte("key2"))
	require.NoError(t, err)
	require.Nil(t, v)

	// Delete non-existent key (no error)
	require.NoError(t, s.Delete("test", []byte("nonexistent")))
}

func TestMemStore_CursorIteration(t *testing.T) {
	s := newMemStore()
	require.NoError(t, s.Put("test", []byte("B"), []byte("2")))
	require.NoError(t, s.Put("test", []byte("A"), []byte("1")))
	require.NoError(t, s.Put("test", []byte("D"), []byte("4")))
	require.NoError(t, s.Put("test", []byte("C"), []byte("3")))

	c := s.newCursor("test")
	defer c.Close()

	// First
	k, v, err := c.First()
	require.NoError(t, err)
	assert.Equal(t, []byte("A"), k)
	assert.Equal(t, []byte("1"), v)

	// Next
	k, v, err = c.Next()
	require.NoError(t, err)
	assert.Equal(t, []byte("B"), k)
	assert.Equal(t, []byte("2"), v)

	k, v, err = c.Next()
	require.NoError(t, err)
	assert.Equal(t, []byte("C"), k)
	assert.Equal(t, []byte("3"), v)

	k, v, err = c.Next()
	require.NoError(t, err)
	assert.Equal(t, []byte("D"), k)
	assert.Equal(t, []byte("4"), v)

	// End
	k, v, err = c.Next()
	require.NoError(t, err)
	assert.Nil(t, k)
	assert.Nil(t, v)

	// Last
	k, v, err = c.Last()
	require.NoError(t, err)
	assert.Equal(t, []byte("D"), k)
	assert.Equal(t, []byte("4"), v)

	// Prev
	k, v, err = c.Prev()
	require.NoError(t, err)
	assert.Equal(t, []byte("C"), k)
	assert.Equal(t, []byte("3"), v)
}

func TestMemStore_CursorSeek(t *testing.T) {
	s := newMemStore()
	require.NoError(t, s.Put("test", []byte("A"), []byte("1")))
	require.NoError(t, s.Put("test", []byte("C"), []byte("3")))
	require.NoError(t, s.Put("test", []byte("E"), []byte("5")))

	c := s.newCursor("test")
	defer c.Close()

	// Seek exact match
	k, v, err := c.Seek([]byte("C"))
	require.NoError(t, err)
	assert.Equal(t, []byte("C"), k)
	assert.Equal(t, []byte("3"), v)

	// Seek between keys — returns next key
	k, v, err = c.Seek([]byte("B"))
	require.NoError(t, err)
	assert.Equal(t, []byte("C"), k)
	assert.Equal(t, []byte("3"), v)

	// Seek past end
	k, v, err = c.Seek([]byte("Z"))
	require.NoError(t, err)
	assert.Nil(t, k)
	assert.Nil(t, v)

	// SeekExact
	k, v, err = c.SeekExact([]byte("C"))
	require.NoError(t, err)
	assert.Equal(t, []byte("C"), k)
	assert.Equal(t, []byte("3"), v)

	// SeekExact miss
	k, v, err = c.SeekExact([]byte("B"))
	require.NoError(t, err)
	assert.Nil(t, k)
	assert.Nil(t, v)
}

func TestMemStore_CursorWriteDuringIteration(t *testing.T) {
	// This is the key test: writing via cursor while iterating must not deadlock.
	s := newMemStore()
	require.NoError(t, s.Put("test", []byte("A"), []byte("1")))
	require.NoError(t, s.Put("test", []byte("C"), []byte("3")))

	c := s.newCursor("test")
	defer c.Close()

	k, _, err := c.First()
	require.NoError(t, err)
	assert.Equal(t, []byte("A"), k)

	// Write via cursor (AppendDup calls Put internally)
	require.NoError(t, c.Put([]byte("B"), []byte("2")))

	// Next should see the newly inserted entry
	k, v, err := c.Next()
	require.NoError(t, err)
	assert.Equal(t, []byte("B"), k)
	assert.Equal(t, []byte("2"), v)

	k, v, err = c.Next()
	require.NoError(t, err)
	assert.Equal(t, []byte("C"), k)
	assert.Equal(t, []byte("3"), v)
}

func TestMemStore_DupSort(t *testing.T) {
	s := newMemStore()
	table := kv.TblAccountHistoryVals // known dupsort table

	// Insert multiple values for same key
	require.NoError(t, s.Put(table, []byte("key1"), []byte("val1")))
	require.NoError(t, s.Put(table, []byte("key1"), []byte("val2")))
	require.NoError(t, s.Put(table, []byte("key1"), []byte("val3")))
	require.NoError(t, s.Put(table, []byte("key2"), []byte("val4")))

	c := s.newCursor(table)
	defer c.Close()

	// First
	k, v, err := c.First()
	require.NoError(t, err)
	assert.Equal(t, []byte("key1"), k)
	assert.Equal(t, []byte("val1"), v)

	// NextDup
	k, v, err = c.NextDup()
	require.NoError(t, err)
	assert.Equal(t, []byte("key1"), k)
	assert.Equal(t, []byte("val2"), v)

	k, v, err = c.NextDup()
	require.NoError(t, err)
	assert.Equal(t, []byte("key1"), k)
	assert.Equal(t, []byte("val3"), v)

	// NextDup at end of duplicates
	k, v, err = c.NextDup()
	require.NoError(t, err)
	assert.Nil(t, k)
	assert.Nil(t, v)

	// NextNoDup from key1 to key2
	_, _, err = c.First()
	require.NoError(t, err)
	k, v, err = c.NextNoDup()
	require.NoError(t, err)
	assert.Equal(t, []byte("key2"), k)
	assert.Equal(t, []byte("val4"), v)
}

func TestMemStore_DupSortSeekBothRange(t *testing.T) {
	s := newMemStore()
	table := kv.TblAccountHistoryVals

	require.NoError(t, s.Put(table, []byte("key1"), []byte("val1")))
	require.NoError(t, s.Put(table, []byte("key1"), []byte("val3")))
	require.NoError(t, s.Put(table, []byte("key1"), []byte("val5")))

	c := s.newCursor(table)
	defer c.Close()

	// SeekBothRange: exact key match, range on value
	v, err := c.SeekBothRange([]byte("key1"), []byte("val2"))
	require.NoError(t, err)
	assert.Equal(t, []byte("val3"), v) // next value >= "val2"

	// SeekBothRange: wrong key
	v, err = c.SeekBothRange([]byte("key2"), []byte("val1"))
	require.NoError(t, err)
	assert.Nil(t, v)
}

func TestMemStore_DupSortFirstLastDup(t *testing.T) {
	s := newMemStore()
	table := kv.TblAccountHistoryVals

	require.NoError(t, s.Put(table, []byte("key1"), []byte("val1")))
	require.NoError(t, s.Put(table, []byte("key1"), []byte("val2")))
	require.NoError(t, s.Put(table, []byte("key1"), []byte("val3")))
	require.NoError(t, s.Put(table, []byte("key2"), []byte("val4")))

	c := s.newCursor(table)
	defer c.Close()

	// Position at key1/val2
	_, err := c.SeekBothRange([]byte("key1"), []byte("val2"))
	require.NoError(t, err)

	// FirstDup should go back to val1
	v, err := c.FirstDup()
	require.NoError(t, err)
	assert.Equal(t, []byte("val1"), v)

	// LastDup should go to val3
	v, err = c.LastDup()
	require.NoError(t, err)
	assert.Equal(t, []byte("val3"), v)
}

func TestMemStore_DupSortDelete(t *testing.T) {
	s := newMemStore()
	table := kv.TblAccountHistoryVals

	require.NoError(t, s.Put(table, []byte("key1"), []byte("val1")))
	require.NoError(t, s.Put(table, []byte("key1"), []byte("val2")))
	require.NoError(t, s.Put(table, []byte("key1"), []byte("val3")))
	require.NoError(t, s.Put(table, []byte("key2"), []byte("val4")))

	// Delete all entries for key1
	require.NoError(t, s.Delete(table, []byte("key1")))

	c := s.newCursor(table)
	defer c.Close()

	k, v, err := c.First()
	require.NoError(t, err)
	assert.Equal(t, []byte("key2"), k)
	assert.Equal(t, []byte("val4"), v)

	k, _, err = c.Next()
	require.NoError(t, err)
	assert.Nil(t, k)
}

func TestMemStore_Sequences(t *testing.T) {
	s := newMemStore()

	val, err := s.ReadSequence("seq1")
	require.NoError(t, err)
	assert.Equal(t, uint64(0), val)

	prev, err := s.IncrementSequence("seq1", 10)
	require.NoError(t, err)
	assert.Equal(t, uint64(0), prev)

	val, err = s.ReadSequence("seq1")
	require.NoError(t, err)
	assert.Equal(t, uint64(10), val)

	prev, err = s.IncrementSequence("seq1", 5)
	require.NoError(t, err)
	assert.Equal(t, uint64(10), prev)

	val, err = s.ReadSequence("seq1")
	require.NoError(t, err)
	assert.Equal(t, uint64(15), val)

	require.NoError(t, s.ResetSequence("seq1", 100))
	val, err = s.ReadSequence("seq1")
	require.NoError(t, err)
	assert.Equal(t, uint64(100), val)
}

func TestMemStore_Range(t *testing.T) {
	s := newMemStore()
	require.NoError(t, s.Put("test", []byte("A"), []byte("1")))
	require.NoError(t, s.Put("test", []byte("B"), []byte("2")))
	require.NoError(t, s.Put("test", []byte("C"), []byte("3")))
	require.NoError(t, s.Put("test", []byte("D"), []byte("4")))

	// Ascending range [B, D)
	iter, err := s.Range("test", []byte("B"), []byte("D"), true, -1)
	require.NoError(t, err)
	defer iter.Close()

	var keys []string
	for iter.HasNext() {
		k, _, err := iter.Next()
		require.NoError(t, err)
		keys = append(keys, string(k))
	}
	assert.Equal(t, []string{"B", "C"}, keys)

	// Descending range
	iter2, err := s.Range("test", []byte("B"), []byte("D"), false, -1)
	require.NoError(t, err)
	defer iter2.Close()

	keys = nil
	for iter2.HasNext() {
		k, _, err := iter2.Next()
		require.NoError(t, err)
		keys = append(keys, string(k))
	}
	assert.Equal(t, []string{"C", "B"}, keys)

	// With limit
	iter3, err := s.Range("test", nil, nil, true, 2)
	require.NoError(t, err)
	defer iter3.Close()

	keys = nil
	for iter3.HasNext() {
		k, _, err := iter3.Next()
		require.NoError(t, err)
		keys = append(keys, string(k))
	}
	assert.Equal(t, []string{"A", "B"}, keys)
}

func TestMemStore_Prefix(t *testing.T) {
	s := newMemStore()
	require.NoError(t, s.Put("test", []byte("abc1"), []byte("1")))
	require.NoError(t, s.Put("test", []byte("abc2"), []byte("2")))
	require.NoError(t, s.Put("test", []byte("abd1"), []byte("3")))
	require.NoError(t, s.Put("test", []byte("xyz"), []byte("4")))

	iter, err := s.Prefix("test", []byte("abc"))
	require.NoError(t, err)
	defer iter.Close()

	var keys []string
	for iter.HasNext() {
		k, _, err := iter.Next()
		require.NoError(t, err)
		keys = append(keys, string(k))
	}
	assert.Equal(t, []string{"abc1", "abc2"}, keys)
}

func TestMemStore_TableOperations(t *testing.T) {
	s := newMemStore()

	require.NoError(t, s.Put("t1", []byte("k"), []byte("v")))
	require.NoError(t, s.Put("t2", []byte("k"), []byte("v")))

	tables, err := s.ListTables()
	require.NoError(t, err)
	assert.Equal(t, []string{"t1", "t2"}, tables)

	exists, err := s.ExistsTable("t1")
	require.NoError(t, err)
	assert.True(t, exists)

	require.NoError(t, s.ClearTable("t1"))
	v, err := s.GetOne("t1", []byte("k"))
	require.NoError(t, err)
	assert.Nil(t, v)

	require.NoError(t, s.DropTable("t2"))
	exists, err = s.ExistsTable("t2")
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestMemStore_ForEach(t *testing.T) {
	s := newMemStore()
	require.NoError(t, s.Put("test", []byte("A"), []byte("1")))
	require.NoError(t, s.Put("test", []byte("B"), []byte("2")))
	require.NoError(t, s.Put("test", []byte("C"), []byte("3")))

	var keys []string
	err := s.ForEach("test", []byte("B"), func(k, v []byte) error {
		keys = append(keys, string(k))
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"B", "C"}, keys)
}

func TestMemStore_ForAmount(t *testing.T) {
	s := newMemStore()
	require.NoError(t, s.Put("test", []byte("A"), []byte("1")))
	require.NoError(t, s.Put("test", []byte("B"), []byte("2")))
	require.NoError(t, s.Put("test", []byte("C"), []byte("3")))

	var keys []string
	err := s.ForAmount("test", []byte("A"), 2, func(k, v []byte) error {
		keys = append(keys, string(k))
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"A", "B"}, keys)
}

func TestMemStore_DeleteCurrent(t *testing.T) {
	s := newMemStore()
	require.NoError(t, s.Put("test", []byte("A"), []byte("1")))
	require.NoError(t, s.Put("test", []byte("B"), []byte("2")))
	require.NoError(t, s.Put("test", []byte("C"), []byte("3")))

	c := s.newCursor("test")
	defer c.Close()

	_, _, err := c.Seek([]byte("B"))
	require.NoError(t, err)

	require.NoError(t, c.DeleteCurrent())

	v, err := s.GetOne("test", []byte("B"))
	require.NoError(t, err)
	assert.Nil(t, v)

	k, v, err := c.Next()
	require.NoError(t, err)
	require.Equal(t, []byte("C"), k)
	require.Equal(t, []byte("3"), v)
}

func TestMemStore_MoveAfterDelete(t *testing.T) {
	for _, tc := range []struct {
		name      string
		key       string
		value     string
		move      func(*memStoreCursor) ([]byte, []byte, error)
		wantKey   string
		wantValue string
	}{
		{"next duplicate", "A", "2", (*memStoreCursor).NextDup, "A", "3"},
		{"next distinct key", "A", "2", (*memStoreCursor).NextNoDup, "B", "1"},
		{"previous", "A", "2", (*memStoreCursor).Prev, "A", "1"},
		{"previous from last", "B", "1", (*memStoreCursor).Prev, "A", "3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMemStore()
			for _, pair := range [][2]string{{"A", "1"}, {"A", "2"}, {"A", "3"}, {"B", "1"}} {
				require.NoError(t, s.Put(kv.TblAccountHistoryVals, []byte(pair[0]), []byte(pair[1])))
			}
			c := s.newCursor(kv.TblAccountHistoryVals)
			defer c.Close()
			k, v, err := c.SeekBothExact([]byte(tc.key), []byte(tc.value))
			require.NoError(t, err)
			require.Equal(t, []byte(tc.key), k)
			require.Equal(t, []byte(tc.value), v)
			require.NoError(t, c.DeleteCurrent())
			k, v, err = tc.move(c)
			require.NoError(t, err)
			require.Equal(t, []byte(tc.wantKey), k)
			require.Equal(t, []byte(tc.wantValue), v)
		})
	}
}

func TestMemStore_NextDupPastLastDuplicate(t *testing.T) {
	for _, tc := range []struct {
		name      string
		key       string
		value     string
		delete    bool
		then      func(*memStoreCursor) ([]byte, []byte, error)
		wantKey   string
		wantValue string
	}{
		{"current", "A", "3", false, (*memStoreCursor).Current, "A", "3"},
		{"next", "A", "3", false, (*memStoreCursor).Next, "B", "1"},
		{"next distinct key", "A", "3", false, (*memStoreCursor).NextNoDup, "B", "1"},
		{"next after delete", "A", "3", true, (*memStoreCursor).Next, "B", "1"},
		{"next distinct key after delete", "A", "3", true, (*memStoreCursor).NextNoDup, "B", "1"},
		{"previous from last", "B", "2", false, (*memStoreCursor).Prev, "B", "1"},
		{"previous after deleting last", "B", "2", true, (*memStoreCursor).Prev, "B", "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMemStore()
			for _, pair := range [][2]string{{"A", "1"}, {"A", "2"}, {"A", "3"}, {"B", "1"}, {"B", "2"}} {
				require.NoError(t, s.Put(kv.TblAccountHistoryVals, []byte(pair[0]), []byte(pair[1])))
			}
			c := s.newCursor(kv.TblAccountHistoryVals)
			defer c.Close()
			_, _, err := c.SeekBothExact([]byte(tc.key), []byte(tc.value))
			require.NoError(t, err)
			if tc.delete {
				require.NoError(t, c.DeleteCurrent())
			}
			k, v, err := c.NextDup()
			require.NoError(t, err)
			require.Nil(t, k)
			require.Nil(t, v)
			k, v, err = tc.then(c)
			require.NoError(t, err)
			require.Equal(t, []byte(tc.wantKey), k)
			require.Equal(t, []byte(tc.wantValue), v)
		})
	}
}

func TestMemStore_CurrentAfterDelete(t *testing.T) {
	for _, tc := range []struct {
		name      string
		table     string
		key       string
		value     string
		wantKey   []byte
		wantValue []byte
	}{
		{"next entry", kv.TblAccountHistoryVals, "A", "2", []byte("A"), []byte("3")},
		{"next key", kv.TblAccountHistoryVals, "A", "3", []byte("B"), []byte("1")},
		{"last entry", kv.TblAccountHistoryVals, "B", "1", nil, nil},
		{"non-dupsort", kv.HeaderNumber, "A", "3", []byte("B"), []byte("1")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMemStore()
			pairs := [][2]string{{"A", "1"}, {"A", "2"}, {"A", "3"}, {"B", "1"}}
			if tc.table == kv.HeaderNumber {
				pairs = [][2]string{{"A", "3"}, {"B", "1"}}
			}
			for _, pair := range pairs {
				require.NoError(t, s.Put(tc.table, []byte(pair[0]), []byte(pair[1])))
			}
			c := s.newCursor(tc.table)
			defer c.Close()
			k, v, err := c.SeekExact([]byte(tc.key))
			require.NoError(t, err)
			for err == nil && k != nil && string(v) != tc.value {
				k, v, err = c.Next()
			}
			require.NoError(t, err)
			require.Equal(t, tc.value, string(v))
			require.NoError(t, c.DeleteCurrent())
			k, v, err = c.Current()
			require.NoError(t, err)
			require.Equal(t, tc.wantKey, k)
			require.Equal(t, tc.wantValue, v)
			k, v, err = c.Next()
			require.NoError(t, err)
			require.Equal(t, tc.wantKey, k)
			require.Equal(t, tc.wantValue, v)
		})
	}
}

func TestMemStore_DeleteExact(t *testing.T) {
	s := newMemStore()
	table := kv.TblAccountHistoryVals // dupsort

	require.NoError(t, s.Put(table, []byte("key1"), []byte("val1")))
	require.NoError(t, s.Put(table, []byte("key1"), []byte("val2")))

	c := s.newCursor(table)
	defer c.Close()

	require.NoError(t, c.DeleteExact([]byte("key1"), []byte("val1")))

	k, v, err := c.First()
	require.NoError(t, err)
	assert.Equal(t, []byte("key1"), k)
	assert.Equal(t, []byte("val2"), v)

	k, _, err = c.Next()
	require.NoError(t, err)
	assert.Nil(t, k)
}

func TestMemStore_EmptyTable(t *testing.T) {
	s := newMemStore()

	c := s.newCursor("empty")
	defer c.Close()

	k, v, err := c.First()
	require.NoError(t, err)
	assert.Nil(t, k)
	assert.Nil(t, v)

	k, v, err = c.Last()
	require.NoError(t, err)
	assert.Nil(t, k)
	assert.Nil(t, v)

	k, v, err = c.Seek([]byte("anything"))
	require.NoError(t, err)
	assert.Nil(t, k)
	assert.Nil(t, v)
}

// Every read returns stored slices clipped to their length, so a caller's append reallocates
// instead of writing into the store's spare capacity.
func TestMemStore_ReadsReturnClippedSlices(t *testing.T) {
	s := newMemStore()
	dup := kv.TblAccountHistoryVals
	// 5 bytes: bytes.Clone in Put rounds the capacity up, so an unclipped slice has spare room
	require.NoError(t, s.Put("test", []byte("key01"), []byte("val01")))
	require.NoError(t, s.Put(dup, []byte("key01"), []byte("val01")))
	require.NoError(t, s.Put(dup, []byte("key01"), []byte("val02")))
	require.NoError(t, s.Put("test", []byte("key02"), []byte("val02")))
	require.NoError(t, s.Put(dup, []byte("key02"), []byte("val01")))

	c, err := s.Cursor("test")
	require.NoError(t, err)
	defer c.Close()
	dc, err := s.CursorDupSort(dup)
	require.NoError(t, err)
	defer dc.Close()
	dups, err := s.RangeDupSort(dup, []byte("key01"), nil, nil, order.Asc, -1)
	require.NoError(t, err)
	_, vals, err := stream.ToArrayKV(dups)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("val01"), []byte("val02")}, vals)
	next := func(it stream.KV, err error) ([]byte, []byte, error) {
		require.NoError(t, err)
		return it.Next()
	}
	walk := func(f func(walker func(k, v []byte) error) error) ([]byte, []byte, error) {
		var k, v []byte
		err := f(func(wk, wv []byte) error { k, v = wk, wv; return nil })
		return k, v, err
	}
	onlyV := func(v []byte, err error) ([]byte, []byte, error) { return nil, v, err }

	for name, read := range map[string]func() ([]byte, []byte, error){
		"First":     c.First,
		"Last":      c.Last,
		"Seek":      func() ([]byte, []byte, error) { return c.Seek([]byte("key")) },
		"SeekExact": func() ([]byte, []byte, error) { return c.SeekExact([]byte("key01")) },
		"Current": func() ([]byte, []byte, error) {
			if _, _, err := c.First(); err != nil {
				return nil, nil, err
			}
			return c.Current()
		},
		"Next": func() ([]byte, []byte, error) {
			if _, _, err := c.First(); err != nil {
				return nil, nil, err
			}
			return c.Next()
		},
		"Prev": func() ([]byte, []byte, error) {
			if _, _, err := c.Last(); err != nil {
				return nil, nil, err
			}
			return c.Prev()
		},
		"GetOne": func() ([]byte, []byte, error) { return onlyV(s.GetOne("test", []byte("key01"))) },
		"Range":  func() ([]byte, []byte, error) { return next(s.Range("test", nil, nil, order.Asc, -1)) },
		"Prefix": func() ([]byte, []byte, error) { return next(s.Prefix("test", []byte("key"))) },
		"ForEach": func() ([]byte, []byte, error) {
			return walk(func(w func(k, v []byte) error) error { return s.ForEach("test", nil, w) })
		},
		"ForAmount": func() ([]byte, []byte, error) {
			return walk(func(w func(k, v []byte) error) error { return s.ForAmount("test", nil, 1, w) })
		},
		"RangeDupSort": func() ([]byte, []byte, error) {
			return next(s.RangeDupSort(dup, []byte("key01"), nil, nil, order.Asc, -1))
		},
		"FirstDup": func() ([]byte, []byte, error) {
			if _, _, err := dc.First(); err != nil {
				return nil, nil, err
			}
			return onlyV(dc.FirstDup())
		},
		"LastDup": func() ([]byte, []byte, error) {
			if _, _, err := dc.First(); err != nil {
				return nil, nil, err
			}
			return onlyV(dc.LastDup())
		},
		"NextDup": func() ([]byte, []byte, error) {
			if _, _, err := dc.First(); err != nil {
				return nil, nil, err
			}
			return dc.NextDup()
		},
		"NextNoDup": func() ([]byte, []byte, error) {
			if _, _, err := dc.First(); err != nil {
				return nil, nil, err
			}
			return dc.NextNoDup()
		},
		"SeekBothExact": func() ([]byte, []byte, error) { return dc.SeekBothExact([]byte("key01"), []byte("val02")) },
		"SeekBothRange": func() ([]byte, []byte, error) { return onlyV(dc.SeekBothRange([]byte("key01"), []byte("val"))) },
	} {
		k, v, err := read()
		require.NoError(t, err, name)
		require.NotEmpty(t, v, name)
		assert.Equal(t, len(k), cap(k), "%s key", name)
		assert.Equal(t, len(v), cap(v), "%s value", name)
	}
}

// --- Concurrent access tests ---

func TestMemStore_ConcurrentReadWrite(t *testing.T) {
	s := newMemStore()
	const numWriters = 4
	const numReaders = 4
	const numOps = 1000

	// Pre-populate
	for i := range 100 {
		require.NoError(t, s.Put("test", fmt.Appendf(nil, "key%04d", i), fmt.Appendf(nil, "val%04d", i)))
	}

	var wg sync.WaitGroup

	// Writers: continuously put new keys
	for w := range numWriters {
		wg.Go(func() {
			for i := range numOps {
				key := fmt.Sprintf("w%d-key%04d", w, i)
				val := fmt.Sprintf("w%d-val%04d", w, i)
				if err := s.Put("test", []byte(key), []byte(val)); err != nil {
					t.Errorf("Put error: %v", err)
					return
				}
			}
		})
	}

	// Readers: continuously read and iterate
	for range numReaders {
		wg.Go(func() {
			for range numOps {
				// Random reads
				_, _ = s.GetOne("test", []byte("key0050"))
				_, _ = s.Has("test", []byte("key0050"))

				// ForEach (partial)
				count := 0
				_ = s.ForEach("test", []byte("key00"), func(k, v []byte) error {
					count++
					if count >= 10 {
						return fmt.Errorf("stop")
					}
					return nil
				})
			}
		})
	}

	wg.Wait()

	// Verify all written data exists
	for w := range numWriters {
		for i := range numOps {
			key := fmt.Sprintf("w%d-key%04d", w, i)
			val := fmt.Sprintf("w%d-val%04d", w, i)
			v, err := s.GetOne("test", []byte(key))
			require.NoError(t, err)
			require.Equal(t, []byte(val), v, "key=%s", key)
		}
	}
}

func TestMemStore_ConcurrentCursors(t *testing.T) {
	s := newMemStore()
	const numGoroutines = 8
	const numOps = 500

	// Pre-populate with sorted data
	for i := range 200 {
		require.NoError(t, s.Put("test", fmt.Appendf(nil, "key%04d", i), fmt.Appendf(nil, "val%04d", i)))
	}

	var wg sync.WaitGroup

	// Concurrent cursor operations
	for range numGoroutines {
		wg.Go(func() {
			for range numOps {
				c := s.newCursor("test")

				// Iterate a few entries
				k, _, err := c.First()
				if err != nil {
					t.Errorf("First error: %v", err)
					c.Close()
					return
				}
				if k == nil {
					c.Close()
					continue
				}

				for range 5 {
					k, _, err = c.Next()
					if err != nil {
						t.Errorf("Next error: %v", err)
						break
					}
					if k == nil {
						break
					}
				}

				c.Close()
			}
		})
	}

	// Concurrent writer
	wg.Go(func() {
		for i := range numOps {
			key := fmt.Sprintf("ckey%04d", i)
			_ = s.Put("test", []byte(key), []byte("cval"))
		}
	})

	wg.Wait()
}

func TestMemStore_ConcurrentSequences(t *testing.T) {
	s := newMemStore()
	const numGoroutines = 8
	const numIncrements = 100

	var wg sync.WaitGroup
	for range numGoroutines {
		wg.Go(func() {
			for range numIncrements {
				_, err := s.IncrementSequence("counter", 1)
				if err != nil {
					t.Errorf("IncrementSequence error: %v", err)
					return
				}
			}
		})
	}

	wg.Wait()

	val, err := s.ReadSequence("counter")
	require.NoError(t, err)
	assert.Equal(t, uint64(numGoroutines*numIncrements), val)
}

func TestMemStore_ConcurrentRangeAndWrite(t *testing.T) {
	s := newMemStore()

	// Pre-populate
	for i := range 100 {
		require.NoError(t, s.Put("test", fmt.Appendf(nil, "key%04d", i), fmt.Appendf(nil, "val%04d", i)))
	}

	var wg sync.WaitGroup

	// Range iterators while writing
	for range 4 {
		wg.Go(func() {
			for range 200 {
				iter, err := s.Range("test", []byte("key0010"), []byte("key0090"), true, -1)
				if err != nil {
					t.Errorf("Range error: %v", err)
					return
				}
				count := 0
				for iter.HasNext() {
					k, _, err := iter.Next()
					if err != nil {
						t.Errorf("Range.Next error: %v", err)
						break
					}
					if k == nil {
						break
					}
					count++
				}
				iter.Close()
				// Should get roughly 80 entries (key0010..key0089)
				if count < 1 {
					t.Errorf("Range returned 0 entries")
				}
			}
		})
	}

	// Writer
	wg.Go(func() {
		for i := range 200 {
			key := fmt.Sprintf("key%04d", 1000+i)
			_ = s.Put("test", []byte(key), []byte("new"))
		}
	})

	wg.Wait()
}

func TestMemStore_ConcurrentDupSort(t *testing.T) {
	s := newMemStore()
	table := kv.TblAccountHistoryVals // dupsort table

	// Pre-populate
	for i := range 10 {
		for j := range 10 {
			require.NoError(t, s.Put(table,
				fmt.Appendf(nil, "key%02d", i),
				fmt.Appendf(nil, "val%02d", j)))
		}
	}

	var wg sync.WaitGroup

	// Concurrent readers with SeekBothRange
	for range 4 {
		wg.Go(func() {
			for range 200 {
				c := s.newCursor(table)
				v, err := c.SeekBothRange([]byte("key05"), []byte("val03"))
				if err != nil {
					t.Errorf("SeekBothRange error: %v", err)
					c.Close()
					return
				}
				if !bytes.HasPrefix(v, []byte("val")) {
					t.Errorf("unexpected value: %s", v)
				}
				c.Close()
			}
		})
	}

	// Concurrent writer
	wg.Go(func() {
		for i := range 200 {
			_ = s.Put(table,
				fmt.Appendf(nil, "key%02d", i%10),
				fmt.Appendf(nil, "new%04d", i))
		}
	})

	wg.Wait()
}

func TestMemStore_DeleteCurrentAfterDelete(t *testing.T) {
	for _, table := range []string{kv.TblAccountHistoryVals, kv.HeaderNumber} {
		t.Run(table, func(t *testing.T) {
			s := newMemStore()
			for _, k := range []string{"A", "B", "C"} {
				require.NoError(t, s.Put(table, []byte(k), []byte("1")))
			}
			c := s.newCursor(table)
			defer c.Close()
			_, _, err := c.SeekExact([]byte("A"))
			require.NoError(t, err)
			require.NoError(t, c.DeleteCurrent())
			require.NoError(t, c.DeleteCurrent())
			k, _, err := c.Current()
			require.NoError(t, err)
			require.Equal(t, []byte("C"), k)
			k, _, err = c.First()
			require.NoError(t, err)
			require.Equal(t, []byte("C"), k)
		})
	}
}

// newStoreBatch returns a batch of the given kind over an empty Go store.
func newStoreBatch(t *testing.T, kind string) *MemoryMutation {
	t.Helper()
	var batch *MemoryMutation
	var err error
	if kind == "mdbx" {
		batch, err = NewMemoryBatchMDBX(nil, t.TempDir(), log.New())
	} else {
		batch, err = NewMemoryBatch(nil)
	}
	require.NoError(t, err)
	t.Cleanup(batch.Close)
	batch.readTx = newMemStore()
	return batch
}

// failingCursor returns the error shape of the MDBX cursors and leaves the wrapped cursor in place.
type failingCursor struct {
	kv.RwCursorDupSort
	err error
}

func (c failingCursor) First() ([]byte, []byte, error)           { return []byte{}, nil, c.err }
func (c failingCursor) Last() ([]byte, []byte, error)            { return []byte{}, nil, c.err }
func (c failingCursor) Seek([]byte) ([]byte, []byte, error)      { return []byte{}, nil, c.err }
func (c failingCursor) SeekExact([]byte) ([]byte, []byte, error) { return []byte{}, nil, c.err }
func (c failingCursor) SeekBothExact(_, _ []byte) ([]byte, []byte, error) {
	return []byte{}, nil, c.err
}
func (c failingCursor) SeekBothRange(_, _ []byte) ([]byte, error) { return nil, c.err }

func TestDeleteCurrentAfterCursorError(t *testing.T) {
	const table = kv.TblAccountHistoryVals
	key, value := []byte("B"), []byte("2")
	wantErr := errors.New("cursor failed")
	moves := map[string]func(*memoryMutationCursor) error{
		"First":         func(c *memoryMutationCursor) error { _, _, err := c.First(); return err },
		"Last":          func(c *memoryMutationCursor) error { _, _, err := c.Last(); return err },
		"Seek":          func(c *memoryMutationCursor) error { _, _, err := c.Seek(key); return err },
		"SeekExact":     func(c *memoryMutationCursor) error { _, _, err := c.SeekExact(key); return err },
		"SeekBothExact": func(c *memoryMutationCursor) error { _, _, err := c.SeekBothExact(key, value); return err },
		"SeekBothRange": func(c *memoryMutationCursor) error { _, err := c.SeekBothRange(key, value); return err },
	}
	for _, kind := range []string{"memory", "mdbx"} {
		for _, failing := range []string{"cleared", "memory layer", "backing layer"} {
			for name, move := range moves {
				t.Run(kind+"/"+failing+"/"+name, func(t *testing.T) {
					batch := newStoreBatch(t, kind)
					if failing == "cleared" {
						require.NoError(t, batch.ClearTable(table))
					}
					require.NoError(t, batch.Put(table, key, value))
					cur, err := batch.RwCursorDupSort(table)
					require.NoError(t, err)
					defer cur.Close()
					c := cur.(*memoryMutationCursor)
					k, _, err := c.First()
					require.NoError(t, err)
					require.Equal(t, key, k)

					if failing == "backing layer" {
						c.cursor = failingCursor{c.cursor.(kv.RwCursorDupSort), wantErr}
					} else {
						c.memCursor = failingCursor{c.memCursor, wantErr}
					}
					require.ErrorIs(t, move(c), wantErr)
					k, _, err = c.Current()
					require.NoError(t, err)
					assert.Nil(t, k)
					require.NoError(t, c.DeleteCurrent())
					require.NoError(t, c.DeleteCurrentDuplicates())
					rows, err := batch.memTx.Cursor(table)
					require.NoError(t, err)
					defer rows.Close()
					k, v, err := rows.First()
					require.NoError(t, err)
					require.Equal(t, key, k)
					require.Equal(t, value, v)
				})
			}
		}
	}
}

// clearHookTx runs hooks right before and right after the table is cleared.
type clearHookTx struct {
	kv.RwTx
	beforeClear, afterClear func()
}

func (tx clearHookTx) ClearTable(table string) error {
	tx.beforeClear()
	defer tx.afterClear()
	return tx.RwTx.ClearTable(table)
}

func TestClearTableDropsPositionOfConcurrentSeek(t *testing.T) {
	const table = kv.HeaderNumber
	for _, kind := range []string{"memory", "mdbx"} {
		t.Run(kind, func(t *testing.T) {
			batch := newStoreBatch(t, kind)
			require.NoError(t, batch.readTx.(*memStore).Put(table, []byte("A"), []byte("old")))
			require.NoError(t, batch.Put(table, []byte("A"), []byte("new")))
			c, err := batch.RwCursor(table)
			require.NoError(t, err)
			defer c.Close()
			late, err := batch.RwCursor(table)
			require.NoError(t, err)
			defer late.Close()

			memTx := batch.memTx
			batch.memTx = clearHookTx{memTx, func() {
				k, _, err := c.First()
				require.NoError(t, err)
				require.Equal(t, []byte("A"), k)
			}, func() {
				k, v, err := late.First()
				require.NoError(t, err)
				require.Nil(t, k, "backing row %s=%s is visible during the clear", k, v)
			}}
			require.NoError(t, batch.ClearTable(table))
			batch.memTx = memTx

			require.NoError(t, batch.Put(table, []byte("B"), []byte("2")))
			k, _, err := c.Current()
			require.NoError(t, err)
			require.Nil(t, k)
			require.NoError(t, c.DeleteCurrent())
			v, err := batch.GetOne(table, []byte("B"))
			require.NoError(t, err)
			require.Equal(t, []byte("2"), v)
		})
	}
}

// clearingCursor clears the table after a move has read its row.
type clearingCursor struct {
	kv.RwCursorDupSort
	clearTable func() error
}

func (c clearingCursor) clearAfter(k, v []byte, err error) ([]byte, []byte, error) {
	if err != nil {
		return nil, nil, err
	}
	k, v = bytes.Clone(k), bytes.Clone(v)
	return k, v, c.clearTable()
}

func (c clearingCursor) First() ([]byte, []byte, error) {
	return c.clearAfter(c.RwCursorDupSort.First())
}

func (c clearingCursor) Last() ([]byte, []byte, error) { return c.clearAfter(c.RwCursorDupSort.Last()) }

func (c clearingCursor) Seek(seek []byte) ([]byte, []byte, error) {
	return c.clearAfter(c.RwCursorDupSort.Seek(seek))
}

func (c clearingCursor) SeekBothRange(key, value []byte) ([]byte, error) {
	v, err := c.RwCursorDupSort.SeekBothRange(key, value)
	_, v, err = c.clearAfter(nil, v, err)
	return v, err
}

func TestClearTableDuringSeekDropsPosition(t *testing.T) {
	const table = kv.TblAccountHistoryVals
	for _, kind := range []string{"memory", "mdbx"} {
		for name, move := range map[string]func(c *memoryMutationCursor) ([]byte, []byte, error){
			"First": (*memoryMutationCursor).First,
			"Last":  (*memoryMutationCursor).Last,
			"Seek":  func(c *memoryMutationCursor) ([]byte, []byte, error) { return c.Seek([]byte("A")) },
			"SeekBothExact": func(c *memoryMutationCursor) ([]byte, []byte, error) {
				return c.SeekBothExact([]byte("A"), []byte("1"))
			},
		} {
			t.Run(kind+"/"+name, func(t *testing.T) {
				batch := newStoreBatch(t, kind)
				require.NoError(t, batch.Put(table, []byte("A"), []byte("1")))
				cur, err := batch.RwCursorDupSort(table)
				require.NoError(t, err)
				defer cur.Close()
				c := cur.(*memoryMutationCursor)
				c.memCursor = clearingCursor{c.memCursor, func() error { return batch.ClearTable(table) }}
				k, _, err := move(c)
				require.NoError(t, err)
				require.Equal(t, []byte("A"), k)

				require.NoError(t, batch.Put(table, []byte("B"), []byte("2")))
				require.NoError(t, c.DeleteCurrent())
				other, err := batch.RwCursorDupSort(table)
				require.NoError(t, err)
				defer other.Close()
				k, v, err := other.First()
				require.NoError(t, err)
				require.Equal(t, "B=2", fmt.Sprintf("%s=%s", k, v))
			})
		}
	}
}

func TestDeleteCurrentChecksPositionUnderLock(t *testing.T) {
	const table = kv.HeaderNumber
	key := []byte("A")
	for name, del := range map[string]func(*memoryMutationCursor) error{
		"DeleteCurrent":           (*memoryMutationCursor).DeleteCurrent,
		"DeleteCurrentDuplicates": (*memoryMutationCursor).DeleteCurrentDuplicates,
	} {
		t.Run(name, func(t *testing.T) {
			batch := newStoreBatch(t, "memory")
			require.NoError(t, batch.Put(table, key, []byte("1")))
			cur, err := batch.RwCursorDupSort(table)
			require.NoError(t, err)
			defer cur.Close()
			k, _, err := cur.First()
			require.NoError(t, err)
			require.Equal(t, key, k)

			done := make(chan error, 1)
			func() {
				batch.mu.Lock()
				defer batch.mu.Unlock()
				go func() { done <- del(cur.(*memoryMutationCursor)) }()
				select {
				case <-done:
					t.Fatal("did not wait for the batch lock")
				case <-time.After(20 * time.Millisecond):
				}
				// a clear and a write while the lock is held
				batch.tableDeletionsLocked(table).clears.Add(1)
				require.NoError(t, batch.memTx.ClearTable(table))
				require.NoError(t, batch.memTx.Put(table, key, []byte("2")))
			}()
			require.NoError(t, <-done)
			v, err := batch.GetOne(table, key)
			require.NoError(t, err)
			require.Equal(t, []byte("2"), v)
		})
	}
}
