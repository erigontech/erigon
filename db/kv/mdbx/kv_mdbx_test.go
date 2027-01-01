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

package mdbx_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/erigontech/erigon/db/kv/mdbx"

	"github.com/c2h5oh/datasize"
	mdbxgo "github.com/erigontech/mdbx-go/mdbx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/concurrent"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
)

func BaseCaseDB(t *testing.T) kv.RwDB {
	t.Helper()
	path := t.TempDir()
	logger := log.New()
	table := "Table"
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, logger), path).WithTableCfg(func(defaultBuckets kv.TableCfg) kv.TableCfg {
		return kv.TableCfg{
			table:       kv.TableCfgItem{Flags: kv.DupSort},
			kv.Sequence: kv.TableCfgItem{},
		}
	}).MapSize(128 * datasize.MB).MustOpen()
	t.Cleanup(db.Close)
	return db
}

func TestChaindataReadahead(t *testing.T) {
	path := t.TempDir()
	t.Setenv("CHAINDATA_READAHEAD", "")
	mdbx.New(dbcfg.ChainDB, log.New()).Path(path).MapSize(128 * datasize.MB).MustOpen().Close()
	mdbx.SetPageCacheMemory(t, 1) // the database does not fit
	for _, test := range []struct {
		value           string
		wantNoReadahead bool
	}{
		{value: "", wantNoReadahead: true},
		{value: "false", wantNoReadahead: true},
		{value: "true", wantNoReadahead: false},
	} {
		t.Run("CHAINDATA_READAHEAD="+test.value, func(t *testing.T) {
			t.Setenv("CHAINDATA_READAHEAD", test.value)
			db := mdbx.New(dbcfg.ChainDB, log.New()).Path(path).MapSize(128 * datasize.MB).MustOpen()
			t.Cleanup(db.Close)
			require.Equal(t, test.wantNoReadahead, envHasNoReadahead(t, db))
		})
	}

	t.Setenv("CHAINDATA_READAHEAD", "true")
	opts := mdbx.New(dbcfg.TxPoolDB, log.New())
	require.True(t, opts.HasFlag(mdbxgo.NoReadahead))
}

func envHasNoReadahead(t *testing.T, db kv.RwDB) bool {
	t.Helper()
	flags, err := db.(*mdbx.MdbxKV).Env().Flags()
	require.NoError(t, err)
	return flags&mdbxgo.NoReadahead != 0
}

func TestChaindataReadaheadDefaultFollowsDatabaseSize(t *testing.T) {
	t.Setenv("CHAINDATA_READAHEAD", "")
	path := t.TempDir()
	open := func() kv.RwDB {
		return mdbx.New(dbcfg.ChainDB, log.New()).Path(path).MapSize(128 * datasize.MB).MustOpen()
	}
	open().Close()
	st, err := os.Stat(filepath.Join(path, "mdbx.dat"))
	require.NoError(t, err)
	dbSize := uint64(st.Size())
	require.NotZero(t, dbSize)

	for _, tc := range []struct {
		memory          uint64
		wantNoReadahead bool
	}{
		{memory: 2 * dbSize, wantNoReadahead: false},
		{memory: 2*dbSize - 1, wantNoReadahead: true},
	} {
		t.Run(fmt.Sprintf("memory %d, database %d", tc.memory, dbSize), func(t *testing.T) {
			mdbx.SetPageCacheMemory(t, tc.memory)
			db := open()
			t.Cleanup(db.Close)
			require.Equal(t, tc.wantNoReadahead, envHasNoReadahead(t, db))
		})
	}
}

func TestChaindataReadaheadExplicitFlagWins(t *testing.T) {
	t.Setenv("CHAINDATA_READAHEAD", "")
	mdbx.SetPageCacheMemory(t, uint64(datasize.TB))
	for name, setNoReadahead := range map[string]func(mdbx.MdbxOpts) mdbx.MdbxOpts{
		"AddFlags": func(o mdbx.MdbxOpts) mdbx.MdbxOpts { return o.AddFlags(mdbxgo.NoReadahead) },
		"Flags": func(o mdbx.MdbxOpts) mdbx.MdbxOpts {
			return o.Flags(func(f uint) uint { return f | mdbxgo.NoReadahead })
		},
		"Flags depending on WriteMap": func(o mdbx.MdbxOpts) mdbx.MdbxOpts {
			return o.WriteMap(true).Flags(func(f uint) uint {
				if f&mdbxgo.WriteMap != 0 {
					f |= mdbxgo.NoReadahead
				}
				return f
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			db := setNoReadahead(mdbx.New(dbcfg.ChainDB, log.New()).Path(t.TempDir()).MapSize(128 * datasize.MB)).MustOpen()
			t.Cleanup(db.Close)
			require.True(t, envHasNoReadahead(t, db))
		})
	}
}

func TestChaindataReadaheadTooBigForMemory(t *testing.T) {
	t.Setenv("CHAINDATA_READAHEAD", "")
	mdbx.SetPageCacheMemory(t, 1)
	for _, tc := range []struct {
		name            string
		set             func(mdbx.MdbxOpts) mdbx.MdbxOpts
		wantNoReadahead bool
	}{
		{"RemoveFlags turns readahead on", func(o mdbx.MdbxOpts) mdbx.MdbxOpts { return o.RemoveFlags(mdbxgo.NoReadahead) }, false},
		{"Flags turns readahead on", func(o mdbx.MdbxOpts) mdbx.MdbxOpts {
			return o.Flags(func(f uint) uint { return f &^ mdbxgo.NoReadahead })
		}, false},
		{"sync modes keep the automatic choice", func(o mdbx.MdbxOpts) mdbx.MdbxOpts { return o.Durable().SafeNoSync() }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := mdbx.New(dbcfg.ChainDB, log.New()).Path(t.TempDir()).MapSize(128 * datasize.MB)
			opts.MustOpen().Close() // the automatic choice reads the size of an existing mdbx.dat
			db := tc.set(opts).MustOpen()
			t.Cleanup(db.Close)
			require.Equal(t, tc.wantNoReadahead, envHasNoReadahead(t, db))
		})
	}
}

func TestFlagsCallsFOnceWithTheFlags(t *testing.T) {
	for _, value := range []string{"", "false"} {
		t.Run("CHAINDATA_READAHEAD="+value, func(t *testing.T) {
			t.Setenv("CHAINDATA_READAHEAD", value)
			opts := mdbx.New(dbcfg.ChainDB, log.New())
			var calls []uint
			opts.Flags(func(f uint) uint { calls = append(calls, f); return f })
			require.Equal(t, []uint{mdbx.OptsFlags(opts)}, calls)
		})
	}
}

// An Accede open takes the mode flags of a writer in another process: in-process, the second open fails.
func TestChaindataOpenLogShowsTheAccededReadahead(t *testing.T) {
	if path := os.Getenv("MDBX_TEST_FIRST_WRITER"); path != "" {
		t.Setenv("CHAINDATA_READAHEAD", "false")
		db := mdbx.New(dbcfg.ChainDB, log.New()).Path(path).MapSize(128 * datasize.MB).MustOpen()
		defer db.Close()
		fmt.Println("first writer open")
		_, _ = io.ReadAll(os.Stdin) // hold the database until the parent closes stdin
		return
	}
	path := t.TempDir()
	firstWriter := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestChaindataOpenLogShowsTheAccededReadahead$")
	firstWriter.Env = append(os.Environ(), "MDBX_TEST_FIRST_WRITER="+path)
	stdin, err := firstWriter.StdinPipe()
	require.NoError(t, err)
	stdout, err := firstWriter.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, firstWriter.Start())
	t.Cleanup(func() { stdin.Close(); _ = firstWriter.Wait() })
	for lines := bufio.NewScanner(stdout); ; {
		require.True(t, lines.Scan(), "the first writer exited before it opened the database")
		if lines.Text() == "first writer open" {
			break
		}
	}

	t.Setenv("CHAINDATA_READAHEAD", "true")
	var logs bytes.Buffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
	db := mdbx.New(dbcfg.ChainDB, logger).Path(path).Accede(true).MustOpen()
	t.Cleanup(db.Close)
	require.True(t, envHasNoReadahead(t, db), "an Accede writer takes the flags of the first writer")
	require.Contains(t, logs.String(), "readaheadAllowed=false")
}

func TestReadaheadFits(t *testing.T) {
	const gb = uint64(datasize.GB)
	require.True(t, mdbx.ReadaheadFits(0, 16*gb), "a new database")
	require.True(t, mdbx.ReadaheadFits(24*gb, 62*gb))
	require.True(t, mdbx.ReadaheadFits(24*gb, 48*gb))
	require.False(t, mdbx.ReadaheadFits(24*gb, 32*gb))
	require.False(t, mdbx.ReadaheadFits(24*gb, 16*gb))
	require.True(t, mdbx.ReadaheadFits(24*gb, 0), "unknown memory keeps readahead")
}

func BaseCase(t *testing.T) (kv.RwDB, kv.RwTx, kv.RwCursorDupSort) {
	t.Helper()
	db := BaseCaseDB(t)
	table := "Table"

	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)

	c, err := tx.RwCursorDupSort(table)
	require.NoError(t, err)
	t.Cleanup(c.Close)

	// Insert some dupsorted records
	require.NoError(t, c.Put([]byte("key1"), []byte("value1.1")))
	require.NoError(t, c.Put([]byte("key3"), []byte("value3.1")))
	require.NoError(t, c.Put([]byte("key1"), []byte("value1.3")))
	require.NoError(t, c.Put([]byte("key3"), []byte("value3.3")))

	return db, tx, c
}

func iteration(t *testing.T, c kv.RwCursorDupSort, start []byte, val []byte) ([]string, []string) {
	t.Helper()
	var keys []string
	var values []string
	var err error
	i := 0
	for k, v, err := start, val, err; k != nil; k, v, err = c.Next() {
		require.NoError(t, err)
		keys = append(keys, string(k))
		values = append(values, string(v))
		i += 1
	}
	for ind := i; ind > 1; ind-- {
		_, _, err = c.Prev()
		require.NoError(t, err)
	}

	return keys, values
}

// A served request and a caller that must not wait are both refused at the read-tx limit of a local database.
func TestBeginRoRefusesAtReadTxLimit(t *testing.T) {
	db := mdbx.New(dbcfg.ChainDB, log.New()).InMem(t.TempDir()).RoTxsLimiter(concurrent.NewSemaphore(1)).MustOpen()
	defer db.Close()
	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err = db.BeginRo(kv.WithRequestAcquire(ctx)) //nolint:gocritic // the limiter refuses the tx.
	require.ErrorIs(t, err, kv.ErrReadTxLimitExceeded)
	_, err = db.BeginRo(kv.WithNonBlockingAcquire(ctx)) //nolint:gocritic // the limiter refuses the tx.
	require.ErrorIs(t, err, kv.ErrReadTxLimitExceeded)
}

func TestSeekBothRange(t *testing.T) {
	_, _, c := BaseCase(t)

	v, err := c.SeekBothRange([]byte("key2"), []byte("value1.2"))
	require.NoError(t, err)
	// SeekBothRange does exact match of the key, but range match of the value, so we get nil here
	require.Nil(t, v)

	v, err = c.SeekBothRange([]byte("key3"), []byte("value3.2"))
	require.NoError(t, err)
	require.Equal(t, "value3.3", string(v))
}

func TestRangeWriteAtBound(t *testing.T) {
	db := BaseCaseDB(t)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, key := range []byte{1, 3, 5} {
			if err := tx.Put(kv.Sequence, []byte{key}, []byte{key}); err != nil {
				return err
			}
		}
		return nil
	}))
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	it, err := tx.Range(kv.Sequence, nil, []byte{5}, order.Asc, kv.Unlim)
	require.NoError(t, err)
	defer it.Close()

	require.True(t, it.HasNext())
	k, _, err := it.Next()
	require.NoError(t, err)
	require.Equal(t, []byte{1}, k)
	require.True(t, it.HasNext())
	require.NoError(t, tx.Delete(kv.Sequence, []byte{3}))
	require.False(t, it.HasNext())
}

func TestRangeReadOnly(t *testing.T) {
	db, tx, _ := BaseCase(t)
	require.NoError(t, tx.Commit())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ro, err := db.BeginRo(ctx)
	require.NoError(t, err)
	defer ro.Rollback()

	for _, tc := range []struct {
		from, to []byte
		asc      order.By
		want     []string
	}{
		{nil, nil, order.Asc, []string{"1.1", "1.3", "3.1", "3.3"}},
		{[]byte("key1"), []byte("key3"), order.Asc, []string{"1.1", "1.3"}},
		{[]byte("key2"), []byte("key1"), order.Desc, nil},
		{[]byte("key1"), nil, order.Desc, []string{"1.3", "1.1"}},
		{[]byte("key3"), []byte("key1"), order.Desc, []string{"3.3", "3.1"}},
		{[]byte{0xff}, nil, order.Desc, []string{"3.3", "3.1", "1.3", "1.1"}},
	} {
		t.Run(fmt.Sprintf("%x/%t", tc.from, tc.asc), func(t *testing.T) {
			it, err := ro.Range("Table", tc.from, tc.to, tc.asc, kv.Unlim)
			require.NoError(t, err)
			defer it.Close()
			for _, suffix := range tc.want {
				require.True(t, it.HasNext())
				require.True(t, it.HasNext())
				k, v, err := it.Next()
				require.NoError(t, err)
				require.Equal(t, "key"+suffix[:1], string(k))
				require.Equal(t, "value"+suffix, string(v))
			}
			require.False(t, it.HasNext())
		})
	}

	it, err := ro.Range("Table", nil, nil, order.Asc, kv.Unlim)
	require.NoError(t, err)
	defer it.Close()
	cancel()
	_, _, err = it.Next()
	require.ErrorIs(t, err, context.Canceled)
}

func TestRange(t *testing.T) {
	t.Run("Asc", func(t *testing.T) {
		_, tx, _ := BaseCase(t)

		//[from, to)
		it, err := tx.Range("Table", []byte("key1"), []byte("key3"), order.Asc, kv.Unlim)
		require.NoError(t, err)
		require.True(t, it.HasNext())
		k, v, err := it.Next()
		require.NoError(t, err)
		require.Equal(t, "key1", string(k))
		require.Equal(t, "value1.1", string(v))

		require.True(t, it.HasNext())
		k, v, err = it.Next()
		require.NoError(t, err)
		require.Equal(t, "key1", string(k))
		require.Equal(t, "value1.3", string(v))

		require.False(t, it.HasNext())
		require.False(t, it.HasNext())

		// [from, nil) means [from, INF)
		it, err = tx.Range("Table", []byte("key1"), nil, order.Asc, kv.Unlim)
		require.NoError(t, err)
		cnt := 0
		for it.HasNext() {
			_, _, err := it.Next()
			require.NoError(t, err)
			cnt++
		}
		require.Equal(t, 4, cnt)
	})
	t.Run("Desc", func(t *testing.T) {
		_, tx, _ := BaseCase(t)

		//[from, to)
		it, err := tx.Range("Table", []byte("key3"), []byte("key1"), order.Desc, kv.Unlim)
		require.NoError(t, err)
		require.True(t, it.HasNext())
		k, v, err := it.Next()
		require.NoError(t, err)
		require.Equal(t, "key3", string(k))
		require.Equal(t, "value3.3", string(v))

		require.True(t, it.HasNext())
		k, v, err = it.Next()
		require.NoError(t, err)
		require.Equal(t, "key3", string(k))
		require.Equal(t, "value3.1", string(v))

		require.False(t, it.HasNext())

		it, err = tx.Range("Table", nil, nil, order.Desc, 2)
		require.NoError(t, err)

		cnt := 0
		for it.HasNext() {
			_, _, err := it.Next()
			require.NoError(t, err)
			cnt++
		}
		require.Equal(t, 2, cnt)
	})
}

func TestRangeDupSortReadOnly(t *testing.T) {
	db, tx, _ := BaseCase(t)
	require.NoError(t, tx.Put("Table", []byte("key4"), []byte{}))
	require.NoError(t, tx.Put("Table", []byte{}, []byte("empty")))
	require.NoError(t, tx.Commit())
	ro, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer ro.Rollback()

	for _, tc := range []struct {
		key  []byte
		from []byte
		asc  order.By
		want []string
	}{
		{nil, nil, order.Asc, nil},
		{nil, []byte("e"), order.Desc, nil},
		{[]byte{}, nil, order.Asc, []string{"empty"}},
		{[]byte{}, []byte("e"), order.Desc, []string{"empty"}},
		{[]byte("key1"), nil, order.Asc, []string{"value1.1", "value1.3"}},
		{[]byte("key1"), []byte("value1.2"), order.Asc, []string{"value1.3"}},
		{[]byte("key1"), []byte("value1"), order.Desc, []string{"value1.3", "value1.1"}},
		{[]byte("key1"), []byte("value1.2"), order.Desc, []string{"value1.1"}},
		{[]byte("key1"), []byte("z"), order.Asc, nil},
		{[]byte("key1"), []byte("a"), order.Desc, nil},
		{[]byte("key2"), []byte("value"), order.Asc, nil},
		{[]byte("key2"), []byte("value"), order.Desc, nil},
		{[]byte("key1"), []byte{}, order.Asc, []string{"value1.1", "value1.3"}},
		{[]byte("key4"), nil, order.Asc, []string{""}},
	} {
		t.Run(fmt.Sprintf("%#v/%#v/%t", tc.key, tc.from, tc.asc), func(t *testing.T) {
			it, err := ro.RangeDupSort("Table", tc.key, tc.from, nil, tc.asc, kv.Unlim)
			require.NoError(t, err)
			defer it.Close()
			for _, want := range tc.want {
				require.True(t, it.HasNext())
				k, v, err := it.Next()
				require.NoError(t, err)
				require.Equal(t, tc.key, k)
				require.Equal(t, want, string(v))
			}
			require.False(t, it.HasNext())
		})
	}
}

func TestRangeDupSortInterleaved(t *testing.T) {
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.New()), t.TempDir()).WithTableCfg(func(_ kv.TableCfg) kv.TableCfg {
		return kv.TableCfg{
			"Table": kv.TableCfgItem{Flags: kv.DupSort},
			"Other": kv.TableCfgItem{Flags: kv.DupSort},
		}
	}).MapSize(128 * datasize.MB).MustOpen()
	t.Cleanup(db.Close)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, p := range [][3]string{
			{"Table", "key1", "value1.1"},
			{"Table", "key1", "value1.3"},
			{"Table", "key3", "value3.1"},
			{"Table", "key3", "value3.3"},
			{"Other", "key1", "other1.1"},
			{"Other", "key1", "other1.3"},
		} {
			if err := tx.Put(p[0], []byte(p[1]), []byte(p[2])); err != nil {
				return err
			}
		}
		return nil
	}))
	ro, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer ro.Rollback()

	open := func(table, key string, asc order.By) stream.KV {
		it, err := ro.RangeDupSort(table, []byte(key), nil, nil, asc, kv.Unlim)
		require.NoError(t, err)
		return it
	}
	next := func(it stream.KV, key, value string) {
		require.True(t, it.HasNext())
		k, v, err := it.Next()
		require.NoError(t, err)
		require.Equal(t, key, string(k))
		require.Equal(t, value, string(v))
	}

	first := open("Table", "key1", order.Asc)
	second := open("Table", "key3", order.Asc)
	next(first, "key1", "value1.1")
	next(second, "key3", "value3.1")
	first.Close()

	third := open("Table", "key1", order.Desc)
	first.Close()
	fourth := open("Table", "key3", order.Desc)
	next(third, "key1", "value1.3")
	next(fourth, "key3", "value3.3")
	next(second, "key3", "value3.3")
	next(third, "key1", "value1.1")
	next(fourth, "key3", "value3.1")
	require.False(t, second.HasNext())
	require.False(t, third.HasNext())
	require.False(t, fourth.HasNext())
	third.Close()

	miss := open("Table", "key2", order.Asc)
	require.False(t, miss.HasNext())
	miss.Close()

	other := open("Other", "key1", order.Asc)
	next(other, "key1", "other1.1")
	other.Close()

	other = open("Other", "key1", order.Desc)
	has, err := ro.Has("Other", []byte("key1"))
	require.NoError(t, err)
	require.True(t, has)
	next(other, "key1", "other1.3")
	next(other, "key1", "other1.1")
	require.False(t, other.HasNext())
	other.Close()

	after := open("Table", "key3", order.Asc)
	next(after, "key3", "value3.1")
	next(after, "key3", "value3.3")
	require.False(t, after.HasNext())
	after.Close()

	left := open("Table", "key1", order.Asc)
	next(left, "key1", "value1.1")
	ro.Rollback()
	left.Close()
	second.Close()
	fourth.Close()
}

func TestRangeDupSort(t *testing.T) {
	t.Run("Asc", func(t *testing.T) {
		_, tx, _ := BaseCase(t)

		//[from, to)
		it, err := tx.RangeDupSort("Table", []byte("key1"), nil, nil, order.Asc, -1)
		require.NoError(t, err)
		defer it.Close()
		require.True(t, it.HasNext())
		k, v, err := it.Next()
		require.NoError(t, err)
		require.Equal(t, "key1", string(k))
		require.Equal(t, "value1.1", string(v))

		require.True(t, it.HasNext())
		k, v, err = it.Next()
		require.NoError(t, err)
		require.Equal(t, "key1", string(k))
		require.Equal(t, "value1.3", string(v))

		require.False(t, it.HasNext())
		require.False(t, it.HasNext())

		// [from, nil) means [from, INF)
		it, err = tx.RangeDupSort("Table", []byte("key1"), []byte("value1"), nil, order.Asc, -1)
		require.NoError(t, err)
		_, vals, err := stream.ToArrayKV(it)
		require.NoError(t, err)
		require.Len(t, vals, 2)

		it, err = tx.RangeDupSort("Table", []byte("key1"), []byte("value1"), []byte("value1.3"), order.Asc, -1)
		require.NoError(t, err)
		_, vals, err = stream.ToArrayKV(it)
		require.NoError(t, err)
		require.Len(t, vals, 1)
	})
	t.Run("Desc", func(t *testing.T) {
		_, tx, _ := BaseCase(t)

		//[from, to)
		it, err := tx.RangeDupSort("Table", []byte("key1"), nil, nil, order.Desc, -1)
		require.NoError(t, err)
		require.True(t, it.HasNext())
		k, v, err := it.Next()
		require.NoError(t, err)
		require.Equal(t, "key1", string(k))
		require.Equal(t, "value1.3", string(v))

		require.True(t, it.HasNext())
		k, v, err = it.Next()
		require.NoError(t, err)
		require.Equal(t, "key1", string(k))
		require.Equal(t, "value1.1", string(v))

		require.False(t, it.HasNext())

		it, err = tx.RangeDupSort("Table", []byte("key1"), []byte("value1"), []byte("value0"), order.Desc, -1)
		require.NoError(t, err)
		_, vals, err := stream.ToArrayKV(it)
		require.NoError(t, err)
		require.Len(t, vals, 2)

		it, err = tx.RangeDupSort("Table", []byte("key1"), []byte("value1.3"), []byte("value1.1"), order.Desc, -1)
		require.NoError(t, err)
		_, vals, err = stream.ToArrayKV(it)
		require.NoError(t, err)
		require.Len(t, vals, 1)
	})
}

func TestRangeDupSortDescFromPrefixWithoutSuccessor(t *testing.T) {
	_, tx, _ := BaseCase(t)
	for _, from := range [][]byte{{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, {}} {
		it, err := tx.RangeDupSort("Table", []byte("key1"), from, nil, order.Desc, -1)
		require.NoError(t, err)
		_, vals, err := stream.ToArrayKV(it)
		require.NoError(t, err)
		require.Equal(t, [][]byte{[]byte("value1.3"), []byte("value1.1")}, vals, "from=%x", from)
	}
}

// TestRangeRwTxInterleavedWrite verifies that Range iterators remain correct
// when writes are interleaved with Next() calls on a read-write transaction.
// Without cursor.Current()-based iteration, the stored raw MDBX nextK pointer
// can be invalidated by copy-on-write page operations triggered by writes,
// causing HasNext() or Next() to return stale/wrong data.
func TestRangeRwTxInterleavedWrite(t *testing.T) {
	path := t.TempDir()
	logger := log.New()
	table := "Plain"
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, logger), path).WithTableCfg(func(_ kv.TableCfg) kv.TableCfg {
		return kv.TableCfg{table: kv.TableCfgItem{}}
	}).MapSize(128 * datasize.MB).MustOpen()
	t.Cleanup(db.Close)

	ctx := t.Context()
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)

	require.NoError(t, tx.Put(table, []byte{1}, []byte{10}))
	require.NoError(t, tx.Put(table, []byte{3}, []byte{30}))
	require.NoError(t, tx.Put(table, []byte{5}, []byte{50}))

	it, err := tx.Range(table, nil, nil, order.Asc, kv.Unlim)
	require.NoError(t, err)
	defer it.Close()

	// Read first item; internally cursor advances to {3}.
	require.True(t, it.HasNext())
	k, v, err := it.Next()
	require.NoError(t, err)
	require.Equal(t, []byte{1}, k)
	require.Equal(t, []byte{10}, v)

	// Write to {3} - the key cursor is now sitting on.
	// This triggers MDBX copy-on-write page operations that would invalidate a
	// stored raw nextK pointer (the bug before using cursor.Current()).
	require.NoError(t, tx.Put(table, []byte{3}, []byte("a longer value")))

	// Iterator must survive the write and reflect the updated value.
	require.True(t, it.HasNext())
	k, v, err = it.Next()
	require.NoError(t, err)
	require.Equal(t, []byte{3}, k)
	require.Equal(t, []byte("a longer value"), v)

	require.True(t, it.HasNext())
	k, v, err = it.Next()
	require.NoError(t, err)
	require.Equal(t, []byte{5}, k)
	require.Equal(t, []byte{50}, v)

	require.False(t, it.HasNext())
}

func TestRangeDupSortRwTxInterleavedWrite(t *testing.T) {
	db := BaseCaseDB(t)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	u64 := func(n uint64) []byte { return binary.BigEndian.AppendUint64(nil, n) }
	for _, n := range []uint64{10, 3000, 5000} {
		require.NoError(t, tx.Put("Table", []byte("key"), u64(n)))
	}

	it, err := tx.RangeDupSort("Table", []byte("key"), nil, u64(10_000), order.Asc, kv.Unlim)
	require.NoError(t, err)
	defer it.Close()

	require.True(t, it.HasNext())
	_, v, err := it.Next()
	require.NoError(t, err)
	require.Equal(t, u64(10), v)

	// moves the value the cursor sits on: the duplicates grow from a sub-page into a sub-tree
	for n := uint64(11); n < 3000; n++ {
		require.NoError(t, tx.Put("Table", []byte("key"), u64(n)))
	}

	var got []uint64
	for it.HasNext() {
		_, v, err := it.Next()
		require.NoError(t, err)
		got = append(got, binary.BigEndian.Uint64(v))
	}
	require.Equal(t, []uint64{3000, 5000}, got)
}

func TestLastDup(t *testing.T) {
	db, tx, _ := BaseCase(t)

	err := tx.Commit()
	require.NoError(t, err)
	roTx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer roTx.Rollback()

	roC, err := roTx.CursorDupSort("Table")
	require.NoError(t, err)
	defer roC.Close()

	var keys, vals []string
	var k, v []byte
	for k, _, err = roC.First(); err == nil && k != nil; k, _, err = roC.NextNoDup() {
		v, err = roC.LastDup()
		require.NoError(t, err)
		keys = append(keys, string(k))
		vals = append(vals, string(v))
	}
	require.NoError(t, err)
	require.Equal(t, []string{"key1", "key3"}, keys)
	require.Equal(t, []string{"value1.3", "value3.3"}, vals)
}

func TestPutGet(t *testing.T) {
	_, tx, c := BaseCase(t)

	require.NoError(t, c.Put([]byte(""), []byte("value1.1")))

	var v []byte
	v, err := tx.GetOne("Table", []byte("key1"))
	require.NoError(t, err)
	require.Equal(t, v, []byte("value1.1"))

	v, err = tx.GetOne("RANDOM", []byte("key1"))
	require.Error(t, err) // Error from non-existent bucket returns error
	require.Nil(t, v)
}

func TestIncrementRead(t *testing.T) {
	_, tx, _ := BaseCase(t)

	table := "Table"

	_, err := tx.IncrementSequence(table, uint64(12))
	require.NoError(t, err)
	chaV, err := tx.ReadSequence(table)
	require.NoError(t, err)
	require.Equal(t, uint64(12), chaV)
	_, err = tx.IncrementSequence(table, uint64(240))
	require.NoError(t, err)
	chaV, err = tx.ReadSequence(table)
	require.NoError(t, err)
	require.Equal(t, uint64(252), chaV)
}

func TestHasDelete(t *testing.T) {
	_, tx, _ := BaseCase(t)

	table := "Table"

	require.NoError(t, tx.Put(table, []byte("key2"), []byte("value2.1")))
	require.NoError(t, tx.Put(table, []byte("key4"), []byte("value4.1")))
	require.NoError(t, tx.Put(table, []byte("key5"), []byte("value5.1")))

	c, err := tx.RwCursorDupSort(table)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.DeleteExact([]byte("key1"), []byte("value1.1")))
	require.NoError(t, c.DeleteExact([]byte("key1"), []byte("value1.3")))
	require.NoError(t, c.DeleteExact([]byte("key1"), []byte("value1.1"))) // valid but already deleted
	require.NoError(t, c.DeleteExact([]byte("key2"), []byte("value1.1"))) // valid key but wrong value

	res, err := tx.Has(table, []byte("key1"))
	require.NoError(t, err)
	require.False(t, res)

	res, err = tx.Has(table, []byte("key2"))
	require.NoError(t, err)
	require.True(t, res)

	res, err = tx.Has(table, []byte("key3"))
	require.NoError(t, err)
	require.True(t, res) // There is another key3 left

	res, err = tx.Has(table, []byte("k"))
	require.NoError(t, err)
	require.False(t, res)
}

func TestForAmount(t *testing.T) {
	_, tx, _ := BaseCase(t)

	table := "Table"

	require.NoError(t, tx.Put(table, []byte("key2"), []byte("value2.1")))
	require.NoError(t, tx.Put(table, []byte("key4"), []byte("value4.1")))
	require.NoError(t, tx.Put(table, []byte("key5"), []byte("value5.1")))

	var keys []string

	err := tx.ForAmount(table, []byte("key3"), uint32(2), func(k, v []byte) error {
		keys = append(keys, string(k))
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"key3", "key3"}, keys)

	var keys1 []string

	err1 := tx.ForAmount(table, []byte("key1"), 100, func(k, v []byte) error {
		keys1 = append(keys1, string(k))
		return nil
	})
	require.NoError(t, err1)
	require.Equal(t, []string{"key1", "key1", "key2", "key3", "key3", "key4", "key5"}, keys1)

	var keys2 []string

	err2 := tx.ForAmount(table, []byte("value"), 100, func(k, v []byte) error {
		keys2 = append(keys2, string(k))
		return nil
	})
	require.NoError(t, err2)
	require.Nil(t, keys2)

	var keys3 []string

	err3 := tx.ForAmount(table, []byte("key1"), 0, func(k, v []byte) error {
		keys3 = append(keys3, string(k))
		return nil
	})
	require.NoError(t, err3)
	require.Nil(t, keys3)
}

func TestPrefix(t *testing.T) {
	_, tx, _ := BaseCase(t)

	table := "Table"
	var keys, keys1, keys2 []string
	kvs1, err := tx.Prefix(table, []byte("key"))
	require.NoError(t, err)
	defer kvs1.Close()
	for kvs1.HasNext() {
		k1, _, err := kvs1.Next()
		require.NoError(t, err)
		keys = append(keys, string(k1))
	}
	require.Equal(t, []string{"key1", "key1", "key3", "key3"}, keys)

	kvs2, err := tx.Prefix(table, []byte("key1"))
	require.NoError(t, err)
	defer kvs2.Close()
	for kvs2.HasNext() {
		k1, _, err := kvs2.Next()
		require.NoError(t, err)
		keys1 = append(keys1, string(k1))
	}
	require.Equal(t, []string{"key1", "key1"}, keys1)

	kvs3, err := tx.Prefix(table, []byte("e"))
	require.NoError(t, err)
	defer kvs3.Close()
	for kvs3.HasNext() {
		k1, _, err := kvs3.Next()
		require.NoError(t, err)
		keys2 = append(keys2, string(k1))
	}
	require.Nil(t, keys2)
}

func TestAppendFirstLast(t *testing.T) {
	_, tx, c := BaseCase(t)

	table := "Table"

	require.Error(t, tx.Append(table, []byte("key2"), []byte("value2.1")))
	require.NoError(t, tx.Append(table, []byte("key6"), []byte("value6.1")))
	require.Error(t, tx.Append(table, []byte("key4"), []byte("value4.1")))
	require.NoError(t, tx.AppendDup(table, []byte("key2"), []byte("value1.11")))

	k, v, err := c.First()
	require.NoError(t, err)
	require.Equal(t, k, []byte("key1"))
	require.Equal(t, v, []byte("value1.1"))

	keys, values := iteration(t, c, k, v)
	require.Equal(t, []string{"key1", "key1", "key2", "key3", "key3", "key6"}, keys)
	require.Equal(t, []string{"value1.1", "value1.3", "value1.11", "value3.1", "value3.3", "value6.1"}, values)

	k, v, err = c.Last()
	require.NoError(t, err)
	require.Equal(t, []byte("key6"), k)
	require.Equal(t, []byte("value6.1"), v)

	keys, values = iteration(t, c, k, v)
	require.Equal(t, []string{"key6"}, keys)
	require.Equal(t, []string{"value6.1"}, values)
}

func TestSeek(t *testing.T) {
	_, _, c := BaseCase(t)

	k, v, err := c.Seek([]byte("k"))
	require.NoError(t, err)
	keys, values := iteration(t, c, k, v)
	require.Equal(t, []string{"key1", "key1", "key3", "key3"}, keys)
	require.Equal(t, []string{"value1.1", "value1.3", "value3.1", "value3.3"}, values)

	k, v, err = c.Seek([]byte("key3"))
	require.NoError(t, err)
	keys, values = iteration(t, c, k, v)
	require.Equal(t, []string{"key3", "key3"}, keys)
	require.Equal(t, []string{"value3.1", "value3.3"}, values)

	k, v, err = c.Seek([]byte("xyz"))
	require.NoError(t, err)
	keys, values = iteration(t, c, k, v)
	require.Nil(t, keys)
	require.Nil(t, values)
}

func TestSeekExact(t *testing.T) {
	_, _, c := BaseCase(t)

	k, v, err := c.SeekExact([]byte("key3"))
	require.NoError(t, err)
	keys, values := iteration(t, c, k, v)
	require.Equal(t, []string{"key3", "key3"}, keys)
	require.Equal(t, []string{"value3.1", "value3.3"}, values)

	k, v, err = c.SeekExact([]byte("key"))
	require.NoError(t, err)
	keys, values = iteration(t, c, k, v)
	require.Nil(t, keys)
	require.Nil(t, values)
}

func TestSeekBothExact(t *testing.T) {
	_, _, c := BaseCase(t)

	k, v, err := c.SeekBothExact([]byte("key1"), []byte("value1.2"))
	require.NoError(t, err)
	keys, values := iteration(t, c, k, v)
	require.Nil(t, keys)
	require.Nil(t, values)

	k, v, err = c.SeekBothExact([]byte("key2"), []byte("value1.1"))
	require.NoError(t, err)
	keys, values = iteration(t, c, k, v)
	require.Nil(t, keys)
	require.Nil(t, values)

	k, v, err = c.SeekBothExact([]byte("key1"), []byte("value1.1"))
	require.NoError(t, err)
	keys, values = iteration(t, c, k, v)
	require.Equal(t, []string{"key1", "key1", "key3", "key3"}, keys)
	require.Equal(t, []string{"value1.1", "value1.3", "value3.1", "value3.3"}, values)

	k, v, err = c.SeekBothExact([]byte("key3"), []byte("value3.3"))
	require.NoError(t, err)
	keys, values = iteration(t, c, k, v)
	require.Equal(t, []string{"key3"}, keys)
	require.Equal(t, []string{"value3.3"}, values)
}

func TestNextDups(t *testing.T) {
	_, tx, _ := BaseCase(t)

	table := "Table"

	c, err := tx.RwCursorDupSort(table)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.DeleteExact([]byte("key1"), []byte("value1.1")))
	require.NoError(t, c.DeleteExact([]byte("key1"), []byte("value1.3")))
	require.NoError(t, c.DeleteExact([]byte("key3"), []byte("value3.1"))) // valid but already deleted
	require.NoError(t, c.DeleteExact([]byte("key3"), []byte("value3.3"))) // valid key but wrong value

	require.NoError(t, tx.Put(table, []byte("key2"), []byte("value1.1")))
	require.NoError(t, c.Put([]byte("key2"), []byte("value1.2")))
	require.NoError(t, c.Put([]byte("key3"), []byte("value1.6")))
	require.NoError(t, c.Put([]byte("key"), []byte("value1.7")))

	k, v, err := c.Current()
	require.NoError(t, err)
	keys, values := iteration(t, c, k, v)
	require.Equal(t, []string{"key", "key2", "key2", "key3"}, keys)
	require.Equal(t, []string{"value1.7", "value1.1", "value1.2", "value1.6"}, values)

	v, err = c.FirstDup()
	require.NoError(t, err)
	keys, values = iteration(t, c, k, v)
	require.Equal(t, []string{"key", "key2", "key2", "key3"}, keys)
	require.Equal(t, []string{"value1.7", "value1.1", "value1.2", "value1.6"}, values)

	k, v, err = c.NextNoDup()
	require.NoError(t, err)
	keys, values = iteration(t, c, k, v)
	require.Equal(t, []string{"key2", "key2", "key3"}, keys)
	require.Equal(t, []string{"value1.1", "value1.2", "value1.6"}, values)

	k, v, err = c.NextDup()
	require.NoError(t, err)
	keys, values = iteration(t, c, k, v)
	require.Equal(t, []string{"key2", "key3"}, keys)
	require.Equal(t, []string{"value1.2", "value1.6"}, values)

	v, err = c.LastDup()
	require.NoError(t, err)
	keys, values = iteration(t, c, k, v)
	require.Equal(t, []string{"key2", "key3"}, keys)
	require.Equal(t, []string{"value1.2", "value1.6"}, values)

	k, v, err = c.NextDup()
	require.NoError(t, err)
	keys, values = iteration(t, c, k, v)
	require.Nil(t, keys)
	require.Nil(t, values)

	k, v, err = c.NextNoDup()
	require.NoError(t, err)
	keys, values = iteration(t, c, k, v)
	require.Equal(t, []string{"key3"}, keys)
	require.Equal(t, []string{"value1.6"}, values)
}

func TestCurrentDup(t *testing.T) {
	_, _, c := BaseCase(t)

	count, err := c.CountDuplicates()
	require.NoError(t, err)
	require.Equal(t, uint64(2), count)

	require.Error(t, c.PutNoDupData([]byte("key3"), []byte("value3.3")))
	require.NoError(t, c.DeleteCurrentDuplicates())

	k, v, err := c.SeekExact([]byte("key1"))
	require.NoError(t, err)
	keys, values := iteration(t, c, k, v)
	require.Equal(t, []string{"key1", "key1"}, keys)
	require.Equal(t, []string{"value1.1", "value1.3"}, values)

	require.Equal(t, []string{"key1", "key1"}, keys)
	require.Equal(t, []string{"value1.1", "value1.3"}, values)
}

func TestDupDelete(t *testing.T) {
	_, tx, c := BaseCase(t)

	k, _, err := c.Current()
	require.NoError(t, err)
	require.Equal(t, []byte("key3"), k)

	err = c.DeleteCurrentDuplicates()
	require.NoError(t, err)

	err = c.Delete([]byte("key1"))
	require.NoError(t, err)

	// TODO: find better way
	count, err := tx.Count("Table")
	require.NoError(t, err)
	assert.Zero(t, count)
}

func TestDBSizeWithoutTx(t *testing.T) {
	db := BaseCaseDB(t)

	size, err := db.(*mdbx.MdbxKV).DBSize()
	require.NoError(t, err)
	require.Greater(t, size, uint64(0))

	var txSize uint64
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		txSize, err = tx.(*mdbx.MdbxTx).DBSize()
		return err
	}))
	require.Equal(t, txSize, size)
}

func TestBeginRoAfterClose(t *testing.T) {
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.New()), t.TempDir()).MustOpen()
	db.Close()
	_, err := db.BeginRo(t.Context())
	require.ErrorContains(t, err, "closed")
}

func TestBeginRwAfterClose(t *testing.T) {
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.New()), t.TempDir()).MustOpen()
	db.Close()
	_, err := db.BeginRw(t.Context())
	require.ErrorContains(t, err, "closed")
}

func TestBeginRoWithDoneContext(t *testing.T) {
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.New()), t.TempDir()).MustOpen()
	defer db.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := db.BeginRo(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

func TestBeginRwWithDoneContext(t *testing.T) {
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.New()), t.TempDir()).MustOpen()
	defer db.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := db.BeginRw(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

func testCloseWaitsAfterTxBegin(
	t *testing.T,
	count int,
	txBeginFunc func(kv.RwDB) (kv.Getter, error),
	txEndFunc func(kv.Getter) error,
) {
	t.Helper()
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.New()), t.TempDir()).MustOpen()
	var txs []kv.Getter
	for range count {
		tx, err := txBeginFunc(db)
		require.NoError(t, err)
		txs = append(txs, tx)
	}

	isClosed := &atomic.Bool{}
	closeDone := make(chan struct{})

	go func() {
		db.Close()
		isClosed.Store(true)
		close(closeDone)
	}()

	for _, tx := range txs {
		// arbitrary delay to give db.Close() a chance to exit prematurely
		time.Sleep(time.Millisecond * 20)
		assert.False(t, isClosed.Load())

		err := txEndFunc(tx)
		require.NoError(t, err)
	}

	<-closeDone
	assert.True(t, isClosed.Load())
}

func TestCloseWaitsAfterTxBegin(t *testing.T) {
	ctx := t.Context()
	t.Run("BeginRoAndCommit", func(t *testing.T) {
		testCloseWaitsAfterTxBegin(
			t,
			1,
			func(db kv.RwDB) (kv.Getter, error) { return db.BeginRo(ctx) },
			func(tx kv.Getter) error { tx.Rollback(); return nil },
		)
	})
	t.Run("BeginRoAndCommit3", func(t *testing.T) {
		testCloseWaitsAfterTxBegin(
			t,
			3,
			func(db kv.RwDB) (kv.Getter, error) { return db.BeginRo(ctx) },
			func(tx kv.Getter) error { tx.Rollback(); return nil },
		)
	})
	t.Run("BeginRoAndRollback", func(t *testing.T) {
		testCloseWaitsAfterTxBegin(
			t,
			1,
			func(db kv.RwDB) (kv.Getter, error) { return db.BeginRo(ctx) },
			func(tx kv.Getter) error { tx.Rollback(); return nil },
		)
	})
	t.Run("BeginRoAndRollback3", func(t *testing.T) {
		testCloseWaitsAfterTxBegin(
			t,
			3,
			func(db kv.RwDB) (kv.Getter, error) { return db.BeginRo(ctx) },
			func(tx kv.Getter) error { tx.Rollback(); return nil },
		)
	})
	t.Run("BeginRwAndCommit", func(t *testing.T) {
		testCloseWaitsAfterTxBegin(
			t,
			1,
			func(db kv.RwDB) (kv.Getter, error) { return db.BeginRw(ctx) },
			func(tx kv.Getter) error { tx.Rollback(); return nil },
		)
	})
	t.Run("BeginRwAndRollback", func(t *testing.T) {
		testCloseWaitsAfterTxBegin(
			t,
			1,
			func(db kv.RwDB) (kv.Getter, error) { return db.BeginRw(ctx) },
			func(tx kv.Getter) error { tx.Rollback(); return nil },
		)
	})
}

func TestCloseRacesBeginRo(t *testing.T) {
	for range 200 {
		db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.New()), t.TempDir()).MustOpen()
		start := make(chan struct{})
		var reads atomic.Int64
		var wg sync.WaitGroup
		for range 8 {
			read := func() bool {
				tx, err := db.BeginRo(context.Background())
				if err != nil {
					assert.EqualError(t, err, "db closed")
					return false
				}
				defer tx.Rollback()
				_, err = tx.GetOne(kv.Sequence, []byte("k"))
				assert.NoError(t, err)
				reads.Add(1)
				return true
			}
			wg.Go(func() {
				<-start
				for read() {
				}
			})
		}
		close(start)
		for reads.Load() < 8 { // Close only once readers are running
			runtime.Gosched()
		}
		db.Close()
		wg.Wait()
	}
}

// u64tob converts a uint64 into an 8-byte slice.
func u64tob(v uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, v)
	return b
}

// Ensure two functions can perform updates in a single batch.
func TestDB_Batch(t *testing.T) {
	_db := BaseCaseDB(t)
	table := "Table"
	db := _db.(*mdbx.MdbxKV)

	// Iterate over multiple updates in separate goroutines.
	n := 2
	ch := make(chan error, n)
	for i := range n {
		go func(i int) {
			ch <- db.Batch(func(tx kv.RwTx) error {
				return tx.Put(table, u64tob(uint64(i)), []byte{})
			})
		}(i)
	}

	// Check all responses to make sure there's no error.
	for range n {
		if err := <-ch; err != nil {
			t.Fatal(err)
		}
	}

	// Ensure data is correct.
	if err := db.View(t.Context(), func(tx kv.Tx) error {
		for i := range n {
			v, err := tx.GetOne(table, u64tob(uint64(i)))
			if err != nil {
				panic(err)
			}
			if v == nil {
				t.Errorf("key not found: %d", i)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDB_Batch_Panic(t *testing.T) {
	_db := BaseCaseDB(t)
	db := _db.(*mdbx.MdbxKV)

	var sentinel int
	bork := &sentinel
	var problem any
	var err error

	// Execute a function inside a batch that panics.
	func() {
		defer func() {
			if p := recover(); p != nil {
				problem = p
			}
		}()
		err = db.Batch(func(tx kv.RwTx) error {
			panic(bork)
		})
	}()

	// Verify there is no error.
	if g, e := err, error(nil); !errors.Is(g, e) {
		t.Fatalf("wrong error: %v != %v", g, e)
	}
	// Verify the panic was captured.
	if g, e := problem, bork; g != e {
		t.Fatalf("wrong error: %v != %v", g, e)
	}
}

func TestDB_BatchFull(t *testing.T) {
	_db := BaseCaseDB(t)
	table := "Table"
	db := _db.(*mdbx.MdbxKV)

	const size = 3
	// buffered so we never leak goroutines
	ch := make(chan error, size)
	put := func(i int) {
		ch <- db.Batch(func(tx kv.RwTx) error {
			return tx.Put(table, u64tob(uint64(i)), []byte{})
		})
	}

	db.MaxBatchSize = size
	// high enough to never trigger here
	db.MaxBatchDelay = 1 * time.Hour

	go put(1)
	go put(2)

	// Give the batch a chance to exhibit bugs.
	time.Sleep(10 * time.Millisecond)

	// not triggered yet
	select {
	case <-ch:
		t.Fatalf("batch triggered too early")
	default:
	}

	go put(3)

	// Check all responses to make sure there's no error.
	for range size {
		if err := <-ch; err != nil {
			t.Fatal(err)
		}
	}

	// Ensure data is correct.
	if err := db.View(t.Context(), func(tx kv.Tx) error {
		for i := 1; i <= size; i++ {
			v, err := tx.GetOne(table, u64tob(uint64(i)))
			if err != nil {
				panic(err)
			}
			if v == nil {
				t.Errorf("key not found: %d", i)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDB_BatchTime(t *testing.T) {
	_db := BaseCaseDB(t)
	table := "Table"
	db := _db.(*mdbx.MdbxKV)

	const size = 1
	// buffered so we never leak goroutines
	ch := make(chan error, size)
	put := func(i int) {
		ch <- db.Batch(func(tx kv.RwTx) error {
			return tx.Put(table, u64tob(uint64(i)), []byte{})
		})
	}

	db.MaxBatchSize = 1000
	db.MaxBatchDelay = 0

	go put(1)

	// Batch must trigger by time alone.

	// Check all responses to make sure there's no error.
	for range size {
		if err := <-ch; err != nil {
			t.Fatal(err)
		}
	}

	// Ensure data is correct.
	if err := db.View(t.Context(), func(tx kv.Tx) error {
		for i := 1; i <= size; i++ {
			v, err := tx.GetOne(table, u64tob(uint64(i)))
			if err != nil {
				return err
			}
			if v == nil {
				t.Errorf("key not found: %d", i)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestSequenceOps(t *testing.T) {
	table1 := []byte("Table132323")
	table2 := []byte("Table232232")
	t.Run("empty read", func(t *testing.T) {
		_, tx, _ := BaseCase(t)
		_, err := tx.ReadSequence(string(table1))
		require.NoError(t, err)
	})

	t.Run("putting things and reading back", func(t *testing.T) {
		_, tx, _ := BaseCase(t)
		t1, err := tx.IncrementSequence(string(table1), 5)
		require.NoError(t, err)
		require.Equal(t, uint64(0), t1)

		t2, err := tx.IncrementSequence(string(table2), 10)
		require.NoError(t, err)
		require.Equal(t, uint64(0), t2)

		t1, err = tx.ReadSequence(string(table1))
		require.NoError(t, err)
		require.Equal(t, uint64(5), t1)

		t2, err = tx.ReadSequence(string(table2))
		require.NoError(t, err)
		require.Equal(t, uint64(10), t2)
	})

	t.Run("reset sequence", func(t *testing.T) {
		_, tx, _ := BaseCase(t)
		t1, err := tx.ReadSequence(string(table1))
		require.NoError(t, err)
		require.Equal(t, uint64(0), t1)

		// increment sequence and then reset and test value
		// start
		t1, err = tx.IncrementSequence(string(table1), 5)
		require.NoError(t, err)
		require.Equal(t, uint64(0), t1)

		err = tx.ResetSequence(string(table1), 3)
		require.NoError(t, err)

		t1, err = tx.ReadSequence(string(table1))
		require.NoError(t, err)
		require.Equal(t, uint64(3), t1)
	})
}

func TestMdbxWithSyncBytes(t *testing.T) {
	db, err := mdbx.New(dbcfg.TemporaryDB, log.Root()).
		Path(t.TempDir()).
		MapSize(8 * datasize.GB).
		GrowthStep(16 * datasize.MB).
		Flags(func(f uint) uint { return f&^mdbxgo.Durable | mdbxgo.SafeNoSync }).
		PollerSyncPeriod(2 * time.Second).
		SyncBytes(20_000).
		DirtySpace(uint64(64 * datasize.MB)).
		// WithMetrics().
		Open(t.Context())
	if err != nil {
		t.Fatalf("failed to open mdbx")
	}
	t.Cleanup(db.Close)
}

func TestAutoRemove(t *testing.T) {
	logger := log.New()

	t.Run("autoRemove enabled", func(t *testing.T) {
		db := mdbx.New(dbcfg.TemporaryDB, logger).InMem(t.TempDir()).AutoRemove(true).MustOpen()
		mdbxDB := db.(*mdbx.MdbxKV)
		dbPath := mdbxDB.Path()

		require.DirExists(t, dbPath)
		db.Close()
		require.NoDirExists(t, dbPath)
	})
	t.Run("autoRemove disabled", func(t *testing.T) {
		db := mdbx.New(dbcfg.TemporaryDB, logger).InMem(t.TempDir()).AutoRemove(false).MustOpen()
		mdbxDB := db.(*mdbx.MdbxKV)
		dbPath := mdbxDB.Path()

		require.DirExists(t, dbPath)
		db.Close()
		require.DirExists(t, dbPath)
	})
}

func TestTxnDpLimitFromRealPageSize(t *testing.T) {
	path := t.TempDir()
	logger := log.New()
	const dirtySpace = uint64(1 * datasize.GB)

	open := func(requestedPageSize datasize.ByteSize) kv.RwDB {
		return mdbx.New(dbcfg.ChainDB, logger).Path(path).
			PageSize(requestedPageSize).DirtySpace(dirtySpace).MapSize(16 * datasize.GB).MustOpen()
	}

	db := open(16 * datasize.KB)
	require.Equal(t, 16*datasize.KB, db.PageSize())
	db.Close()

	// mdbx keeps the page size of an existing db, so the dirty-page limit must
	// follow the real page size - not the requested one
	db = open(4 * datasize.KB)
	defer db.Close()
	require.Equal(t, 16*datasize.KB, db.PageSize())

	dpLimit, err := db.(*mdbx.MdbxKV).Env().GetOption(mdbxgo.OptTxnDpLimit)
	require.NoError(t, err)
	require.Equal(t, dirtySpace/db.PageSize().Bytes(), dpLimit)
}

func TestBeginRoRenewedTxnSeesLatestCommit(t *testing.T) {
	db := BaseCaseDB(t)
	put := func(v uint64) {
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return tx.Put(kv.Sequence, []byte("k"), u64tob(v)) }))
	}
	get := func() []byte {
		tx, err := db.BeginRo(t.Context())
		require.NoError(t, err)
		defer tx.Rollback()
		v, err := tx.GetOne(kv.Sequence, []byte("k"))
		require.NoError(t, err)
		return bytes.Clone(v)
	}

	put(1)
	require.Equal(t, u64tob(1), get())
	put(2)
	require.Equal(t, u64tob(2), get(), "a read txn renewed from the pool must start on the latest commit")
}

func TestBeginRoRenewsPooledTxn(t *testing.T) {
	db := BaseCaseDB(t)
	pool := func() int { return mdbx.RoTxPoolLen(db.(*mdbx.MdbxKV)) }

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback() // a safety net: the explicit rollbacks below are what the test exercises
	parked := pool()
	tx.Rollback()
	require.Equal(t, parked+1, pool())

	tx, err = db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.Equal(t, parked, pool())
	tx.Rollback()
	require.Equal(t, parked+1, pool())
}

// TestCursorOnPooledTxn pins that a cursor opened on a read txn that came back from the
// pool reads through the renewal. Reuse itself is not asserted: mdbx hands a freed txn
// back at the same address, so CHandle equality holds whether or not pooling ran.
func TestCursorOnPooledTxn(t *testing.T) {
	db := BaseCaseDB(t)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.Sequence, []byte("k"), u64tob(1))
	}))

	first, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer first.Rollback() // a safety net: the explicit rollback below is what the test exercises
	first.Rollback()

	second, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer second.Rollback()

	c, err := second.Cursor(kv.Sequence)
	require.NoError(t, err)
	defer c.Close()
	_, v, err := c.SeekExact([]byte("k"))
	require.NoError(t, err)
	require.Equal(t, u64tob(1), v, "a cursor opened on a renewed txn must read through it")
}

func TestRollbackTwiceParksTxnOnce(t *testing.T) {
	db := BaseCaseDB(t)
	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	tx.Rollback()
	tx.Rollback()

	a, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer a.Rollback()
	b, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer b.Rollback()
	require.NotEqual(t, a.CHandle(), b.CHandle(), "two live read txns must never share one handle")
}

// A deferred sync leaves data unsynced after a commit, and mdbx only tests its deadline
// while committing - so without the background goroutine, data written and then left alone
// stays unsynced for good.
func TestDeferredSyncSyncsAfterWritesStop(t *testing.T) {
	open := func(o mdbx.MdbxOpts) kv.RwDB {
		db := o.Path(t.TempDir()).WithTableCfg(func(kv.TableCfg) kv.TableCfg { return kv.ChaindataTablesCfg }).MustOpen()
		t.Cleanup(db.Close)
		return db
	}
	writeOne := func(db kv.RwDB) {
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return tx.Put(kv.HeaderTD, []byte("k"), make([]byte, 4096))
		}))
	}
	unsynced := func(db kv.RwDB) uint {
		info, err := db.(*mdbx.MdbxKV).Env().Info(nil)
		require.NoError(t, err)
		return info.UnsyncedBytes
	}

	byDefault := open(mdbx.New(dbcfg.TemporaryDB, log.Root()).PollerSyncPeriod(time.Hour))
	writeOne(byDefault)
	require.NotZero(t, unsynced(byDefault), "every database defers its sync unless asked otherwise")

	deferred := open(mdbx.New(dbcfg.TemporaryDB, log.Root()).SafeNoSync().PollerSyncPeriod(50 * time.Millisecond))
	writeOne(deferred) // far below the byte threshold: only the deadline can sync this
	require.Eventually(t, func() bool { return unsynced(deferred) == 0 }, time.Second, 10*time.Millisecond,
		"the background sync never ran")

	durable := open(mdbx.New(dbcfg.TemporaryDB, log.Root()).Durable())
	writeOne(durable)
	require.Zero(t, unsynced(durable), "a durable database syncs within the commit")
}

// Close must join the background sync: it touches the env on every tick, and the env is gone
// once Close returns.
func TestDeferredSyncClosesWhileWriting(t *testing.T) {
	val := make([]byte, 4096)
	for range 3 {
		db := mdbx.New(dbcfg.TemporaryDB, log.Root()).Path(t.TempDir()).
			SafeNoSync().PollerSyncPeriod(time.Millisecond).
			WithTableCfg(func(kv.TableCfg) kv.TableCfg { return kv.ChaindataTablesCfg }).MustOpen()
		var wg sync.WaitGroup
		stop := make(chan struct{})
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if err := db.Update(t.Context(), func(tx kv.RwTx) error {
					return tx.Put(kv.HeaderTD, binary.BigEndian.AppendUint64(nil, uint64(i)), val)
				}); err != nil {
					return // the db is closing
				}
			}
		})
		time.Sleep(5 * time.Millisecond)
		db.Close() // while the writer is still running
		close(stop)
		wg.Wait()
	}
}

func TestDeferredSyncLeavesATipSizedCommitUnsynced(t *testing.T) {
	db := mdbx.New(dbcfg.TemporaryDB, log.Root()).Path(t.TempDir()).SafeNoSync().PollerSyncPeriod(time.Hour).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg { return kv.ChaindataTablesCfg }).MustOpen()
	t.Cleanup(db.Close)
	val := make([]byte, 4096)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		// These puts dirty 438 MB on 16 KB pages and 657 MB on 4 KB pages, where each value takes a 2-page overflow:
		// above 256 MB, below the bound.
		for i := range 80_000 {
			if err := tx.Put(kv.HeaderTD, binary.BigEndian.AppendUint64(nil, uint64(i)), val); err != nil {
				return err
			}
		}
		return nil
	}))
	info, err := db.(*mdbx.MdbxKV).Env().Info(nil)
	require.NoError(t, err)
	require.NotZero(t, info.UnsyncedBytes, "a tip-sized commit synced inside the commit")
}

func TestDeferredSyncBoundsAWriterThatNeverReleasesTheLock(t *testing.T) {
	period := time.Second
	db := mdbx.New(dbcfg.TemporaryDB, log.Root()).Path(t.TempDir()).SafeNoSync().PollerSyncPeriod(time.Hour).SyncInCommitIfUnsyncedFor(period).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg { return kv.ChaindataTablesCfg }).MustOpen()
	t.Cleanup(db.Close)
	env := db.(*mdbx.MdbxKV).Env()
	val := make([]byte, 4096)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.HeaderTD, []byte("first"), val)
	}))
	before, err := env.Info(nil)
	require.NoError(t, err)
	require.NotZero(t, before.UnsyncedBytes, "the first commit already synced")

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := tx.Put(kv.HeaderTD, []byte("second"), val); err != nil {
			return err
		}
		time.Sleep(2 * period)
		return nil
	}))
	after, err := env.Info(nil)
	require.NoError(t, err)
	require.Greater(t, after.PageOps.Fsync, before.PageOps.Fsync,
		"no sync ran inside the commit of a writer that held the lock past the deadline")
}

func TestDeferredSyncLeavesTheDeadlineToThePoller(t *testing.T) {
	db := mdbx.New(dbcfg.TemporaryDB, log.Root()).Path(t.TempDir()).SafeNoSync().PollerSyncPeriod(50 * time.Millisecond).MustOpen()
	t.Cleanup(db.Close)
	period, err := db.(*mdbx.MdbxKV).Env().GetSyncPeriod()
	require.NoError(t, err)
	require.InDelta(t, float64(mdbx.DefaultSyncInCommitIfUnsyncedFor), float64(period), float64(time.Millisecond),
		"mdbx syncs inside a commit that lands past its own period, so it must outlast the poller's interval")

	long := mdbx.New(dbcfg.TemporaryDB, log.Root()).Path(t.TempDir()).SafeNoSync().SyncInCommitIfUnsyncedFor(100 * time.Hour).MustOpen()
	t.Cleanup(long.Close)
	period, err = long.(*mdbx.MdbxKV).Env().GetSyncPeriod()
	require.NoError(t, err)
	require.InDelta(t, float64(18*time.Hour), float64(period), float64(time.Second),
		"a backstop past mdbx's 16.16 range wraps to a shorter deadline")
}

// The sync mode is settled once every option is in, so a mode set after SafeNoSync still wins
// - mdbx rejects the thresholds outright on a read-only database.
func TestSafeNoSyncYieldsToReadonlyWhateverTheOrder(t *testing.T) {
	path := t.TempDir()
	db := mdbx.New(dbcfg.TemporaryDB, log.Root()).Path(path).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg { return kv.ChaindataTablesCfg }).MustOpen()
	db.Close()

	ro := mdbx.New(dbcfg.TemporaryDB, log.Root()).Path(path).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg { return kv.ChaindataTablesCfg }).
		SafeNoSync().Readonly(true).Accede(true).MustOpen()
	t.Cleanup(ro.Close)
}

// An in-memory database asks for no sync at all, and MDBX_UTTERLY_NOSYNC carries the
// SafeNoSync bit - stripping that bit would leave a mode that fsyncs on every commit.
func TestInMemKeepsUtterlyNoSync(t *testing.T) {
	db := mdbx.New(dbcfg.TemporaryDB, log.Root()).InMem(t.TempDir()).MustOpen()
	t.Cleanup(db.Close)
	flags, err := db.(*mdbx.MdbxKV).Env().Flags()
	require.NoError(t, err)
	require.Equal(t, uint(mdbxgo.UtterlyNoSync), flags&mdbxgo.UtterlyNoSync,
		"utterly-nosync lost a bit, and without all of them mdbx syncs on commit")
}

func TestRangeDupSortSeekValue(t *testing.T) {
	db := BaseCaseDB(t)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	u64 := func(n uint64) []byte { return binary.BigEndian.AppendUint64(nil, n) }
	for n := uint64(0); n < 1000; n += 2 { // even values 0..998
		require.NoError(t, tx.Put("Table", []byte("key2"), u64(n)))
	}
	require.NoError(t, tx.Put("Table", []byte("key1"), u64(5)))
	require.NoError(t, tx.Put("Table", []byte("key3"), u64(5)))

	type seeker interface{ SeekValue(v []byte) error }
	collect := func(it stream.KV) (out []uint64) {
		for it.HasNext() {
			_, v, err := it.Next()
			require.NoError(t, err)
			out = append(out, binary.BigEndian.Uint64(v))
		}
		return out
	}
	tests := []struct {
		name     string
		from, to []byte
		asc      order.By
		seeks    []uint64
		want     []uint64
	}{
		{"asc", nil, nil, order.Asc, []uint64{500}, []uint64{500, 502}},
		{"asc odd target", nil, nil, order.Asc, []uint64{501}, []uint64{502, 504}},
		{"asc backwards is a no-op", u64(600), nil, order.Asc, []uint64{100}, []uint64{600, 602}},
		{"asc past the end", nil, nil, order.Asc, []uint64{5000}, nil},
		{"asc past the to bound", nil, u64(700), order.Asc, []uint64{701}, nil},
		{"desc", nil, nil, order.Desc, []uint64{500}, []uint64{500, 498}},
		{"desc odd target", nil, nil, order.Desc, []uint64{501}, []uint64{500, 498}},
		{"desc above every value", u64(998), nil, order.Desc, []uint64{5000}, []uint64{998, 996}},
		{"desc below every value", nil, nil, order.Desc, []uint64{0}, []uint64{0}},
		{"two seeks", nil, nil, order.Asc, []uint64{100, 301}, []uint64{302, 304}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			it, err := tx.RangeDupSort("Table", []byte("key2"), tt.from, tt.to, tt.asc, -1)
			require.NoError(t, err)
			defer it.Close()
			for _, v := range tt.seeks {
				require.NoError(t, it.(seeker).SeekValue(u64(v)))
			}
			got := collect(it)
			if len(got) > 2 {
				got = got[:2]
			}
			require.Equal(t, tt.want, got)
		})
	}
}

func TestRangeDupSortSeekDoesNotAllocate(t *testing.T) {
	db := BaseCaseDB(t)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	for n := range uint64(10_000) {
		require.NoError(t, tx.Put("Table", []byte("key"), binary.BigEndian.AppendUint64(nil, n)))
	}
	kvIt, err := tx.RangeDupSort("Table", []byte("key"), nil, nil, order.Asc, -1)
	require.NoError(t, err)
	it := stream.TransformKV2U64Seekable(kvIt, func(_, v []byte) (uint64, error) {
		return binary.BigEndian.Uint64(v), nil
	}, binary.BigEndian.AppendUint64)
	defer it.Close()
	target := uint64(0)
	allocs := testing.AllocsPerRun(100, func() {
		target += 50
		require.NoError(t, it.Seek(target))
	})
	require.Zero(t, allocs)
}

func TestRangeDupSortSeekRespectsLimit(t *testing.T) {
	db := BaseCaseDB(t)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	for n := range uint64(12) {
		require.NoError(t, tx.Put("Table", []byte("key"), binary.BigEndian.AppendUint64(nil, n)))
	}
	kvIt, err := tx.RangeDupSort("Table", []byte("key"), nil, nil, order.Asc, 3) // [0,1,2]
	require.NoError(t, err)
	limited := stream.TransformKV2U64Seekable(kvIt, func(_, v []byte) (uint64, error) {
		return binary.BigEndian.Uint64(v), nil
	}, binary.BigEndian.AppendUint64)
	got, err := stream.ToArrayU64(stream.Intersect[uint64](limited, stream.Array([]uint64{10}), order.Asc, kv.Unlim))
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestCursorUnknownTable(t *testing.T) {
	db := BaseCaseDB(t)
	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = tx.Cursor("NoSuchTable")
	require.Error(t, err)
}

func TestClearTableUnknownNameKeepsGC(t *testing.T) {
	db := BaseCaseDB(t)
	ctx := t.Context()
	val := make([]byte, 1024)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		for i := range uint64(1000) {
			if err := tx.Put(kv.Sequence, binary.BigEndian.AppendUint64(nil, i), val); err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.ClearTable(kv.Sequence) }))

	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	gcBefore, err := tx.(*mdbx.MdbxTx).BucketStat("gc")
	require.NoError(t, err)
	require.NotZero(t, gcBefore.Entries)

	require.ErrorContains(t, tx.ClearTable("NoSuchTable"), "table NoSuchTable not found")

	gcAfter, err := tx.(*mdbx.MdbxTx).BucketStat("gc")
	require.NoError(t, err)
	require.Equal(t, gcBefore.Entries, gcAfter.Entries)
}

func TestSpaceDirtyWriteTxMatchesReaderScan(t *testing.T) {
	db := BaseCaseDB(t)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	for i := range 1000 {
		require.NoError(t, tx.Put("Table", fmt.Appendf(nil, "key%04d", i), fmt.Appendf(nil, "value%04d", i)))
	}

	dirty, _, err := tx.(*mdbx.MdbxTx).SpaceDirty()
	require.NoError(t, err)
	scanned, err := mdbx.ScannedSpaceDirty(tx.(*mdbx.MdbxTx))
	require.NoError(t, err)
	require.Positive(t, dirty)
	require.Equal(t, scanned, dirty)
}

func TestCommitCollectsMetricsOnlyForWrites(t *testing.T) {
	db := mdbx.New(dbcfg.TemporaryDB, log.New()).InMem(t.TempDir()).WithMetrics().MustOpen()
	t.Cleanup(db.Close)
	label := string(dbcfg.TemporaryDB)
	size := kv.MDBXGauges.DbSize.WithLabelValues(label)
	limit := kv.MDBXGauges.TxLimit.WithLabelValues(label)
	size.SetUint64(0)
	limit.SetUint64(0)

	ro, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer ro.Rollback()
	require.NoError(t, ro.(*mdbx.MdbxTx).Commit())
	require.Zero(t, size.GetValueUint64())
	require.Zero(t, limit.GetValueUint64())

	rw, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer rw.Rollback()
	require.NoError(t, rw.Commit())
	require.Positive(t, size.GetValueUint64())
	require.Positive(t, limit.GetValueUint64())
}

func TestTxnDpLimitNotBelowLibmdbxMinimum(t *testing.T) {
	path := t.TempDir()
	logger := log.New()
	const dirtySpace = uint64(256*datasize.MB) / 42 // automatic budget under a 256 MiB memory limit
	const libmdbxMinTxnDpLimit = 128

	open := func(requestedPageSize datasize.ByteSize) kv.RwDB {
		db, err := mdbx.New(dbcfg.ConsensusDB, logger).Path(path).
			PageSize(requestedPageSize).DirtySpace(dirtySpace).Open(t.Context())
		require.NoError(t, err)
		return db
	}

	db := open(64 * datasize.KB)
	db.Close()

	db = open(4 * datasize.KB)
	defer db.Close()
	require.Equal(t, 64*datasize.KB, db.PageSize())

	dpLimit, err := db.(*mdbx.MdbxKV).Env().GetOption(mdbxgo.OptTxnDpLimit)
	require.NoError(t, err)
	require.Equal(t, uint64(libmdbxMinTxnDpLimit), dpLimit)
}
