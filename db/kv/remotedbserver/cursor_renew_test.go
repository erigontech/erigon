// Copyright 2026 The Erigon Authors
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
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

type cursorStep struct {
	req      *remoteproto.Cursor
	want     string
	renew    bool
	del, put []string
}

func get(op remoteproto.Op, want string) cursorStep {
	return cursorStep{req: &remoteproto.Cursor{Op: op}, want: want}
}

func seek(op remoteproto.Op, k, v, want string) cursorStep {
	return cursorStep{req: &remoteproto.Cursor{Op: op, K: []byte(k), V: []byte(v)}, want: want}
}

func renew(del ...string) cursorStep { return cursorStep{renew: true, del: del} }

func renewPut(put ...string) cursorStep { return cursorStep{renew: true, put: put} }

type scriptedTxStream struct {
	remoteproto.KV_TxServer
	ctx     context.Context
	steps   []cursorStep
	mutate  func(cursorStep)
	open    *remoteproto.Cursor
	cursor  uint32
	replies []*remoteproto.Pair
}

func (s *scriptedTxStream) Context() context.Context { return s.ctx }

func (s *scriptedTxStream) Send(p *remoteproto.Pair) error {
	if p.CursorId != 0 {
		s.cursor = p.CursorId
	}
	s.replies = append(s.replies, p)
	return nil
}

func (s *scriptedTxStream) Recv() (*remoteproto.Cursor, error) {
	if s.open != nil {
		req := s.open
		s.open = nil
		return req, nil
	}
	for len(s.steps) > 0 {
		step := s.steps[0]
		s.steps = s.steps[1:]
		if step.renew {
			s.mutate(step)
			time.Sleep(MaxTxTTL + time.Second)
			continue
		}
		step.req.Cursor = s.cursor
		return step.req, nil
	}
	return nil, io.EOF
}

func TestTxRenewKeepsCursorPosition(t *testing.T) {
	const (
		plain   = kv.DatabaseInfo
		dupSort = kv.TblAccountHistoryVals
	)
	plainRows := []string{"a1", "c1", "e1"}
	dupRows := []string{"a1", "a3", "a5", "c1", "c3", "e1"}

	const (
		first    = remoteproto.Op_FIRST
		last     = remoteproto.Op_LAST
		current  = remoteproto.Op_CURRENT
		next     = remoteproto.Op_NEXT
		nextDup  = remoteproto.Op_NEXT_DUP
		nextKey  = remoteproto.Op_NEXT_NO_DUP
		prev     = remoteproto.Op_PREV
		prevDup  = remoteproto.Op_PREV_DUP
		prevKey  = remoteproto.Op_PREV_NO_DUP
		find     = remoteproto.Op_SEEK
		findBoth = remoteproto.Op_SEEK_BOTH
		firstDup = remoteproto.Op_FIRST_DUP
	)
	onA3 := seek(findBoth, "a", "3", "3")
	onA5 := seek(findBoth, "a", "5", "5")
	onC1 := seek(find, "c", "", "c1")
	past := seek(find, "z", "", "-")

	for _, tc := range []struct {
		name  string
		table string
		steps []cursorStep
	}{
		{"plain/kept/next", plain, []cursorStep{onC1, renew(), get(next, "e1")}},
		{"plain/kept/prev", plain, []cursorStep{onC1, renew(), get(prev, "a1")}},
		{"plain/updated/next", plain, []cursorStep{onC1, renewPut("c2"), get(next, "e1")}},
		{"plain/deleted/next", plain, []cursorStep{onC1, renew("c1"), get(next, "e1")}},
		{"plain/deleted/prev", plain, []cursorStep{onC1, renew("c1"), get(prev, "a1")}},
		{"plain/deleted/current then next", plain, []cursorStep{seek(find, "a", "", "a1"), renew("a1"), get(current, "c1"), get(next, "e1")}},
		{"plain/deleted twice/next", plain, []cursorStep{onC1, renew("c1"), renew(), get(next, "e1")}},
		{"plain/deleted last/next then prev", plain, []cursorStep{seek(find, "e", "", "e1"), renew("e1"), get(next, "-"), get(prev, "c1")}},
		{"plain/unpositioned/next", plain, []cursorStep{renew(), get(next, "a1")}},
		{"plain/unpositioned/prev", plain, []cursorStep{renew(), get(prev, "e1")}},
		{"plain/next to end/next", plain, []cursorStep{get(last, "e1"), get(next, "-"), renew(), get(next, "-")}},
		{"plain/next to end/prev", plain, []cursorStep{get(last, "e1"), get(next, "-"), renew(), get(prev, "c1")}},
		{"plain/seek past end/next then prev", plain, []cursorStep{past, get(next, "-"), renew(), get(prev, "c1")}},
		{"plain/seek past end/current twice", plain, []cursorStep{past, renew(), get(current, "e1"), renew(), get(current, "e1"), get(prev, "e1")}},
		{"plain/seek past end/next", plain, []cursorStep{past, renew(), get(next, "-")}},
		{"plain/seek past end/prev", plain, []cursorStep{past, renew(), get(prev, "e1")}},
		{"plain/seek past end/row added/next", plain, []cursorStep{past, renewPut("z1"), get(next, "z1")}},
		{"plain/seek past end/row added/prev", plain, []cursorStep{past, renewPut("z1"), get(prev, "e1")}},
		{"plain/before first/next", plain, []cursorStep{get(first, "a1"), get(prev, "-"), renew(), get(next, "c1")}},

		{"dup/kept/next", dupSort, []cursorStep{onA3, renew(), get(next, "a5")}},
		{"dup/kept/prev", dupSort, []cursorStep{onA3, renew(), get(prev, "a1")}},
		{"dup/deleted twice/next", dupSort, []cursorStep{onA3, renew("a3"), renew(), get(next, "a5")}},
		{"dup/deleted/first dup", dupSort, []cursorStep{onA3, renew("a3"), get(firstDup, "1"), get(next, "a5")}},
		{"dup/deleted/next", dupSort, []cursorStep{onA3, renew("a3"), get(next, "a5"), get(next, "c1")}},
		{"dup/deleted/next dup", dupSort, []cursorStep{onA3, renew("a3"), get(nextDup, "a5")}},
		{"dup/deleted/next no dup", dupSort, []cursorStep{onA3, renew("a3"), get(nextKey, "c1")}},
		{"dup/deleted/prev", dupSort, []cursorStep{onA3, renew("a3"), get(prev, "a1")}},
		{"dup/deleted/prev dup", dupSort, []cursorStep{onA3, renew("a3"), get(prevDup, "a1")}},
		{"dup/deleted/prev no dup", dupSort, []cursorStep{onA3, renew("a3"), get(prevKey, "-"), get(next, "a5")}},
		{"dup/no later dup/next", dupSort, []cursorStep{onA5, renew("a5"), get(next, "c1"), get(next, "c3")}},
		{"dup/no later dup/next dup", dupSort, []cursorStep{onA5, renew("a5"), get(nextDup, "-"), get(prevDup, "a3")}},
		{"dup/no later dup/next no dup", dupSort, []cursorStep{onA5, renew("a5"), get(nextKey, "c1")}},
		{"dup/no later dup/prev", dupSort, []cursorStep{onA5, renew("a5"), get(prev, "a3")}},
		{"dup/no later dup/prev dup", dupSort, []cursorStep{onA5, renew("a5"), get(prevDup, "a3")}},
		{"dup/no later dup/prev no dup", dupSort, []cursorStep{seek(findBoth, "c", "3", "3"), renew("c3"), get(prevKey, "a5")}},
		{"dup/no later dup on last key/next then prev dup", dupSort, []cursorStep{seek(findBoth, "c", "3", "3"), renew("c3", "e1"), get(next, "-"), get(prevDup, "c1")}},
		{"dup/key deleted/next dup", dupSort, []cursorStep{onC1, renew("c1", "c3"), get(nextDup, "-"), get(next, "e1")}},
		{"dup/key deleted/next no dup", dupSort, []cursorStep{onC1, renew("c1", "c3"), get(nextKey, "e1")}},
		{"dup/key deleted/prev dup", dupSort, []cursorStep{onC1, renew("c1", "c3"), get(prevDup, "-"), get(prev, "a5")}},
		{"dup/key deleted/prev no dup", dupSort, []cursorStep{onC1, renew("c1", "c3"), get(prevKey, "a5")}},
		{"dup/deleted last/next then prev", dupSort, []cursorStep{seek(find, "e", "", "e1"), renew("e1"), get(next, "-"), get(prev, "c3")}},
		{"dup/unpositioned/next", dupSort, []cursorStep{renew(), get(next, "a1")}},
		{"dup/unpositioned/prev", dupSort, []cursorStep{renew(), get(prev, "e1")}},
		{"dup/next to end/next", dupSort, []cursorStep{get(last, "e1"), get(next, "-"), renew(), get(next, "-")}},
		{"dup/next to end/prev", dupSort, []cursorStep{get(last, "e1"), get(next, "-"), renew(), get(prev, "c3")}},
		{"dup/seek past end/prev", dupSort, []cursorStep{past, renew(), get(prev, "e1")}},
		{"dup/seek past end/prev dup then prev", dupSort, []cursorStep{past, get(prevDup, "-"), renew(), get(prev, "e1")}},
		{"dup/seek past end/prev no dup", dupSort, []cursorStep{past, renew(), get(prevKey, "e1")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
			write := func(step cursorStep) {
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					c, err := tx.RwCursorDupSort(tc.table)
					require.NoError(t, err)
					defer c.Close()
					for _, row := range step.del {
						if tc.table == plain {
							require.NoError(t, tx.Delete(tc.table, []byte(row[:1])))
							continue
						}
						require.NoError(t, c.DeleteExact([]byte(row[:1]), []byte(row[1:])))
					}
					for _, row := range step.put {
						require.NoError(t, tx.Put(tc.table, []byte(row[:1]), []byte(row[1:])))
					}
					return nil
				}))
			}
			rows, open := plainRows, remoteproto.Op_OPEN
			if tc.table == dupSort {
				rows, open = dupRows, remoteproto.Op_OPEN_DUP_SORT
			}
			write(cursorStep{put: rows})

			synctest.Test(t, func(t *testing.T) {
				stream := &scriptedTxStream{
					ctx:    t.Context(),
					steps:  append([]cursorStep(nil), tc.steps...),
					mutate: write,
					open:   &remoteproto.Cursor{Op: open, BucketName: tc.table},
				}
				require.NoError(t, NewKvServer(t.Context(), db, nil, nil, log.New()).Tx(stream))

				var ops, want, got []string
				for _, step := range tc.steps {
					if !step.renew {
						ops = append(ops, step.req.Op.String())
						want = append(want, step.req.Op.String()+"="+step.want)
					}
				}
				for i, p := range stream.replies[2:] {
					row := string(p.K) + string(p.V)
					if row == "" {
						row = "-"
					}
					got = append(got, ops[i]+"="+row)
				}
				require.Equal(t, want, got)
			})
		})
	}
}
