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
	del, put []string
}

type scriptedTxStream struct {
	remoteproto.KV_TxServer
	ctx     context.Context
	steps   []cursorStep
	mutate  func(cursorStep)
	cursor  uint32
	replies []*remoteproto.Pair
}

func (s *scriptedTxStream) Context() context.Context { return s.ctx }

func (s *scriptedTxStream) Send(p *remoteproto.Pair) error {
	if s.cursor == 0 {
		s.cursor = p.CursorId
	}
	s.replies = append(s.replies, p)
	return nil
}

func (s *scriptedTxStream) Recv() (*remoteproto.Cursor, error) {
	for len(s.steps) > 0 {
		step := s.steps[0]
		s.steps = s.steps[1:]
		if step.req == nil {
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
	rows := map[string][]string{
		plain:   {"a1", "c2", "e3"},
		dupSort: {"a1", "a2", "c3", "c4", "e5", "e6"},
	}

	open := func(table string) cursorStep {
		op := remoteproto.Op_OPEN
		if table == dupSort {
			op = remoteproto.Op_OPEN_DUP_SORT
		}
		return cursorStep{req: &remoteproto.Cursor{Op: op, BucketName: table}, want: "-"}
	}
	do := func(op remoteproto.Op, want string) cursorStep {
		return cursorStep{req: &remoteproto.Cursor{Op: op}, want: want}
	}
	seek := func(k, want string) cursorStep {
		return cursorStep{req: &remoteproto.Cursor{Op: remoteproto.Op_SEEK, K: []byte(k)}, want: want}
	}
	seekBoth := func(k, v string) cursorStep {
		return cursorStep{req: &remoteproto.Cursor{Op: remoteproto.Op_SEEK_BOTH, K: []byte(k), V: []byte(v)}, want: v}
	}
	next := func(want string) cursorStep { return do(remoteproto.Op_NEXT, want) }
	prev := func(want string) cursorStep { return do(remoteproto.Op_PREV, want) }
	current := func(want string) cursorStep { return do(remoteproto.Op_CURRENT, want) }
	del := func(rows ...string) cursorStep { return cursorStep{del: rows} }
	put := func(rows ...string) cursorStep { return cursorStep{put: rows} }
	refuse := func(op remoteproto.Op) cursorStep {
		return do(op, "server-side error: "+op.String()+": cursor has no position after the read transaction was renewed, seek again")
	}

	type testCase struct {
		name  string
		table string
		steps []cursorStep
	}
	cases := []testCase{
		{"plain kept, next", plain, []cursorStep{seek("c", "c2"), del("a1"), next("e3")}},
		{"plain kept, prev", plain, []cursorStep{seek("c", "c2"), del("e3"), prev("a1")}},
		{"plain kept, current", plain, []cursorStep{seek("c", "c2"), del("a1"), current("c2")}},
		{"plain updated, next", plain, []cursorStep{seek("c", "c2"), put("c7"), next("e3")}},
		{"plain deleted, next", plain, []cursorStep{seek("c", "c2"), del("c2"), refuse(remoteproto.Op_NEXT)}},
		{"plain deleted, seek, prev", plain, []cursorStep{seek("c", "c2"), del("c2"), seek("d", "e3"), prev("a1")}},
		{"plain deleted, two renewals, next", plain, []cursorStep{seek("e", "e3"), del("e3"), open(plain), del(), refuse(remoteproto.Op_NEXT)}},
		{"plain seek past end, prev", plain, []cursorStep{seek("z", "-"), del(), refuse(remoteproto.Op_PREV)}},
		{"plain not positioned, next", plain, []cursorStep{del(), refuse(remoteproto.Op_NEXT)}},
		{"plain not positioned, first", plain, []cursorStep{del(), do(remoteproto.Op_FIRST, "a1"), next("c2")}},
		{"dup kept, next", dupSort, []cursorStep{seekBoth("c", "3"), del("a1"), next("c4"), next("e5")}},
		{"dup kept, prev", dupSort, []cursorStep{seekBoth("c", "3"), del("a1"), prev("a2")}},
		{"dup kept, next dup", dupSort, []cursorStep{seekBoth("c", "3"), del("a1"), do(remoteproto.Op_NEXT_DUP, "c4")}},
		{"dup deleted, seek", dupSort, []cursorStep{seekBoth("c", "3"), del("c3"), seek("c", "c4"), next("e5")}},
	}
	for _, op := range []remoteproto.Op{
		remoteproto.Op_CURRENT, remoteproto.Op_NEXT, remoteproto.Op_PREV, remoteproto.Op_FIRST_DUP, remoteproto.Op_LAST_DUP,
		remoteproto.Op_NEXT_DUP, remoteproto.Op_NEXT_NO_DUP, remoteproto.Op_PREV_DUP, remoteproto.Op_PREV_NO_DUP,
	} {
		cases = append(cases, testCase{"dup deleted, " + op.String(), dupSort, []cursorStep{seekBoth("c", "3"), del("c3"), refuse(op)}})
	}
	for _, tc := range cases {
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
			write(put(rows[tc.table]...))

			synctest.Test(t, func(t *testing.T) {
				steps := append([]cursorStep{open(tc.table)}, tc.steps...)
				stream := &scriptedTxStream{ctx: t.Context(), steps: steps, mutate: write}
				err := NewKvServer(t.Context(), db, nil, nil, log.New()).Tx(stream)

				var ops, want, got []string
				for _, step := range steps {
					if step.req != nil {
						ops = append(ops, step.req.Op.String())
						want = append(want, step.req.Op.String()+"="+step.want)
					}
				}
				for i, p := range stream.replies[1:] {
					row := string(p.K) + string(p.V)
					if row == "" {
						row = "-"
					}
					got = append(got, ops[i]+"="+row)
				}
				if err != nil {
					got = append(got, ops[len(got)]+"="+err.Error())
				}
				require.Equal(t, want, got)
			})
		})
	}
}
