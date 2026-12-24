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
		return do(op, "server-side error: "+op.String()+": the current row was deleted")
	}

	for _, tc := range []struct {
		name  string
		table string
		steps []cursorStep
	}{
		{"plain deleted, next", plain, []cursorStep{seek("c", "c2"), del("c2"), next("e3")}},
		{"plain deleted, prev", plain, []cursorStep{seek("c", "c2"), del("c2"), prev("a1")}},
		{"plain updated, next", plain, []cursorStep{seek("c", "c2"), put("c7"), next("e3")}},
		{"plain deleted, two renewals, next", plain, []cursorStep{seek("c", "c2"), del("c2"), open(plain), del(), next("e3")}},
		{"plain deleted, current, next", plain, []cursorStep{seek("a", "a1"), del("a1"), current("c2"), next("e3")}},
		{"plain seek past end, prev", plain, []cursorStep{seek("z", "-"), del(), prev("e3")}},
		{"plain seek past end, row added, next", plain, []cursorStep{seek("z", "-"), put("z9"), next("z9")}},
		{"plain not positioned, next", plain, []cursorStep{del(), next("a1")}},
		{"plain not positioned, prev", plain, []cursorStep{del(), prev("e3")}},
		{"plain last row deleted", plain, []cursorStep{seek("e", "e3"), del("e3"), prev("c2")}},
		{"dup deleted, next", dupSort, []cursorStep{seekBoth("c", "3"), del("c3"), next("c4"), next("e5")}},
		{"dup deleted, prev", dupSort, []cursorStep{seekBoth("c", "3"), del("c3"), prev("a2")}},
		{"dup no later duplicate, next", dupSort, []cursorStep{seekBoth("c", "4"), del("c4"), next("e5")}},
		{"dup not positioned, next", dupSort, []cursorStep{del(), next("a1")}},
		{"dup last row deleted", dupSort, []cursorStep{seekBoth("e", "6"), del("e6"), prev("e5")}},
		{"dup deleted, first dup", dupSort, []cursorStep{seekBoth("c", "4"), del("c4"), refuse(remoteproto.Op_FIRST_DUP)}},
		{"dup deleted, last dup", dupSort, []cursorStep{seekBoth("c", "4"), del("c4"), refuse(remoteproto.Op_LAST_DUP)}},
		{"dup deleted, next dup", dupSort, []cursorStep{seekBoth("c", "3"), del("c3"), refuse(remoteproto.Op_NEXT_DUP)}},
		{"dup deleted, next no dup", dupSort, []cursorStep{seekBoth("c", "4"), del("c4"), refuse(remoteproto.Op_NEXT_NO_DUP)}},
		{"dup deleted, prev dup", dupSort, []cursorStep{seekBoth("c", "4"), del("c4"), refuse(remoteproto.Op_PREV_DUP)}},
		{"dup deleted, prev no dup", dupSort, []cursorStep{seekBoth("c", "4"), del("c4"), refuse(remoteproto.Op_PREV_NO_DUP)}},
		{"dup kept, next dup", dupSort, []cursorStep{seekBoth("c", "3"), del("a1"), do(remoteproto.Op_NEXT_DUP, "c4")}},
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
