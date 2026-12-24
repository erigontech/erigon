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
	"strings"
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
	ctx    context.Context
	steps  []cursorStep
	mutate func(cursorStep)
	cursor uint32
	op     string
	got    []string
}

func (s *scriptedTxStream) Context() context.Context { return s.ctx }

func (s *scriptedTxStream) Send(p *remoteproto.Pair) error {
	if s.cursor == 0 {
		s.cursor = p.CursorId
	}
	if s.op != "" {
		s.got = append(s.got, s.op+"="+string(p.K)+string(p.V))
	}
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
		s.op = step.req.Op.String()
		return step.req, nil
	}
	return nil, io.EOF
}

const (
	plainTable = kv.DatabaseInfo
	dupTable   = kv.TblAccountHistoryVals
)

func openCursor(table string) cursorStep {
	op := remoteproto.Op_OPEN
	if table == dupTable {
		op = remoteproto.Op_OPEN_DUP_SORT
	}
	return cursorStep{req: &remoteproto.Cursor{Op: op, BucketName: table}}
}

func cursorOp(op remoteproto.Op, want string) cursorStep {
	return cursorStep{req: &remoteproto.Cursor{Op: op}, want: want}
}

func seekRow(k, want string) cursorStep {
	return cursorStep{req: &remoteproto.Cursor{Op: remoteproto.Op_SEEK, K: []byte(k)}, want: want}
}

func seekBothRow(k, v string) cursorStep {
	return cursorStep{req: &remoteproto.Cursor{Op: remoteproto.Op_SEEK_BOTH, K: []byte(k), V: []byte(v)}, want: v}
}

func runCursorScript(t *testing.T, table string, steps []cursorStep) []string {
	t.Helper()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	write := func(step cursorStep) {
		if len(step.del)+len(step.put) == 0 {
			return
		}
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			c, err := tx.RwCursorDupSort(table)
			require.NoError(t, err)
			defer c.Close()
			for _, row := range step.del {
				if table == plainTable {
					require.NoError(t, tx.Delete(table, []byte(row[:1])))
					continue
				}
				require.NoError(t, c.DeleteExact([]byte(row[:1]), []byte(row[1:])))
			}
			for _, row := range step.put {
				require.NoError(t, tx.Put(table, []byte(row[:1]), []byte(row[1:])))
			}
			return nil
		}))
	}
	rows := map[string][]string{
		plainTable: {"a1", "c2", "e3"},
		dupTable:   {"a1", "a2", "c3", "c4", "e5", "e6"},
	}
	write(cursorStep{put: rows[table]})

	var got []string
	synctest.Test(t, func(t *testing.T) {
		stream := &scriptedTxStream{ctx: t.Context(), steps: append([]cursorStep{openCursor(table)}, steps...), mutate: write}
		if err := NewKvServer(t.Context(), db, nil, nil, log.New()).Tx(stream); err != nil {
			stream.got = append(stream.got, stream.op+"="+err.Error())
		}
		require.Empty(t, stream.steps)
		got = stream.got[1:]
	})
	return got
}

func TestTxRenewWithoutWritesKeepsReplies(t *testing.T) {
	moves := []remoteproto.Op{remoteproto.Op_CURRENT, remoteproto.Op_NEXT, remoteproto.Op_PREV}
	for table, tc := range map[string]struct {
		seeks []cursorStep
		moves []remoteproto.Op
	}{
		plainTable: {[]cursorStep{seekRow("a", ""), seekRow("c", ""), seekRow("e", "")}, moves},
		dupTable: {[]cursorStep{seekBothRow("a", "1"), seekBothRow("a", "2"), seekBothRow("c", "3"), seekBothRow("c", "4"), seekBothRow("e", "5"), seekBothRow("e", "6")}, append([]remoteproto.Op{
			remoteproto.Op_FIRST_DUP, remoteproto.Op_LAST_DUP, remoteproto.Op_NEXT_DUP, remoteproto.Op_NEXT_NO_DUP, remoteproto.Op_PREV_DUP, remoteproto.Op_PREV_NO_DUP,
		}, moves...)},
	} {
		t.Run(table, func(t *testing.T) {
			var steps []cursorStep
			for _, seek := range tc.seeks {
				for _, first := range tc.moves {
					for _, second := range tc.moves {
						steps = append(steps, seek, cursorOp(first, ""), cursorOp(second, ""))
					}
				}
			}
			want := runCursorScript(t, table, steps)
			var renewed []cursorStep
			for i, step := range steps {
				renewed = append(renewed, step)
				if table == plainTable || (want[i] != "NEXT=" && want[i] != "NEXT_NO_DUP=") {
					renewed = append(renewed, cursorStep{})
				}
			}
			require.Equal(t, want, runCursorScript(t, table, renewed))
		})
	}
}

func TestTxRenewAfterWrites(t *testing.T) {
	del := func(rows ...string) cursorStep { return cursorStep{del: rows} }
	put := func(rows ...string) cursorStep { return cursorStep{put: rows} }
	renew := cursorStep{}
	refuse := func(op remoteproto.Op) cursorStep {
		return cursorOp(op, "server-side error: "+op.String()+": cursor lost its position when the read transaction was renewed, open a new transaction")
	}

	var manyPages []string
	for k := 'f'; k < 'z'; k++ {
		manyPages = append(manyPages, string(k)+strings.Repeat("x", 1500))
	}

	type testCase struct {
		name  string
		table string
		steps []cursorStep
	}
	cases := []testCase{
		{"plain updated, next", plainTable, []cursorStep{seekRow("c", "c2"), put("c7"), cursorOp(remoteproto.Op_NEXT, "e3")}},
		{"plain deleted, next", plainTable, []cursorStep{seekRow("c", "c2"), del("c2"), refuse(remoteproto.Op_NEXT)}},
		{"plain deleted, seek, prev", plainTable, []cursorStep{seekRow("c", "c2"), del("c2"), seekRow("d", "e3"), cursorOp(remoteproto.Op_PREV, "a1")}},
		{"plain deleted, seek exact twice", plainTable, []cursorStep{
			seekRow("c", "c2"),
			del("c2"),
			{req: &remoteproto.Cursor{Op: remoteproto.Op_SEEK_EXACT, K: []byte("c")}},
			renew,
			{req: &remoteproto.Cursor{Op: remoteproto.Op_SEEK_EXACT, K: []byte("e")}, want: "e3"},
		}},
		{"plain deleted, two renewals, next", plainTable, []cursorStep{seekRow("e", "e3"), del("e3"), openCursor(plainTable), renew, refuse(remoteproto.Op_NEXT)}},
		{"plain seek past end, current, prev", plainTable, []cursorStep{seekRow("z", ""), cursorOp(remoteproto.Op_CURRENT, "e3"), renew, refuse(remoteproto.Op_PREV)}},
		{"plain seek past last page, prev", plainTable, []cursorStep{seekRow("c", "c2"), put(manyPages...), seekRow("z", ""), renew, refuse(remoteproto.Op_PREV)}},
		{"plain not positioned, next", plainTable, []cursorStep{renew, refuse(remoteproto.Op_NEXT)}},
		{"plain not positioned, first", plainTable, []cursorStep{renew, cursorOp(remoteproto.Op_FIRST, "a1"), cursorOp(remoteproto.Op_NEXT, "c2")}},
		{"dup last of key, next", dupTable, []cursorStep{seekBothRow("c", "4"), cursorOp(remoteproto.Op_NEXT_DUP, ""), del("e5"), cursorOp(remoteproto.Op_NEXT_NO_DUP, "e6")}},
		{"dup past last row, prev", dupTable, []cursorStep{seekBothRow("e", "6"), cursorOp(remoteproto.Op_NEXT, ""), renew, refuse(remoteproto.Op_PREV)}},
		{"dup past last row, last dup, prev", dupTable, []cursorStep{seekBothRow("e", "6"), cursorOp(remoteproto.Op_NEXT, ""), cursorOp(remoteproto.Op_LAST_DUP, "6"), renew, refuse(remoteproto.Op_PREV)}},
		{"dup past last row, first dup, next", dupTable, []cursorStep{seekBothRow("e", "6"), cursorOp(remoteproto.Op_NEXT, ""), cursorOp(remoteproto.Op_FIRST_DUP, "5"), renew, refuse(remoteproto.Op_NEXT)}},
		{"plain past last row, new row, next", plainTable, []cursorStep{seekRow("e", "e3"), cursorOp(remoteproto.Op_NEXT, ""), put("g4"), cursorOp(remoteproto.Op_NEXT, "g4")}},
		{"dup past last key, next", dupTable, []cursorStep{seekBothRow("e", "5"), cursorOp(remoteproto.Op_NEXT_NO_DUP, ""), renew, refuse(remoteproto.Op_NEXT)}},
	}
	for _, op := range []remoteproto.Op{
		remoteproto.Op_CURRENT, remoteproto.Op_NEXT, remoteproto.Op_PREV, remoteproto.Op_FIRST_DUP, remoteproto.Op_LAST_DUP,
		remoteproto.Op_NEXT_DUP, remoteproto.Op_NEXT_NO_DUP, remoteproto.Op_PREV_DUP, remoteproto.Op_PREV_NO_DUP,
	} {
		cases = append(cases, testCase{"dup deleted, " + op.String(), dupTable, []cursorStep{seekBothRow("c", "3"), del("c3"), refuse(op)}})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var want []string
			for _, step := range tc.steps {
				if step.req != nil {
					want = append(want, step.req.Op.String()+"="+step.want)
				}
			}
			require.Equal(t, want, runCursorScript(t, tc.table, tc.steps))
		})
	}
}
