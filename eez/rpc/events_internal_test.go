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

package rpc

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	erigonrpc "github.com/erigontech/erigon/rpc"
)

func TestEventsTapEveryLevel(t *testing.T) {
	l := log.New()
	l.SetHandler(log.LvlFilterHandler(log.LvlInfo, log.DiscardHandler()))
	e := TapEvents(l)
	require.False(t, l.Enabled(t.Context(), log.LvlDebug), "the verbosity still gates what callers build")
	l.Debug("[eez] below the verbosity", "event", "eez.test.debug", "n", 3, "took", 1500*time.Millisecond, "hash", common.Hash{1}, "addr", common.Address{2})
	l.Info("no event")
	l.Info("another namespace", "event", "core.test")
	l.Warn("[eez] nil pointer", "event", "eez.test.nil", "header", (*common.Hash)(nil))

	evs, oldest, _ := e.read(1, 10)
	require.Equal(t, uint64(1), oldest)
	require.Len(t, evs, 2)
	var got decoded
	require.NoError(t, json.Unmarshal(evs[0].raw, &got))
	require.Equal(t, uint64(1), got.Seq)
	require.Equal(t, "debug", got.Level)
	require.Equal(t, "eez.test.debug", got.Event)
	require.Equal(t, "below the verbosity", got.Message)
	require.Equal(t, map[string]any{"n": 3.0, "took": 1500.0, "hash": common.Hash{1}.Hex(), "addr": common.Address{2}.Hex()}, got.Fields)
	require.NoError(t, json.Unmarshal(evs[1].raw, &got))
	require.Equal(t, "warn", got.Level)
	require.Equal(t, "nil", got.Fields["header"])
}

func TestEventsOpen(t *testing.T) {
	e := newEvents(4)
	cursor, resumed := e.open(&EventsAfter{Seq: 0})
	require.Equal(t, uint64(1), cursor, "nothing held: the first event")
	require.True(t, resumed)
	for range 6 {
		e.append(log.LvlInfo, "eez.test", time.Now(), "", map[string]any{})
	}
	// 3..6 held, 7 next.
	for _, c := range []struct {
		after   *EventsAfter
		cursor  uint64
		resumed bool
	}{
		{nil, 7, false},
		{&EventsAfter{Stream: e.stream, Seq: 4}, 5, true},
		{&EventsAfter{Stream: e.stream, Seq: 6}, 7, true},
		{&EventsAfter{Stream: e.stream, Seq: 2}, 3, true},
		{&EventsAfter{Stream: e.stream, Seq: 1}, 3, false},
		{&EventsAfter{Seq: 0}, 3, false},
		{&EventsAfter{Stream: "0x01", Seq: 4}, 3, false},
		{&EventsAfter{Stream: e.stream, Seq: 9}, 3, false},
		{&EventsAfter{Stream: e.stream, Seq: math.MaxUint64}, 3, false},
	} {
		cursor, resumed := e.open(c.after)
		require.Equal(t, c.cursor, cursor, "%+v", c.after)
		require.Equal(t, c.resumed, resumed, "%+v", c.after)
	}
	evs, oldest, _ := e.read(1, 10)
	require.Equal(t, uint64(3), oldest)
	require.Equal(t, []uint64{3, 4, 5, 6}, seqs(evs))
	evs, _, _ = e.read(5, 1)
	require.Equal(t, []uint64{5}, seqs(evs))
	evs, _, wake := e.read(7, 10)
	require.Empty(t, evs)
	e.append(log.LvlInfo, "eez.test", time.Now(), "", map[string]any{})
	<-wake
}

type panicStringer struct{}

func (panicStringer) String() string { panic("no string") }

type panicMarshaler struct{}

func (panicMarshaler) MarshalJSON() ([]byte, error) { panic("no JSON") }

// A value that cannot be encoded, or panics when it is, becomes text and
// leaves the other fields and the caller alone.
func TestEventsUnencodableField(t *testing.T) {
	l := log.New()
	l.SetHandler(log.LvlFilterHandler(log.LvlInfo, log.DiscardHandler()))
	e := TapEvents(l)
	l.Debug("[eez] unencodable", "event", "eez.test", "ch", make(chan int), "stringer", panicStringer{}, "marshaler", panicMarshaler{}, "n", 1)
	evs, _, _ := e.read(1, 1)
	require.Len(t, evs, 1)
	var got decoded
	require.NoError(t, json.Unmarshal(evs[0].raw, &got))
	require.Equal(t, 1.0, got.Fields["n"])
	for _, k := range []string{"ch", "stringer", "marshaler"} {
		require.IsType(t, "", got.Fields[k], k)
	}
	require.Contains(t, got.Fields["stringer"], "no string")
}

// A subscriber that falls behind what the stream keeps gets a new
// eez.stream.opened, not resumed, and continues from the oldest event held.
func TestEventsSubscriberFallsBehind(t *testing.T) {
	e := newEvents(4)
	e.append(log.LvlInfo, "eez.test", time.Now(), "", map[string]any{})
	resc, closec := make(chan any), make(chan any)
	defer close(closec)
	ctx := erigonrpc.ContextWithNotifier(t.Context(), erigonrpc.NewLocalNotifier("eez", resc, closec))
	_, err := e.subscribe(ctx, &EventsOptions{After: &EventsAfter{Seq: 0}})
	require.NoError(t, err)
	// The subscription starts at event 1; 2..9 arrive while its opening
	// waits to be taken, and only 6..9 are kept.
	for range 8 {
		e.append(log.LvlInfo, "eez.test", time.Now(), "", map[string]any{})
	}
	got := func() decoded {
		t.Helper()
		var ev decoded
		select {
		case raw := <-resc:
			require.NoError(t, json.Unmarshal(raw.(json.RawMessage), &ev))
		case <-time.After(10 * time.Second):
			t.Fatal("no notification")
		}
		return ev
	}
	opened := got()
	require.Equal(t, "eez.stream.opened", opened.Event)
	require.Equal(t, uint64(0), opened.Seq)
	require.Equal(t, true, opened.Fields["resumed"])
	opened = got()
	require.Equal(t, "eez.stream.opened", opened.Event)
	require.Equal(t, uint64(5), opened.Seq)
	require.Equal(t, false, opened.Fields["resumed"])
	for seq := uint64(6); seq <= 9; seq++ {
		require.Equal(t, seq, got().Seq)
	}
}

type decoded struct {
	Seq     uint64         `json:"seq"`
	Level   string         `json:"level"`
	Event   string         `json:"event"`
	Message string         `json:"message"`
	Fields  map[string]any `json:"fields"`
}

func seqs(evs []event) []uint64 {
	out := make([]uint64, len(evs))
	for i, ev := range evs {
		out[i] = ev.seq
	}
	return out
}
