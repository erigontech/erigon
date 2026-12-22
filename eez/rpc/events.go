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
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	erigonrpc "github.com/erigontech/erigon/rpc"
)

// Version is the version of the interface openrpc/openrpc.json specifies.
const Version = "0.1.0"

const (
	// eventsKept is the number of events a stream keeps for subscriptions to
	// resume from.
	eventsKept = 16384
	// eventsRead bounds the events a subscription sends in one write.
	eventsRead = 256
)

// ErrNoEvents reports a node that keeps no event stream.
var ErrNoEvents = errors.New("no EEZ event stream in this node")

// errNoStream refuses to resume after an event of an unnamed stream: a
// restarted node numbers its events anew.
var errNoStream = errors.New("after.seq needs after.stream, the stream it was received on")

// Events numbers the eez.* events a logger writes, whatever its verbosity,
// and keeps the latest for eez_subscribe("events").
type Events struct {
	stream string
	mu     sync.Mutex
	// ring holds event seq at (seq-1) modulo its length.
	ring []event
	// next is the seq of the next event, 1 for the first.
	next uint64
	// wake is closed and replaced when an event arrives.
	wake chan struct{}
}

type event struct {
	seq  uint64
	lvl  log.Lvl
	name string
	raw  json.RawMessage
}

// TapEvents returns the stream of the events root and its descendants
// write, taken ahead of root's handler and its level filter.
func TapEvents(root log.Logger) *Events {
	e := newEvents(eventsKept)
	root.SetHandler(tapped{e: e, next: root.GetHandler()})
	return e
}

func newEvents(size int) *Events {
	id := make([]byte, 8)
	_, _ = rand.Read(id)
	return &Events{stream: hexutil.Encode(id), ring: make([]event, size), next: 1, wake: make(chan struct{})}
}

// tapped hands every record to the stream, then to next. A logger writes
// every record to its handler, so the stream sees them all; Enabled is
// next's, so that what callers build at a level the verbosity drops stays
// unbuilt.
type tapped struct {
	e    *Events
	next log.Handler
}

func (t tapped) Log(r *log.Record) error {
	t.e.record(r)
	return t.next.Log(r)
}

func (t tapped) Enabled(ctx context.Context, lvl log.Lvl) bool { return t.next.Enabled(ctx, lvl) }

// record appends r when it names an eez.* event.
func (e *Events) record(r *log.Record) {
	name := ""
	for i := 0; i+1 < len(r.Ctx); i += 2 {
		if k, _ := r.Ctx[i].(string); k == "event" {
			name, _ = r.Ctx[i+1].(string)
			break
		}
	}
	if !strings.HasPrefix(name, "eez.") {
		return
	}
	fields := make(map[string]any, len(r.Ctx)/2)
	for i := 0; i+1 < len(r.Ctx); i += 2 {
		if k, ok := r.Ctx[i].(string); ok && k != "event" {
			fields[k] = fieldValue(r.Ctx[i+1])
		}
	}
	e.append(r.Lvl, name, r.Time, strings.TrimPrefix(r.Msg, "[eez] "), fields)
}

// fieldValue is v as the JSON log format writes it, but durations in
// milliseconds. The stream also takes records below the verbosity, whose
// values nothing else formats: one that panics must not end its caller.
func fieldValue(v any) (out any) {
	defer func() {
		if recover() != nil {
			out = fmt.Sprintf("%+v", v)
			if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && rv.IsNil() {
				out = "nil"
			}
		}
	}()
	switch x := v.(type) {
	case time.Duration:
		return x.Milliseconds()
	case time.Time:
		return timeJSON(x)
	case error:
		return x.Error()
	case fmt.Stringer:
		return x.String()
	}
	return v
}

type eventJSON struct {
	Seq     uint64 `json:"seq"`
	Time    string `json:"time"`
	Level   string `json:"level"`
	Event   string `json:"event"`
	Message string `json:"message,omitempty"`
	Fields  any    `json:"fields"`
}

func timeJSON(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// marshal is json.Marshal, a panic of v's returned as an error.
func marshal(v any) (raw json.RawMessage, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	return json.Marshal(v)
}

// append numbers and keeps an event; its fields are encoded off the lock.
func (e *Events) append(lvl log.Lvl, name string, at time.Time, msg string, fields map[string]any) {
	body, err := marshal(fields)
	if err != nil {
		for k, v := range fields {
			if _, err := marshal(v); err != nil {
				fields[k] = fmt.Sprintf("%+v", v)
			}
		}
		if body, err = marshal(fields); err != nil {
			return
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	raw, err := json.Marshal(eventJSON{Seq: e.next, Time: timeJSON(at), Level: levelName(lvl), Event: name, Message: msg, Fields: body})
	if err != nil {
		return
	}
	*e.at(e.next) = event{seq: e.next, lvl: lvl, name: name, raw: raw}
	e.next++
	close(e.wake)
	e.wake = make(chan struct{})
}

// at is the place of event seq in the ring.
func (e *Events) at(seq uint64) *event { return &e.ring[(seq-1)%uint64(len(e.ring))] }

// oldest is the seq of the oldest event held, next for none.
func (e *Events) oldest() uint64 {
	return e.next - min(e.next-1, uint64(len(e.ring)))
}

// read returns up to limit events from seq from on, the oldest held and the
// channel closed when the next arrives.
func (e *Events) read(from uint64, limit int) ([]event, uint64, <-chan struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()
	oldest := e.oldest()
	var out []event
	for seq := max(from, oldest); seq < e.next && len(out) < limit; seq++ {
		out = append(out, *e.at(seq))
	}
	return out, oldest, e.wake
}

// open returns the seq a subscription resuming after starts at, and
// whether it starts right after it.
func (e *Events) open(after *EventsAfter) (uint64, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if after == nil {
		return e.next, false
	}
	oldest := e.oldest()
	if after.Stream != "" && after.Stream != e.stream || after.Seq < oldest-1 || after.Seq >= e.next {
		return oldest, false
	}
	return after.Seq + 1, true
}

// opened is the eez.stream.opened notification of a subscription delivering
// from seq from on.
func (e *Events) opened(from uint64, resumed bool) (json.RawMessage, error) {
	e.mu.Lock()
	oldest := e.oldest()
	if oldest == e.next {
		oldest = 0
	}
	e.mu.Unlock()
	return json.Marshal(eventJSON{
		Seq: from - 1, Time: timeJSON(time.Now()), Level: levelName(log.LvlInfo), Event: "eez.stream.opened", Message: "event stream opened",
		Fields: map[string]any{"stream": e.stream, "oldest": oldest, "resumed": resumed, "version": Version},
	})
}

func (e *Events) notifyOpened(n erigonrpc.Notifier, id erigonrpc.ID, from uint64, resumed bool) error {
	raw, err := e.opened(from, resumed)
	if err != nil {
		return err
	}
	return n.Notify(id, raw)
}

func levelName(l log.Lvl) string {
	switch l {
	case log.LvlCrit:
		return "crit"
	case log.LvlError:
		return "error"
	case log.LvlWarn:
		return "warn"
	case log.LvlInfo:
		return "info"
	case log.LvlDebug:
		return "debug"
	}
	return "trace"
}

// EventsOptions are the options of an events subscription.
type EventsOptions struct {
	After  *EventsAfter `json:"after"`
	Events []string     `json:"events"`
	Level  string       `json:"level"`
}

// EventsAfter is the event a subscription resumes after.
type EventsAfter struct {
	Stream string `json:"stream"`
	Seq    uint64 `json:"seq"`
}

// filter returns whether o delivers an event.
func (o *EventsOptions) filter() (func(event) bool, error) {
	least := log.LvlTrace
	if o.Level != "" {
		l, err := log.LvlFromString(o.Level)
		if err != nil {
			return nil, fmt.Errorf("unknown level %q", o.Level)
		}
		least = l
	}
	return func(ev event) bool {
		if ev.lvl > least {
			return false
		}
		return len(o.Events) == 0 || slices.ContainsFunc(o.Events, func(p string) bool { return strings.HasPrefix(ev.name, p) })
	}, nil
}

// subscribe streams e's events from after on, as o filters them, to the
// subscriber of ctx.
func (e *Events) subscribe(ctx context.Context, o *EventsOptions) (*erigonrpc.Subscription, error) {
	if o == nil {
		o = new(EventsOptions)
	}
	keep, err := o.filter()
	if err != nil {
		return nil, err
	}
	notifier, ok := erigonrpc.NotifierFromContext(ctx)
	if !ok {
		return &erigonrpc.Subscription{}, erigonrpc.ErrNotificationsUnsupported
	}
	if o.After != nil && o.After.Seq > 0 && o.After.Stream == "" {
		return nil, errNoStream
	}
	cursor, resumed := e.open(o.After)
	sub := notifier.CreateSubscription()
	go func() {
		defer dbg.LogPanic()
		if e.notifyOpened(notifier, sub.ID, cursor, resumed) != nil {
			return
		}
		for {
			// A subscriber kept behind never waits below, where the
			// unsubscription is otherwise seen.
			select {
			case <-sub.Err():
				return
			default:
			}
			evs, oldest, wake := e.read(cursor, eventsRead)
			if oldest > cursor {
				// The subscriber fell behind what the stream keeps.
				cursor = oldest
				if e.notifyOpened(notifier, sub.ID, cursor, false) != nil {
					return
				}
				continue
			}
			if len(evs) == 0 {
				select {
				case <-wake:
					continue
				case <-sub.Err():
					return
				case <-notifier.Closed():
					return
				}
			}
			var failed error
			_ = erigonrpc.CoalesceNotifications(notifier, func() {
				for _, ev := range evs {
					if keep(ev) && failed == nil {
						failed = notifier.Notify(sub.ID, ev.raw)
					}
				}
			})
			if failed != nil {
				return
			}
			cursor = evs[len(evs)-1].seq + 1
		}
	}()
	return sub, nil
}
