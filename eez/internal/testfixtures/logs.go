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

package testfixtures

import (
	"context"
	"slices"
	"sync"

	"github.com/erigontech/erigon/common/log/v3"
)

// EventLog is a log handler keeping the context of each record that names
// an event.
type EventLog struct {
	mu     sync.Mutex
	events []map[string]any
}

// CaptureEvents puts a new logger in to, and returns the events it logs.
func CaptureEvents(to *log.Logger) *EventLog {
	e := &EventLog{}
	*to = log.New()
	(*to).SetHandler(e)
	return e
}

func (e *EventLog) Log(r *log.Record) error {
	if ctx := LogContext(r); ctx["event"] != nil {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.events = append(e.events, ctx)
	}
	return nil
}

func (*EventLog) Enabled(context.Context, log.Lvl) bool { return true }

// All returns the contexts of the events named event, in order.
func (e *EventLog) All(event string) []map[string]any {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []map[string]any
	for _, ctx := range e.events {
		if ctx["event"] == event {
			out = append(out, ctx)
		}
	}
	return out
}

// Last returns the context of the last event named event, nil for none.
func (e *EventLog) Last(event string) map[string]any {
	for _, ctx := range slices.Backward(e.All(event)) {
		return ctx
	}
	return nil
}

// LogContext is the context of r by key.
func LogContext(r *log.Record) map[string]any {
	ctx := map[string]any{}
	for i := 0; i+1 < len(r.Ctx); i += 2 {
		if k, ok := r.Ctx[i].(string); ok {
			ctx[k] = r.Ctx[i+1]
		}
	}
	return ctx
}
