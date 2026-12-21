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

package rpc_test

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	eezrpc "github.com/erigontech/erigon/eez/rpc"
	erigonrpc "github.com/erigontech/erigon/rpc"
)

type streamed struct {
	Seq    uint64         `json:"seq"`
	Level  string         `json:"level"`
	Event  string         `json:"event"`
	Fields map[string]any `json:"fields"`
}

// eventsClient serves api over WebSocket and returns a client of it.
func eventsClient(t *testing.T, api *eezrpc.API) *erigonrpc.Client {
	t.Helper()
	server := erigonrpc.NewServer(1, false, false, true, log.New(), 0)
	require.NoError(t, server.RegisterAPI(api.API()))
	t.Cleanup(server.Stop)
	hs := httptest.NewServer(server.WebsocketHandler([]string{"*"}, nil, false, log.New()))
	t.Cleanup(hs.Close)
	client, err := erigonrpc.DialWebsocket(t.Context(), "ws"+strings.TrimPrefix(hs.URL, "http"), "", log.New())
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client
}

func subscribe(t *testing.T, client *erigonrpc.Client, options *eezrpc.EventsOptions) <-chan json.RawMessage {
	t.Helper()
	ch := make(chan json.RawMessage, 64)
	sub, err := client.Subscribe(t.Context(), "eez", ch, "events", options)
	require.NoError(t, err)
	t.Cleanup(sub.Unsubscribe)
	return ch
}

func next(t *testing.T, ch <-chan json.RawMessage) streamed {
	t.Helper()
	select {
	case raw := <-ch:
		var ev streamed
		require.NoError(t, json.Unmarshal(raw, &ev))
		return ev
	case <-time.After(10 * time.Second):
		t.Fatal("no event")
		return streamed{}
	}
}

func TestEventsSubscription(t *testing.T) {
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	api := eezrpc.NewAPI()
	client := eventsClient(t, api)
	_, err := client.Subscribe(t.Context(), "eez", make(chan json.RawMessage), "events")
	require.ErrorContains(t, err, eezrpc.ErrNoEvents.Error())

	api.AttachEvents(eezrpc.TapEvents(logger))
	logger.Info("[eez] one", "event", "eez.composer.one", "n", 1)
	logger.Debug("[eez] two", "event", "eez.sequencer.two")

	live := subscribe(t, client, nil)
	opened := next(t, live)
	require.Equal(t, "eez.stream.opened", opened.Event)
	require.Equal(t, uint64(2), opened.Seq, "live from the next event")
	require.Equal(t, false, opened.Fields["resumed"])
	require.Equal(t, eezrpc.Version, opened.Fields["version"])
	stream := opened.Fields["stream"].(string)

	replay := subscribe(t, client, &eezrpc.EventsOptions{After: &eezrpc.EventsAfter{Stream: stream, Seq: 0}, Events: []string{"eez.composer."}})
	opened = next(t, replay)
	require.Equal(t, uint64(0), opened.Seq)
	require.Equal(t, true, opened.Fields["resumed"])
	require.Equal(t, 1.0, opened.Fields["oldest"])
	one := next(t, replay)
	require.Equal(t, "eez.composer.one", one.Event)
	require.Equal(t, 1.0, one.Fields["n"])

	quiet := subscribe(t, client, &eezrpc.EventsOptions{After: &eezrpc.EventsAfter{Stream: stream, Seq: 1}, Level: "info"})
	opened = next(t, quiet)
	require.Equal(t, uint64(1), opened.Seq)
	require.Equal(t, true, opened.Fields["resumed"])

	logger.Info("[eez] three", "event", "eez.composer.three")
	three := next(t, live)
	require.Equal(t, uint64(3), three.Seq)
	require.Equal(t, "eez.composer.three", three.Event)
	require.Equal(t, "eez.composer.three", next(t, replay).Event)
	require.Equal(t, "eez.composer.three", next(t, quiet).Event, "the debug event filtered out")

	_, err = client.Subscribe(t.Context(), "eez", make(chan json.RawMessage), "events", &eezrpc.EventsOptions{Level: "loud"})
	require.ErrorContains(t, err, "unknown level")
	_, err = client.Subscribe(t.Context(), "eez", make(chan json.RawMessage), "events", &eezrpc.EventsOptions{After: &eezrpc.EventsAfter{Seq: 1}})
	require.ErrorContains(t, err, "after.stream")
}
