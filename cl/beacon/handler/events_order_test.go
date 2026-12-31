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

package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
)

// heldContext holds the stream at its first wait, after it has subscribed, so events can be queued before it reads any.
type heldContext struct {
	context.Context
	once             sync.Once
	waiting, release chan struct{}
}

func (c *heldContext) Done() <-chan struct{} {
	c.once.Do(func() {
		close(c.waiting)
		<-c.release
	})
	return c.Context.Done()
}

// startHeldStream runs a stream that has subscribed and reads no event until release is called.
func startHeldStream(t *testing.T, topics string) (a *ApiHandler, w *collectingStreamWriter, release func(), done <-chan struct{}) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	a = &ApiHandler{emitters: beaconevents.NewEventEmitter(), beaconChainCfg: &cfg}
	w = &collectingStreamWriter{header: http.Header{}}
	ctx, cancel := context.WithCancel(t.Context())
	held := &heldContext{Context: ctx, waiting: make(chan struct{}), release: make(chan struct{})}
	req := httptest.NewRequestWithContext(held, http.MethodGet, "/eth/v1/events?topics="+topics, nil)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		a.EventSourceGetV1Events(w, req)
	}()
	release = sync.OnceFunc(func() { close(held.release) })
	t.Cleanup(func() {
		cancel()
		release()
		<-stopped
	})
	<-held.waiting
	return a, w, release, stopped
}

// streamQueued returns the topics that a stream writes, in order, for events that are all queued before it reads.
func streamQueued(t *testing.T, topics string, want int, send func(*beaconevents.EventEmitter)) []string {
	t.Helper()
	a, w, release, _ := startHeldStream(t, topics)
	send(a.emitters)
	release()

	event := regexp.MustCompile(`(?m)^event: (.*)$`)
	read := func() (got []string) {
		w.mu.Lock()
		defer w.mu.Unlock()
		for _, m := range event.FindAllStringSubmatch(w.body.String(), -1) {
			got = append(got, m[1])
		}
		return got
	}
	require.Eventually(t, func() bool { return len(read()) >= want }, 5*time.Second, time.Millisecond)
	// A marker sent last shows that nothing else is left in the queues.
	require.Positive(t, a.emitters.State().SendBlock(&beaconevents.BlockData{}))
	require.Eventually(t, func() bool { return len(read()) > want }, 5*time.Second, time.Millisecond)
	got := read()
	require.Equal(t, "block", got[len(got)-1])
	return got[:len(got)-1]
}

func TestEventStreamKeepsTheOrderOfBlockReorgAndHead(t *testing.T) {
	want := []string{"block", "head", "chain_reorg", "head", "head_v2"}
	for range 50 {
		got := streamQueued(t, "block,chain_reorg,head,head_v2", len(want), func(e *beaconevents.EventEmitter) {
			e.State().SendBlock(&beaconevents.BlockData{})
			e.State().TrySendHead(&beaconevents.HeadData{})
			e.State().SendChainReorg(&beaconevents.ChainReorgData{})
			e.State().TrySendHead(&beaconevents.HeadData{})
			e.State().SendHeadV2(&beaconevents.HeadV2Data{})
		})
		require.Equal(t, want, got)
	}
}

// The state feed also carries the heads of the topics that the stream did not ask for.
func TestEventStreamWritesEachHeadOnce(t *testing.T) {
	want := []string{"head_v2", "block", "head_v2"}
	got := streamQueued(t, "block,head_v2", len(want), func(e *beaconevents.EventEmitter) {
		e.State().TrySendHead(&beaconevents.HeadData{})
		e.State().SendHeadV2(&beaconevents.HeadV2Data{})
		e.State().SendBlock(&beaconevents.BlockData{})
		e.State().SendHeadV2(&beaconevents.HeadV2Data{})
	})
	require.Equal(t, want, got)
}

func TestEventStreamClosesWhenAFullQueueMissesAHead(t *testing.T) {
	a, _, release, done := startHeldStream(t, "block,head")
	for range eventStreamFeedBuffer {
		require.Equal(t, 1, a.emitters.State().SendBlock(&beaconevents.BlockData{}))
	}
	require.Zero(t, a.emitters.State().TrySendHead(&beaconevents.HeadData{}))
	release()
	waitDone(t, done, "the stream kept running after it missed the head event")
}
