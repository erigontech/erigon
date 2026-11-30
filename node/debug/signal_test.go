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

package debug

import (
	"os"
	"testing"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
)

func TestWaitSignalsDoesNotBlockOnLogger(t *testing.T) {
	recs := make(chan *log.Record)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	go func() {
		<-release
		for range recs {
		}
	}()
	logger := log.New()
	logger.SetHandler(log.ChannelHandler(recs))

	sigc := make(chan os.Signal)
	handled := make(chan struct{})
	go waitSignals(sigc, nil, func() { close(handled) }, logger)

	for i := range 4 {
		select {
		case sigc <- os.Interrupt:
		case <-time.After(5 * time.Second):
			t.Fatalf("signal %d was not received", i)
		}
	}
	select {
	case <-handled:
	case <-time.After(5 * time.Second):
		t.Fatal("handle was not called")
	}
}
