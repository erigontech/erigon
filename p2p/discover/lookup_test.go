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

package discover

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/erigontech/erigon/p2p/enode"
)

func TestLookupIteratorInterval(t *testing.T) {
	tab, db := newInactiveTestTable(newPingRecorder(), Config{})
	defer db.Close()
	tab.handleAddNode(addNodeOp{node: lookupTestnet.node(256, 0)})

	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var starts []time.Duration
		it := newLookupIterator(t.Context(), func(ctx context.Context) *lookup {
			starts = append(starts, time.Since(start))
			return newLookup(ctx, tab, enode.ID{}, func(*enode.Node) ([]*enode.Node, error) {
				return nil, errClosed
			})
		})
		defer it.Close()

		for _, delay := range []time.Duration{0, 200 * time.Millisecond, 200 * time.Millisecond, 2 * time.Second} {
			time.Sleep(delay)
			if !it.Next() {
				t.Fatal("iterator stopped early")
			}
		}
		if want := []time.Duration{0, time.Second, 2 * time.Second, 4 * time.Second}; !slices.Equal(starts, want) {
			t.Errorf("lookup start times = %v, want %v", starts, want)
		}

		beforeClose := time.Now()
		time.AfterFunc(100*time.Millisecond, it.Close)
		if it.Next() || len(starts) != 4 {
			t.Errorf("started another lookup after Close: %v", starts)
		}
		if elapsed := time.Since(beforeClose); elapsed != 100*time.Millisecond {
			t.Errorf("Next returned after %v, want 100ms", elapsed)
		}
	})
}
