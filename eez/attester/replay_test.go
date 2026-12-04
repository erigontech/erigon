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

package attester

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/prove/provepb"
)

// checkWindow replays every block of w from its anchor.
func checkWindow(t *testing.T, w *window) []*checked {
	t.Helper()
	r := w.replayer(t)
	parent, root := w.anchor(t)
	var out []*checked
	for i := range w.blocks {
		c, err := r.check(w.frame(i), parent, root)
		require.NoError(t, err, "block %d", w.blocks[i].NumberU64())
		parent, root = c.block.Hash(), c.block.Root()
		out = append(out, c)
	}
	return out
}

// TestReplayRecordedWindows executes each recorded window from its anchor:
// the terminal block's checkpoints must seal the newRoot of each entry of
// the mined batch, its system transactions come from the system address,
// and each outbound entry has its event.
func TestReplayRecordedWindows(t *testing.T) {
	for _, name := range settledWindows {
		t.Run(name, func(t *testing.T) {
			w := loadWindow(t, name)
			checks := checkWindow(t, w)
			b := w.batch(t)
			terminal := checks[len(checks)-1]
			roots := make([]common.Hash, len(b.Entries))
			var outbound int
			for i, e := range b.Entries {
				roots[i] = e.RollupUpdates[0].NewRoot
				if len(e.L2ToL1Calls) > 0 {
					outbound++
				}
			}
			require.Nil(t, terminal.sealed, "a block's check seals none of its candidates")
			sealed, err := terminal.siblings(t.Context())
			require.NoError(t, err)
			require.Equal(t, roots, sealed)
			require.Len(t, terminal.outbound, outbound)
			for _, o := range terminal.outbound {
				require.NotNil(t, o.event)
			}
			for i, tx := range terminal.block.Transactions() {
				require.Equal(t, isSystemCall(tx), terminal.system[i], "transaction %d", i)
			}
			for _, c := range checks[:len(checks)-1] {
				require.Empty(t, c.outbound)
				require.NotContains(t, c.system, true)
			}
		})
	}
}

func TestReplayRefuses(t *testing.T) {
	w := loadWindow(t, "captured-devnet-mixed-774")
	r := w.replayer(t)
	parent, root := w.anchor(t)
	for _, c := range []struct {
		name   string
		mutate func(f *provepb.BlockWitness)
		parent common.Hash
		root   common.Hash
		code   codes.Code
	}{
		{name: "a short hash", mutate: func(f *provepb.BlockWitness) { f.Hash = f.Hash[:31] }, code: codes.InvalidArgument},
		{name: "no witness", mutate: func(f *provepb.BlockWitness) { f.Witness = nil }, code: codes.InvalidArgument},
		{name: "trailing RLP", mutate: func(f *provepb.BlockWitness) { f.Rlp = append(f.Rlp, 0) }, code: codes.FailedPrecondition},
		{name: "another number", mutate: func(f *provepb.BlockWitness) { f.Number++ }, code: codes.FailedPrecondition},
		{name: "another hash", mutate: func(f *provepb.BlockWitness) { f.Hash[0] ^= 1 }, code: codes.FailedPrecondition},
		{name: "another claimed parent", mutate: func(f *provepb.BlockWitness) { f.ParentHash[0] ^= 1 }, code: codes.FailedPrecondition},
		{name: "another parent", parent: common.Hash{1}, code: codes.FailedPrecondition},
		{name: "another parent root", root: common.Hash{1}, code: codes.FailedPrecondition},
		{name: "a witness short of state", mutate: func(f *provepb.BlockWitness) { f.Witness.State = f.Witness.State[:len(f.Witness.State)/2] }, code: codes.FailedPrecondition},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := proto.Clone(w.frame(0)).(*provepb.BlockWitness)
			if c.mutate != nil {
				c.mutate(f)
			}
			p, rt := parent, root
			if c.parent != (common.Hash{}) {
				p = c.parent
			}
			if c.root != (common.Hash{}) {
				rt = c.root
			}
			_, err := r.check(f, p, rt)
			require.Error(t, err)
			require.Equal(t, c.code, refusalOf(err).code, "%v", err)
		})
	}
}

func TestCheckpoints(t *testing.T) {
	w := loadWindow(t, "captured-devnet-mixed-774")
	txs := w.blocks[len(w.blocks)-1].Transactions()
	// [load, user] x4, then 4 deliveries.
	require.Equal(t, []int{0, 2, 4, 6, 8, 9, 10, 11, 12}, checkpoints(txs))
	require.Equal(t, []int{0}, checkpoints(nil))
}

// TestSiblingsKeepALateSeal: a seal that completes as its context ends is
// kept for the next Finalize.
func TestSiblingsKeepALateSeal(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	want := []common.Hash{{1}}
	c := &checked{plan: []int{0}, seal: func(context.Context) ([]common.Hash, error) {
		cancel()
		return want, nil
	}}
	got, err := c.siblings(ctx)
	require.NoError(t, err)
	require.Equal(t, want, got)
	c.seal = nil
	got, err = c.siblings(t.Context())
	require.NoError(t, err)
	require.Equal(t, want, got)
}
