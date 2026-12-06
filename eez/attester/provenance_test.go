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
	"maps"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/recording"
)

// TestProvenance: the window's parent is the block L1 settled the rollup at,
// after the live batch's L1 parent or the head for a timeless one, and the
// manager keys the proof system with the attester's. An L1 node behind the
// composer's is waited for.
func TestProvenance(t *testing.T) {
	const live, timeless = "captured-devnet-mixed-774", "captured-devnet-anchor-402"
	sg := devnetSigner(t)
	attester := sg.address
	other := common.Hash{0xee}
	reorgedOut := func(t *testing.T, w *window, pre common.Hash, keys map[common.Address]l1.Key) *recording.MemoryChain {
		c, err := recording.NewMemoryChain(7331, &recording.Block{Header: l1.Header{Number: l1Number - 1, Hash: common.Hash{0x10}}})
		require.NoError(t, err)
		require.NoError(t, c.Append(&recording.Block{Header: l1.Header{Number: l1Number, Hash: w.oracle.L1ParentHash, ParentHash: common.Hash{0x10}}, Calls: w.settledAt(pre, keys)}))
		require.NoError(t, c.Reorg(l1Number-1, &recording.Block{Header: l1.Header{Number: l1Number, Hash: common.Hash{0x13}, ParentHash: common.Hash{0x10}}, Calls: w.settledAt(pre, keys)}))
		return c
	}
	for name, c := range map[string]struct {
		window string
		// l1 returns the L1 the attester reads; later changes it, after a
		// second.
		l1    func(t *testing.T, w *window, pre common.Hash, keys map[common.Address]l1.Key) *recording.MemoryChain
		later func(t *testing.T, w *window, c *recording.MemoryChain, pre common.Hash, keys map[common.Address]l1.Key)
		keys  func(map[common.Address]l1.Key, common.Address)
		code  codes.Code
		want  string
		// waited is how long the check takes at least.
		waited time.Duration
	}{
		"live on the settled block":     {window: live},
		"timeless on the settled block": {window: timeless},
		"live on an unsettled block": {
			window: live, code: codes.FailedPrecondition, want: "is not the settled block",
			l1: func(t *testing.T, w *window, _ common.Hash, keys map[common.Address]l1.Key) *recording.MemoryChain {
				return w.l1(t, other, keys)
			},
		},
		"timeless on an unsettled block": {
			window: timeless, code: codes.FailedPrecondition, want: "is not the settled block", waited: provenanceWait,
			l1: func(t *testing.T, w *window, _ common.Hash, keys map[common.Address]l1.Key) *recording.MemoryChain {
				return w.l1(t, other, keys)
			},
		},
		"timeless, settled while the attester waits": {
			window: timeless, waited: time.Second,
			l1: func(t *testing.T, w *window, _ common.Hash, keys map[common.Address]l1.Key) *recording.MemoryChain {
				return w.l1(t, other, keys)
			},
			later: func(t *testing.T, w *window, c *recording.MemoryChain, pre common.Hash, keys map[common.Address]l1.Key) {
				head, err := c.Head(t.Context())
				require.NoError(t, err)
				require.NoError(t, c.Append(&recording.Block{Header: l1.Header{Number: l1Number + 1, Hash: common.Hash{0x12}, ParentHash: head.Hash, Time: l1Time}, Calls: w.settledAt(pre, keys)}))
			},
		},
		"live, on an L1 parent not seen": {
			window: live, code: codes.Unavailable, want: "not served", waited: provenanceWait,
			l1: func(t *testing.T, w *window, pre common.Hash, keys map[common.Address]l1.Key) *recording.MemoryChain {
				c, err := recording.NewMemoryChain(7331, &recording.Block{Header: l1.Header{Number: l1Number - 1, Hash: common.Hash{0x10}}})
				require.NoError(t, err)
				return c
			},
		},
		"live, its L1 parent seen while the attester waits": {
			window: live, waited: time.Second,
			l1: func(t *testing.T, w *window, pre common.Hash, keys map[common.Address]l1.Key) *recording.MemoryChain {
				c, err := recording.NewMemoryChain(7331, &recording.Block{Header: l1.Header{Number: l1Number - 1, Hash: common.Hash{0x10}}})
				require.NoError(t, err)
				return c
			},
			later: func(t *testing.T, w *window, c *recording.MemoryChain, pre common.Hash, keys map[common.Address]l1.Key) {
				require.NoError(t, c.Append(&recording.Block{Header: l1.Header{Number: l1Number, Hash: w.oracle.L1ParentHash, ParentHash: common.Hash{0x10}}, Calls: w.settledAt(pre, keys)}))
			},
		},
		"live, on an L1 parent reorged out": {
			window: live, code: codes.Aborted, want: "canonical", waited: provenanceWait,
			l1: reorgedOut,
		},
		"live, its L1 parent the head again while the attester waits": {
			window: live, waited: time.Second,
			l1: reorgedOut,
			later: func(t *testing.T, w *window, c *recording.MemoryChain, pre common.Hash, keys map[common.Address]l1.Key) {
				require.NoError(t, c.Reorg(l1Number-1, &recording.Block{Header: l1.Header{Number: l1Number, Hash: w.oracle.L1ParentHash, ParentHash: common.Hash{0x10}}, Calls: w.settledAt(pre, keys)}))
			},
		},
		"timeless on an unsettled block, the head old": {
			window: timeless, code: codes.Unavailable, want: "old",
			l1: func(t *testing.T, w *window, pre common.Hash, keys map[common.Address]l1.Key) *recording.MemoryChain {
				c, err := recording.NewMemoryChain(7331, &recording.Block{Header: l1.Header{Number: l1Number, Hash: common.Hash{0x11}}, Calls: w.settledAt(other, keys)})
				require.NoError(t, err)
				return c
			},
		},
		"timeless on the settled block, the head old": {
			window: timeless,
			l1: func(t *testing.T, w *window, pre common.Hash, keys map[common.Address]l1.Key) *recording.MemoryChain {
				c, err := recording.NewMemoryChain(7331, &recording.Block{Header: l1.Header{Number: l1Number, Hash: common.Hash{0x11}}, Calls: w.settledAt(pre, keys)})
				require.NoError(t, err)
				return c
			},
		},
		"a manager answer that does not decode": {
			window: live, code: codes.FailedPrecondition, want: "not a rollup manager's answer",
			l1: func(t *testing.T, w *window, pre common.Hash, keys map[common.Address]l1.Key) *recording.MemoryChain {
				calls := w.settledAt(pre, keys)
				calls[1].Return = []byte{1}
				c, err := recording.NewMemoryChain(7331, &recording.Block{Header: l1.Header{Number: l1Number, Hash: w.oracle.L1ParentHash}, Calls: calls})
				require.NoError(t, err)
				return c
			},
		},
		"proof system not registered": {
			window: live, code: codes.FailedPrecondition, want: "not registered",
			keys: func(keys map[common.Address]l1.Key, ps common.Address) { keys[ps] = l1.Key{} },
		},
		"another verification key": {
			window: live, code: codes.FailedPrecondition, want: "the manager keys",
			keys: func(keys map[common.Address]l1.Key, ps common.Address) {
				keys[ps] = l1.Key{VKey: other, Signer: attester}
			},
		},
		"another signer": {
			window: live, code: codes.FailedPrecondition, want: "accepts",
			keys: func(keys map[common.Address]l1.Key, ps common.Address) {
				keys[ps] = l1.Key{VKey: keys[ps].VKey, Signer: common.Address{0xee}}
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := loadWindow(t, c.window)
			r := newRequest(t, w)
			s, _, err := r.settle()
			require.NoError(t, err)
			keys := map[common.Address]l1.Key{r.profile.proofSystem: {VKey: r.profile.vkey, Signer: attester}}
			if c.keys != nil {
				c.keys(keys, r.profile.proofSystem)
			}
			chain := w.l1(t, r.pre, keys)
			if c.l1 != nil {
				chain = c.l1(t, w, r.pre, keys)
			}
			p := &provenance{l1: chain, registry: common.HexToAddress("0x01")}
			synctest.Test(t, func(t *testing.T) {
				if c.later != nil {
					go func() {
						time.Sleep(time.Second)
						c.later(t, w, chain, r.pre, maps.Clone(keys))
					}()
				}
				start := time.Now()
				err := p.check(t.Context(), s, sg)
				require.GreaterOrEqual(t, time.Since(start), c.waited)
				require.LessOrEqual(t, time.Since(start), c.waited+provenancePoll)
				if c.code == codes.OK {
					require.NoError(t, err)
					return
				}
				require.ErrorContains(t, err, c.want)
				require.Equal(t, c.code, refusalOf(err).code)
			})
		})
	}
}

// replacing is an L1 whose first head is replaced before it is read.
type replacing struct {
	*recording.MemoryChain
	replace func()
}

func (r *replacing) Head(ctx context.Context) (*l1.Header, error) {
	head, err := r.MemoryChain.Head(ctx)
	if r.replace != nil {
		r.replace()
		r.replace = nil
	}
	return head, err
}

// counting counts the state reads of an L1.
type counting struct {
	*recording.MemoryChain
	calls int
}

func (c *counting) CallAt(ctx context.Context, call l1.Call, at common.Hash) ([]byte, error) {
	c.calls++
	return c.MemoryChain.CallAt(ctx, call, at)
}

// hanging is an L1 whose second head never comes.
type hanging struct {
	*recording.MemoryChain
	heads int
}

func (h *hanging) Head(ctx context.Context) (*l1.Header, error) {
	if h.heads++; h.heads > 1 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return h.MemoryChain.Head(ctx)
}

// TestProvenanceFailsClosed: no batch passes without a read of L1, whatever
// head it answers, and a read the wait's end cut does not hide the last whole
// one.
func TestProvenanceFailsClosed(t *testing.T) {
	w := loadWindow(t, "captured-devnet-anchor-402")
	r := newRequest(t, w)
	s, _, err := r.settle()
	require.NoError(t, err)
	registry := common.HexToAddress("0x01")
	synctest.Test(t, func(t *testing.T) {
		zero, err := recording.NewMemoryChain(7331, &recording.Block{Header: l1.Header{Number: l1Number, Time: l1Time}, Calls: w.settledAt(common.Hash{0xee}, nil)})
		require.NoError(t, err)
		p := &provenance{registry: registry, l1: zero}
		require.ErrorIs(t, p.check(t.Context(), s, nil), errUnsettled, "a head whose hash is zero")

		p = &provenance{registry: registry, l1: &hanging{MemoryChain: w.l1(t, common.Hash{0xee}, nil)}}
		require.ErrorIs(t, p.check(t.Context(), s, nil), errUnsettled, "a head cut by the wait's end")
	})
}

// TestProvenanceHead: a timeless batch is checked after the head that
// replaced the one first seen, and a head known not to hold its parent is
// not read again, nor waited on once stale.
func TestProvenanceHead(t *testing.T) {
	w := loadWindow(t, "captured-devnet-anchor-402")
	r := newRequest(t, w)
	s, _, err := r.settle()
	require.NoError(t, err)
	registry := common.HexToAddress("0x01")
	block := func(number uint64, hash, parent, root common.Hash) *recording.Block {
		return &recording.Block{Header: l1.Header{Number: number, Hash: hash, ParentHash: parent, Time: l1Time}, Calls: w.settledAt(root, nil)}
	}
	synctest.Test(t, func(t *testing.T) {
		c, err := recording.NewMemoryChain(7331, block(l1Number-1, common.Hash{0x10}, common.Hash{}, r.pre))
		require.NoError(t, err)
		require.NoError(t, c.Append(block(l1Number, common.Hash{0x11}, common.Hash{0x10}, r.pre)))
		p := &provenance{registry: registry, l1: &replacing{MemoryChain: c, replace: func() {
			require.NoError(t, c.Reorg(l1Number-1, block(l1Number, common.Hash{0x12}, common.Hash{0x10}, r.pre)))
		}}}
		require.NoError(t, p.check(t.Context(), s, nil))

		n := &counting{MemoryChain: w.l1(t, common.Hash{0xee}, nil)}
		p = &provenance{registry: registry, l1: n}
		require.ErrorIs(t, p.check(t.Context(), s, nil), errUnsettled)
		require.Equal(t, 1, n.calls)

		aging := time.Now().Add(time.Second - staleHead)
		c, err = recording.NewMemoryChain(7331, &recording.Block{Header: l1.Header{Number: l1Number, Hash: common.Hash{0x11}, Time: uint64(aging.Unix())}, Calls: w.settledAt(common.Hash{0xee}, nil)})
		require.NoError(t, err)
		p = &provenance{registry: registry, l1: c}
		err = p.check(t.Context(), s, nil)
		require.Equal(t, codes.Unavailable, refusalOf(err).code, "%v", err)
		require.ErrorContains(t, err, "old")
	})
}
