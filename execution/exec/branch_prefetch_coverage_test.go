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

package exec

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"sync"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
	v2 "github.com/erigontech/erigon/execution/commitment/v2"
)

type splitLeafMemState struct {
	mu       sync.RWMutex
	accounts map[string]commitment.Update
	storage  map[string]commitment.Update
	branches map[string][]byte

	recordMu  sync.Mutex
	recording bool
	foldReads map[leafValueReadKey]int
}

func newSplitLeafMemState() *splitLeafMemState {
	return &splitLeafMemState{
		accounts:  make(map[string]commitment.Update),
		storage:   make(map[string]commitment.Update),
		branches:  make(map[string][]byte),
		foldReads: make(map[leafValueReadKey]int),
	}
}

func (s *splitLeafMemState) Branch(prefix []byte) ([]byte, kv.Step, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.branches[string(prefix)], 0, nil
}

func (s *splitLeafMemState) PutBranch(prefix []byte, data []byte, _ []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.branches[string(prefix)] = bytes.Clone(data)
	return nil
}

func (s *splitLeafMemState) Account(plainKey []byte) (*commitment.Update, error) {
	s.recordFoldRead(kv.AccountsDomain, plainKey)
	s.mu.RLock()
	u, ok := s.accounts[string(plainKey)]
	s.mu.RUnlock()
	if !ok {
		return &commitment.Update{Flags: commitment.DeleteUpdate}, nil
	}
	u.Flags |= commitment.BalanceUpdate | commitment.NonceUpdate | commitment.CodeUpdate
	return &u, nil
}

func (s *splitLeafMemState) Storage(plainKey []byte) (*commitment.Update, error) {
	s.recordFoldRead(kv.StorageDomain, plainKey)
	s.mu.RLock()
	u, ok := s.storage[string(plainKey)]
	s.mu.RUnlock()
	if !ok {
		return &commitment.Update{Flags: commitment.DeleteUpdate}, nil
	}
	u.Flags |= commitment.StorageUpdate
	return &u, nil
}

func (s *splitLeafMemState) recordFoldRead(domain kv.Domain, key []byte) {
	s.recordMu.Lock()
	if s.recording {
		s.foldReads[leafValueReadKey{domain: domain, key: string(key)}]++
	}
	s.recordMu.Unlock()
}

func (s *splitLeafMemState) apply(keys [][]byte, upds []commitment.Update) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, k := range keys {
		u := upds[i]
		if len(k) == length.Addr {
			if u.Flags == commitment.DeleteUpdate {
				delete(s.accounts, string(k))
			} else {
				s.accounts[string(k)] = u
			}
		} else {
			if u.Flags == commitment.DeleteUpdate {
				delete(s.storage, string(k))
			} else {
				s.storage[string(k)] = u
			}
		}
	}
}

func (s *splitLeafMemState) snapshotBranches() map[string][]byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string][]byte, len(s.branches))
	for k, v := range s.branches {
		out[k] = bytes.Clone(v)
	}
	return out
}

type splitLeafBuilder struct {
	keys [][]byte
	upds []commitment.Update
}

func (b *splitLeafBuilder) account(addr common.Address, bal, nonce uint64, codeHash common.Hash) {
	u := commitment.Update{
		Flags:   commitment.BalanceUpdate | commitment.NonceUpdate | commitment.CodeUpdate,
		Balance: *uint256.NewInt(bal),
		Nonce:   nonce,
	}
	u.CodeHash = codeHash
	b.keys = append(b.keys, bytes.Clone(addr[:]))
	b.upds = append(b.upds, u)
}

func (b *splitLeafBuilder) storage(addr common.Address, slot common.Hash, val byte) {
	var k [length.Addr + length.Hash]byte
	copy(k[:length.Addr], addr[:])
	copy(k[length.Addr:], slot[:])
	u := commitment.Update{
		Flags:      commitment.StorageUpdate,
		StorageLen: 1,
	}
	u.Storage[0] = val
	b.keys = append(b.keys, k[:])
	b.upds = append(b.upds, u)
}

func (b *splitLeafBuilder) deleteStorage(addr common.Address, slot common.Hash) {
	var k [length.Addr + length.Hash]byte
	copy(k[:length.Addr], addr[:])
	copy(k[length.Addr:], slot[:])
	b.keys = append(b.keys, k[:])
	b.upds = append(b.upds, commitment.Update{Flags: commitment.DeleteUpdate})
}

func splitLeafAddr(i int) common.Address {
	var a common.Address
	a[0], a[1], a[2] = 0xA0, byte(i>>8), byte(i)
	a[19] = byte(i * 37)
	return a
}

func splitLeafSlot(i int) common.Hash {
	var s common.Hash
	s[0], s[1], s[31] = byte(i*131), byte(i>>8), byte(i)
	s[15] = byte(i * 7)
	return s
}

func splitLeafCodeHash() common.Hash {
	var h common.Hash
	for i := range h {
		h[i] = 0x01
	}
	return h
}

func splitLeafBase(b *splitLeafBuilder) {
	code := splitLeafCodeHash()
	for i := range 40 {
		b.account(splitLeafAddr(i), uint64(i+1), 1, common.Hash{})
	}
	for s := range 300 {
		b.storage(splitLeafAddr(100), splitLeafSlot(s), 0xff)
	}
	b.account(splitLeafAddr(100), 5, 1, code)
	for i := 200; i < 206; i++ {
		b.account(splitLeafAddr(i), 5, 1, code)
		b.storage(splitLeafAddr(i), splitLeafSlot(0), 0xff)
	}
	b.account(splitLeafAddr(300), 5, 1, code)
	b.storage(splitLeafAddr(300), splitLeafSlot(0), 0xff)
	b.storage(splitLeafAddr(300), splitLeafSlot(1), 0xff)
	b.account(splitLeafAddr(400), 5, 1, code)
	for s := range 20 {
		b.storage(splitLeafAddr(400), splitLeafSlot(s), 0xff)
	}
}

func TestBranchPrefetchCoversFoldLeafReads(t *testing.T) {
	code := splitLeafCodeHash()
	scenarios := []struct {
		name                                 string
		foldReads, missed, prefetchLeafReads int
		build                                func(b *splitLeafBuilder)
	}{
		{
			name:              "overwrite-existing-slots",
			foldReads:         0,
			missed:            0,
			prefetchLeafReads: 6,
			build: func(b *splitLeafBuilder) {
				for _, s := range []int{1, 50, 99, 150, 250, 290} {
					b.storage(splitLeafAddr(100), splitLeafSlot(s), 0xee)
				}
				b.account(splitLeafAddr(100), 6, 2, code)
				for i := 200; i < 203; i++ {
					b.storage(splitLeafAddr(i), splitLeafSlot(0), 0xee)
					b.account(splitLeafAddr(i), 6, 2, code)
				}
				b.storage(splitLeafAddr(300), splitLeafSlot(0), 0xee)
				b.account(splitLeafAddr(300), 6, 2, code)
				for _, s := range []int{2, 5, 11} {
					b.storage(splitLeafAddr(400), splitLeafSlot(s), 0xee)
				}
				b.account(splitLeafAddr(400), 6, 2, code)
			},
		},
		{
			name:              "add-second-slot-to-single-slot-contract",
			foldReads:         1,
			missed:            0,
			prefetchLeafReads: 2,
			build: func(b *splitLeafBuilder) {
				b.storage(splitLeafAddr(203), splitLeafSlot(9), 0xee)
				b.account(splitLeafAddr(203), 6, 2, code)
			},
		},
		{
			name:              "insert-6-new-slots-into-whale",
			foldReads:         2,
			missed:            0,
			prefetchLeafReads: 2,
			build: func(b *splitLeafBuilder) {
				for s := 1000; s < 1006; s++ {
					b.storage(splitLeafAddr(100), splitLeafSlot(s), 0xee)
				}
				b.account(splitLeafAddr(100), 6, 2, code)
			},
		},
		{
			name:              "insert-40-new-slots-into-whale",
			foldReads:         20,
			missed:            0,
			prefetchLeafReads: 20,
			build: func(b *splitLeafBuilder) {
				for s := 1000; s < 1040; s++ {
					b.storage(splitLeafAddr(100), splitLeafSlot(s), 0xee)
				}
				b.account(splitLeafAddr(100), 6, 2, code)
			},
		},
		{
			name:              "insert-20-new-accounts",
			foldReads:         6,
			missed:            0,
			prefetchLeafReads: 6,
			build: func(b *splitLeafBuilder) {
				for i := 500; i < 520; i++ {
					b.account(splitLeafAddr(i), 3, 2, code)
				}
			},
		},
		{
			name:              "delete-one-of-two-slots",
			foldReads:         1,
			missed:            1,
			prefetchLeafReads: 0,
			build: func(b *splitLeafBuilder) {
				b.deleteStorage(splitLeafAddr(300), splitLeafSlot(1))
				b.account(splitLeafAddr(300), 6, 2, code)
			},
		},
		{
			name:              "delete-one-of-many-slots",
			foldReads:         0,
			missed:            0,
			prefetchLeafReads: 0,
			build: func(b *splitLeafBuilder) {
				b.deleteStorage(splitLeafAddr(400), splitLeafSlot(3))
				b.account(splitLeafAddr(400), 6, 2, code)
			},
		},
		{
			name:              "accounts-only",
			foldReads:         1,
			missed:            0,
			prefetchLeafReads: 1,
			build: func(b *splitLeafBuilder) {
				for _, i := range []int{3, 17, 100, 204, 300, 400} {
					b.account(splitLeafAddr(i), 9, 2, code)
				}
			},
		},
		{
			name:              "storage-only-no-account-update",
			foldReads:         3,
			missed:            2,
			prefetchLeafReads: 1,
			build: func(b *splitLeafBuilder) {
				b.storage(splitLeafAddr(100), splitLeafSlot(7), 0xee)
				b.storage(splitLeafAddr(204), splitLeafSlot(0), 0xee)
				b.storage(splitLeafAddr(400), splitLeafSlot(7), 0xee)
			},
		},
	}

	processRound := func(t *testing.T, st *splitLeafMemState, par bool, blob []byte, keys [][]byte, upds []commitment.Update) ([]byte, uint64) {
		t.Helper()
		var trie commitment.Trie
		var ut *commitment.Updates
		var rootTrie *v2.HexPatriciaHashed
		var parTrie *v2.ParallelPatriciaHashed
		if par {
			tr := v2.NewParallelPatriciaHashed(func(context.Context) (commitment.PatriciaContext, func()) { return st, func() {} }, length.Addr, commitment.DefaultTrieConfig())
			tr.SetNumWorkers(4)
			tr.SetForkGrain(1)
			parTrie = tr
			tr.ResetContext(st)
			rootTrie = tr.RootTrie()
			if len(blob) > 0 {
				require.NoError(t, rootTrie.SetState(blob))
			}
			ut = commitment.NewUpdates(commitment.ModeParallel, t.TempDir(), commitment.KeyToHexNibbleHash)
			trie = tr
			defer tr.Release()
		} else {
			tr := v2.NewHexPatriciaHashed(length.Addr, st, commitment.DefaultTrieConfig())
			rootTrie = tr
			if len(blob) > 0 {
				require.NoError(t, rootTrie.SetState(blob))
			}
			ut = commitment.NewUpdates(commitment.ModeUpdate, t.TempDir(), commitment.KeyToHexNibbleHash)
			trie = tr
			defer tr.Release()
		}
		defer ut.Close()
		for i, k := range keys {
			u := upds[i]
			ut.TouchPlainKeyDirectHashed(string(k), nil, &u)
		}
		_, err := trie.Process(context.Background(), ut, "", nil, commitment.WarmupConfig{})
		require.NoError(t, err)
		nextBlob, err := rootTrie.EncodeCurrentState(nil)
		require.NoError(t, err)
		var forks uint64
		if parTrie != nil {
			forks = parTrie.Forks()
		}
		return nextBlob, forks
	}

	for _, par := range []bool{false, true} {
		for _, sc := range scenarios {
			t.Run(fmt.Sprintf("par=%v/%s", par, sc.name), func(t *testing.T) {
				st := newSplitLeafMemState()
				var b1 splitLeafBuilder
				splitLeafBase(&b1)
				st.apply(b1.keys, b1.upds)
				blob, _ := processRound(t, st, par, nil, b1.keys, b1.upds)

				var b2 splitLeafBuilder
				sc.build(&b2)

				recDB := &leafPrefetchRecordingDB{
					branches: st.snapshotBranches(),
					reads:    make(map[leafValueReadKey]int),
				}
				prefetch := StartBranchPrefetch(t.Context(), recDB, 4)
				for _, k := range b2.keys {
					prefetch.WarmKey(commitment.KeyToHexNibbleHash(k), 0, 0)
				}
				require.NoError(t, prefetch.WaitBufferFree(0))
				prefetch.CloseAndWait()

				st.apply(b2.keys, b2.upds)
				st.recording = true
				_, forks := processRound(t, st, par, blob, b2.keys, b2.upds)
				st.recording = false

				var totalReads, prefetched, missed int
				var missedDesc []string
				for rk := range st.foldReads {
					totalReads++
					if recDB.count(rk.domain, []byte(rk.key)) > 0 {
						prefetched++
					} else {
						missed++
						missedDesc = append(missedDesc, fmt.Sprintf("%s:%s", rk.domain, hex.EncodeToString([]byte(rk.key))))
					}
				}
				t.Logf("fold_reads=%d prefetched=%d missed=%d prefetch_reads=%d missed_keys=%v", totalReads, prefetched, missed, recDB.totalLeafReads(), missedDesc)
				require.Equal(t, sc.foldReads, totalReads, "fold leaf reads")
				require.Equal(t, sc.missed, missed, "fold leaf reads the prefetch did not cover: %v", missedDesc)
				require.Equal(t, sc.prefetchLeafReads, recDB.totalLeafReads(), "prefetch leaf reads")
				if par && sc.name == "insert-40-new-slots-into-whale" {
					require.Positive(t, forks, "the parallel fold forks into sub-tries in this case")
				}
			})
		}
	}
}
