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

package stateless

import (
	"encoding/binary"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var (
	alice = common.HexToAddress("0xa11ce")
	bob   = common.HexToAddress("0xb0b")
	slot1 = common.Hash{1}
	slot2 = common.Hash{2}
)

func eoa() *accounts.Account {
	return &accounts.Account{Nonce: 1, Root: empty.RootHash, CodeHash: accounts.EmptyCodeHash}
}

func slotKey(addr common.Address, slot common.Hash) []byte {
	return dbutils.GenerateCompositeTrieKey(crypto.Keccak256Hash(addr[:]), crypto.Keccak256Hash(slot[:]))
}

// stateTrie returns the trie of accounts, with storage for those slots has.
func stateTrie(accs []common.Address, slots map[common.Address][]common.Hash) *trie.Trie {
	tr := trie.New(common.Hash{})
	for _, addr := range accs {
		addrHash := crypto.Keccak256Hash(addr[:])
		acc := eoa()
		tr.UpdateAccount(addrHash[:], acc)
		for i, slot := range slots[addr] {
			tr.Update(slotKey(addr, slot), []byte{byte(i + 1)})
		}
		if len(slots[addr]) > 0 {
			_, acc.Root, _ = tr.DeepHash(addrHash[:])
			tr.UpdateAccount(addrHash[:], acc)
		}
	}
	return tr
}

// proofNodes returns the nodes proving keys in tr, without duplicates.
func proofNodes(t *testing.T, tr *trie.Trie, storage bool, keys ...[]byte) [][]byte {
	t.Helper()
	var nodes [][]byte
	for _, key := range keys {
		proof, err := tr.Prove(key, 0, storage)
		require.NoError(t, err)
		for _, n := range proof {
			if !slices.ContainsFunc(nodes, func(m []byte) bool { return slices.Equal(m, n) }) {
				nodes = append(nodes, n)
			}
		}
	}
	return nodes
}

// TestDeleteNeedsSibling covers deletions that reduce a branch to one child:
// a witness without that child's node cannot give the canonical root.
func TestDeleteNeedsSibling(t *testing.T) {
	aliceHash, bobHash := crypto.Keccak256Hash(alice[:]), crypto.Keccak256Hash(bob[:])

	t.Run("account", func(t *testing.T) {
		tr := stateTrie([]common.Address{alice, bob}, nil)
		want := stateTrie([]common.Address{bob}, nil).Hash()
		for _, tc := range []struct {
			nodes [][]byte
			err   error
		}{
			{proofNodes(t, tr, false, aliceHash[:], bobHash[:]), nil},
			{proofNodes(t, tr, false, aliceHash[:]), ErrIncompleteWitness},
		} {
			ws, err := newWitnessState(tc.nodes, nil, tr.Hash(), 0)
			require.NoError(t, err)
			require.NoError(t, ws.DeleteAccount(accounts.InternAddress(alice), nil))
			root, err := ws.root()
			require.ErrorIs(t, err, tc.err)
			if tc.err == nil {
				require.Equal(t, want, root)
			}
		}
	})

	t.Run("storage", func(t *testing.T) {
		tr := stateTrie([]common.Address{alice}, map[common.Address][]common.Hash{alice: {slot1, slot2}})
		// Slot 2 keeps its value 2.
		wantTrie := trie.New(common.Hash{})
		acc := eoa()
		wantTrie.UpdateAccount(aliceHash[:], acc)
		wantTrie.Update(slotKey(alice, slot2), []byte{2})
		_, acc.Root, _ = wantTrie.DeepHash(aliceHash[:])
		wantTrie.UpdateAccount(aliceHash[:], acc)
		want := wantTrie.Hash()

		for _, tc := range []struct {
			nodes [][]byte
			err   error
		}{
			{proofNodes(t, tr, true, slotKey(alice, slot1), slotKey(alice, slot2)), nil},
			{proofNodes(t, tr, true, slotKey(alice, slot1)), ErrIncompleteWitness},
		} {
			ws, err := newWitnessState(tc.nodes, nil, tr.Hash(), 0)
			require.NoError(t, err)
			addr := accounts.InternAddress(alice)
			acc, err := ws.ReadAccountData(addr)
			require.NoError(t, err)
			require.NoError(t, ws.UpdateAccountData(addr, nil, acc))
			require.NoError(t, ws.WriteAccountStorage(addr, 0, accounts.InternKey(slot1), *uint256.NewInt(1), uint256.Int{}))
			root, err := ws.root()
			require.ErrorIs(t, err, tc.err)
			if tc.err == nil {
				require.Equal(t, want, root)
			}
		}
	})
}

// TestCreationClearsStorage: a contract created where earlier transactions
// wrote storage starts without it.
func TestCreationClearsStorage(t *testing.T) {
	tr := stateTrie([]common.Address{alice}, map[common.Address][]common.Hash{alice: {slot1}})
	ws, err := newWitnessState(proofNodes(t, tr, true, slotKey(alice, slot1), slotKey(alice, slot2)), nil, tr.Hash(), 0)
	require.NoError(t, err)
	writeSlot(t, ws, slot2, 7)
	addr := accounts.InternAddress(alice)
	require.NoError(t, ws.CreateContract(addr))
	require.NoError(t, ws.UpdateAccountData(addr, nil, eoa()))
	for _, slot := range []common.Hash{slot1, slot2} {
		v, ok, err := ws.ReadAccountStorage(addr, accounts.InternKey(slot))
		require.NoError(t, err)
		require.False(t, ok)
		require.True(t, v.IsZero())
	}
	root, err := ws.root()
	require.NoError(t, err)
	require.Equal(t, stateTrie([]common.Address{alice}, nil).Hash(), root)
}

// TestDeletionClearsStorage: an account deleted and given value again
// without a creation starts without its storage.
func TestDeletionClearsStorage(t *testing.T) {
	tr := stateTrie([]common.Address{alice}, map[common.Address][]common.Hash{alice: {slot1, slot2}})
	aliceHash := crypto.Keccak256Hash(alice[:])
	ws, err := newWitnessState(proofNodes(t, tr, true, slotKey(alice, slot1)), nil, tr.Hash(), 0)
	require.NoError(t, err)
	addr := accounts.InternAddress(alice)
	require.NoError(t, ws.DeleteAccount(addr, nil))
	funded := accounts.NewAccount()
	funded.Balance.SetUint64(1)
	require.NoError(t, ws.UpdateAccountData(addr, nil, &funded))
	v, ok, err := ws.ReadAccountStorage(addr, accounts.InternKey(slot1))
	require.NoError(t, err)
	require.False(t, ok)
	require.True(t, v.IsZero())
	want := trie.New(common.Hash{})
	want.UpdateAccount(aliceHash[:], &funded)
	root, err := ws.root()
	require.NoError(t, err)
	require.Equal(t, want.Hash(), root)
}

// TestWipeNeedsTheAccount: destroying the storage of an account the witness
// holds by hash only is refused.
func TestWipeNeedsTheAccount(t *testing.T) {
	tr := stateTrie([]common.Address{alice, bob}, nil)
	aliceHash := crypto.Keccak256Hash(alice[:])
	nodes := proofNodes(t, tr, false, aliceHash[:])
	addr := accounts.InternAddress(bob)
	funded := accounts.NewAccount()
	funded.Balance.SetUint64(1)
	for name, write := range map[string]func(*witnessState) error{
		"deleted": func(ws *witnessState) error { return ws.DeleteAccount(addr, nil) },
		"deleted and funded": func(ws *witnessState) error {
			if err := ws.DeleteAccount(addr, nil); err != nil {
				return err
			}
			return ws.UpdateAccountData(addr, nil, &funded)
		},
		"created": func(ws *witnessState) error {
			if err := ws.CreateContract(addr); err != nil {
				return err
			}
			return ws.UpdateAccountData(addr, nil, eoa())
		},
	} {
		t.Run(name, func(t *testing.T) {
			ws, err := newWitnessState(nodes, nil, tr.Hash(), 0)
			require.NoError(t, err)
			require.NoError(t, write(ws))
			_, err = ws.root()
			require.ErrorIs(t, err, ErrIncompleteWitness)
		})
	}
}

// TestNodeLimit: reads of accounts with equal storage, which the witness
// holds once, decode each account's own paths, not the whole storage for
// each; the reads stop at the limit.
func TestNodeLimit(t *testing.T) {
	const clones = 200
	var accs []common.Address
	var slots []common.Hash
	for i := range clones {
		accs = append(accs, common.BytesToAddress([]byte{0xc1, byte(i)}))
		slots = append(slots, common.Hash{31: byte(i)})
	}
	storage := map[common.Address][]common.Hash{}
	var keys [][]byte
	for i, a := range accs {
		storage[a] = slots
		keys = append(keys, slotKey(a, slots[i]))
	}
	tr := stateTrie(accs, storage)
	nodes := proofNodes(t, tr, true, keys...)
	read := func(maxNodes int) error {
		ws, err := newWitnessState(nodes, nil, tr.Hash(), maxNodes)
		require.NoError(t, err)
		for i, a := range accs {
			if _, _, err := ws.ReadAccountStorage(accounts.InternAddress(a), accounts.InternKey(slots[i])); err != nil {
				return err
			}
		}
		return nil
	}
	require.NoError(t, read(10*clones))
	require.ErrorIs(t, read(clones), errNodeLimit)
}

// TestNodeLimitCountsEmbeddedNodes: the nodes a witness node embeds count
// against the decode limit.
func TestNodeLimitCountsEmbeddedNodes(t *testing.T) {
	key := crypto.Keccak256(slot1[:])
	path := keyPath(key)
	// An extension of the slot's first 62 nibbles leads to a branch embedding
	// two branches of two leaves each, one leaf ending at the slot.
	leaf := rlp.RawValue(encodeList(t, []byte{0x20}, []byte{1}))
	inner := slices.Repeat([]any{[]byte{}}, 17)
	inner[path[63]], inner[path[63]^1] = leaf, leaf
	outer := slices.Repeat([]any{[]byte{}}, 17)
	outer[path[62]] = rlp.RawValue(encodeList(t, inner...))
	outer[path[62]^1] = outer[path[62]]
	branch := encodeList(t, outer...)
	ext := encodeList(t, append([]byte{0}, key[:31]...), crypto.Keccak256(branch))

	// The account's leaf, the extension, and the branch's seven nodes.
	v, err := readSlot1(t, 9, ext, branch)
	require.NoError(t, err)
	require.Equal(t, uint64(1), v.Uint64())
	_, err = readSlot1(t, 8, ext, branch)
	require.ErrorIs(t, err, errNodeLimit)
}

// TestWitnessLeavesEndAtTheKey: a storage trie whose root is a leaf ending
// short of a slot's 64 nibbles is refused at the read, not met by a write.
func TestWitnessLeavesEndAtTheKey(t *testing.T) {
	_, err := readSlot1(t, 0, encodeList(t, []byte{0x20}, []byte{1}))
	require.ErrorContains(t, err, "at nibble 64 of keys ending at 128")
}

// TestWitnessExtensionsEndAtABranch: an extension whose child, referred to
// by hash, is a leaf is refused at the read.
func TestWitnessExtensionsEndAtABranch(t *testing.T) {
	key := crypto.Keccak256(slot1[:])
	leaf := encodeList(t, []byte{0x20, key[31]}, []byte{1})
	ext := encodeList(t, append([]byte{0}, key[:31]...), crypto.Keccak256(leaf))
	_, err := readSlot1(t, 0, ext, leaf)
	require.ErrorContains(t, err, "extension ending at a *trie.ShortNode")
}

// readSlot1 reads alice's slot 1, decoding at most maxNodes, from a witness
// whose storage trie holds storage, its root first.
func readSlot1(t *testing.T, maxNodes int, storage ...[]byte) (uint256.Int, error) {
	t.Helper()
	aliceHash := crypto.Keccak256Hash(alice[:])
	tr := trie.New(common.Hash{})
	tr.UpdateAccount(aliceHash[:], withRoot(eoa(), crypto.Keccak256Hash(storage[0])))
	nodes, err := tr.RLPEncode()
	require.NoError(t, err)
	ws, err := newWitnessState(append(nodes, storage...), nil, tr.Hash(), maxNodes)
	require.NoError(t, err)
	v, _, err := ws.ReadAccountStorage(accounts.InternAddress(alice), accounts.InternKey(slot1))
	return v, err
}

func encodeList(t *testing.T, items ...any) []byte {
	t.Helper()
	enc, err := rlp.EncodeToBytes(items)
	require.NoError(t, err)
	return enc
}

// nibbles returns the first two nibbles of slot's key in alice's storage trie.
func nibbles(slot common.Hash) (byte, byte) {
	h := crypto.Keccak256Hash(slot[:])
	return h[0] >> 4, h[0] & 0x0f
}

// writeSlot buffers value in alice's slot, as a transaction's end writes it.
func writeSlot(t *testing.T, ws *witnessState, slot common.Hash, value uint64) {
	t.Helper()
	addr := accounts.InternAddress(alice)
	acc, err := ws.ReadAccountData(addr)
	require.NoError(t, err)
	require.NoError(t, ws.UpdateAccountData(addr, nil, acc))
	require.NoError(t, ws.WriteAccountStorage(addr, 0, accounts.InternKey(slot), uint256.Int{}, *uint256.NewInt(value)))
}

// TestRootCollapsesOntoAnExtensionChild: a slot one prefix writes and a
// later one clears leaves the parent's root. The write splits the extension
// above a branch the witness holds by hash; clearing it collapses onto that
// branch, which the witness shows to be one.
func TestRootCollapsesOntoAnExtensionChild(t *testing.T) {
	var a, b, x common.Hash
	for i := 1; i < 256 && a == (common.Hash{}); i++ {
		for j := i + 1; j < 256; j++ {
			ai, aj := nibbles(common.Hash{byte(i)})
			bi, bj := nibbles(common.Hash{byte(j)})
			if ai == bi && aj != bj {
				a, b = common.Hash{byte(i)}, common.Hash{byte(j)}
				break
			}
		}
	}
	require.NotEqual(t, common.Hash{}, a)
	an, _ := nibbles(a)
	for i := 1; i < 256; i++ {
		x = common.Hash{31: byte(i)}
		if xn, _ := nibbles(x); xn != an {
			break
		}
	}
	tr := stateTrie([]common.Address{alice}, map[common.Address][]common.Hash{alice: {a, b}})
	pre := tr.Hash()
	nodes := proofNodes(t, tr, true, slotKey(alice, x))

	ws, err := newWitnessState(nodes, nil, pre, 0)
	require.NoError(t, err)
	writeSlot(t, ws, x, 5)
	set, err := ws.root()
	require.NoError(t, err)
	require.NotEqual(t, pre, set)
	writeSlot(t, ws, x, 0)
	cleared, err := ws.root()
	require.NoError(t, err)
	require.Equal(t, pre, cleared)
}

// TestRootMatchesTheWitness: each prefix's root, its writes put on the trie
// after the previous prefix's, is the one the writes so far give the
// witness, missing nodes included, up to the first failure, after which every
// root fails.
func TestRootMatchesTheWitness(t *testing.T) {
	for seed := range uint64(300) {
		rnd := rand.New(rand.NewPCG(seed, 0))
		addrs := make([]common.Address, 12)
		for i := range addrs {
			addrs[i] = common.BytesToAddress(binary.LittleEndian.AppendUint64(nil, rnd.Uint64()))
		}
		pool := make([]common.Hash, 8)
		for i := range pool {
			pool[i] = common.BytesToHash(binary.LittleEndian.AppendUint64(nil, rnd.Uint64()))
		}
		existing := addrs[:8]
		slots := map[common.Address][]common.Hash{}
		for _, addr := range existing {
			for _, i := range rnd.Perm(len(pool))[:rnd.IntN(4)] {
				slots[addr] = append(slots[addr], pool[i])
			}
		}
		tr := stateTrie(existing, slots)
		pre := tr.Hash()
		nodes, err := tr.RLPEncode()
		require.NoError(t, err)
		if seed%3 == 0 {
			kept := nodes[:1:1]
			for _, n := range nodes[1:] {
				if rnd.IntN(6) != 0 {
					kept = append(kept, n)
				}
			}
			nodes = kept
		}

		ws, err := newWitnessState(nodes, nil, pre, 0)
		require.NoError(t, err)
		var writes []func(*witnessState) error
		const prefixes = 6
		for prefix := range prefixes {
			for range 1 + rnd.IntN(6) {
				addr := accounts.InternAddress(addrs[rnd.IntN(len(addrs))])
				acc, err := ws.ReadAccountData(addr)
				if err != nil {
					continue
				}
				var write func(*witnessState) error
				switch r := rnd.IntN(8); {
				case acc == nil && r < 4:
					acc = eoa()
					write = func(s *witnessState) error {
						if err := s.CreateContract(addr); err != nil {
							return err
						}
						return s.UpdateAccountData(addr, nil, acc)
					}
				case acc == nil:
					acc = eoa()
					acc.Balance.SetUint64(1)
					write = func(s *witnessState) error { return s.UpdateAccountData(addr, nil, acc) }
				case r < 1:
					write = func(s *witnessState) error { return s.DeleteAccount(addr, acc) }
				case r < 2:
					acc.Nonce++
					write = func(s *witnessState) error {
						if err := s.CreateContract(addr); err != nil {
							return err
						}
						return s.UpdateAccountData(addr, nil, acc)
					}
				case r < 4:
					acc.Balance.SetUint64(rnd.Uint64())
					write = func(s *witnessState) error { return s.UpdateAccountData(addr, nil, acc) }
				default:
					key := accounts.InternKey(pool[rnd.IntN(len(pool))])
					if _, _, err := ws.ReadAccountStorage(addr, key); err != nil {
						continue
					}
					var v uint256.Int
					if rnd.IntN(3) != 0 {
						v.SetUint64(1 + rnd.Uint64N(1000))
					}
					write = func(s *witnessState) error {
						if err := s.UpdateAccountData(addr, nil, acc); err != nil {
							return err
						}
						return s.WriteAccountStorage(addr, 0, key, uint256.Int{}, v)
					}
				}
				require.NoError(t, write(ws))
				writes = append(writes, write)
			}
			got, gotErr := ws.root()
			fresh, err := newWitnessState(nodes, nil, pre, 0)
			require.NoError(t, err)
			for _, write := range writes {
				require.NoError(t, write(fresh))
			}
			want, wantErr := fresh.root()
			if wantErr != nil {
				require.ErrorIs(t, wantErr, ErrIncompleteWitness, "seed %d prefix %d", seed, prefix)
				require.ErrorIs(t, gotErr, ErrIncompleteWitness, "seed %d prefix %d", seed, prefix)
				_, gotErr = ws.root()
				require.ErrorIs(t, gotErr, ErrIncompleteWitness, "seed %d prefix %d", seed, prefix)
				break
			}
			require.NoError(t, gotErr, "seed %d prefix %d", seed, prefix)
			require.Equal(t, want, got, "seed %d prefix %d", seed, prefix)
		}
	}
}

// TestApplyInsertsBeforeDeleting: a slot deleted beside a sibling the
// witness holds by hash, while another is inserted into the same branch,
// keeps the branch whatever order the writes come in.
func TestApplyInsertsBeforeDeleting(t *testing.T) {
	b, d, c := common.Hash{1}, common.Hash{}, common.Hash{}
	bn, _ := nibbles(b)
	for i := 2; i < 256; i++ {
		if dn, _ := nibbles(common.Hash{byte(i)}); dn != bn {
			d = common.Hash{byte(i)}
			break
		}
	}
	dn, _ := nibbles(d)
	for i := 1; i < 256; i++ {
		if cn, _ := nibbles(common.Hash{31: byte(i)}); cn != bn && cn != dn {
			c = common.Hash{31: byte(i)}
			break
		}
	}
	tr := stateTrie([]common.Address{alice}, map[common.Address][]common.Hash{alice: {b, d}})
	nodes := proofNodes(t, tr, true, slotKey(alice, b), slotKey(alice, c))
	for range 50 {
		ws, err := newWitnessState(nodes, nil, tr.Hash(), 0)
		require.NoError(t, err)
		writeSlot(t, ws, b, 0)
		writeSlot(t, ws, c, 7)
		_, err = ws.root()
		require.NoError(t, err)
	}
}
