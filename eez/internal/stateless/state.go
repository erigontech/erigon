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
	"errors"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var (
	// ErrMissingParentState reports a witness without the parent state root.
	ErrMissingParentState = errors.New("witness lacks the parent state root")
	// ErrIncompleteWitness reports a read the witness does not cover.
	ErrIncompleteWitness = errors.New("incomplete witness")
)

// witnessState serves reads from the trie a witness proves and buffers
// writes, which apply puts on a trie.
type witnessState struct {
	// t is the witness's trie: only the block's final apply changes it.
	t     *trie.Trie
	codes map[common.Hash][]byte

	// writes are the block's writes so far; since, from the first
	// pendingRoot on, those after the last, whose trie prefix holds the ones
	// before.
	*writes
	since  *writes
	prefix *trie.Trie
}

type writes struct {
	accounts map[common.Address]*accounts.Account // nil for a deleted account
	storage  map[common.Address]map[common.Hash]uint256.Int
	created  map[common.Address]struct{}
	deleted  map[common.Address]struct{}
}

func newWrites() *writes {
	return &writes{
		accounts: map[common.Address]*accounts.Account{},
		storage:  map[common.Address]map[common.Hash]uint256.Int{},
		created:  map[common.Address]struct{}{},
		deleted:  map[common.Address]struct{}{},
	}
}

var (
	_ state.StateReader = (*witnessState)(nil)
	_ state.StateWriter = (*witnessState)(nil)
)

// newWitnessState builds the state whose root is root from witness trie
// nodes in any order and the bytecodes they reference.
func newWitnessState(nodes, codes [][]byte, root common.Hash) (*witnessState, error) {
	s := &witnessState{
		codes:  make(map[common.Hash][]byte, len(codes)),
		writes: newWrites(),
	}
	for _, code := range codes {
		s.codes[crypto.Keccak256Hash(code)] = code
	}
	if root == empty.RootHash {
		s.t = trie.New(common.Hash{})
		return s, nil
	}
	ordered := make([][]byte, 0, len(nodes))
	for _, n := range nodes {
		if crypto.Keccak256Hash(n) == root {
			ordered = append(ordered, n)
			break
		}
	}
	if len(ordered) == 0 {
		return nil, fmt.Errorf("%w %x", ErrMissingParentState, root)
	}
	ordered = append(ordered, nodes...)
	t, err := trie.RLPDecode(ordered)
	if err != nil {
		return nil, err
	}
	s.t = t
	return s, nil
}

func (s *witnessState) ReadAccountData(address accounts.Address) (*accounts.Account, error) {
	addr := address.Value()
	if acc, ok := s.accounts[addr]; ok {
		if acc == nil {
			return nil, nil
		}
		cp := new(accounts.Account)
		cp.Copy(acc)
		return cp, nil
	}
	addrHash := crypto.Keccak256Hash(addr[:])
	acc, ok := s.t.GetAccount(addrHash[:])
	if !ok {
		return nil, fmt.Errorf("%w: account %x", ErrIncompleteWitness, addr)
	}
	return acc, nil
}

func (s *witnessState) ReadAccountDataForDebug(address accounts.Address) (*accounts.Account, error) {
	return s.ReadAccountData(address)
}

func (s *witnessState) ReadAccountByPlainAddr(address common.Address) (*accounts.Account, error) {
	return s.ReadAccountData(accounts.InternAddress(address))
}

func (s *witnessState) HasAccount(address common.Address) (bool, error) {
	acc, err := s.ReadAccountByPlainAddr(address)
	return acc != nil, err
}

func (s *witnessState) ReadAccountStorage(address accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	addr, k := address.Value(), key.Value()
	if slots, ok := s.storage[addr]; ok {
		if v, ok := slots[k]; ok {
			return v, !v.IsZero(), nil
		}
	}
	if _, ok := s.created[addr]; ok {
		return uint256.Int{}, false, nil
	}
	if _, ok := s.deleted[addr]; ok {
		return uint256.Int{}, false, nil
	}
	enc, ok := s.t.Get(dbutils.GenerateCompositeTrieKey(crypto.Keccak256Hash(addr[:]), crypto.Keccak256Hash(k[:])))
	if !ok {
		return uint256.Int{}, false, fmt.Errorf("%w: slot %x of %x", ErrIncompleteWitness, k, addr)
	}
	var v uint256.Int
	v.SetBytes(enc)
	return v, len(enc) > 0, nil
}

func (s *witnessState) ReadAccountCode(address accounts.Address) ([]byte, error) {
	acc, err := s.ReadAccountData(address)
	if err != nil || acc == nil || acc.IsEmptyCodeHash() {
		return nil, err
	}
	code, ok := s.codes[acc.CodeHash.Value()]
	if !ok {
		return nil, fmt.Errorf("%w: code %x of %x", ErrIncompleteWitness, acc.CodeHash.Value(), address.Value())
	}
	return code, nil
}

func (s *witnessState) ReadAccountCodeSize(address accounts.Address) (int, error) {
	code, err := s.ReadAccountCode(address)
	return len(code), err
}

func (s *witnessState) ReadAccountIncarnation(accounts.Address) (uint64, error) { return 0, nil }

func (s *witnessState) SetTrace(bool, string) {}
func (s *witnessState) Trace() bool           { return false }
func (s *witnessState) TracePrefix() string   { return "" }

func (s *witnessState) UpdateAccountData(address accounts.Address, _, account *accounts.Account) error {
	acc := new(accounts.Account)
	acc.Copy(account)
	for _, w := range s.buffers() {
		w.accounts[address.Value()] = acc
	}
	return nil
}

func (s *witnessState) DeleteAccount(address accounts.Address, _ *accounts.Account) error {
	addr := address.Value()
	for _, w := range s.buffers() {
		w.accounts[addr] = nil
		delete(w.storage, addr)
		w.deleted[addr] = struct{}{}
	}
	return nil
}

func (s *witnessState) UpdateAccountCode(_ accounts.Address, _ uint64, codeHash accounts.CodeHash, code []byte) error {
	s.codes[codeHash.Value()] = code
	return nil
}

func (s *witnessState) WriteAccountStorage(address accounts.Address, _ uint64, key accounts.StorageKey, _, value uint256.Int) error {
	addr := address.Value()
	for _, w := range s.buffers() {
		if w.storage[addr] == nil {
			w.storage[addr] = map[common.Hash]uint256.Int{}
		}
		w.storage[addr][key.Value()] = value
	}
	return nil
}

func (s *witnessState) CreateContract(address accounts.Address) error {
	addr := address.Value()
	for _, w := range s.buffers() {
		w.created[addr] = struct{}{}
		// Creation destroys the address's storage, earlier transactions'
		// writes included.
		delete(w.storage, addr)
		delete(w.deleted, addr)
	}
	return nil
}

func (s *witnessState) buffers() []*writes {
	if s.since == nil {
		return []*writes{s.writes}
	}
	return []*writes{s.writes, s.since}
}

// pendingRoot returns the root the buffered writes give the witness's state,
// leaving t as it is: it puts the writes since the previous call on that
// call's trie.
func (s *witnessState) pendingRoot() (common.Hash, error) {
	w := s.since
	s.since = newWrites()
	if s.prefix == nil {
		// The copy keeps the node hashes t caches: it rehashes only the paths
		// the writes change.
		s.t.Hash()
		s.prefix, w = s.t.Copy(), s.writes
	}
	root, err := w.apply(s.prefix, s.t)
	if err != nil {
		// A failed apply leaves its trie part way.
		s.prefix = nil
	}
	return root, err
}

// root returns the root the block's writes give the witness's state. Without
// a pendingRoot before it, it puts them on t.
func (s *witnessState) root() (common.Hash, error) {
	if s.prefix != nil {
		return s.pendingRoot()
	}
	return s.apply(s.t, s.t)
}

// apply puts the writes on t, a copy of witness or witness itself, and
// returns its root, leaving w as it is. A created or deleted account loses
// the storage t holds for it. Deletions come after every insertion: one that
// collapses a branch needs its remaining child, which an insertion into the
// same branch may spare.
func (w *writes) apply(t, witness *trie.Trie) (common.Hash, error) {
	for _, set := range [2]map[common.Address]struct{}{w.created, w.deleted} {
		for addr := range set {
			addrHash := crypto.Keccak256Hash(addr[:])
			t.DeleteSubtree(addrHash[:])
		}
	}
	for addr, acc := range w.accounts {
		if acc == nil {
			continue
		}
		if _, ok := w.created[addr]; ok {
			acc = withRoot(acc, empty.RootHash)
		}
		addrHash := crypto.Keccak256Hash(addr[:])
		t.UpdateAccount(addrHash[:], acc)
	}
	for addr, slots := range w.storage {
		acc := w.accounts[addr]
		if acc == nil {
			return common.Hash{}, fmt.Errorf("storage of %x written without its account", addr)
		}
		addrHash := crypto.Keccak256Hash(addr[:])
		for k, v := range slots {
			if !v.IsZero() {
				t.Update(dbutils.GenerateCompositeTrieKey(addrHash, crypto.Keccak256Hash(k[:])), v.Bytes())
			}
		}
		for k, v := range slots {
			if v.IsZero() {
				if err := deleteKey(t, witness, dbutils.GenerateCompositeTrieKey(addrHash, crypto.Keccak256Hash(k[:])), true); err != nil {
					return common.Hash{}, err
				}
			}
		}
		ok, root, err := t.DeepHash(addrHash[:])
		if err != nil {
			return common.Hash{}, err
		}
		if !ok {
			return common.Hash{}, fmt.Errorf("%w: storage of %x", ErrIncompleteWitness, addr)
		}
		t.UpdateAccount(addrHash[:], withRoot(acc, root))
	}
	for addr, acc := range w.accounts {
		if acc == nil {
			addrHash := crypto.Keccak256Hash(addr[:])
			if err := deleteKey(t, witness, addrHash[:], false); err != nil {
				return common.Hash{}, err
			}
		}
	}
	return t.Hash(), nil
}

// withRoot returns a copy of acc with the storage root root.
func withRoot(acc *accounts.Account, root common.Hash) *accounts.Account {
	c := new(accounts.Account)
	c.Copy(acc)
	c.Root = root
	return c
}

// deleteKey removes an account, or a storage slot by its composite key, from
// t. Deleting can reduce a branch to its one remaining child, and the
// canonical result depends on that child's node kind: a witness holding the
// child by hash alone cannot give it.
func deleteKey(t, witness *trie.Trie, key []byte, storage bool) error {
	var present bool
	if storage {
		v, ok := t.Get(key)
		if !ok {
			return fmt.Errorf("%w: deleted slot %x", ErrIncompleteWitness, key)
		}
		present = len(v) > 0
	} else {
		acc, ok := t.GetAccount(key)
		if !ok {
			return fmt.Errorf("%w: deleted account %x", ErrIncompleteWitness, key)
		}
		present = acc != nil
	}
	if !present {
		return nil
	}
	if collapsesOntoHash(t, witness, key, storage) {
		return fmt.Errorf("%w: sibling of deleted %x", ErrIncompleteWitness, key)
	}
	t.Delete(key)
	return nil
}

// collapsesOntoHash reports whether deleting key, present in t, leaves a
// branch with a single child known only by hash, which witness does not show
// to be a branch. Only the deepest branch on key's path loses a child; the
// storage trie starts below the account's 64 nibbles.
func collapsesOntoHash(t, witness *trie.Trie, key []byte, storage bool) bool {
	path := make([]byte, 0, 2*len(key))
	for _, b := range key {
		path = append(path, b>>4, b&0x0f)
	}
	from := 0
	if storage {
		from = 2 * length.Hash
	}
	for depth := len(path) - 1; depth >= from; depth-- {
		storageRoot := storage && depth == from
		switch nodeAt(t, path[:depth], storageRoot).(type) {
		case *trie.FullNode, *trie.DuoNode:
		default:
			continue
		}
		var sibling trie.Node
		var siblingAt byte
		for nibble := range byte(16) {
			if nibble == path[depth] {
				continue
			}
			if c := t.GetNode(append(path[:depth:depth], nibble)); c != nil {
				if sibling != nil {
					return false
				}
				sibling, siblingAt = c, nibble
			}
		}
		if !isHash(sibling) {
			return false
		}
		// An extension's child is a branch, which the collapse extends. A key
		// inserted into the extension, and deleted again, leaves the child
		// under a branch of its own.
		_, extension := nodeAt(witness, path[:depth], storageRoot).(*trie.ShortNode)
		return !extension || !isHash(witness.GetNode(append(path[:depth:depth], siblingAt)))
	}
	return false
}

// nodeAt returns t's node at path, or with storageRoot the storage root of the
// account there: GetNode yields the account.
func nodeAt(t *trie.Trie, path []byte, storageRoot bool) trie.Node {
	n := t.GetNode(path)
	if !storageRoot {
		return n
	}
	if acc, ok := n.(*trie.AccountNode); ok {
		return acc.Storage
	}
	return nil
}

func isHash(n trie.Node) bool {
	switch n.(type) {
	case trie.HashNode, *trie.HashNode:
		return true
	}
	return false
}
