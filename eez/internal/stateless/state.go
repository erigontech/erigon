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
	// branches holds the nibble paths of the hash nodes the witness holds as
	// an extension's child: each is a branch.
	branches map[string]struct{}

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
	wiped    map[common.Address]struct{} // created or deleted: storage destroyed
}

func newWrites() *writes {
	return &writes{
		accounts: map[common.Address]*accounts.Account{},
		storage:  map[common.Address]map[common.Hash]uint256.Int{},
		wiped:    map[common.Address]struct{}{},
	}
}

func (w *writes) clear() {
	clear(w.accounts)
	clear(w.storage)
	clear(w.wiped)
}

var (
	_ state.StateReader = (*witnessState)(nil)
	_ state.StateWriter = (*witnessState)(nil)
)

// newWitnessState builds the state whose root is root from witness trie
// nodes in any order and the bytecodes they reference.
func newWitnessState(nodes, codes [][]byte, root common.Hash) (*witnessState, error) {
	s := &witnessState{
		codes:    make(map[common.Hash][]byte, len(codes)),
		branches: map[string]struct{}{},
		writes:   newWrites(),
	}
	for _, code := range codes {
		s.codes[crypto.Keccak256Hash(code)] = code
	}
	if root == empty.RootHash {
		s.t = trie.New(common.Hash{})
		return s, nil
	}
	byHash := make(map[common.Hash][]byte, len(nodes))
	for _, n := range nodes {
		byHash[crypto.Keccak256Hash(n)] = n
	}
	rootNode, ok := byHash[root]
	if !ok {
		return nil, fmt.Errorf("%w %x", ErrMissingParentState, root)
	}
	if err := checkShape(byHash, root); err != nil {
		return nil, err
	}
	t, err := trie.RLPDecode(append([][]byte{rootNode}, nodes...))
	if err != nil {
		return nil, err
	}
	s.t = t
	extensionChildren(t.RootNode, make([]byte, 0, maxDepth), s.branches)
	return s, nil
}

// extensionChildren adds to out the nibble path of each hash node under n, at
// path, that is an extension's child. The calls share path's array.
func extensionChildren(n trie.Node, path []byte, out map[string]struct{}) {
	switch n := n.(type) {
	case *trie.ShortNode:
		key := n.Key
		if len(key) > 0 && key[len(key)-1] == 16 {
			key = key[:len(key)-1] // a leaf's terminator
		}
		path = append(path, key...)
		if isHash(n.Val) {
			out[string(path)] = struct{}{}
		}
		extensionChildren(n.Val, path, out)
	case *trie.FullNode:
		for i, c := range n.Children[:16] {
			if c != nil {
				extensionChildren(c, append(path, byte(i)), out)
			}
		}
	case *trie.AccountNode:
		extensionChildren(n.Storage, path, out)
	}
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
	if _, ok := s.wiped[addr]; ok {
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
		w.wiped[addr] = struct{}{}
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
		// Creation destroys the address's storage, earlier transactions'
		// writes included.
		delete(w.storage, addr)
		w.wiped[addr] = struct{}{}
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
	if s.prefix == nil {
		// The copy keeps the node hashes t caches: it rehashes only the paths
		// the writes change.
		s.t.Hash()
		s.prefix, w = s.t.Copy(), s.writes
	}
	root, err := s.apply(w, s.prefix)
	if err != nil {
		// A failed apply leaves its trie part way.
		s.prefix = nil
	}
	if s.since == nil {
		s.since = newWrites()
	} else {
		s.since.clear()
	}
	return root, err
}

// root returns the root the block's writes give the witness's state. Without
// a pendingRoot before it, it puts them on t.
func (s *witnessState) root() (common.Hash, error) {
	if s.prefix != nil {
		return s.pendingRoot()
	}
	return s.apply(s.writes, s.t)
}

// apply puts w on t, the witness's trie or a copy, and returns its root,
// leaving w as it is. Deletions come after every insertion: one that
// collapses a branch needs its remaining child, which an insertion into the
// same branch may spare.
func (s *witnessState) apply(w *writes, t *trie.Trie) (common.Hash, error) {
	for addr := range w.wiped {
		// The deletion below removes an account left deleted with its storage.
		if w.accounts[addr] == nil {
			continue
		}
		addrHash := crypto.Keccak256Hash(addr[:])
		if _, ok := t.GetAccount(addrHash[:]); !ok {
			return common.Hash{}, fmt.Errorf("%w: account %x", ErrIncompleteWitness, addr)
		}
		t.DeleteSubtree(addrHash[:])
	}
	for addr, acc := range w.accounts {
		if acc == nil {
			continue
		}
		if _, ok := w.wiped[addr]; ok {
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
				if err := s.deleteKey(t, dbutils.GenerateCompositeTrieKey(addrHash, crypto.Keccak256Hash(k[:])), true); err != nil {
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
			if err := s.deleteKey(t, addrHash[:], false); err != nil {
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
func (s *witnessState) deleteKey(t *trie.Trie, key []byte, storage bool) error {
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
	if s.collapsesOntoHash(t, key, storage) {
		return fmt.Errorf("%w: sibling of deleted %x", ErrIncompleteWitness, key)
	}
	t.Delete(key)
	return nil
}

// collapsesOntoHash reports whether deleting key, present in t, leaves a
// branch with a single child known only by hash and not known to be a
// branch. Only the deepest branch on key's path loses a child; the storage
// trie starts below the account's 64 nibbles.
func (s *witnessState) collapsesOntoHash(t *trie.Trie, key []byte, storage bool) bool {
	path := make([]byte, 0, 2*len(key))
	for _, b := range key {
		path = append(path, b>>4, b&0x0f)
	}
	from := 0
	if storage {
		from = 2 * length.Hash
	}
	for depth := len(path) - 1; depth >= from; depth-- {
		n := t.GetNode(path[:depth])
		if acc, ok := n.(*trie.AccountNode); ok {
			// GetNode yields the account, not its storage root, at its path.
			n = acc.Storage
		}
		switch n.(type) {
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
		// The collapse extends a branch into an extension.
		_, branch := s.branches[string(append(path[:depth:depth], siblingAt))]
		return !branch
	}
	return false
}

func isHash(n trie.Node) bool {
	switch n.(type) {
	case trie.HashNode, *trie.HashNode:
		return true
	}
	return false
}
