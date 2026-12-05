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
	"cmp"
	"errors"
	"fmt"
	"math"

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

	errNodeLimit = errors.New("witness nodes over the decode limit")
)

// witnessState serves reads from the trie a witness proves and buffers
// writes, which root puts on that trie: a read takes the buffered write, if
// any, else the trie.
type witnessState struct {
	// t decodes a witness node where a read or a write first reaches it, so
	// each path through a node the witness shares holds its own copy, and a
	// block decodes the paths it touches only.
	t     *trie.Trie
	nodes map[common.Hash][]byte
	// decodable is how many more nodes t may decode.
	decodable int
	codes     map[common.Hash][]byte
	// branches holds the nibble paths of the hash nodes t decoded as an
	// extension's child: each is a branch.
	branches map[string]struct{}

	// The writes since the last root.
	accounts map[common.Address]*accounts.Account // nil for a deleted account
	storage  map[common.Address]map[common.Hash]uint256.Int
	wiped    map[common.Address]struct{} // created or deleted: storage destroyed
	// failed is the error of a root that left t part way.
	failed error
}

var (
	_ state.StateReader = (*witnessState)(nil)
	_ state.StateWriter = (*witnessState)(nil)
)

// newWitnessState builds the state whose root is root from witness trie
// nodes in any order and the bytecodes they reference. maxNodes, if not zero,
// bounds the nodes its reads and writes decode.
func newWitnessState(nodes, codes [][]byte, root common.Hash, maxNodes int) (*witnessState, error) {
	if maxNodes == 0 {
		maxNodes = math.MaxInt
	}
	s := &witnessState{
		nodes:     make(map[common.Hash][]byte, len(nodes)),
		decodable: maxNodes,
		codes:     make(map[common.Hash][]byte, len(codes)),
		branches:  map[string]struct{}{},
		accounts:  map[common.Address]*accounts.Account{},
		storage:   map[common.Address]map[common.Hash]uint256.Int{},
		wiped:     map[common.Address]struct{}{},
	}
	for _, code := range codes {
		s.codes[crypto.Keccak256Hash(code)] = code
	}
	if root == empty.RootHash {
		s.t = trie.New(common.Hash{})
		return s, nil
	}
	for _, n := range nodes {
		s.nodes[crypto.Keccak256Hash(n)] = n
	}
	if _, ok := s.nodes[root]; !ok {
		return nil, fmt.Errorf("%w %x", ErrMissingParentState, root)
	}
	s.t = trie.NewInMemoryTrie(trie.NewHashNode(root[:]))
	return s, nil
}

// decode returns the node the witness holds for hash at path, nil if none.
func (s *witnessState) decode(path []byte, hash common.Hash, storage bool) (trie.Node, error) {
	enc, ok := s.nodes[hash]
	if !ok {
		return nil, nil
	}
	if s.decodable--; s.decodable < 0 {
		return nil, errNodeLimit
	}
	n, err := trie.DecodeNode(enc, len(path), storage)
	if err != nil {
		return nil, fmt.Errorf("witness node %x: %w", hash, err)
	}
	if ext, ok := n.(*trie.ShortNode); ok {
		if _, ok := ext.Val.(*trie.HashNode); ok {
			s.branches[string(path)+string(ext.Key)] = struct{}{}
		}
	}
	return n, nil
}

// get returns key's value in t, decoding the witness nodes on its path; ok
// is false where the witness lacks one or err is set.
func (s *witnessState) get(key []byte) (v []byte, ok bool, err error) {
	if v, ok = s.t.Get(key); !ok {
		if err = s.t.Resolve(keyPath(key), s.decode); err == nil {
			v, ok = s.t.Get(key)
		}
	}
	return v, ok, err
}

// account is get for the account at addrHash.
func (s *witnessState) account(addrHash []byte) (acc *accounts.Account, ok bool, err error) {
	if acc, ok = s.t.GetAccount(addrHash); !ok {
		if err = s.t.Resolve(keyPath(addrHash), s.decode); err == nil {
			acc, ok = s.t.GetAccount(addrHash)
		}
	}
	return acc, ok, err
}

// keyPath returns the nibbles of key.
func keyPath(key []byte) []byte {
	path := make([]byte, 0, 2*len(key))
	for _, b := range key {
		path = append(path, b>>4, b&0x0f)
	}
	return path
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
	acc, ok, err := s.account(addrHash[:])
	if !ok {
		return nil, cmp.Or(err, fmt.Errorf("%w: account %x", ErrIncompleteWitness, addr))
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
	enc, ok, err := s.get(dbutils.GenerateCompositeTrieKey(crypto.Keccak256Hash(addr[:]), crypto.Keccak256Hash(k[:])))
	if !ok {
		return uint256.Int{}, false, cmp.Or(err, fmt.Errorf("%w: slot %x of %x", ErrIncompleteWitness, k, addr))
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
	s.accounts[address.Value()] = acc
	return nil
}

func (s *witnessState) DeleteAccount(address accounts.Address, _ *accounts.Account) error {
	addr := address.Value()
	s.accounts[addr] = nil
	delete(s.storage, addr)
	s.wiped[addr] = struct{}{}
	return nil
}

func (s *witnessState) UpdateAccountCode(_ accounts.Address, _ uint64, codeHash accounts.CodeHash, code []byte) error {
	s.codes[codeHash.Value()] = code
	return nil
}

func (s *witnessState) WriteAccountStorage(address accounts.Address, _ uint64, key accounts.StorageKey, _, value uint256.Int) error {
	addr := address.Value()
	if s.storage[addr] == nil {
		s.storage[addr] = map[common.Hash]uint256.Int{}
	}
	s.storage[addr][key.Value()] = value
	return nil
}

func (s *witnessState) CreateContract(address accounts.Address) error {
	// Creation destroys the address's storage, earlier transactions' writes
	// included.
	addr := address.Value()
	delete(s.storage, addr)
	s.wiped[addr] = struct{}{}
	return nil
}

// root puts the buffered writes on t and returns its root. Once one fails,
// every later one does: t is left part way.
func (s *witnessState) root() (common.Hash, error) {
	if s.failed != nil {
		return common.Hash{}, s.failed
	}
	root, err := s.apply()
	s.failed = err
	clear(s.accounts)
	clear(s.storage)
	clear(s.wiped)
	return root, err
}

// apply puts the buffered writes on t and returns its root. Deletions come
// after every insertion: one that collapses a branch needs its remaining
// child, which an insertion into the same branch may spare.
func (s *witnessState) apply() (common.Hash, error) {
	for addr, acc := range s.accounts {
		// A deleted account goes below, with its storage.
		if acc == nil {
			continue
		}
		addrHash := crypto.Keccak256Hash(addr[:])
		if _, ok, err := s.account(addrHash[:]); !ok {
			return common.Hash{}, cmp.Or(err, fmt.Errorf("%w: account %x", ErrIncompleteWitness, addr))
		}
		if _, ok := s.wiped[addr]; ok {
			s.t.DeleteSubtree(addrHash[:])
		}
		// The trie derives an account's root from the storage it holds for
		// it; one new to it has none, whatever root acc carries.
		s.t.UpdateAccount(addrHash[:], withRoot(acc, empty.RootHash))
	}
	for addr, slots := range s.storage {
		acc := s.accounts[addr]
		if acc == nil {
			return common.Hash{}, fmt.Errorf("storage of %x written without its account", addr)
		}
		addrHash := crypto.Keccak256Hash(addr[:])
		for k, v := range slots {
			if v.IsZero() {
				continue
			}
			key := dbutils.GenerateCompositeTrieKey(addrHash, crypto.Keccak256Hash(k[:]))
			if _, ok, err := s.get(key); !ok {
				return common.Hash{}, cmp.Or(err, fmt.Errorf("%w: written slot %x", ErrIncompleteWitness, key))
			}
			s.t.Update(key, v.Bytes())
		}
		for k, v := range slots {
			if v.IsZero() {
				if err := s.deleteKey(dbutils.GenerateCompositeTrieKey(addrHash, crypto.Keccak256Hash(k[:])), true); err != nil {
					return common.Hash{}, err
				}
			}
		}
		ok, root, err := s.t.DeepHash(addrHash[:])
		if err != nil {
			return common.Hash{}, err
		}
		if !ok {
			return common.Hash{}, fmt.Errorf("%w: storage of %x", ErrIncompleteWitness, addr)
		}
		s.t.UpdateAccount(addrHash[:], withRoot(acc, root))
	}
	for addr, acc := range s.accounts {
		if acc == nil {
			addrHash := crypto.Keccak256Hash(addr[:])
			if err := s.deleteKey(addrHash[:], false); err != nil {
				return common.Hash{}, err
			}
		}
	}
	return s.t.Hash(), nil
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
func (s *witnessState) deleteKey(key []byte, storage bool) error {
	var (
		present, ok bool
		err         error
	)
	if storage {
		var v []byte
		v, ok, err = s.get(key)
		present = len(v) > 0
	} else {
		var acc *accounts.Account
		acc, ok, err = s.account(key)
		present = acc != nil
	}
	if !ok {
		return cmp.Or(err, fmt.Errorf("%w: deleted %x", ErrIncompleteWitness, key))
	}
	if !present {
		return nil
	}
	collapses, err := s.collapsesOntoHash(key, storage)
	if err != nil {
		return err
	}
	if collapses {
		return fmt.Errorf("%w: sibling of deleted %x", ErrIncompleteWitness, key)
	}
	s.t.Delete(key)
	return nil
}

// collapsesOntoHash reports whether deleting key, present in t, leaves a
// branch with a single child the witness lacks and does not show to be a
// branch. Only the deepest branch on key's path loses a child; the storage
// trie starts below the account's 64 nibbles.
func (s *witnessState) collapsesOntoHash(key []byte, storage bool) (bool, error) {
	path := keyPath(key)
	from := 0
	if storage {
		from = 2 * length.Hash
	}
	for depth := len(path) - 1; depth >= from; depth-- {
		n := s.t.GetNode(path[:depth])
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
			if c := s.t.GetNode(append(path[:depth:depth], nibble)); c != nil {
				if sibling != nil {
					return false, nil
				}
				sibling, siblingAt = c, nibble
			}
		}
		if !isHash(sibling) {
			return false, nil
		}
		path = append(path[:depth], siblingAt)
		if err := s.t.Resolve(path, s.decode); err != nil {
			return false, err
		}
		if sibling = s.t.GetNode(path); !isHash(sibling) {
			return false, nil
		}
		// The collapse extends a branch into an extension.
		_, branch := s.branches[string(path)]
		return !branch, nil
	}
	return false, nil
}

func isHash(n trie.Node) bool {
	switch n.(type) {
	case trie.HashNode, *trie.HashNode:
		return true
	}
	return false
}
