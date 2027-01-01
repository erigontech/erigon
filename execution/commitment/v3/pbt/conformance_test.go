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

package pbt

import (
	"bytes"
	"fmt"
	"sort"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/internal/commitmenttest/commitmentflags"
	"github.com/erigontech/erigon/internal/commitmenttest/pbtfixtures"
	"github.com/erigontech/erigon/internal/commitmenttest/pbtstate"
)

func TestPBinConformancePBTState(t *testing.T) {
	commitmentflags.Restore(t)
	require.NoError(t, eip8297.SetHashSuite(eip8297.HashBlake3))
	for _, vector := range pbtfixtures.Binary(t).PBTState {
		t.Run(vector.Name, func(t *testing.T) {
			states := make([]pbtstate.State, 0, len(vector.Accounts))
			feed := commitment.PBinFeed{Accounts: make([]commitment.PBinFeedAccount, 0, len(vector.Accounts))}
			for addressHex, account := range vector.Accounts {
				address := pbtfixtures.Hex(t, addressHex)
				code := pbtfixtures.Hex(t, account.Code)
				codeHash := common.BytesToHash(pbtfixtures.Hex(t, account.CodeHash))
				balance, err := uint256.FromHex(account.Balance)
				require.NoError(t, err)
				state := pbtstate.State{Address: address, Nonce: account.Nonce, Balance: *balance, Code: code, Slots: make(map[string][]byte)}
				feedAccount := commitment.PBinFeedAccount{Address: address, Exists: true, Nonce: account.Nonce, Balance: *balance, CodeHash: codeHash, CodeWritten: true, Code: code}
				for slot, valueHex := range account.Storage {
					slotBytes := uint256.MustFromDecimal(slot).Bytes32()
					value := pbtfixtures.Hex(t, valueHex)
					state.Slots[string(slotBytes[:])] = value
					feedAccount.Slots = append(feedAccount.Slots, commitment.PBinFeedSlot{Key: slotBytes[:], Value: value})
				}
				states = append(states, state)
				feed.Accounts = append(feed.Accounts, feedAccount)
			}
			want := pbtfixtures.StateRootWithHash(pbtstate.EmbedState([][]pbtstate.State{states}), eip8297.SelectedHash())
			recorded := common.HexToHash(vector.Root)
			ctx := newTrieTestContext()
			got, err := NewTrie(ctx).ProcessFeed(&feed)
			require.NoError(t, err)
			require.Equal(t, recorded, got)
			require.Equal(t, recorded, want)
			require.Equal(t, want, got)
			require.NoError(t, NewTrie(ctx).Verify())
		})
	}
}

func TestPBinEngineMatchesSpecTrieRoots(t *testing.T) {
	commitmentflags.Restore(t)
	require.NoError(t, eip8297.SetHashSuite(eip8297.HashBlake3))
	for _, vector := range pbtfixtures.Spec(t).TrieVectors {
		t.Run(vector.Name, func(t *testing.T) {
			ops := make([]Op, 0, len(vector.Entries))
			entries := make([]pbtfixtures.Entry, 0, len(vector.Entries))
			for _, entry := range vector.Entries {
				key := pbtfixtures.Hex(t, entry.Key)
				value := pbtfixtures.Hex(t, entry.Value)
				ops = append(ops, Op{Key: key, Value: valueArray(value)})
				entries = append(entries, pbtfixtures.Entry{Key: key, Value: value})
			}
			sort.Slice(ops, func(i, j int) bool { return bytes.Compare(ops[i].Key, ops[j].Key) < 0 })
			want := common.HexToHash(vector.Root)
			require.Equal(t, want, pbtfixtures.StateRootWithHash(entries, eip8297.SelectedHash()))
			if vector.Name == "full_header_stem" {
				t.Log("reference-only: full_header_stem carries an invalid DELEGATION marker")
				return
			}
			got, err := NewTrie(newTrieTestContext()).Process(ops)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestPBinEngineMatchesSpecSequenceRoots(t *testing.T) {
	commitmentflags.Restore(t)
	require.NoError(t, eip8297.SetHashSuite(eip8297.HashBlake3))
	for _, vector := range pbtfixtures.Spec(t).SequenceVectors {
		t.Run(fmt.Sprintf("seed-%d", vector.Seed), func(t *testing.T) {
			require.Len(t, vector.Ops, len(vector.RootsAfter))
			trie := NewTrie(newTrieTestContext())
			for i, operation := range vector.Ops {
				key := pbtfixtures.Hex(t, operation.Key)
				op := Op{Key: key}
				if operation.Op != "delete" {
					op.Value = valueArray(pbtfixtures.Hex(t, operation.Value))
				}
				got, err := trie.Process([]Op{op})
				require.NoError(t, err)
				require.Equal(t, common.HexToHash(vector.RootsAfter[i]), got, "operation %d", i)
			}
		})
	}
}

func valueArray(value []byte) [eip8297.ValueLength]byte {
	var out [eip8297.ValueLength]byte
	copy(out[:], value)
	return out
}
