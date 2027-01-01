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

package pbtstate

import (
	"slices"

	"github.com/holiman/uint256"

	keccak "github.com/erigontech/fastkeccak"

	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/internal/commitmenttest/pbtfixtures"
)

type State struct {
	Address []byte
	Nonce   uint64
	Balance uint256.Int
	Code    []byte
	Slots   map[string][]byte
	Deleted bool
}

func EmbedState(batches [][]State) []pbtfixtures.Entry {
	var order []string
	values := make(map[string][]byte)
	owners := make(map[string]string)
	set := func(key []byte, value [eip8297.ValueLength]byte, owner []byte) {
		name := string(key)
		if _, seen := values[name]; !seen {
			order = append(order, name)
		}
		if value == ([eip8297.ValueLength]byte{}) {
			values[name] = nil
		} else {
			values[name] = slices.Clone(value[:])
		}
		if owner != nil {
			owners[name] = string(owner)
		}
	}
	for _, batch := range batches {
		lastAccounts := make(map[string]int)
		lastSlots := make(map[string]map[string][]byte)
		lastSlotWrites := make(map[string]int)
		for index, state := range batch {
			address := string(state.Address)
			_, pendingAccount := lastAccounts[address]
			accountPresent := values[string(eip8297.TreeKeyAccount(state.Address, eip8297.BasicDataLeafKey))] != nil ||
				values[string(eip8297.TreeKeyAccount(state.Address, eip8297.CodeHashLeafKey))] != nil ||
				values[string(eip8297.TreeKeyAccount(state.Address, eip8297.DelegationLeafKey))] != nil ||
				pendingAccount
			if state.Deleted || state.Code != nil || state.Nonce != 0 || !state.Balance.IsZero() || (len(state.Slots) != 0 && !accountPresent) {
				lastAccounts[address] = index
			}
			if lastSlots[address] == nil {
				lastSlots[address] = make(map[string][]byte)
			}
			for slot, value := range state.Slots {
				lastSlots[address][slot] = slices.Clone(value)
				lastSlotWrites[address] = index
			}
		}
		for address, index := range lastAccounts {
			if batch[index].Deleted {
				for key, owner := range owners {
					if owner == address {
						values[key] = nil
					}
				}
			}
		}
		for index, state := range batch {
			address := string(state.Address)
			addressBytes := []byte(address)
			accountIndex, hasAccount := lastAccounts[address]
			if hasAccount && accountIndex == index && !state.Deleted {
				basic, err := eip8297.EncodeBasicData(state.Nonce, &state.Balance, uint64(len(state.Code)))
				if err != nil {
					panic(err)
				}
				set(eip8297.TreeKeyAccount(addressBytes, eip8297.BasicDataLeafKey), basic, addressBytes)
				if eip8297.IsDelegation(state.Code) {
					set(eip8297.TreeKeyAccount(addressBytes, eip8297.DelegationLeafKey), eip8297.EncodeDelegation(state.Code), addressBytes)
					set(eip8297.TreeKeyAccount(addressBytes, eip8297.CodeHashLeafKey), [eip8297.ValueLength]byte{}, addressBytes)
				} else {
					set(eip8297.TreeKeyAccount(addressBytes, eip8297.CodeHashLeafKey), eip8297.CodeHashValue(keccak.Sum256(state.Code)), addressBytes)
					set(eip8297.TreeKeyAccount(addressBytes, eip8297.DelegationLeafKey), [eip8297.ValueLength]byte{}, addressBytes)
					for index, chunk := range eip8297.ChunkifyCode(state.Code) {
						set(eip8297.TreeKeyCodeChunk(keccak.Sum256(state.Code), index), chunk, nil)
					}
				}
			}
			if lastSlotWrites[address] == index {
				for slot, value := range lastSlots[address] {
					set(eip8297.TreeKeyStorage(addressBytes, []byte(slot)), eip8297.EncodeStorageValue(value), addressBytes)
				}
			}
		}
	}
	entries := make([]pbtfixtures.Entry, 0, len(order))
	for _, key := range order {
		if values[key] != nil {
			entries = append(entries, pbtfixtures.Entry{Key: []byte(key), Value: values[key]})
		}
	}
	return entries
}
