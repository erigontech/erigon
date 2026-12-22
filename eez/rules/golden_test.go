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

package rules_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/networks"
	eezrules "github.com/erigontech/erigon/eez/rules"
	execprotocol "github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// goldenScenario is a scenario of the reference client's EVM golden file: a
// genesis, a chain of blocks, and per block its outcome.
type goldenScenario struct {
	Name     string          `json:"name"`
	Genesis  json.RawMessage `json:"genesis"`
	Blocks   []hexutil.Bytes `json:"blocks"`
	Expected []struct {
		Invalid      bool        `json:"invalid"`
		StateRoot    common.Hash `json:"stateRoot"`
		ReceiptsRoot common.Hash `json:"receiptsRoot"`
		LogsBloom    types.Bloom `json:"logsBloom"`
		GasUsed      uint64      `json:"gasUsed"`
	} `json:"expected"`
}

// TestReferenceGoldenBlocks executes the blocks of the reference client's
// EVM golden scenarios under rollup0, each on its predecessor's state from
// the scenario's genesis allocation: native mints, their rollback and
// overflow, fee collection, nonce chains before native deliveries, EIP-2935
// and EIP-7702. A valid block executes to its recorded state root, receipts
// root, logs bloom and gas used; an invalid one fails. The file records these
// values beside the blocks, whose headers carry placeholders, and its
// scenarios share one parent hash over different allocations: execution
// alone is checked, not header linkage.
func TestReferenceGoldenBlocks(t *testing.T) {
	eez.Register()
	raw, err := os.ReadFile("../testdata/vectors/evm-golden/execution.json")
	require.NoError(t, err)
	var file struct {
		Scenarios []goldenScenario `json:"scenarios"`
	}
	require.NoError(t, json.Unmarshal(raw, &file))
	require.Len(t, file.Scenarios, 9)
	for _, s := range file.Scenarios {
		t.Run(s.Name, func(t *testing.T) {
			var genesis types.Genesis
			require.NoError(t, json.Unmarshal(s.Genesis, &genesis))
			l2 := *networks.Devnet.Genesis().Config.L2.(*config.L2Config)
			l2.BlockGasLimit = genesis.GasLimit
			genesis.Config.L2 = &l2
			engine, err := eezrules.New(genesis.Config)
			require.NoError(t, err)

			pre := &allocState{alloc: maps.Clone(genesis.Alloc)}
			hashes := map[uint64]common.Hash{}
			for i, enc := range s.Blocks {
				want := s.Expected[i]
				var block types.Block
				require.NoError(t, rlp.DecodeBytes(enc, &block), "block %d", i+1)
				hashes[block.NumberU64()-1] = block.ParentHash()
				post := &allocState{alloc: maps.Clone(pre.alloc)}
				res, err := execprotocol.ExecuteBlockEphemerally(genesis.Config, &vm.Config{StatelessExec: true},
					func(n uint64) (common.Hash, error) { return hashes[n], nil },
					engine, &block, pre, post, nil, nil, log.New())
				if err == nil && len(res.Rejected) > 0 {
					err = fmt.Errorf("transaction %d: %s", res.Rejected[0].Index, res.Rejected[0].Err)
				}
				if err == nil {
					// The system transactions' positions; the header's gas is a placeholder.
					header := block.Header()
					header.GasUsed = uint64(res.GasUsed)
					err = engine.ValidateBlockPostExecution(genesis.Config, header, header.GasUsed, 0,
						false, false, res.Receipts, block.Transactions(), log.New())
				}
				if want.Invalid {
					require.Error(t, err, "block %d", i+1)
					return
				}
				require.NoError(t, err, "block %d", i+1)
				require.Equal(t, want.ReceiptsRoot, res.ReceiptRoot, "block %d", i+1)
				require.Equal(t, want.LogsBloom, res.Bloom, "block %d", i+1)
				require.Equal(t, want.GasUsed, uint64(res.GasUsed), "block %d", i+1)
				root, _, err := genesiswrite.GenesisToBlock(&types.Genesis{Config: genesis.Config, Alloc: post.alloc})
				require.NoError(t, err)
				require.Equal(t, want.StateRoot, root.Root(), "block %d", i+1)
				pre = post
			}
		})
	}
}

// allocState reads a block's pre-state from alloc and takes its writes into
// alloc.
type allocState struct{ alloc types.GenesisAlloc }

func (s *allocState) ReadAccountByPlainAddr(addr common.Address) (*accounts.Account, error) {
	a, ok := s.alloc[addr]
	if !ok {
		return nil, nil
	}
	acc := accounts.NewAccount()
	acc.Nonce = a.Nonce
	if a.Balance != nil {
		acc.Balance.SetFromBig(a.Balance)
	}
	if len(a.Code) > 0 {
		acc.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(a.Code))
	}
	return &acc, nil
}

func (s *allocState) ReadAccountData(address accounts.Address) (*accounts.Account, error) {
	return s.ReadAccountByPlainAddr(address.Value())
}

func (s *allocState) ReadAccountDataForDebug(address accounts.Address) (*accounts.Account, error) {
	return s.ReadAccountData(address)
}

func (s *allocState) HasAccount(addr common.Address) (bool, error) {
	_, ok := s.alloc[addr]
	return ok, nil
}

func (s *allocState) ReadAccountStorage(address accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	var v uint256.Int
	slot, ok := s.alloc[address.Value()].Storage[key.Value()]
	v.SetBytes(slot[:])
	return v, ok && !v.IsZero(), nil
}

func (s *allocState) ReadAccountCode(address accounts.Address) ([]byte, error) {
	return s.alloc[address.Value()].Code, nil
}

func (s *allocState) ReadAccountCodeSize(address accounts.Address) (int, error) {
	return len(s.alloc[address.Value()].Code), nil
}

func (s *allocState) ReadAccountIncarnation(accounts.Address) (uint64, error) { return 0, nil }
func (s *allocState) SetTrace(bool, string)                                   {}
func (s *allocState) Trace() bool                                             { return false }
func (s *allocState) TracePrefix() string                                     { return "" }

func (s *allocState) update(addr common.Address, change func(*types.GenesisAccount)) {
	a := s.alloc[addr]
	change(&a)
	s.alloc[addr] = a
}

func (s *allocState) UpdateAccountData(address accounts.Address, _, acc *accounts.Account) error {
	s.update(address.Value(), func(a *types.GenesisAccount) {
		a.Nonce, a.Balance = acc.Nonce, acc.Balance.ToBig()
		if acc.IsEmptyCodeHash() {
			a.Code = nil
		}
	})
	return nil
}

func (s *allocState) UpdateAccountCode(address accounts.Address, _ uint64, _ accounts.CodeHash, code []byte) error {
	s.update(address.Value(), func(a *types.GenesisAccount) { a.Code = code })
	return nil
}

func (s *allocState) DeleteAccount(address accounts.Address, _ *accounts.Account) error {
	delete(s.alloc, address.Value())
	return nil
}

func (s *allocState) WriteAccountStorage(address accounts.Address, _ uint64, key accounts.StorageKey, _, value uint256.Int) error {
	s.update(address.Value(), func(a *types.GenesisAccount) {
		storage := maps.Clone(a.Storage)
		if storage == nil {
			storage = map[common.Hash]common.Hash{}
		}
		if value.IsZero() {
			delete(storage, key.Value())
		} else {
			storage[key.Value()] = value.Bytes32()
		}
		a.Storage = storage
	})
	return nil
}

func (s *allocState) CreateContract(address accounts.Address) error {
	s.update(address.Value(), func(a *types.GenesisAccount) { a.Storage = nil })
	return nil
}
