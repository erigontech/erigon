package jsonrpc

import (
	"context"
	"fmt"
	"math/big"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
)

func contractGenesis(t *testing.T, cfg *chain.Config, contract common.Address, account types.GenesisAccount) (*execmoduletester.ExecModuleTester, common.Address) {
	t.Helper()
	bankKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	bankAddr := crypto.PubkeyToAddress(bankKey.PublicKey)
	alloc := types.GenesisAlloc{
		bankAddr: {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)},
		contract: account,
	}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: cfg, Alloc: alloc, GasLimit: 60_000_000}), execmoduletester.WithKey(bankKey))
	chainPack, err := m.GenerateChain(1, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chainPack))
	return m, bankAddr
}

func returningByte(b byte) []byte {
	return []byte{byte(vm.PUSH1), b, byte(vm.PUSH1), 0x00, byte(vm.MSTORE), byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN)}
}

// freshCalls copies the calls of blocks, because SimulateV1 fills in missing call fields in place.
func freshCalls(blocks []SimulatedBlock) []SimulatedBlock {
	blocks = slices.Clone(blocks)
	for i := range blocks {
		blocks[i].Calls = slices.Clone(blocks[i].Calls)
	}
	return blocks
}

var simulateBases = []struct {
	name string
	base rpc.BlockNumberOrHash
}{
	{"historical", rpc.BlockNumberOrHashWithNumber(0)},
	{"latest", rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)},
}

var simulateOverrideConfigs = []struct {
	name string
	cfg  *chain.Config
}{
	{"osaka", chain.TestChainOsakaConfig},
	{"amsterdam", chain.AllProtocolChanges},
}

func TestSimulateV1FullStateOverrideKeepsCode(t *testing.T) {
	existing := common.HexToAddress("0x00000000000000000000000000000000c0ffee09")
	fresh := common.HexToAddress("0x00000000000000000000000000000000c0ffee0a")
	overrideCode := hexutil.Bytes(returningByte(0x2b))
	for _, tc := range []struct {
		name     string
		target   common.Address
		override ethapi.Account
		want     byte
	}{
		{"existing contract", existing, ethapi.Account{State: &map[common.Hash]common.Hash{{1}: {1}}}, 0x2a},
		{"existing contract with code override", existing, ethapi.Account{State: &map[common.Hash]common.Hash{{1}: {1}}, Code: &overrideCode}, 0x2b},
		{"new address", fresh, ethapi.Account{State: &map[common.Hash]common.Hash{{1}: {1}}, Code: &overrideCode}, 0x2b},
	} {
		for _, cfg := range simulateOverrideConfigs {
			for _, base := range simulateBases {
				t.Run(tc.name+"/"+cfg.name+"/"+base.name, func(t *testing.T) {
					m, bankAddr := contractGenesis(t, cfg.cfg, existing, types.GenesisAccount{Balance: new(big.Int), Code: returningByte(0x2a)})
					api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
					gas := hexutil.Uint64(100_000)
					call := []ethapi.CallArgs{{From: &bankAddr, To: &tc.target, Gas: &gas}}
					result, err := api.SimulateV1(context.Background(), SimulationRequest{
						BlockStateCalls: []SimulatedBlock{
							{StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(tc.target): tc.override}, Calls: call},
							{Calls: call},
						},
					}, base.base)
					require.NoError(t, err)
					require.Len(t, result, 2)
					want := hexutil.Encode(common.LeftPadBytes([]byte{tc.want}, 32))
					for i, block := range result {
						require.Len(t, block.Calls, 1)
						require.Equal(t, want, block.Calls[0].ReturnData, "block %d", i)
					}
				})
			}
		}
	}
}

func TestSimulateV1EmptyFullStateOverrideClearsStorage(t *testing.T) {
	contract := common.HexToAddress("0x00000000000000000000000000000000c0ffee0b")
	// Store 2 in slot 1, then return slot 0.
	code := []byte{
		byte(vm.PUSH1), 0x02, byte(vm.PUSH1), 0x01, byte(vm.SSTORE),
		byte(vm.PUSH1), 0x00, byte(vm.SLOAD), byte(vm.PUSH1), 0x00, byte(vm.MSTORE),
		byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN),
	}
	for _, touched := range []bool{true, false} {
		for _, cfg := range simulateOverrideConfigs {
			for _, base := range simulateBases {
				name := "untouched"
				if touched {
					name = "touched"
				}
				t.Run(name+"/"+cfg.name+"/"+base.name, func(t *testing.T) {
					simulate := func(storage map[common.Hash]common.Hash, override bool) ethapi.RPCBlocks {
						m, bankAddr := contractGenesis(t, cfg.cfg, contract, types.GenesisAccount{Balance: new(big.Int), Code: code, Storage: storage})
						api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
						gas := hexutil.Uint64(1_000_000)
						call := []ethapi.CallArgs{{From: &bankAddr, To: &contract, Gas: &gas}}
						var first SimulatedBlock
						if touched {
							first.Calls = call
						}
						if override {
							first.StateOverrides = &ethapi.StateOverrides{accounts.InternAddress(contract): {State: &map[common.Hash]common.Hash{}}}
						}
						result, err := api.SimulateV1(context.Background(), SimulationRequest{
							BlockStateCalls: []SimulatedBlock{first, {Calls: call}},
						}, base.base)
						require.NoError(t, err)
						require.Len(t, result, 2)
						for i, block := range result {
							for _, c := range block.Calls {
								require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(c.Status), "block %d: %v", i, c.Error)
							}
						}
						return result
					}
					got := simulate(map[common.Hash]common.Hash{{}: {1}}, true)
					want := simulate(nil, false)
					zero := hexutil.Encode(make([]byte, 32))
					if touched {
						require.Equal(t, zero, got[0].Calls[0].ReturnData)
					}
					require.Equal(t, zero, got[1].Calls[0].ReturnData)
					// On a historical base without commitment history, the root is wrong for a full storage replacement.
					if base.name == "latest" {
						require.Equal(t, want[0].StateRoot, got[0].StateRoot)
					}
				})
			}
		}
	}
}

type storageRemoval struct {
	name  string
	block SimulatedBlock
}

// storageRemovals returns a block for each kind of storage removal of contract: a deletion, a creation over it and a
// state override.
func storageRemovals(contract, bank common.Address) []storageRemoval {
	zero := hexutil.Uint64(0)
	empty := hexutil.Bytes{}
	noBalance := &hexutil.U256{}
	gas := hexutil.Uint64(100_000)
	return []storageRemoval{
		{"deleted", SimulatedBlock{
			StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Nonce: &zero, Code: &empty, Balance: &noBalance}},
			Calls:          []ethapi.CallArgs{{From: &bank, To: &contract, Gas: &gas}},
		}},
		{"created over", SimulatedBlock{
			StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Nonce: &zero, Code: &empty}, accounts.InternAddress(bank): {Nonce: &zero}},
			Calls:          []ethapi.CallArgs{{From: &bank, Gas: &gas, Input: &empty}},
		}},
		{"state override", SimulatedBlock{StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {State: &map[common.Hash]common.Hash{}}}}},
	}
}

// With commitment v3 a removal drops the storage subtree at once, so it is not bounded by the storage size. A state
// override still is: checking it collects every stored slot key, and the override costs the caller no gas.
func TestSimulateV1RemovesLargeStorageWithCommitmentV3(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	contract := types.CreateAddress(testAddr, 0)
	// PUSH1 1 SLOAD PUSH1 0 MSTORE PUSH1 32 PUSH1 0 RETURN
	readSlot1 := hexutil.Bytes{byte(vm.PUSH1), 0x01, byte(vm.SLOAD), byte(vm.PUSH1), 0x00, byte(vm.MSTORE), byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN)}
	gas := hexutil.Uint64(100_000)
	storage := make(map[common.Hash]common.Hash, maxSimReplacedSlots+1)
	for i := range maxSimReplacedSlots + 1 {
		storage[common.BigToHash(big.NewInt(int64(i+1)))] = common.Hash{31: 1}
	}
	t.Cleanup(statecfg.SetCommitmentV3(true))
	m, bank := contractGenesis(t, chain.TestChainOsakaConfig, contract, types.GenesisAccount{Nonce: 1, Balance: big.NewInt(1), Code: []byte{0x00}, Storage: storage})
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	for _, removal := range storageRemovals(contract, bank) {
		for _, base := range simulateBases {
			t.Run(removal.name+"/"+base.name, func(t *testing.T) {
				result, err := api.SimulateV1(context.Background(), SimulationRequest{BlockStateCalls: freshCalls([]SimulatedBlock{
					removal.block,
					{
						StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Code: &readSlot1}},
						Calls:          []ethapi.CallArgs{{From: &bank, To: &contract, Gas: &gas}},
					},
				})}, base.base)
				if removal.name == "state override" {
					require.ErrorContains(t, err, fmt.Sprintf("more than %d storage slots", maxSimReplacedSlots))
					return
				}
				require.NoError(t, err)
				require.Len(t, result, 2)
				for _, c := range result[0].Calls {
					require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(c.Status), "%v", c.Error)
				}
				require.Equal(t, hexutil.Encode(make([]byte, 32)), result[1].Calls[0].ReturnData, "slot 1 after the removal")
			})
		}
	}
}

// With commitment v3 each kind of removal marks the storage wiped in memory instead of writing a delete per stored slot.
func TestSimulateV1RemovalWipesStorageInMemory(t *testing.T) {
	contract := types.CreateAddress(testAddr, 0)
	slot := common.Hash{31: 1}
	stored := dbutils.GenerateStoragePlainKey(contract, slot)
	runCommitmentV3Tests(t, func(t *testing.T, v3 bool) {
		m, bank := contractGenesis(t, chain.TestChainOsakaConfig, contract, types.GenesisAccount{Nonce: 1, Balance: big.NewInt(1), Code: []byte{0x00}, Storage: map[common.Hash]common.Hash{slot: {31: 1}}})
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
		for _, removal := range storageRemovals(contract, bank) {
			t.Run(removal.name, func(t *testing.T) {
				ctx := t.Context()
				tx, err := m.DB.BeginTemporalRo(ctx)
				require.NoError(t, err)
				defer tx.Rollback()
				head, err := m.BlockReader.CurrentBlock(tx)
				require.NoError(t, err)
				req := SimulationRequest{BlockStateCalls: freshCalls([]SimulatedBlock{removal.block})}
				sim := newSimulator(&req, head.Header(), m.ChainConfig, api.dirs, api.engine(), api._txNumReader, api._blockReader, api.logger, api.GasCap, api.ReturnDataLimit, api.evmCallTimeout, false)
				blocks, err := sim.sanitizeSimulatedBlocks(req.BlockStateCalls)
				require.NoError(t, err)
				headers, err := sim.makeHeaders(blocks)
				require.NoError(t, err)
				sharedDomains, err := newSimulationDomains(ctx, tx, api.logger)
				require.NoError(t, err)
				defer sharedDomains.Close()

				result, _, err := sim.simulateBlock(ctx, tx, sharedDomains, &blocks[0], headers[0], sim.base, nil, false, ethapi.BlockHashOverrides{})
				require.NoError(t, err)
				for _, c := range result.Calls {
					require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(c.Status), "%v", c.Error)
				}
				_, _, slotInMem := sharedDomains.GetMemBatch().GetLatest(kv.StorageDomain, stored)
				require.Equal(t, !v3, slotInMem, "the removal writes a delete for a stored slot only without commitment v3")
			})
		}
	})
}

// A state override of an account whose storage is already removed replaces only the slots written since.
func TestSimulateV1RepeatedStateOverrideChargesStorageOnce(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	contract := types.CreateAddress(testAddr, 0)
	storage := make(map[common.Hash]common.Hash, maxSimReplacedSlots*6/10)
	for i := range maxSimReplacedSlots * 6 / 10 {
		storage[common.BigToHash(big.NewInt(int64(i+1)))] = common.Hash{31: 1}
	}
	replace := func(address common.Address, storage map[common.Hash]common.Hash) SimulatedBlock {
		return SimulatedBlock{StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(address): {State: &storage}}}
	}
	empty := common.HexToAddress("0xe0")
	runCommitmentV3Tests(t, func(t *testing.T, _ bool) {
		m, _ := contractGenesis(t, chain.TestChainOsakaConfig, contract, types.GenesisAccount{Nonce: 1, Balance: big.NewInt(1), Code: []byte{0x00}, Storage: storage})
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
		for _, base := range simulateBases {
			for _, tc := range []struct {
				name    string
				blocks  []SimulatedBlock
				limited bool
			}{
				{"stored slots", []SimulatedBlock{replace(contract, nil), replace(contract, nil)}, false},
				{"written slots", []SimulatedBlock{replace(empty, storage), replace(empty, nil), replace(empty, nil)}, false},
				{"written slots, then stored slots", []SimulatedBlock{replace(empty, storage), replace(empty, nil), replace(contract, nil)}, true},
			} {
				_, err := api.SimulateV1(context.Background(), SimulationRequest{BlockStateCalls: tc.blocks}, base.base)
				if tc.limited {
					require.ErrorContains(t, err, fmt.Sprintf("more than %d storage slots", maxSimReplacedSlots), "%s, %s", tc.name, base.name)
					continue
				}
				require.NoError(t, err, "%s, %s", tc.name, base.name)
			}
		}
	})
}

// The legacy trie removes each stored slot of a removed storage, commitment v3 drops the storage subtree at once:
// both give the same state roots and reads.
func TestSimulateV1StorageRemovalMatchesAcrossCommitments(t *testing.T) {
	contract := types.CreateAddress(testAddr, 0)
	zero := hexutil.Uint64(0)
	empty := hexutil.Bytes{}
	noBalance := hexutil.U256{}
	noBalancePtr := &noBalance
	gas := hexutil.Uint64(100_000)
	code := func(code ...byte) *hexutil.Bytes { c := hexutil.Bytes(code); return &c }
	sstore := func(slot, value byte) *hexutil.Bytes {
		return code(byte(vm.PUSH1), value, byte(vm.PUSH1), slot, byte(vm.SSTORE), byte(vm.STOP))
	}
	read := func(slot byte) SimulatedBlock {
		return SimulatedBlock{
			StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {
				Code: code(byte(vm.PUSH1), slot, byte(vm.SLOAD), byte(vm.PUSH1), 0, byte(vm.MSTORE), byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN)),
			}},
			Calls: []ethapi.CallArgs{{From: &testAddr, To: &contract, Gas: &gas}},
		}
	}
	run := func(c *hexutil.Bytes) SimulatedBlock {
		return SimulatedBlock{
			StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Code: c}},
			Calls:          []ethapi.CallArgs{{From: &testAddr, To: &contract, Gas: &gas}},
		}
	}
	deleted := SimulatedBlock{
		StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Nonce: &zero, Code: &empty, Balance: &noBalancePtr}},
		Calls:          []ethapi.CallArgs{{From: &testAddr, To: &contract, Gas: &gas}},
	}
	createdOver := SimulatedBlock{
		StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Nonce: &zero, Code: &empty}, accounts.InternAddress(testAddr): {Nonce: &zero}},
		Calls:          []ethapi.CallArgs{{From: &testAddr, Gas: &gas, Input: &empty}},
	}
	replaced := SimulatedBlock{StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {State: &map[common.Hash]common.Hash{}}}}
	replacedWithSlot2 := SimulatedBlock{StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {State: &map[common.Hash]common.Hash{{31: 2}: {31: 7}}}}}
	zeroed := SimulatedBlock{StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {State: &map[common.Hash]common.Hash{{31: 1}: {}, {31: 2}: {31: 9}}}}}
	unusedReplaced := SimulatedBlock{StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(common.HexToAddress("0xe0")): {State: &map[common.Hash]common.Hash{}}}}
	kept := SimulatedBlock{StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {StateDiff: &map[common.Hash]common.Hash{{31: 1}: {31: 1}}}}}
	scenarios := []struct {
		name   string
		blocks []SimulatedBlock
		want   byte // the slot value the last block reads
	}{
		{"deleted", []SimulatedBlock{deleted, read(1)}, 0},
		{"created over", []SimulatedBlock{createdOver, read(1)}, 0},
		{"state override", []SimulatedBlock{replaced, read(1)}, 0},
		{"written after the removal", []SimulatedBlock{replaced, run(sstore(2, 7)), read(2)}, 7},
		{"base value written after the removal", []SimulatedBlock{replaced, run(sstore(1, 1)), read(1)}, 1},
		{"zero written after the removal", []SimulatedBlock{replaced, run(sstore(1, 0)), read(1)}, 0},
		{"removed twice", []SimulatedBlock{replaced, run(sstore(2, 7)), deleted, read(2)}, 0},
		{"state override zeroes a base slot", []SimulatedBlock{zeroed, read(1)}, 0},
		{"base value kept, then removed", []SimulatedBlock{kept, deleted, read(1)}, 0},
		{"base value restored, then removed", []SimulatedBlock{run(sstore(1, 5)), run(sstore(1, 1)), deleted, read(1)}, 0},
		{"state override of an unused address", []SimulatedBlock{unusedReplaced, read(1)}, 1},
		{"changed, deleted, then written", []SimulatedBlock{run(sstore(1, 5)), deleted, run(sstore(2, 7)), read(2)}, 7},
		{"written after a deletion", []SimulatedBlock{deleted, run(sstore(6, 5)), read(6)}, 5},
		{"deleted, written, created over", []SimulatedBlock{deleted, run(sstore(8, 4)), createdOver, read(8)}, 0},
		{"written in two blocks after a deletion", []SimulatedBlock{deleted, run(sstore(2, 7)), run(sstore(3, 9)), read(2)}, 7},
		{"replaced with a value, then written", []SimulatedBlock{replacedWithSlot2, run(sstore(3, 9)), read(2)}, 7},
	}
	storage := map[common.Hash]common.Hash{{31: 1}: {31: 1}, {31: 2}: {31: 2}, {31: 3}: {31: 3}, {31: 6}: {31: 6}, {31: 8}: {31: 8}}
	results := map[bool]map[string]SimulationResult{}
	for _, v3 := range []bool{false, true} {
		results[v3] = map[string]SimulationResult{}
		for _, history := range []bool{false, true} {
			func() {
				defer statecfg.SetCommitmentV3(v3)()
				if history {
					statecfg.EnableHistoricalCommitment()
				}
				m, _ := contractGenesis(t, chain.TestChainOsakaConfig, contract, types.GenesisAccount{Nonce: 1, Balance: big.NewInt(1), Code: []byte{0x00}, Storage: storage})
				require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error { return rawdb.WriteDBCommitmentHistoryEnabled(tx, history) }))
				api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
				for _, sc := range scenarios {
					for _, base := range simulateBases {
						name := fmt.Sprintf("%s/%s/commitment_history_%t", sc.name, base.name, history)
						result, err := api.SimulateV1(context.Background(), SimulationRequest{BlockStateCalls: freshCalls(sc.blocks)}, base.base)
						require.NoError(t, err, "%s v3=%v", name, v3)
						results[v3][name] = result
					}
				}
			}()
		}
	}
	for _, sc := range scenarios {
		for _, base := range simulateBases {
			for _, history := range []bool{false, true} {
				name := fmt.Sprintf("%s/%s/commitment_history_%t", sc.name, base.name, history)
				t.Run(name, func(t *testing.T) {
					legacy, v3 := results[false][name], results[true][name]
					require.Len(t, v3, len(sc.blocks))
					for i := range legacy {
						require.NotEqual(t, common.Hash{}, legacy[i].StateRoot, "block %d", i)
						require.Equal(t, legacy[i].StateRoot, v3[i].StateRoot, "block %d", i)
						for j, c := range v3[i].Calls {
							require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(legacy[i].Calls[j].Status), "block %d: %v", i, legacy[i].Calls[j].Error)
							require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(c.Status), "block %d: %v", i, c.Error)
							require.Equal(t, legacy[i].Calls[j].ReturnData, c.ReturnData, "block %d", i)
						}
					}
					require.Equal(t, common.Hash{31: sc.want}.Hex(), v3[len(v3)-1].Calls[0].ReturnData)
				})
			}
		}
	}
}

func TestSimulateV1RemovalOnAHistoricalBaseWithoutHeadStorage(t *testing.T) {
	bankKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	bank := crypto.PubkeyToAddress(bankKey.PublicKey)
	contract := types.CreateAddress(testAddr, 0)
	zero := hexutil.Uint64(0)
	empty := hexutil.Bytes{}
	noBalance := hexutil.U256{}
	noBalancePtr := &noBalance
	gas := hexutil.Uint64(100_000)
	code := func(code ...byte) *hexutil.Bytes { c := hexutil.Bytes(code); return &c }
	read := func(slot byte) SimulatedBlock {
		return SimulatedBlock{
			StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {
				Code: code(byte(vm.PUSH1), slot, byte(vm.SLOAD), byte(vm.PUSH1), 0, byte(vm.MSTORE), byte(vm.PUSH1), 32, byte(vm.PUSH1), 0, byte(vm.RETURN)),
			}},
			Calls: []ethapi.CallArgs{{From: &bank, To: &contract, Gas: &gas}},
		}
	}
	deleted := func() SimulatedBlock {
		return SimulatedBlock{
			StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Nonce: &zero, Code: &empty, Balance: &noBalancePtr}},
			Calls:          []ethapi.CallArgs{{From: &bank, To: &contract, Gas: &gas}},
		}
	}
	written := func() SimulatedBlock {
		return SimulatedBlock{
			StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Code: code(byte(vm.PUSH1), 7, byte(vm.PUSH1), 2, byte(vm.SSTORE), byte(vm.STOP))}},
			Calls:          []ethapi.CallArgs{{From: &bank, To: &contract, Gas: &gas}},
		}
	}
	type scenario struct {
		name   string
		blocks []SimulatedBlock
		want   byte
	}
	scenarios := func() []scenario {
		return []scenario{
			{"deleted", []SimulatedBlock{deleted(), read(1)}, 0},
			{"written after a deletion", []SimulatedBlock{deleted(), written(), read(2)}, 7},
		}
	}
	clearSlots := []byte{byte(vm.PUSH1), 0, byte(vm.PUSH1), 1, byte(vm.SSTORE), byte(vm.PUSH1), 0, byte(vm.PUSH1), 2, byte(vm.SSTORE), byte(vm.STOP)}
	results := map[bool]map[string]SimulationResult{}
	for _, v3 := range []bool{false, true} {
		results[v3] = map[string]SimulationResult{}
		for _, history := range []bool{false, true} {
			func() {
				defer statecfg.SetCommitmentV3(v3)()
				if history {
					statecfg.EnableHistoricalCommitment()
				}
				alloc := types.GenesisAlloc{
					bank:     {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)},
					contract: {Nonce: 1, Balance: big.NewInt(1), Code: clearSlots, Storage: map[common.Hash]common.Hash{{31: 1}: {31: 1}, {31: 2}: {31: 2}}},
				}
				m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: chain.TestChainOsakaConfig, Alloc: alloc, GasLimit: 60_000_000}), execmoduletester.WithKey(bankKey))
				require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error { return rawdb.WriteDBCommitmentHistoryEnabled(tx, history) }))
				signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
				chainPack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
					txn, err := types.SignTx(types.NewTransaction(b.TxNonce(bank), contract, uint256.NewInt(0), 100_000, uint256.NewInt(1_000_000_000), nil), *signer, bankKey)
					require.NoError(t, err)
					b.AddTx(txn)
				})
				require.NoError(t, err)
				require.NoError(t, m.InsertChain(chainPack))
				api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
				head, err := api.SimulateV1(context.Background(), SimulationRequest{BlockStateCalls: []SimulatedBlock{read(1)}}, rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber))
				require.NoError(t, err)
				require.Equal(t, common.Hash{}.Hex(), head[0].Calls[0].ReturnData, "the head block clears the storage")
				for _, sc := range scenarios() {
					name := fmt.Sprintf("%s/commitment_history_%t", sc.name, history)
					result, err := api.SimulateV1(context.Background(), SimulationRequest{BlockStateCalls: sc.blocks}, rpc.BlockNumberOrHashWithNumber(0))
					require.NoError(t, err, "%s v3=%v", name, v3)
					results[v3][name] = result
				}
			}()
		}
	}
	for _, sc := range scenarios() {
		for _, history := range []bool{false, true} {
			name := fmt.Sprintf("%s/commitment_history_%t", sc.name, history)
			t.Run(name, func(t *testing.T) {
				legacy, v3 := results[false][name], results[true][name]
				require.Len(t, v3, len(sc.blocks))
				for i := range legacy {
					require.NotEqual(t, common.Hash{}, legacy[i].StateRoot, "block %d", i)
					require.Equal(t, legacy[i].StateRoot, v3[i].StateRoot, "block %d", i)
					for j, c := range v3[i].Calls {
						require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(legacy[i].Calls[j].Status), "block %d: %v", i, legacy[i].Calls[j].Error)
						require.Equal(t, uint64(types.ReceiptStatusSuccessful), uint64(c.Status), "block %d: %v", i, c.Error)
						require.Equal(t, legacy[i].Calls[j].ReturnData, c.ReturnData, "block %d", i)
					}
				}
				require.Equal(t, common.Hash{31: sc.want}.Hex(), v3[len(v3)-1].Calls[0].ReturnData)
			})
		}
	}
}
