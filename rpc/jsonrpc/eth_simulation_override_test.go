package jsonrpc

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func contractGenesis(t *testing.T, cfg *chain.Config, contract common.Address, account types.GenesisAccount, extra ...types.GenesisAlloc) (*execmoduletester.ExecModuleTester, common.Address) {
	t.Helper()
	bankKey, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	bankAddr := crypto.PubkeyToAddress(bankKey.PublicKey)
	alloc := types.GenesisAlloc{
		bankAddr: {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)},
		contract: account,
	}
	for _, more := range extra {
		maps.Copy(alloc, more)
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

// An authority that the overrides leave empty does not exist where EIP-161 is active, so an EIP-7702 authorization from
// it pays the new-account cost, as with no override. Setting a balance keeps it.
func TestSimulateV1OverrideLeavesAuthorityEmpty(t *testing.T) {
	cfg := chain.TestChainOsakaConfig
	authKey, err := crypto.HexToECDSA("a71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f292")
	require.NoError(t, err)
	authority := crypto.PubkeyToAddress(authKey.PublicKey)
	auth, err := types.SignAuthorization(authKey, *uint256.NewInt(cfg.ChainID.Uint64()), common.HexToAddress("0x1234"), 0)
	require.NoError(t, err)
	recipient := common.HexToAddress("0x5678")
	emptyCode := hexutil.Bytes{}
	one := hexutil.U256(*uint256.NewInt(1))
	onePtr := &one
	for _, tc := range []struct {
		name      string
		overrides *ethapi.StateOverrides
		gas       uint64
	}{
		{"no override", nil, 46000},
		{"empty code on a missing account", &ethapi.StateOverrides{accounts.InternAddress(authority): {Code: &emptyCode}}, 46000},
		{"balance on a missing account", &ethapi.StateOverrides{accounts.InternAddress(authority): {Balance: &onePtr}}, 36800},
	} {
		for _, base := range simulateBases {
			t.Run(tc.name+"/"+base.name, func(t *testing.T) {
				m, bankAddr := contractGenesis(t, cfg, recipient, types.GenesisAccount{Balance: new(big.Int)})
				api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
				gas := hexutil.Uint64(1_000_000)
				call := ethapi.CallArgs{From: &bankAddr, To: &recipient, Gas: &gas, AuthorizationList: []types.JsonAuthorization{types.JsonAuthorization{}.FromAuthorization(auth)}}
				result, err := api.SimulateV1(context.Background(), SimulationRequest{
					BlockStateCalls: []SimulatedBlock{{StateOverrides: tc.overrides, Calls: []ethapi.CallArgs{call}}},
				}, base.base)
				require.NoError(t, err)
				require.Equal(t, tc.gas, uint64(result[0].Calls[0].GasUsed))
				accessList, err := api.CreateAccessList(context.Background(), call, &base.base, tc.overrides, nil)
				require.NoError(t, err)
				require.Equal(t, tc.gas, uint64(accessList.GasUsed))
			})
		}
	}
}

// An account that the overrides leave empty has no storage either, in every method: a call delegated to code that
// returns SLOAD(0) reads 0 from an emptied account that holds 9, unless the override also sets a non-zero slot.
func TestStateOverrideEmptiedAccountHasNoStorage(t *testing.T) {
	cfg := chain.TestChainOsakaConfig
	authKey, err := crypto.HexToECDSA("a71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f292")
	require.NoError(t, err)
	authority := crypto.PubkeyToAddress(authKey.PublicKey)
	delegate := common.HexToAddress("0x00000000000000000000000000000000c0ffee0c")
	sload := []byte{byte(vm.PUSH1), 0x00, byte(vm.SLOAD), byte(vm.PUSH1), 0x00, byte(vm.MSTORE), byte(vm.PUSH1), 0x20, byte(vm.PUSH1), 0x00, byte(vm.RETURN)}
	auth, err := types.SignAuthorization(authKey, *uint256.NewInt(cfg.ChainID.Uint64()), delegate, 0)
	require.NoError(t, err)
	zero := hexutil.U256{}
	zeroPtr := &zero
	for _, tc := range []struct {
		name      string
		overrides *ethapi.StateOverrides
		want      byte
	}{
		{"no override", nil, 9},
		{"zero balance", &ethapi.StateOverrides{accounts.InternAddress(authority): {Balance: &zeroPtr}}, 0},
		{"zero balance and a non-zero slot", &ethapi.StateOverrides{accounts.InternAddress(authority): {Balance: &zeroPtr, StateDiff: &map[common.Hash]common.Hash{{31: 1}: {31: 1}}}}, 9},
	} {
		for _, base := range simulateBases {
			t.Run(tc.name+"/"+base.name, func(t *testing.T) {
				m, bankAddr := contractGenesis(t, cfg, delegate, types.GenesisAccount{Balance: new(big.Int), Code: sload},
					types.GenesisAlloc{authority: {Balance: big.NewInt(5), Storage: map[common.Hash]common.Hash{{}: {31: 9}}}})
				api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
				gas := hexutil.Uint64(1_000_000)
				call := ethapi.CallArgs{From: &bankAddr, To: &authority, Gas: &gas, AuthorizationList: []types.JsonAuthorization{types.JsonAuthorization{}.FromAuthorization(auth)}}
				want := common.LeftPadBytes([]byte{tc.want}, 32)

				// The next simulated block reads the committed state, which agrees with the block that applied the overrides.
				result, err := api.SimulateV1(context.Background(), SimulationRequest{
					BlockStateCalls: []SimulatedBlock{{StateOverrides: tc.overrides, Calls: []ethapi.CallArgs{call}}, {Calls: []ethapi.CallArgs{{From: &bankAddr, To: &authority, Gas: &gas}}}},
				}, base.base)
				require.NoError(t, err)
				for i, block := range result {
					require.Equal(t, hexutil.Encode(want), block.Calls[0].ReturnData, "simulated block %d", i)
				}

				ret, err := ethCall(api, context.Background(), call, &base.base, tc.overrides, nil)
				require.NoError(t, err)
				require.Equal(t, hexutil.Bytes(want), ret, "eth_call")

				many, err := api.CallMany(context.Background(), []Bundle{{Transactions: []ethapi.CallArgs{call}}}, StateContext{BlockNumber: base.base}, tc.overrides, nil)
				require.NoError(t, err)
				require.Equal(t, hex.EncodeToString(want), many[0][0]["value"], "eth_callMany")

				tracer := "callTracer"
				out, err := streamedResult(func(stream *jsonstream.Stream) error {
					return newDebugApiForTest(m).TraceCall(m.Ctx, call, &base.base, &DebugTraceCallConfig{Tracer: &tracer, StateOverrides: tc.overrides}, stream)
				})
				require.NoError(t, err)
				var trace struct {
					Output hexutil.Bytes `json:"output"`
				}
				require.NoError(t, json.Unmarshal(out.([]byte), &trace))
				require.Equal(t, hexutil.Bytes(want), trace.Output, "debug_traceCall")

				out, err = streamedResult(func(stream *jsonstream.Stream) error {
					return newDebugApiForTest(m).TraceCallMany(m.Ctx, []Bundle{{Transactions: []ethapi.CallArgs{call}}}, StateContext{BlockNumber: base.base}, &tracersConfig.TraceConfig{Tracer: &tracer, StateOverrides: tc.overrides}, stream)
				})
				require.NoError(t, err)
				var traces [][]struct {
					Output hexutil.Bytes `json:"output"`
				}
				require.NoError(t, json.Unmarshal(out.([]byte), &traces))
				require.Equal(t, hexutil.Bytes(want), traces[0][0].Output, "debug_traceCallMany")

				callJSON, err := json.Marshal(call)
				require.NoError(t, err)
				var param TraceCallParam
				require.NoError(t, json.Unmarshal(callJSON, &param))
				traceAPI := newTraceApiForTest(m)
				traced, err := traceAPI.Call(context.Background(), param, []string{"trace"}, &base.base, &TraceCallConfig{StateOverrides: tc.overrides}, nil)
				require.NoError(t, err)
				require.Equal(t, hexutil.Bytes(want), traced.Output, "trace_call")
				tracedMany, err := traceAPI.CallMany(context.Background(), json.RawMessage(`[[`+string(callJSON)+`,["trace"]]]`), &base.base, &TraceCallConfig{StateOverrides: tc.overrides}, nil)
				require.NoError(t, err)
				require.Equal(t, hexutil.Bytes(want), tracedMany[0].Output, "trace_callMany")
			})
		}
	}
}

// With commitment v3 a removal drops the storage subtree at once, so it is not bounded by the storage size. A state
// override still is: the wipe holds every storage branch record, and the override costs the caller no gas.
func TestSimulateV1RemovesLargeStorageWithCommitmentV3(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	contract := types.CreateAddress(testAddr, 0)
	zero := hexutil.Uint64(0)
	empty := hexutil.Bytes{}
	noBalance := hexutil.U256{}
	noBalancePtr := &noBalance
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
	for _, removal := range []struct {
		name    string
		block   SimulatedBlock
		limited bool
	}{
		{"deleted", SimulatedBlock{
			StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Nonce: &zero, Code: &empty, Balance: &noBalancePtr}},
			Calls:          []ethapi.CallArgs{{From: &bank, To: &contract, Gas: &gas}},
		}, false},
		{"created over", SimulatedBlock{
			StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Nonce: &zero, Code: &empty}, accounts.InternAddress(bank): {Nonce: &zero}},
			Calls:          []ethapi.CallArgs{{From: &bank, Gas: &gas, Input: &empty}},
		}, false},
		{"state override", SimulatedBlock{StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {State: &map[common.Hash]common.Hash{}}}}, true},
	} {
		for _, base := range simulateBases {
			t.Run(removal.name+"/"+base.name, func(t *testing.T) {
				result, err := api.SimulateV1(context.Background(), SimulationRequest{BlockStateCalls: []SimulatedBlock{
					removal.block,
					{
						StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {Code: &readSlot1}},
						Calls:          []ethapi.CallArgs{{From: &bank, To: &contract, Gas: &gas}},
					},
				}}, base.base)
				if removal.limited {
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
			for name, blocks := range map[string][]SimulatedBlock{
				"stored slots":  {replace(contract, nil), replace(contract, nil)},
				"written slots": {replace(empty, storage), replace(empty, nil), replace(empty, nil)},
			} {
				_, err := api.SimulateV1(context.Background(), SimulationRequest{BlockStateCalls: blocks}, base.base)
				require.NoError(t, err, "%s, %s", name, base.name)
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
	zeroed := SimulatedBlock{StateOverrides: &ethapi.StateOverrides{accounts.InternAddress(contract): {State: &map[common.Hash]common.Hash{{31: 1}: {}, {31: 2}: {31: 9}}}}}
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
	}
	storage := map[common.Hash]common.Hash{{31: 1}: {31: 1}, {31: 2}: {31: 2}, {31: 3}: {31: 3}}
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
						result, err := api.SimulateV1(context.Background(), SimulationRequest{BlockStateCalls: sc.blocks}, base.base)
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

type codeSegmentStub struct {
	state.StateReader
	reads int
}

func (s *codeSegmentStub) ReadAccountCodeSegmentTo(accounts.Address, uint64, []byte) (bool, error) {
	s.reads++
	return true, nil
}

func TestSweptStorageReaderReadsCodeSegments(t *testing.T) {
	base := &codeSegmentStub{}
	var r state.StateReader = sweptStorageReader{StateReader: base}
	segmentReader, ok := r.(interface {
		ReadAccountCodeSegmentTo(accounts.Address, uint64, []byte) (bool, error)
	})
	require.True(t, ok)
	copied, err := segmentReader.ReadAccountCodeSegmentTo(accounts.InternAddress(common.HexToAddress("0x01")), 0, make([]byte, 32))
	require.NoError(t, err)
	require.True(t, copied)
	require.Equal(t, 1, base.reads)
}
