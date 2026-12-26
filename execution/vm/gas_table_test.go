// Copyright 2017 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package vm_test

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/execution/vm/program"
	"github.com/erigontech/erigon/execution/vm/runtime"
)

func TestMemoryGasCost(t *testing.T) {
	t.Parallel()
	tests := []struct {
		size     uint64
		cost     uint64
		overflow bool
	}{
		{0x1fffffffe0, 36028809887088637, false},
		{0x1fffffffe1, 0, true},
	}
	for i, tt := range tests {
		v, err := vm.MemoryGasCost(&vm.CallContext{}, tt.size)
		if errors.Is(err, vm.ErrGasUintOverflow) != tt.overflow {
			t.Errorf("test %d: overflow mismatch: have %v, want %v", i, errors.Is(err, vm.ErrGasUintOverflow), tt.overflow)
		}
		if v != tt.cost {
			t.Errorf("test %d: gas cost mismatch: have %v, want %v", i, v, tt.cost)
		}
	}
}

var eip2200Tests = []struct {
	original byte
	gaspool  uint64
	input    string
	used     uint64
	refund   uint64
	failure  error
}{
	{0, math.MaxUint64, "0x60006000556000600055", 1612, 0, nil},                // 0 -> 0 -> 0
	{0, math.MaxUint64, "0x60006000556001600055", 20812, 0, nil},               // 0 -> 0 -> 1
	{0, math.MaxUint64, "0x60016000556000600055", 20812, 19200, nil},           // 0 -> 1 -> 0
	{0, math.MaxUint64, "0x60016000556002600055", 20812, 0, nil},               // 0 -> 1 -> 2
	{0, math.MaxUint64, "0x60016000556001600055", 20812, 0, nil},               // 0 -> 1 -> 1
	{1, math.MaxUint64, "0x60006000556000600055", 5812, 15000, nil},            // 1 -> 0 -> 0
	{1, math.MaxUint64, "0x60006000556001600055", 5812, 4200, nil},             // 1 -> 0 -> 1
	{1, math.MaxUint64, "0x60006000556002600055", 5812, 0, nil},                // 1 -> 0 -> 2
	{1, math.MaxUint64, "0x60026000556000600055", 5812, 15000, nil},            // 1 -> 2 -> 0
	{1, math.MaxUint64, "0x60026000556003600055", 5812, 0, nil},                // 1 -> 2 -> 3
	{1, math.MaxUint64, "0x60026000556001600055", 5812, 4200, nil},             // 1 -> 2 -> 1
	{1, math.MaxUint64, "0x60026000556002600055", 5812, 0, nil},                // 1 -> 2 -> 2
	{1, math.MaxUint64, "0x60016000556000600055", 5812, 15000, nil},            // 1 -> 1 -> 0
	{1, math.MaxUint64, "0x60016000556002600055", 5812, 0, nil},                // 1 -> 1 -> 2
	{1, math.MaxUint64, "0x60016000556001600055", 1612, 0, nil},                // 1 -> 1 -> 1
	{0, math.MaxUint64, "0x600160005560006000556001600055", 40818, 19200, nil}, // 0 -> 1 -> 0 -> 1
	{1, math.MaxUint64, "0x600060005560016000556000600055", 10818, 19200, nil}, // 1 -> 0 -> 1 -> 0
	{1, 2306, "0x6001600055", 2306, 0, vm.ErrOutOfGas},                         // 1 -> 1 (2300 sentry + 2xPUSH)
	{1, 2307, "0x6001600055", 806, 0, nil},                                     // 1 -> 1 (2301 sentry + 2xPUSH)
}

// seedState stages the pre-state for a gas test directly in a shared version map:
// seedFn runs as tx 0, its writes are flushed to the map, and the returned IBS reads
// them back as committed at tx 1. No SharedDomains / temporal DB is involved.
func seedState(t testing.TB, rules *chain.Rules, seedFn func(seed *state.TransactionState)) *state.TransactionState {
	t.Helper()
	return seedStateWithReader(t, rules, seedFn, func(r state.StateReader) state.StateReader { return r })
}

// seedStateWithReader is seedState whose returned state reads through wrap.
func seedStateWithReader(t testing.TB, rules *chain.Rules, seedFn func(seed *state.TransactionState), wrap func(state.StateReader) state.StateReader) *state.TransactionState {
	t.Helper()
	versionMap := state.NewVersionMap(nil)
	seed := state.NewWithVersionMap(state.NewVersionedStateReader(0, state.ReadSet{}, versionMap, state.NewNoopReader()), versionMap)
	seed.WithTxContext(0, 0)
	seedFn(seed)
	writes, err := seed.FinalizedWrites(rules)
	require.NoError(t, err)
	seed.FlushWritesToVersionMap(writes)
	seed.Close()

	s := state.NewWithVersionMap(wrap(state.NewVersionedStateReader(1, state.ReadSet{}, versionMap, state.NewNoopReader())), versionMap)
	s.WithTxContext(0, 1)
	return s
}

func TestEIP2200(t *testing.T) {
	for i, tt := range eip2200Tests {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			t.Parallel()

			address := accounts.InternAddress(common.BytesToAddress([]byte("contract")))
			vmctx := evmtypes.BlockContext{
				CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
				Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
					return nil
				},
			}
			rules := vmctx.Rules(chain.TestChainBerlinConfig)

			s := seedState(t, rules, func(seed *state.TransactionState) {
				require.NoError(t, seed.CreateAccount(address, true))
				require.NoError(t, seed.SetCode(address, hexutil.MustDecode(tt.input), tracing.CodeChangeUnspecified))
				require.NoError(t, seed.SetState(address, accounts.ZeroKey, *uint256.NewInt(uint64(tt.original))))
			})
			defer s.Close()
			vmenv := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, chain.TestChainBerlinConfig, vm.Config{ExtraEips: []int{2200}})
			mdGas := mdgas.MdGas{
				Execution: tt.gaspool,
			}
			_, gas, _, err := vmenv.Call(accounts.ZeroAddress, address, nil, mdGas, uint256.Int{}, false /* bailout */)
			if !errors.Is(err, tt.failure) {
				t.Errorf("test %d: failure mismatch: have %v, want %v", i, err, tt.failure)
			}
			if used := tt.gaspool - gas.Execution; used != tt.used {
				t.Errorf("test %d: gas used mismatch: have %v, want %v", i, used, tt.used)
			}
			if refund := vmenv.TransactionState().GetRefund(); refund != tt.refund {
				t.Errorf("test %d: gas refund mismatch: have %v, want %v", i, refund, tt.refund)
			}
		})
	}
}

// push1 is the gas for a PUSH1 (GasFastestStep); each SSTORE in the fixtures below
// is preceded by two PUSH1 (value, slot).
const push1 = 3

var eip8038SStoreTests = []struct {
	name     string
	original byte
	input    string
	// gas used in each dimension and the accumulated refund, computed from the
	// EIP-8038 SSTORE matrix (cold slot 2100, STORAGE_WRITE 10000, per-slot state
	// gas 97920, clear refund 11616, restore refund = STORAGE_WRITE).
	usedExecution uint64
	usedState     uint64
	refund        uint64
}{
	{
		// 0 -> 1: create slot. cold access + STORAGE_WRITE, plus per-slot state gas.
		name:          "create slot",
		original:      0,
		input:         "0x6001600055",
		usedExecution: 2*push1 + params.ColdStorageAccessCostEIP8038 + params.StorageWriteCostEIP8038,
		usedState:     params.StateGasPerStorageSet,
	},
	{
		// 1 -> 0: delete slot. cold access + STORAGE_WRITE execution, 11616 clear refund.
		name:          "delete slot adds clear refund",
		original:      1,
		input:         "0x6000600055",
		usedExecution: 2*push1 + params.ColdStorageAccessCostEIP8038 + params.StorageWriteCostEIP8038,
		refund:        11_616,
	},
	{
		// 1 -> 2 -> 1: reset to original (existing) refunds the full STORAGE_WRITE.
		name:          "reset to original refunds storage write",
		original:      1,
		input:         "0x60026000556001600055",
		usedExecution: 4*push1 + params.ColdStorageAccessCostEIP8038 + params.StorageWriteCostEIP8038 + params.WarmStorageReadCostEIP2929,
		refund:        10000, // full STORAGE_WRITE
	},
	{
		// 1 -> 1: no-op still pays the cold slot access (slot warmed before the check).
		name:          "noop pays cold access",
		original:      1,
		input:         "0x6001600055",
		usedExecution: 2*push1 + params.ColdStorageAccessCostEIP8038,
	},
	{
		// 0 -> 1 -> 2: dirty update after a same-tx create; second write is warm, no refund.
		name:          "dirty update after create",
		original:      0,
		input:         "0x60016000556002600055",
		usedExecution: 4*push1 + params.ColdStorageAccessCostEIP8038 + params.StorageWriteCostEIP8038 + params.WarmStorageReadCostEIP2929,
		usedState:     params.StateGasPerStorageSet,
	},
}

// TestEIP8038SStore pins the EIP-8038 SSTORE gas matrix (repriced cold access and
// STORAGE_WRITE, the split execution/state dimensions on slot creation, and the 11616
// clear / full STORAGE_WRITE restore refunds) so a regression in any of those
// constants surfaces here. Behaviour is already validated end-to-end by the devnet
// spec shards; this locks it in cheaply at the unit level.
func TestEIP8038SStore(t *testing.T) {
	for _, tt := range eip8038SStoreTests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			address := accounts.InternAddress(common.BytesToAddress([]byte("contract")))
			vmctx := evmtypes.BlockContext{
				CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
				Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
					return nil
				},
			}
			rules := vmctx.Rules(chain.AllProtocolChanges)

			s := seedState(t, rules, func(seed *state.TransactionState) {
				require.NoError(t, seed.CreateAccount(address, true))
				require.NoError(t, seed.SetCode(address, hexutil.MustDecode(tt.input), tracing.CodeChangeUnspecified))
				require.NoError(t, seed.SetState(address, accounts.ZeroKey, *uint256.NewInt(uint64(tt.original))))
			})
			defer s.Close()
			vmenv := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, chain.AllProtocolChanges, vm.Config{})
			pool := mdgas.MdGas{Execution: 10_000_000, State: 10_000_000}
			_, gas, _, err := vmenv.Call(accounts.ZeroAddress, address, nil, pool, uint256.Int{}, false /* bailout */)
			require.NoError(t, err)
			require.Equal(t, tt.usedExecution, pool.Execution-gas.Execution, "execution gas used")
			require.Equal(t, tt.usedState, pool.State-gas.State, "state gas used")
			require.Equal(t, tt.refund, vmenv.TransactionState().GetRefund(), "refund")
		})
	}
}

func TestEIP7928SStoreReadRequiresAffordableAccess(t *testing.T) {
	tests := []struct {
		name       string
		gas        uint64
		warm       bool
		expectRead bool
		expectErr  bool
	}{
		{name: "stipend plus one", gas: params.SstoreSentryGasEIP2200 + 1, expectRead: true, expectErr: true},
		{name: "cold access minus one", gas: params.ColdStorageAccessCostEIP8038 - 1, expectErr: true},
		{name: "cold access", gas: params.ColdStorageAccessCostEIP8038, expectErr: true},
		{name: "warm access", gas: params.WarmStorageReadCostEIP2929 + params.StorageWriteCostEIP8038 + params.StateGasPerStorageSet, warm: true, expectRead: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			versionMap := state.NewVersionMap(nil)
			reader := state.NewVersionedStateReader(0, state.ReadSet{}, versionMap, state.NewNoopReader())
			statedb := state.NewWithVersionMap(reader, versionMap)
			defer statedb.Close()
			statedb.WithTxContext(1, 0)
			contract := accounts.InternAddress(common.HexToAddress("0x1000"))
			slot := accounts.InternKey(common.HexToHash("0x01"))
			require.NoError(t, statedb.CreateAccount(contract, true))
			require.NoError(t, statedb.SetCode(contract, hexutil.MustDecode("0x6001600155"), tracing.CodeChangeUnspecified))
			statedb.ResetReads()
			blockCtx := evmtypes.BlockContext{
				CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) {
					return true, nil
				},
				Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
					return nil
				},
			}
			vmenv := vm.NewEVM(blockCtx, evmtypes.TxContext{}, statedb, chain.AllProtocolChanges, vm.Config{})
			rules := vmenv.ChainRules()
			statedb.Prepare(rules, accounts.ZeroAddress, accounts.ZeroAddress, contract, vm.ActivePrecompiles(rules), nil)
			if tt.warm {
				statedb.AddSlotToAccessList(contract, slot)
			}
			_, _, _, err := vmenv.Call(
				accounts.ZeroAddress,
				contract,
				nil,
				mdgas.MdGas{Execution: 2*push1 + tt.gas},
				uint256.Int{},
				false,
			)
			if tt.expectErr {
				require.ErrorIs(t, err, vm.ErrOutOfGas)
			} else {
				require.NoError(t, err)
			}
			reads := statedb.Reads()
			_, read := reads.GetStorage(contract, slot)
			require.Equal(t, tt.expectRead, read)
		})
	}
}

func TestEIP7928SystemCallReadsAbsentTarget(t *testing.T) {
	versionMap := state.NewVersionMap(nil)
	reader := state.NewVersionedStateReader(0, state.ReadSet{}, versionMap, state.NewNoopReader())
	statedb := state.NewWithVersionMap(reader, versionMap)
	defer statedb.Close()
	statedb.WithTxContext(1, -1)
	target := accounts.InternAddress(common.HexToAddress("0x1000"))
	vmenv := vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, statedb, chain.AllProtocolChanges, vm.Config{})
	_, _, _, err := vmenv.Call(
		params.SystemAddress,
		target,
		nil,
		mdgas.MdGas{Execution: math.MaxUint64 - params.StateGasSystemMaxSstores, State: params.StateGasSystemMaxSstores},
		uint256.Int{},
		false,
	)
	require.NoError(t, err)
	reads := statedb.Reads()
	_, read := reads.GetCode(target)
	require.True(t, read)
	exists, err := statedb.Exist(target)
	require.NoError(t, err)
	require.False(t, exists)
}

// TestCallNewAccountSpillBefore63of64 pins the EIP-8037 charge order for a value
// CALL to a dead account: the NEW_ACCOUNT state charge (spilling into execution gas
// when the reservoir can't cover it) is applied before the 63/64 child allowance,
// per EELS amsterdam call(). With the reverse order a caller forwarding ~all gas
// would OOG the whole frame on the spill.
func TestCallNewAccountSpillBefore63of64(t *testing.T) {
	t.Parallel()
	// CALL(gas(), 0xdeadbeef, value=1, no args/ret); store success at mem[0]; return 32 bytes.
	callerCode := "0x60006000600060006001" +
		"7300000000000000000000000000000000deadbeef" +
		"5af1" +
		"600052" +
		"60206000f3"
	callee := accounts.InternAddress(common.HexToAddress("0x00000000000000000000000000000000deadbeef"))
	// Leftover gas is hand-computed against the Amsterdam jump table (EELS pin):
	// pre-CALL opcodes 20, warm base 100, cold access 2900, CALL_VALUE 11300,
	// tail 15; NEW_ACCOUNT 183600; empty callee returns callGas + 2300 stipend.
	for _, tt := range []struct {
		name              string
		pool              mdgas.MdGas
		leftoverExecution uint64
		leftoverState     uint64
	}{
		{
			// zero reservoir → full NEW_ACCOUNT spills to execution.
			// base = 500000-20-100-2900-11300-183600 = 302080; callGas = 302080 - 302080/64 = 297360;
			// leftover = 4720 + 297360 + 2300 - 15 = 304365.
			name:              "zero reservoir, full spill",
			pool:              mdgas.MdGas{Execution: 500_000, State: 0},
			leftoverExecution: 304_365,
			leftoverState:     0,
		},
		{
			// funded reservoir → no spill; base = 500000-20-100-14200 = 485680;
			// callGas = 485680 - 485680/64 = 478092; leftover = 7588 + 478092 + 2300 - 15 = 487965.
			name:              "funded reservoir, no spill",
			pool:              mdgas.MdGas{Execution: 500_000, State: 200_000},
			leftoverExecution: 487_965,
			leftoverState:     200_000 - 183_600,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			caller := accounts.InternAddress(common.BytesToAddress([]byte("contract")))
			vmctx := evmtypes.BlockContext{
				CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
				Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
					return nil
				},
			}
			rules := vmctx.Rules(chain.AllProtocolChanges)

			s := seedState(t, rules, func(seed *state.TransactionState) {
				require.NoError(t, seed.CreateAccount(caller, true))
				require.NoError(t, seed.SetCode(caller, hexutil.MustDecode(callerCode), tracing.CodeChangeUnspecified))
			})
			defer s.Close()
			vmenv := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, chain.AllProtocolChanges, vm.Config{})
			ret, gas, _, err := vmenv.Call(accounts.ZeroAddress, caller, nil, tt.pool, uint256.Int{}, false /* bailout */)
			require.NoError(t, err)
			require.Len(t, ret, 32)
			require.Equal(t, byte(1), ret[31])
			require.Equal(t, tt.leftoverExecution, gas.Execution)
			require.Equal(t, tt.leftoverState, gas.State)
			exists, err := vmenv.TransactionState().Exist(callee)
			require.NoError(t, err)
			require.True(t, exists)
		})
	}
}

func TestCreate2OntoExistingAccountSkipsNewAccountCharge(t *testing.T) {
	t.Parallel()
	initCode := program.New().Push(0).Push(400_000).Op(vm.MSTORE).Return(0, 0).Bytes()
	salt := uint256.NewInt(0)
	factoryAddress := common.HexToAddress("0xfac0")
	factory := accounts.InternAddress(factoryAddress)
	target := accounts.InternAddress(types.CreateAddress2(factoryAddress, salt.Bytes32(), accounts.InternCodeHash(crypto.Keccak256Hash(initCode))))
	factoryCode := program.New().Create2(initCode, salt).Push(0).Op(vm.MSTORE).Return(0, 32).Bytes()
	vmctx := evmtypes.BlockContext{
		CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
		Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
			return nil
		},
	}
	rules := vmctx.Rules(chain.AllProtocolChanges)

	s := seedState(t, rules, func(seed *state.TransactionState) {
		require.NoError(t, seed.CreateAccount(factory, true))
		require.NoError(t, seed.SetCode(factory, factoryCode, tracing.CodeChangeUnspecified))
		require.NoError(t, seed.CreateAccount(target, false))
		require.NoError(t, seed.AddBalance(target, *uint256.NewInt(1), tracing.BalanceChangeUnspecified))
	})
	defer s.Close()
	var enteredCreateGas, availableCreateGas uint64
	hooks := &tracing.Hooks{
		OnEnter: func(_ int, typ byte, _, _ accounts.Address, _ bool, _ []byte, gas uint64, _ uint256.Int, _ []byte) {
			if vm.OpCode(typ) == vm.CREATE2 {
				enteredCreateGas = gas
			}
		},
		OnOpcode: func(_ uint64, op byte, gas, cost uint64, _ tracing.OpContext, _ []byte, _ int, _ error) {
			if vm.OpCode(op) == vm.CREATE2 {
				availableCreateGas = gas - cost
			}
		},
	}
	vmenv := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, chain.AllProtocolChanges, vm.Config{Tracer: hooks})
	ret, _, _, err := vmenv.Call(accounts.ZeroAddress, factory, nil, mdgas.MdGas{Execution: 500_000}, uint256.Int{}, false)
	require.NoError(t, err)
	require.Equal(t, target.Value(), common.BytesToAddress(ret))
	require.Equal(t, availableCreateGas-availableCreateGas/64, enteredCreateGas)
}

func TestCreate2OntoStorageOnlyAccountChargesNewAccountAndClearsStorage(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name         string
		pool         mdgas.MdGas
		wantErr      error
		wantFrames   int
		wantStorage  uint64
		wantStateGas uint64
	}{
		{
			name:        "charge out of gas",
			pool:        mdgas.MdGas{Execution: 100_000},
			wantErr:     vm.ErrOutOfGas,
			wantStorage: 1,
		},
		{
			name:         "creation clears storage",
			pool:         mdgas.MdGas{Execution: 500_000, State: 200_000},
			wantFrames:   1,
			wantStateGas: 200_000 - params.StateGasNewAccount,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			initCode := []byte{byte(vm.STOP)}
			salt := uint256.NewInt(0)
			factoryAddress := common.HexToAddress("0xfac0")
			factory := accounts.InternAddress(factoryAddress)
			target := accounts.InternAddress(types.CreateAddress2(factoryAddress, salt.Bytes32(), accounts.InternCodeHash(crypto.Keccak256Hash(initCode))))
			factoryCode := program.New().Create2(initCode, salt).Push(0).Op(vm.MSTORE).Return(0, 32).Bytes()
			vmctx := evmtypes.BlockContext{
				CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
				Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
					return nil
				},
			}
			// Persist the storage-only target as committed pre-state without EIP-161
			// empty-removal pruning it, so the CREATE2 under Amsterdam wipes it.
			check := seedState(t, &chain.Rules{}, func(seed *state.TransactionState) {
				require.NoError(t, seed.CreateAccount(factory, true))
				require.NoError(t, seed.SetCode(factory, factoryCode, tracing.CodeChangeUnspecified))
				require.NoError(t, seed.CreateAccount(target, true))
				require.NoError(t, seed.SetState(target, accounts.ZeroKey, *uint256.NewInt(1)))
			})
			versionMap := check.VersionMap()
			empty, err := check.Empty(target)
			require.NoError(t, err)
			require.True(t, empty)
			stored, err := check.GetState(target, accounts.ZeroKey)
			require.NoError(t, err)
			require.Equal(t, uint64(1), stored.Uint64())
			check.Close()

			s := state.NewWithVersionMap(state.NewVersionedStateReader(1, state.ReadSet{}, versionMap, state.NewNoopReader()), versionMap)
			s.WithTxContext(0, 1)
			defer s.Close()

			createFrames := 0
			hooks := &tracing.Hooks{
				OnEnter: func(_ int, typ byte, _, _ accounts.Address, _ bool, _ []byte, _ uint64, _ uint256.Int, _ []byte) {
					if vm.OpCode(typ) == vm.CREATE2 {
						createFrames++
					}
				},
			}
			vmenv := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, chain.AllProtocolChanges, vm.Config{Tracer: hooks})
			ret, gas, _, err := vmenv.Call(accounts.ZeroAddress, factory, nil, tt.pool, uint256.Int{}, false)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, target.Value(), common.BytesToAddress(ret))
				require.Equal(t, tt.wantStateGas, gas.State)
			}
			require.Equal(t, tt.wantFrames, createFrames)
			stored, err = s.GetState(target, accounts.ZeroKey)
			require.NoError(t, err)
			require.Equal(t, tt.wantStorage, stored.Uint64())
		})
	}
}

func TestCreateTraceOnEarlyFailure(t *testing.T) {
	for _, tt := range []struct {
		name      string
		config    *chain.Config
		forwarded bool
	}{
		{name: "Amsterdam", config: chain.AllProtocolChanges},
		{name: "pre-Amsterdam", config: chain.TestChainOsakaConfig, forwarded: true},
	} {
		t.Run(
			tt.name,
			func(t *testing.T) {
				t.Parallel()
				initCode := program.New().Push(0).Return(0, 0).Bytes()
				salt := uint256.NewInt(0)
				factory := accounts.InternAddress(common.HexToAddress("0xfac0"))
				factoryCode := program.New().Mstore(initCode, 0).Push(salt).Push(len(initCode)).Push(0).Push(1).Op(vm.CREATE2).Bytes()
				vmctx := evmtypes.BlockContext{
					CanTransfer: func(_ evmtypes.TransactionState, _ accounts.Address, value uint256.Int) (bool, error) {
						return value.IsZero(), nil
					},
					Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
						return nil
					},
				}
				rules := vmctx.Rules(tt.config)

				s := seedState(t, rules, func(seed *state.TransactionState) {
					require.NoError(t, seed.CreateAccount(factory, true))
					require.NoError(t, seed.SetCode(factory, factoryCode, tracing.CodeChangeUnspecified))
				})
				defer s.Close()
				var enteredCreateGas, exitedCreateGasUsed, availableCreateGas uint64
				var enteredCreateCount, exitedCreateCount int
				hooks := &tracing.Hooks{
					OnEnter: func(_ int, typ byte, _, _ accounts.Address, _ bool, _ []byte, gas uint64, _ uint256.Int, _ []byte) {
						if vm.OpCode(typ) == vm.CREATE2 {
							enteredCreateCount++
							enteredCreateGas = gas
						}
					},
					OnExit: func(depth int, _ []byte, gasUsed uint64, _ error, _ bool) {
						if depth == 1 {
							exitedCreateCount++
							exitedCreateGasUsed = gasUsed
						}
					},
					OnOpcode: func(_ uint64, op byte, gas, cost uint64, _ tracing.OpContext, _ []byte, _ int, _ error) {
						if vm.OpCode(op) == vm.CREATE2 {
							availableCreateGas = gas - cost
						}
					},
				}
				vmenv := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, tt.config, vm.Config{Tracer: hooks})
				_, _, _, err := vmenv.Call(accounts.ZeroAddress, factory, nil, mdgas.MdGas{Execution: 500_000}, uint256.Int{}, false)
				require.NoError(t, err)
				require.NotZero(t, availableCreateGas)
				if !tt.forwarded {
					require.Zero(t, enteredCreateCount)
					require.Zero(t, exitedCreateCount)
					return
				}
				require.Equal(t, 1, enteredCreateCount)
				require.Equal(t, 1, exitedCreateCount)
				require.Equal(t, availableCreateGas-availableCreateGas/64, enteredCreateGas)
				require.Zero(t, exitedCreateGasUsed)
			},
		)
	}
}

func TestCreatePropagatesAmsterdamPreparationError(t *testing.T) {
	t.Parallel()
	statedb := state.New(state.NewNoopReader())
	defer statedb.Close()
	backendErr := errors.New("can transfer failed")
	factory := accounts.InternAddress(common.HexToAddress("0xfac0"))
	initCode := []byte{byte(vm.STOP)}
	factoryCode := program.New().Create2(initCode, uint256.NewInt(0)).Bytes()
	require.NoError(t, statedb.CreateAccount(factory, true))
	require.NoError(t, statedb.SetCode(factory, factoryCode, tracing.CodeChangeUnspecified))
	vmctx := evmtypes.BlockContext{
		CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) {
			return false, backendErr
		},
		Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
			return nil
		},
	}
	vmenv := vm.NewEVM(vmctx, evmtypes.TxContext{}, statedb, chain.AllProtocolChanges, vm.Config{})
	_, gasRemaining, _, err := vmenv.Call(accounts.ZeroAddress, factory, nil, mdgas.MdGas{Execution: 500_000}, uint256.Int{}, false)
	require.ErrorIs(t, err, backendErr)
	require.Zero(t, gasRemaining.Execution)
}

func TestNestedCreateCollisionSeesOnEnterState(t *testing.T) {
	for _, tt := range []struct {
		name   string
		config *chain.Config
	}{
		{name: "Amsterdam", config: chain.AllProtocolChanges},
		{name: "pre-Amsterdam", config: chain.TestChainOsakaConfig},
	} {
		t.Run(
			tt.name,
			func(t *testing.T) {
				initCode := program.New().Push(0xaa).Push(0).Op(vm.MSTORE8).Return(0, 1).Bytes()
				salt := uint256.NewInt(0)
				factoryAddress := common.HexToAddress("0xfac0")
				factory := accounts.InternAddress(factoryAddress)
				target := accounts.InternAddress(types.CreateAddress2(factoryAddress, salt.Bytes32(), accounts.InternCodeHash(crypto.Keccak256Hash(initCode))))
				factoryCode := program.New().Create2(initCode, salt).Push(0).Op(vm.MSTORE).Return(0, 32).Bytes()
				vmctx := evmtypes.BlockContext{
					CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
					Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
						return nil
					},
				}
				rules := vmctx.Rules(tt.config)

				s := seedState(t, rules, func(seed *state.TransactionState) {
					require.NoError(t, seed.CreateAccount(factory, true))
					require.NoError(t, seed.SetCode(factory, factoryCode, tracing.CodeChangeUnspecified))
				})
				defer s.Close()
				var mutationErr error
				capturing := false
				hooks := &tracing.Hooks{
					OnEnter: func(_ int, typ byte, from, to accounts.Address, _ bool, _ []byte, _ uint64, value uint256.Int, _ []byte) {
						if capturing || vm.OpCode(typ) != vm.CREATE2 || to != target {
							return
						}
						capturing = true
						mutationErr = s.SetNonce(to, 1, tracing.NonceChangeUnspecified)
					},
				}
				evmRef := vm.NewEVM(
					vmctx,
					evmtypes.TxContext{},
					s,
					tt.config,
					vm.Config{Tracer: hooks},
				)
				ret, _, _, err := evmRef.Call(accounts.ZeroAddress, factory, nil, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
				require.NoError(t, err)
				require.NoError(t, mutationErr)
				require.True(t, capturing)
				require.Equal(t, common.Address{}, common.BytesToAddress(ret))
				code, err := evmRef.TransactionState().GetCode(target)
				require.NoError(t, err)
				require.Empty(t, code)
			},
		)
	}
}

func TestCreateGas(t *testing.T) {
	t.Parallel()
	const gasLimit = uint64(math.MaxUint64)
	eip3860 := []int{3860}
	factory := accounts.InternAddress(common.HexToAddress("0xfac0"))
	tests := []struct {
		op        vm.OpCode
		size      int
		extraEips []int
		gasUsed   uint64
		wantErr   error
	}{
		{vm.CREATE, params.MaxInitCodeSize, nil, 41225, nil},
		{vm.CREATE, params.MaxInitCodeSize, eip3860, 44297, nil},
		{vm.CREATE, params.MaxInitCodeSize + 1, nil, 41234, nil},
		{vm.CREATE, params.MaxInitCodeSize + 1, eip3860, gasLimit, vm.ErrMaxInitCodeSizeExceeded},
		{vm.CREATE2, params.MaxInitCodeSize, nil, 50444, nil},
		{vm.CREATE2, params.MaxInitCodeSize, eip3860, 53516, nil},
		{vm.CREATE2, params.MaxInitCodeSize + 1, nil, 50459, nil},
		{vm.CREATE2, params.MaxInitCodeSize + 1, eip3860, gasLimit, vm.ErrMaxInitCodeSizeExceeded},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s/size=%d/extraEips=%v", tt.op, tt.size, tt.extraEips), func(t *testing.T) {
			code := program.New()
			if tt.op == vm.CREATE2 {
				code.Push(0) // salt
			}
			code.Push(tt.size).Push(0).Push(0).Op(tt.op)
			statedb := state.New(state.NewNoopReader())
			defer statedb.Close()
			require.NoError(t, statedb.SetCode(factory, code.Bytes(), tracing.CodeChangeUnspecified))

			_, left, err := runtime.Call(factory, nil, &runtime.Config{
				ChainConfig: chain.TestChainBerlinConfig,
				EVMConfig:   vm.Config{ExtraEips: tt.extraEips},
				GasLimit:    gasLimit,
				State:       statedb,
			})
			require.ErrorIs(t, err, tt.wantErr)
			require.Equal(t, tt.gasUsed, gasLimit-left.Execution)
		})
	}
}

// Amsterdam raises the initcode limit, and a CREATE within it charges state gas for the new account.
func TestCreateInitCodeLimitAmsterdam(t *testing.T) {
	t.Parallel()
	factory := accounts.InternAddress(common.HexToAddress("0xfac0"))
	create := func(t *testing.T, op vm.OpCode, size int) (mdgas.MdGas, error) {
		code := program.New()
		if op == vm.CREATE2 {
			code.Push(0) // salt
		}
		code.Push(size).Push(0).Push(0).Op(op)
		statedb := state.New(state.NewNoopReader())
		defer statedb.Close()
		require.NoError(t, statedb.SetCode(factory, code.Bytes(), tracing.CodeChangeUnspecified))
		_, left, err := runtime.Call(factory, nil, &runtime.Config{
			ChainConfig: chain.AllProtocolChanges,
			GasLimit:    100_000_000,
			State:       statedb,
		})
		return left, err
	}
	for _, op := range []vm.OpCode{vm.CREATE, vm.CREATE2} {
		t.Run(op.String(), func(t *testing.T) {
			created, err := create(t, op, params.MaxInitCodeSizeAmsterdam)
			require.NoError(t, err)
			refused, err := create(t, op, params.MaxInitCodeSizeAmsterdam+1)
			require.ErrorIs(t, err, vm.ErrMaxInitCodeSizeExceeded)
			require.Equal(t, uint64(params.StateGasNewAccount), refused.State-created.State)
		})
	}
}

// TestSystemCallZeroValueSkipsTransferChecks verifies that zero-value system
// calls do not invoke CanTransfer or Transfer.
func TestSystemCallZeroValueSkipsTransferChecks(t *testing.T) {
	t.Parallel()

	s := state.New(state.NewNoopReader())
	defer s.Close()

	address := accounts.InternAddress(common.BytesToAddress([]byte("callee")))

	canTransferCalled := false
	transferCalled := false
	canTransferErr := errors.New("can transfer should not be called")
	transferErr := errors.New("transfer should not be called")

	vmctx := evmtypes.BlockContext{
		CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) {
			canTransferCalled = true
			return false, canTransferErr
		},
		Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
			transferCalled = true
			return transferErr
		},
	}
	vmenv := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, chain.TestChainBerlinConfig, vm.Config{})
	_, _, _, err := vmenv.Call(params.SystemAddress, address, nil, mdgas.MdGas{Execution: math.MaxUint64}, uint256.Int{}, false /* bailout */)
	require.NoError(t, err)
	require.False(t, canTransferCalled, "CanTransfer should be skipped for zero-value system calls")
	require.False(t, transferCalled, "Transfer should be skipped for zero-value system calls")
}

// A frame CALLs a callee three times while its code goes A → B → A. Restoring A removes the code write, so
// the memo of the second CALL must not carry B into the third.
func TestCallAfterCalleeCodeRestoredRunsRestoredCode(t *testing.T) {
	t.Parallel()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	callee := accounts.InternAddress(common.HexToAddress("0x2000"))
	call := []byte{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH2), 0x20, 0x00, byte(vm.GAS), byte(vm.CALL), byte(vm.POP)}
	incrementSlot0 := []byte{byte(vm.PUSH0), byte(vm.SLOAD), byte(vm.PUSH1), 1, byte(vm.ADD), byte(vm.PUSH0), byte(vm.SSTORE)}
	vmctx := evmtypes.BlockContext{
		CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
		Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
			return nil
		},
	}
	s := seedState(t, vmctx.Rules(chain.AllProtocolChanges), func(seed *state.TransactionState) {
		require.NoError(t, seed.CreateAccount(caller, true))
		require.NoError(t, seed.SetCode(caller, slices.Concat(call, call, call), tracing.CodeChangeUnspecified))
		require.NoError(t, seed.CreateAccount(callee, true))
		require.NoError(t, seed.SetCode(callee, incrementSlot0, tracing.CodeChangeUnspecified))
	})
	defer s.Close()
	gasOps := 0
	hooks := &tracing.Hooks{OnOpcode: func(_ uint64, op byte, _, _ uint64, _ tracing.OpContext, _ []byte, depth int, _ error) {
		if depth != 1 || vm.OpCode(op) != vm.GAS {
			return
		}
		gasOps++
		switch gasOps {
		case 2:
			require.NoError(t, s.SetCode(callee, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
		case 3:
			require.NoError(t, s.SetCode(callee, incrementSlot0, tracing.CodeChangeUnspecified))
		}
	}}
	evm := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, chain.AllProtocolChanges, vm.Config{Tracer: hooks})
	_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	require.True(t, s.ReusesCallee(callee), "restoring A must remove the code write")
	slot, err := s.GetState(callee, accounts.InternKey(common.Hash{}))
	require.NoError(t, err)
	require.Equal(t, uint64(2), slot.Uint64())
}

// A hook on a repeated CALL runs after its gas charge seeded the callee memo. When the hook changes the
// callee's code, the CALL must run the new code, not the memo's.
func TestRepeatedCallRunsCodeChangedByItsOpcodeHook(t *testing.T) {
	t.Parallel()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	callee := accounts.InternAddress(common.HexToAddress("0x2000"))
	call := []byte{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH2), 0x20, 0x00, byte(vm.GAS), byte(vm.CALL), byte(vm.POP)}
	incrementSlot0 := []byte{byte(vm.PUSH0), byte(vm.SLOAD), byte(vm.PUSH1), 1, byte(vm.ADD), byte(vm.PUSH0), byte(vm.SSTORE)}
	vmctx := evmtypes.BlockContext{
		CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
		Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
			return nil
		},
	}
	s := seedState(t, vmctx.Rules(chain.AllProtocolChanges), func(seed *state.TransactionState) {
		require.NoError(t, seed.CreateAccount(caller, true))
		require.NoError(t, seed.SetCode(caller, slices.Concat(call, call), tracing.CodeChangeUnspecified))
		require.NoError(t, seed.CreateAccount(callee, true))
		require.NoError(t, seed.SetCode(callee, incrementSlot0, tracing.CodeChangeUnspecified))
	})
	defer s.Close()
	calls := 0
	hooks := &tracing.Hooks{OnOpcode: func(_ uint64, op byte, _, _ uint64, _ tracing.OpContext, _ []byte, depth int, _ error) {
		if depth == 1 && vm.OpCode(op) == vm.CALL {
			if calls++; calls == 2 {
				require.NoError(t, s.SetCode(callee, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
			}
		}
	}}
	evm := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, chain.AllProtocolChanges, vm.Config{Tracer: hooks})
	_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	require.Equal(t, 2, calls)
	slot, err := s.GetState(callee, accounts.InternKey(common.Hash{}))
	require.NoError(t, err)
	require.Equal(t, uint64(1), slot.Uint64(), "the second CALL must run the STOP set by the hook")
}

// A hook that changes the callee before the first CALL and restores it before the second removes the code
// write, so the second CALL must not reuse the code the first one ran.
func TestRepeatedCallRunsCodeRestoredByAHook(t *testing.T) {
	t.Parallel()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	callee := accounts.InternAddress(common.HexToAddress("0x2000"))
	call := []byte{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH2), 0x20, 0x00, byte(vm.GAS), byte(vm.CALL), byte(vm.POP)}
	incrementSlot0 := []byte{byte(vm.PUSH0), byte(vm.SLOAD), byte(vm.PUSH1), 1, byte(vm.ADD), byte(vm.PUSH0), byte(vm.SSTORE)}
	vmctx := evmtypes.BlockContext{
		CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
		Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
			return nil
		},
	}
	s := seedState(t, vmctx.Rules(chain.AllProtocolChanges), func(seed *state.TransactionState) {
		require.NoError(t, seed.CreateAccount(caller, true))
		require.NoError(t, seed.SetCode(caller, slices.Concat(call, call), tracing.CodeChangeUnspecified))
		require.NoError(t, seed.CreateAccount(callee, true))
		require.NoError(t, seed.SetCode(callee, incrementSlot0, tracing.CodeChangeUnspecified))
	})
	defer s.Close()
	calls, pops := 0, 0
	hooks := &tracing.Hooks{OnOpcode: func(_ uint64, op byte, _, _ uint64, _ tracing.OpContext, _ []byte, depth int, _ error) {
		if depth != 1 {
			return
		}
		switch vm.OpCode(op) {
		case vm.CALL:
			if calls++; calls == 1 {
				require.NoError(t, s.SetCode(callee, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
			}
		case vm.POP:
			if pops++; pops == 1 {
				require.NoError(t, s.SetCode(callee, incrementSlot0, tracing.CodeChangeUnspecified))
			}
		}
	}}
	evm := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, chain.AllProtocolChanges, vm.Config{Tracer: hooks})
	_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	require.Equal(t, 2, calls)
	slot, err := s.GetState(callee, accounts.InternKey(common.Hash{}))
	require.NoError(t, err)
	require.Equal(t, uint64(1), slot.Uint64(), "the second CALL must run the code restored by the hook")
}

// A hook that restores a snapshot taken before the first CALL, before the second CALL, makes the callee cold
// again, so the second CALL must pay the cold access again and add the callee to the access list.
func TestRepeatedCallChargesColdAccessRestoredByAHook(t *testing.T) {
	t.Parallel()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	callee := accounts.InternAddress(common.HexToAddress("0x2000"))
	call := []byte{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH2), 0x20, 0x00, byte(vm.GAS), byte(vm.CALL), byte(vm.POP)}
	vmctx := evmtypes.BlockContext{
		CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
		Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
			return nil
		},
	}
	opcodeHook := func(s *state.TransactionState, snapshot int) *tracing.Hooks {
		pops := 0
		return &tracing.Hooks{OnOpcode: func(_ uint64, op byte, _, _ uint64, _ tracing.OpContext, _ []byte, depth int, _ error) {
			if depth == 1 && vm.OpCode(op) == vm.POP {
				if pops++; pops == 1 {
					s.RevertToSnapshot(snapshot, nil)
				}
			}
		}}
	}
	exitHook := func(s *state.TransactionState, snapshot int) *tracing.Hooks {
		exits := 0
		return &tracing.Hooks{OnExit: func(depth int, _ []byte, _ uint64, _ error, _ bool) {
			if depth == 1 {
				if exits++; exits == 1 {
					s.RevertToSnapshot(snapshot, nil)
				}
			}
		}}
	}
	run := func(hook func(*state.TransactionState, int) *tracing.Hooks) (uint64, bool) {
		s := seedState(t, vmctx.Rules(chain.AllProtocolChanges), func(seed *state.TransactionState) {
			require.NoError(t, seed.CreateAccount(caller, true))
			require.NoError(t, seed.SetCode(caller, slices.Concat(call, call), tracing.CodeChangeUnspecified))
			require.NoError(t, seed.CreateAccount(callee, true))
			require.NoError(t, seed.SetCode(callee, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
		})
		defer s.Close()
		var hooks *tracing.Hooks
		if hook != nil {
			hooks = hook(s, s.PushSnapshot())
		}
		evm := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, chain.AllProtocolChanges, vm.Config{Tracer: hooks})
		_, gas, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
		require.NoError(t, err)
		return gas.Execution, s.AddressInAccessList(callee)
	}
	gas, _ := run(nil)
	for name, hook := range map[string]func(*state.TransactionState, int) *tracing.Hooks{"opcode": opcodeHook, "exit": exitHook} {
		restoredGas, warm := run(hook)
		require.Equal(t, gas-(params.ColdAccountAccessCostEIP8038-params.WarmStorageReadCostEIP2929), restoredGas, name)
		require.True(t, warm, "%s: the second CALL must add the callee to the access list", name)
	}
}

type codeAccessCounter struct {
	state.StateReader
	accesses map[accounts.Address]int
}

func (r *codeAccessCounter) OnCodeAccess(addr accounts.Address, _ []byte) { r.accesses[addr]++ }

// A reader that tracks code access must see the callee's code on every CALL, so a repeated CALL does not
// reuse the callee memo.
func TestRepeatedCallReportsCodeAccessEveryTime(t *testing.T) {
	t.Parallel()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	callee := accounts.InternAddress(common.HexToAddress("0x2000"))
	call := []byte{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH2), 0x20, 0x00, byte(vm.GAS), byte(vm.CALL), byte(vm.POP)}
	vmctx := evmtypes.BlockContext{
		CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
		Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
			return nil
		},
	}
	run := func(calls int) int {
		counter := &codeAccessCounter{accesses: map[accounts.Address]int{}}
		s := seedStateWithReader(t, vmctx.Rules(chain.AllProtocolChanges), func(seed *state.TransactionState) {
			require.NoError(t, seed.CreateAccount(caller, true))
			require.NoError(t, seed.SetCode(caller, bytes.Repeat(call, calls), tracing.CodeChangeUnspecified))
			require.NoError(t, seed.CreateAccount(callee, true))
			require.NoError(t, seed.SetCode(callee, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
		}, func(r state.StateReader) state.StateReader {
			counter.StateReader = r
			return counter
		})
		defer s.Close()
		evm := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, chain.AllProtocolChanges, vm.Config{})
		_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
		require.NoError(t, err)
		return counter.accesses[callee]
	}
	once := run(1)
	require.Positive(t, once)
	require.Equal(t, 2*once, run(2))
}

// A call to the frame's previous callee reuses its lookups. It must charge the same gas and record the same
// accesses as when a call to a precompile in between drops the memo. Before Cancun a self-destructed callee
// keeps its code and storage until the transaction ends, so a repeated CALL runs it again.
func TestRepeatedCallMatchesCallWithoutCalleeMemo(t *testing.T) {
	t.Parallel()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	target := accounts.InternAddress(common.HexToAddress("0x2000"))
	reverting := accounts.InternAddress(common.HexToAddress("0x2001"))
	delegated := accounts.InternAddress(common.HexToAddress("0x2002"))
	selfDestructing := accounts.InternAddress(common.HexToAddress("0x2003"))
	identity := accounts.InternAddress(common.HexToAddress("0x04"))
	vmctx := evmtypes.BlockContext{
		CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
		Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
			return nil
		},
	}
	readSlot0 := []byte{byte(vm.PUSH0), byte(vm.SLOAD), byte(vm.POP)}
	run := func(t *testing.T, cfg *chain.Config, vmCfg vm.Config, op vm.OpCode, targets ...accounts.Address) (mdgas.MdGas, []string) {
		var code []byte
		for _, callee := range targets {
			code = append(code, byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0))
			if op == vm.CALL || op == vm.CALLCODE {
				code = append(code, byte(vm.PUSH0))
			}
			a := callee.Value()
			code = append(code, byte(vm.PUSH2), a[18], a[19], byte(vm.GAS), byte(op), byte(vm.POP))
		}
		s := seedState(t, vmctx.Rules(cfg), func(seed *state.TransactionState) {
			require.NoError(t, seed.CreateAccount(caller, true))
			require.NoError(t, seed.SetCode(caller, code, tracing.CodeChangeUnspecified))
			require.NoError(t, seed.CreateAccount(target, true))
			require.NoError(t, seed.SetCode(target, readSlot0, tracing.CodeChangeUnspecified))
			require.NoError(t, seed.CreateAccount(reverting, true))
			require.NoError(t, seed.SetCode(reverting, append(slices.Clone(readSlot0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.REVERT)), tracing.CodeChangeUnspecified))
			require.NoError(t, seed.CreateAccount(delegated, true))
			require.NoError(t, seed.SetCode(delegated, types.AddressToDelegation(target), tracing.CodeChangeUnspecified))
			require.NoError(t, seed.CreateAccount(selfDestructing, true))
			// Increments slot 0, then self-destructs.
			require.NoError(t, seed.SetCode(selfDestructing, []byte{byte(vm.PUSH0), byte(vm.SLOAD), byte(vm.PUSH1), 1, byte(vm.ADD), byte(vm.PUSH0), byte(vm.SSTORE), byte(vm.PUSH0), byte(vm.SELFDESTRUCT)}, tracing.CodeChangeUnspecified))
		})
		defer s.Close()
		s.StartAccessRecording()
		evm := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, cfg, vmCfg)
		_, gas, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
		require.NoError(t, err)
		reads := s.Reads()
		var accesses []string
		for _, addr := range []accounts.Address{caller, target, reverting, delegated, selfDestructing} {
			accesses = append(accesses, fmt.Sprintf("%x accessed=%t warm=%t", addr.Value(), s.AccessedAddr(addr), s.AddressInAccessList(addr)))
			reads.ScanAddr(addr, func(path state.AccountPath, key accounts.StorageKey, _ *state.ReadHeader) {
				accesses = append(accesses, fmt.Sprintf("%x %v %x", addr.Value(), path, key.Value()))
			})
		}
		slices.Sort(accesses)
		return gas, accesses
	}
	for _, op := range []vm.OpCode{vm.CALL, vm.CALLCODE, vm.DELEGATECALL, vm.STATICCALL} {
		for _, callee := range []accounts.Address{target, reverting, delegated} {
			t.Run(fmt.Sprintf("%v %x", op, callee.Value()), func(t *testing.T) {
				t.Parallel()
				memoGas, memoAccesses := run(t, chain.AllProtocolChanges, vm.Config{}, op, callee, callee, identity)
				gas, accesses := run(t, chain.AllProtocolChanges, vm.Config{}, op, callee, identity, callee)
				require.Equal(t, gas, memoGas)
				require.Equal(t, accesses, memoAccesses)
			})
		}
	}
	t.Run("CALL pre-Cancun self-destruct", func(t *testing.T) {
		t.Parallel()
		cfg := chain.AllProtocolChanges.Copy()
		cfg.CancunTime, cfg.PragueTime, cfg.OsakaTime, cfg.AmsterdamTime, cfg.BogotaTime = nil, nil, nil, nil, nil
		vmCfg := vm.Config{ExtraEips: []int{7702}} // the callee memo needs the EIP-7702 CALL gas
		memoGas, memoAccesses := run(t, cfg, vmCfg, vm.CALL, selfDestructing, selfDestructing, identity)
		gas, accesses := run(t, cfg, vmCfg, vm.CALL, selfDestructing, identity, selfDestructing)
		require.Equal(t, gas, memoGas)
		require.Equal(t, accesses, memoAccesses)
	})
}

// A precompile runs even when its address holds code, also on a repeated call that could reuse the callee memo.
func TestRepeatedCallToPrecompileWithCodeRunsPrecompile(t *testing.T) {
	t.Parallel()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	identity := accounts.InternAddress(common.HexToAddress("0x04"))
	vmctx := evmtypes.BlockContext{
		CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
		Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
			return nil
		},
	}
	for _, op := range []vm.OpCode{vm.CALL, vm.CALLCODE, vm.DELEGATECALL, vm.STATICCALL} {
		t.Run(op.String(), func(t *testing.T) {
			t.Parallel()
			call := []byte{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH1), 32, byte(vm.PUSH0)}
			if op == vm.CALL || op == vm.CALLCODE {
				call = append(call, byte(vm.PUSH0))
			}
			call = append(call, byte(vm.PUSH1), 0x04, byte(vm.GAS), byte(op), byte(vm.POP))
			// Identity returns its 32 input bytes; the code at its address would return nothing.
			storeReturnSize := []byte{byte(vm.RETURNDATASIZE), byte(vm.PUSH0), byte(vm.SSTORE)}
			s := seedState(t, vmctx.Rules(chain.AllProtocolChanges), func(seed *state.TransactionState) {
				require.NoError(t, seed.CreateAccount(caller, true))
				require.NoError(t, seed.SetCode(caller, slices.Concat(call, call, storeReturnSize), tracing.CodeChangeUnspecified))
				require.NoError(t, seed.CreateAccount(identity, true))
				require.NoError(t, seed.SetCode(identity, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
			})
			defer s.Close()
			evm := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, chain.AllProtocolChanges, vm.Config{})
			_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
			require.NoError(t, err)
			slot, err := s.GetState(caller, accounts.InternKey(common.Hash{}))
			require.NoError(t, err)
			require.Equal(t, uint64(32), slot.Uint64())
		})
	}
}

// A frame calls an address, CREATE2 deploys code there, and the frame calls it again. The second call must run
// the deployed code, not the code the callee memo kept from the first call.
func TestRepeatedCallAfterCreate2AtCalleeRunsDeployedCode(t *testing.T) {
	t.Parallel()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	runtime := []byte{byte(vm.PUSH1), 32, byte(vm.PUSH0), byte(vm.RETURN)}
	initcode := []byte{byte(vm.PUSH4), runtime[0], runtime[1], runtime[2], runtime[3], byte(vm.PUSH0), byte(vm.MSTORE), byte(vm.PUSH1), 4, byte(vm.PUSH1), 28, byte(vm.RETURN)}
	callee := types.CreateAddress2(caller.Value(), [32]byte{}, accounts.NewCode(initcode).Hash)
	vmctx := evmtypes.BlockContext{
		CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
		Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
			return nil
		},
	}
	for _, op := range []vm.OpCode{vm.CALL, vm.CALLCODE, vm.DELEGATECALL, vm.STATICCALL} {
		t.Run(op.String(), func(t *testing.T) {
			t.Parallel()
			call := []byte{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0)}
			if op == vm.CALL || op == vm.CALLCODE {
				call = append(call, byte(vm.PUSH0))
			}
			call = append(append(append(call, byte(vm.PUSH20)), callee[:]...), byte(vm.GAS), byte(op), byte(vm.POP))
			// CREATE2(value 0, offset 20, size 12, salt 0) with the initcode stored in the first memory word.
			createFromMemory := []byte{byte(vm.PUSH0), byte(vm.MSTORE), byte(vm.PUSH0), byte(vm.PUSH1), 12, byte(vm.PUSH1), 20, byte(vm.PUSH0), byte(vm.CREATE2), byte(vm.POP)}
			create2 := slices.Concat([]byte{byte(vm.PUSH12)}, initcode, createFromMemory)
			storeReturnSize := []byte{byte(vm.RETURNDATASIZE), byte(vm.PUSH0), byte(vm.SSTORE)}
			s := seedState(t, vmctx.Rules(chain.AllProtocolChanges), func(seed *state.TransactionState) {
				require.NoError(t, seed.CreateAccount(caller, true))
				require.NoError(t, seed.SetCode(caller, slices.Concat(call, create2, call, storeReturnSize), tracing.CodeChangeUnspecified))
			})
			defer s.Close()
			evm := vm.NewEVM(vmctx, evmtypes.TxContext{}, s, chain.AllProtocolChanges, vm.Config{})
			_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
			require.NoError(t, err)
			slot, err := s.GetState(caller, accounts.InternKey(common.Hash{}))
			require.NoError(t, err)
			require.Equal(t, uint64(32), slot.Uint64(), "the second call must run the deployed code")
		})
	}
}
