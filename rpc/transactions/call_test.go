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

package transactions

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
)

// slotReader holds one contract whose code reads one storage slot.
type slotReader struct {
	*state.NoopReader
	addr accounts.Address
	code []byte
	slot accounts.StorageKey
}

func newSlotReader() slotReader {
	return slotReader{
		NoopReader: state.NewNoopReader(),
		addr:       accounts.InternAddress(common.HexToAddress("0x0203")),
		code:       common.FromHex("60115400"), // SLOAD(0x11)
		slot:       accounts.InternKey(common.HexToHash("0x11")),
	}
}

func (r slotReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	if addr != r.addr {
		return nil, nil
	}
	acc := accounts.NewAccount()
	acc.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(r.code))
	return &acc, nil
}

func (r slotReader) ReadAccountCode(addr accounts.Address) ([]byte, error) {
	if addr != r.addr {
		return nil, nil
	}
	return r.code, nil
}

func (r slotReader) ReadAccountStorage(addr accounts.Address, key accounts.StorageKey) (uint256.Int, bool, error) {
	if addr != r.addr || key != r.slot {
		return uint256.Int{}, false, nil
	}
	return *uint256.NewInt(7), true, nil
}

func (r slotReader) callArgs() ethapi.CallArgs {
	to, gas := r.addr.Value(), hexutil.Uint64(100_000)
	return ethapi.CallArgs{To: &to, Gas: &gas}
}

// slotOriginPublished publishes the origins ibs collected and reports whether the slot is among them.
func (r slotReader) slotOriginPublished(ibs *state.TransactionState) bool {
	ibs.PublishOrigins()
	_, ok := ibs.VersionMap().LoadOriginStorage(r.addr, r.slot)
	return ok
}

// Every probe resets the state, so every probe must leave the slot it reads without an origin.
func TestReusableCallerProbesCollectNoOrigins(t *testing.T) {
	t.Parallel()
	reader, engine := newSlotReader(), ethash.NewFaker()
	caller, err := NewReusableCaller(engine, reader, nil, nil, &types.Header{GasLimit: 30_000_000}, reader.callArgs(), 50_000_000,
		rpc.BlockNumberOrHashWithNumber(0), nil, nil, chain.AllProtocolChanges, 0)
	require.NoError(t, err)
	defer caller.Close()
	for _, gas := range []uint64{60_000, 100_000} {
		res, err := caller.DoCallWithNewGas(t.Context(), gas, engine)
		require.NoError(t, err)
		require.NoError(t, res.Err)
		require.False(t, reader.slotOriginPublished(caller.evm.TransactionState()), "probe with gas %d", gas)
	}
}

// A message run by ApplyCallMessage collects no origins; the same message run by ApplyMessage does, which shows the
// check sees them.
func TestApplyCallMessageCollectsNoOrigins(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		apply      func(*vm.EVM, protocol.Message, rules.EngineReader) error
		wantOrigin bool
	}{
		{"ApplyCallMessage", func(evm *vm.EVM, msg protocol.Message, engine rules.EngineReader) error {
			_, err := ApplyCallMessage(evm, msg, engine)
			return err
		}, false},
		{"ApplyMessage", func(evm *vm.EVM, msg protocol.Message, engine rules.EngineReader) error {
			_, err := protocol.ApplyMessage(evm, msg, new(protocol.GasPool).AddGas(msg.Gas()), true, false, engine)
			return err
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reader, engine := newSlotReader(), ethash.NewFaker()
			args := reader.callArgs()
			msg, err := args.ToMessage(50_000_000, nil)
			require.NoError(t, err)
			ibs := state.New(reader)
			defer ibs.Close()
			VersionedCallState(ibs)
			blockCtx := protocol.NewEVMBlockContext(&types.Header{GasLimit: 30_000_000}, nil, engine, accounts.NilAddress, chain.AllProtocolChanges)
			vmConfig := vm.Config{NoBaseFee: true}
			txCtx := protocol.NewEVMTxContext(msg)
			evm := vm.NewEVM(vm.ZeroUnpricedBaseFee(blockCtx, txCtx, vmConfig), txCtx, ibs, chain.AllProtocolChanges, vmConfig)

			require.NoError(t, tc.apply(evm, msg, engine))
			require.Equal(t, tc.wantOrigin, reader.slotOriginPublished(ibs))
		})
	}
}
