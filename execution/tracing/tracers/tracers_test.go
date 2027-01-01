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

package tracers_test

import (
	"crypto/ecdsa"
	"crypto/rand"
	"encoding/json"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/tests/testutil"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"

	// Force-load native and js packages, to trigger registration
	_ "github.com/erigontech/erigon/execution/tracing/tracers/js"
	_ "github.com/erigontech/erigon/execution/tracing/tracers/native"
)

func TestPrestateTracerCreate2(t *testing.T) {
	unsignedTx := types.NewTransaction(1, common.HexToAddress("0x00000000000000000000000000000000deadbeef"),
		uint256.NewInt(0), 5000000, uint256.NewInt(1), []byte{})

	privateKeyECDSA, err := ecdsa.GenerateKey(crypto.S256(), rand.Reader)
	if err != nil {
		t.Fatalf("err %v", err)
	}
	signer := types.LatestSignerForChainID(uint256.NewInt(1))
	txn, err := types.SignTx(unsignedTx, *signer, privateKeyECDSA)
	if err != nil {
		t.Fatalf("err %v", err)
	}
	/**
		This comes from one of the test-vectors on the Skinny Create2 - EIP

	    address 0x00000000000000000000000000000000deadbeef
	    salt 0x00000000000000000000000000000000000000000000000000000000cafebabe
	    init_code 0xdeadbeef
	    gas (assuming no mem expansion): 32006
	    result: 0x60f3f640a8508fC6a86d45DF051962668E1e8AC7
	*/
	origin, _ := signer.Sender(txn)
	txContext := evmtypes.TxContext{
		Origin:   origin,
		GasPrice: *uint256.NewInt(1),
	}
	context := evmtypes.BlockContext{
		CanTransfer: protocol.CanTransfer,
		Transfer:    misc.Transfer,
		Coinbase:    accounts.ZeroAddress,
		BlockNumber: 8000000,
		Time:        5,
		Difficulty:  *uint256.NewInt(0x30000),
		GasLimit:    uint64(6000000),
		BaseFee:     uint256.Int{},
		BlobBaseFee: *uint256.NewInt(50000),
	}
	alloc := types.GenesisAlloc{}

	// The code pushes 'deadbeef' into memory, then the other params, and calls CREATE2, then returns
	// the address
	alloc[common.HexToAddress("0x00000000000000000000000000000000deadbeef")] = types.GenesisAccount{
		Nonce:   1,
		Code:    hexutil.MustDecode("0x63deadbeef60005263cafebabe6004601c6000F560005260206000F3"),
		Balance: big.NewInt(1),
	}
	alloc[origin.Value()] = types.GenesisAccount{
		Nonce:   1,
		Code:    []byte{},
		Balance: big.NewInt(500000000000000),
	}

	m := execmoduletester.New(t)
	tx, err := m.DB.BeginTemporalRw(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	rules := context.Rules(chain.AllProtocolChanges)
	statedb, _ := testutil.MakePreState(rules, m.DB, tx, alloc, context.BlockNumber)

	// Create the tracer, the EVM environment and run it
	tracer, err := tracers.New("prestateTracer", new(tracers.Context), json.RawMessage("{}"))
	if err != nil {
		t.Fatalf("failed to prestate tracer: %v", err)
	}
	evm := vm.NewEVM(context, txContext, statedb, chain.AllProtocolChanges, vm.Config{Tracer: tracer.Hooks})

	msg, err := txn.AsMessage(*signer, nil, rules)
	if err != nil {
		t.Fatalf("failed to prepare transaction for tracing: %v", err)
	}

	tracer.OnTxStart(evm.GetVMContext(), txn, msg.From())
	st := protocol.NewTxnExecutor(evm, msg, new(protocol.GasPool).AddGas(txn.GetGasLimit()).AddBlobGas(txn.GetBlobGas()))
	exeRes, err := st.Execute(false, false)
	if err != nil {
		t.Fatalf("failed to execute transaction: %v", err)
	}
	tracer.EmitTxEnd(&types.Receipt{GasUsed: exeRes.ReceiptGasUsed}, exeRes.TxnGasUsage, nil)
	// Retrieve the trace result and compare against the etalon
	res, err := tracer.GetResult()
	if err != nil {
		t.Fatalf("failed to retrieve trace result: %v", err)
	}
	ret := make(map[string]any)
	if err := json.Unmarshal(res, &ret); err != nil {
		t.Fatalf("failed to unmarshal trace result: %v", err)
	}
	if _, has := ret["0x60f3f640a8508fc6a86d45df051962668e1e8ac7"]; has {
		t.Fatalf("Expected NOT present 0x60f3f640a8508fc6a86d45df051962668e1e8ac7 in result because empty")
	}
}

// A js tracer that is rejected must show why, instead of a bare "tracer not found".
func TestNewReportsJSTracerError(t *testing.T) {
	cases := []struct {
		name, code, want string
	}{
		{"null", "null", "Cannot convert undefined or null to object"},
		{"throwing getter", "{get result() { throw 1 }, fault: function() {}}", "1 at result"},
		{"typo in native name", "callTracr", "ReferenceError: callTracr is not defined"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr, err := tracers.New(tc.code, &tracers.Context{}, json.RawMessage("{}"))
			require.Nil(t, tr)
			require.Error(t, err)
			require.ErrorContains(t, err, "tracer not found")
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestGetMemoryCopyPaddedLimitsOnlyTheZeroFill(t *testing.T) {
	const beyondPadLimit = 2 << 20
	got, err := tracers.GetMemoryCopyPadded(nil, beyondPadLimit, 1)
	require.NoError(t, err)
	require.Equal(t, []byte{0}, got)
	_, err = tracers.GetMemoryCopyPadded(nil, 0, beyondPadLimit)
	require.ErrorContains(t, err, "reached limit for padding memory slice")
}
