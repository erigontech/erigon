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

package execmodule_test

import (
	"math/big"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

func TestPQRegistrationBacklogBAL(t *testing.T) {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(1)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	reader := program.New()
	for i := range 512 {
		reader.Push(i).Op(vm.SLOAD, vm.POP)
	}
	// Each transaction reads 512 distinct slots. Draining both full queues needs
	// 9,216 data slots, leaving room for just one transaction in a 10,000-item BAL.
	for _, tc := range []struct {
		name       string
		head, tail int64
		wantTxns   int
	}{
		{"empty", 0, 0, 2},
		{"partially drained", 512, 1024, 2},
		{"full", 0, 1024, 1},
		{"over dequeue limit", 0, 2048, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queue := func(code []byte) types.GenesisAccount {
				return types.GenesisAccount{
					Balance: new(big.Int), Nonce: 1, Code: code,
					Storage: map[common.Hash]common.Hash{
						common.HexToHash("0x02"): common.BigToHash(big.NewInt(tc.head)),
						common.HexToHash("0x03"): common.BigToHash(big.NewInt(tc.tail)),
					},
				}
			}
			genesis := &types.Genesis{
				Config: cfg, GasLimit: 20_000_000,
				Alloc: types.GenesisAlloc{
					crypto.PubkeyToAddress(key.PublicKey):            {Balance: big.NewInt(common.Ether)},
					cfg.GetValidatorPQRegistrationContract().Value(): queue(misc.ValidatorPQRegistrationRequestCode),
					cfg.GetBuilderPQRegistrationContract().Value():   queue(misc.BuilderPQRegistrationRequestCode),
					{1}: {Code: reader.Bytes()},
					{2}: {Code: reader.Bytes()},
				},
			}
			m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(key))
			signer := types.LatestSignerForChainID(cfg.ChainID)
			var txns []types.Transaction
			for nonce, address := range []common.Address{{1}, {2}} {
				tx := types.NewTransaction(uint64(nonce), address, new(uint256.Int), 2_000_000, m.Genesis.BaseFee(), nil)
				signed, err := types.SignTx(tx, *signer, key)
				require.NoError(t, err)
				signed.SetSender(accounts.InternAddress(m.Address))
				txns = append(txns, signed)
			}
			params := &builder.Parameters{
				ParentHash:            m.Genesis.Hash(),
				Timestamp:             *cfg.BogotaTime,
				Withdrawals:           []*types.Withdrawal{},
				ParentBeaconBlockRoot: &common.Hash{},
				SlotNumber:            syntheticSlotNumber(m.Genesis),
				CustomTxnProvider:     &orderedTxnProvider{ordered: txns},
			}
			built, err := m.BlockBuilder.Build(t.Context(), params, nil)
			require.NoError(t, err)
			require.Len(t, built.Block.Transactions(), tc.wantTxns)
			if tc.wantTxns < len(txns) {
				params.RequireAllTransactions = true
				_, err = m.BlockBuilder.Build(t.Context(), params, nil)
				require.ErrorContains(t, err, "block access list too large")
			}
			require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), []*types.Block{built.Block}))
		})
	}
}

func TestPQRegistrationProofs(t *testing.T) {
	type proof struct {
		BLSPubkey  hexutil.Bytes `json:"blsPubkey"`
		XMSSPubkey hexutil.Bytes `json:"xmssPubkey"`
		Signature  hexutil.Bytes `json:"signature"`
	}
	var vectors struct {
		ChainID   hexutil.Uint64 `json:"chainId"`
		Validator proof          `json:"validator"`
		Builder   proof          `json:"builder"`
	}
	require.NoError(t, common.LoadJSON("testdata/eip8483_proofs.json", &vectors))

	cfg := chain.AllProtocolChanges.Copy()
	cfg.ChainID = uint256.NewInt(uint64(vectors.ChainID))
	cfg.BogotaTime = common.NewUint64(1)
	// Use literal contract addresses so the test catches a change to either default.
	for _, tc := range []struct {
		name           string
		address        common.Address
		requestType    byte
		proof          proof
		unsignedPQData []byte
	}{
		{
			name: "validator", address: common.HexToAddress("0x0000A087e18201ADFAb5f03b33Cb571F7E158344"),
			requestType: types.ValidatorPQRegistrationRequestType, proof: vectors.Validator,
			unsignedPQData: []byte("validator PQ data, the unsigned part"),
		},
		{
			name: "builder", address: common.HexToAddress("0x00001d225e8c1148b8f9C412a514727f9808ee20"),
			requestType: types.BuilderPQRegistrationRequestType, proof: vectors.Builder,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := execmoduletester.New(t, execmoduletester.WithChainConfig(cfg))
			registration := slices.Concat(tc.proof.BLSPubkey, tc.proof.XMSSPubkey, tc.unsignedPQData)
			valid := slices.Concat(registration, tc.proof.Signature)
			invalid := slices.Clone(valid)
			invalid[len(invalid)-1] ^= 1

			signer := types.LatestSignerForChainID(cfg.ChainID)
			fee := uint256.NewInt(500_000_000_000_000)
			var txns []types.Transaction
			for nonce, input := range [][]byte{invalid, valid} {
				tx := types.NewTransaction(uint64(nonce), tc.address, fee, 1_000_000, m.Genesis.BaseFee(), input)
				signed, err := types.SignTx(tx, *signer, m.Key)
				require.NoError(t, err)
				signed.SetSender(accounts.InternAddress(m.Address))
				txns = append(txns, signed)
			}
			built, err := m.BlockBuilder.Build(t.Context(), &builder.Parameters{
				ParentHash:            m.Genesis.Hash(),
				Timestamp:             *cfg.BogotaTime,
				Withdrawals:           []*types.Withdrawal{},
				ParentBeaconBlockRoot: &common.Hash{},
				SlotNumber:            syntheticSlotNumber(m.Genesis),
				CustomTxnProvider:     &orderedTxnProvider{ordered: txns},
			}, nil)
			require.NoError(t, err)
			require.Len(t, built.Receipts, 2)
			require.Equal(t, types.ReceiptStatusFailed, built.Receipts[0].Status, "corrupted proof")
			require.Equal(t, types.ReceiptStatusSuccessful, built.Receipts[1].Status, "valid proof")
			want := types.FlatRequests{{
				Type: tc.requestType, RequestData: slices.Concat(m.Address[:], registration),
			}}
			require.Equal(t, want, built.Requests)
			require.Equal(t, want.Hash(), built.Block.RequestsHash())
		})
	}
}
