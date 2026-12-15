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
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func pqBlockParams(m *execmoduletester.ExecModuleTester, txns []types.Transaction) *builder.Parameters {
	return &builder.Parameters{
		ParentHash:            m.Genesis.Hash(),
		Timestamp:             *m.ChainConfig.BogotaTime,
		Withdrawals:           []*types.Withdrawal{},
		ParentBeaconBlockRoot: &common.Hash{},
		SlotNumber:            syntheticSlotNumber(m.Genesis),
		CustomTxnProvider:     &orderedTxnProvider{ordered: txns},
	}
}

func TestPQRegistrationProofs(t *testing.T) {
	type proof struct {
		BLSPubkey hexutil.Bytes `json:"blsPubkey"`
		PQPubkey  hexutil.Bytes `json:"xmssPubkey"`
		Signature hexutil.Bytes `json:"signature"`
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
	// Keep the expected addresses and request types independent of the production constants.
	for _, tc := range []struct {
		name           string
		address        common.Address
		requestType    byte
		proof          proof
		unsignedPQData []byte
	}{
		{
			name: "validator", address: common.HexToAddress("0x0000A087e18201ADFAb5f03b33Cb571F7E158344"),
			requestType: 0x05, proof: vectors.Validator,
			unsignedPQData: []byte("validator PQ data, the unsigned part"),
		},
		{
			name: "builder", address: common.HexToAddress("0x00001d225e8c1148b8f9C412a514727f9808ee20"),
			requestType: 0x06, proof: vectors.Builder,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := execmoduletester.New(t, execmoduletester.WithChainConfig(cfg))
			registration := slices.Concat(tc.proof.BLSPubkey, tc.proof.PQPubkey, tc.unsignedPQData)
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
			built, err := m.BlockBuilder.Build(t.Context(), pqBlockParams(m, txns), nil)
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
