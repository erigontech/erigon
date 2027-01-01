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
	"bytes"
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
		Timestamp:             *m.ChainConfig.HezeELTime,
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
		ChainID hexutil.Uint64 `json:"chainId"`
		Proofs  []proof        `json:"proofs"`
	}
	require.NoError(t, common.LoadJSON("testdata/eip8483_proofs.json", &vectors))

	cfg := chain.AllProtocolChanges.Copy()
	cfg.ChainID = uint256.NewInt(uint64(vectors.ChainID))
	cfg.HezeELTime = common.NewUint64(1)
	// Keep the expected addresses and request types independent of the production constants.
	validatorAddr := common.HexToAddress("0x8874C93c00294137fc7f76089058d1cdf40A8483")
	builderAddr := common.HexToAddress("0xB02e5E352e1aBbD14eBB6968110CAc90270b8483")
	const validatorType, builderType = 0x05, 0x06

	m := execmoduletester.New(t, execmoduletester.WithChainConfig(cfg))
	signer := types.LatestSignerForChainID(cfg.ChainID)
	fee := uint256.NewInt(500_000_000_000_000)
	var txns []types.Transaction
	send := func(to common.Address, input ...[]byte) {
		t.Helper()
		tx := types.NewTransaction(uint64(len(txns)), to, fee, 2_000_000, m.Genesis.BaseFee(), slices.Concat(input...))
		signed, err := types.SignTx(tx, *signer, m.Key)
		require.NoError(t, err)
		signed.SetSender(accounts.InternAddress(m.Address))
		txns = append(txns, signed)
	}
	flipLastByte := func(b []byte) []byte {
		b = slices.Clone(b)
		b[len(b)-1] ^= 1
		return b
	}

	sweepThreshold := []byte{0x34, 0x12}
	pqData := slices.Concat(vectors.Proofs[0].PQPubkey, bytes.Repeat([]byte{0xaa}, 40))
	validator := vectors.Proofs[0]
	// The verifier signs the first 40 bytes of pq_data only, so the other 40 bytes can change.
	validatorRegistration := slices.Concat(validator.BLSPubkey, pqData, sweepThreshold)
	target := bytes.Repeat([]byte{0xcc}, 48)
	consolidation := slices.Concat(validator.BLSPubkey, make([]byte, 32), target)
	bldr := vectors.Proofs[1]
	builderRegistration := slices.Concat(bldr.BLSPubkey, bldr.PQPubkey)

	send(validatorAddr, validatorRegistration, flipLastByte(validator.Signature))
	send(validatorAddr, validatorRegistration, validator.Signature)
	send(validatorAddr, consolidation)
	send(builderAddr, builderRegistration, flipLastByte(bldr.Signature))
	send(builderAddr, builderRegistration, bldr.Signature)
	wantStatus := []uint64{
		types.ReceiptStatusFailed, types.ReceiptStatusSuccessful, types.ReceiptStatusSuccessful,
		types.ReceiptStatusFailed, types.ReceiptStatusSuccessful,
	}
	require.Len(t, validatorRegistration, 130)
	require.Len(t, consolidation, 128)

	built, err := m.BlockBuilder.Build(t.Context(), pqBlockParams(m, txns), nil)
	require.NoError(t, err)
	require.Len(t, built.Receipts, len(wantStatus))
	for i, want := range wantStatus {
		require.Equal(t, want, built.Receipts[i].Status, "transaction %d", i)
	}
	want := types.FlatRequests{
		{Type: validatorType, RequestData: slices.Concat(
			m.Address[:], validatorRegistration,
			m.Address[:], consolidation, []byte{0, 0},
		)},
		{Type: builderType, RequestData: slices.Concat(m.Address[:], builderRegistration)},
	}
	require.Equal(t, want, built.Requests)
	require.Equal(t, want.Hash(), built.Block.RequestsHash())
}
