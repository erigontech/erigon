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
	"sync/atomic"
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
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

func pqRegistrationGenesis(head, tail int64, alloc types.GenesisAlloc) *types.Genesis {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(1)
	queue := func(code []byte) types.GenesisAccount {
		return types.GenesisAccount{
			Balance: new(big.Int), Nonce: 1, Code: code,
			Storage: map[common.Hash]common.Hash{
				{31: 2}: common.BigToHash(big.NewInt(head)),
				{31: 3}: common.BigToHash(big.NewInt(tail)),
			},
		}
	}
	alloc[cfg.GetValidatorPQRegistrationContract().Value()] = queue(misc.ValidatorPQRegistrationRequestCode)
	alloc[cfg.GetBuilderPQRegistrationContract().Value()] = queue(misc.BuilderPQRegistrationRequestCode)
	return &types.Genesis{Config: cfg, GasLimit: 20_000_000, Alloc: alloc}
}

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

func storageReader(slots int) *program.Program {
	reader := program.New()
	for i := range slots {
		reader.Push(i).Op(vm.SLOAD, vm.POP)
	}
	return reader
}

func TestPQRegistrationBacklogBAL(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	otherKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	other := crypto.PubkeyToAddress(otherKey.PublicKey)
	reader := storageReader(512).Op(vm.PUSH0, vm.PUSH0, vm.LOG0)
	// Draining both full queues takes 9,216 data slots out of 10,000 BAL items.
	// Only one 512-slot contract fits, but a second call to it reuses those slots.
	for _, tc := range []struct {
		name       string
		head, tail int64
		wantTxns   int
	}{
		{"empty", 0, 0, 3},
		{"partially drained", 512, 1024, 3},
		{"full", 0, 1024, 2},
		{"over dequeue limit", 0, 2048, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			genesis := pqRegistrationGenesis(tc.head, tc.tail, types.GenesisAlloc{
				crypto.PubkeyToAddress(key.PublicKey): {Balance: big.NewInt(common.Ether)},
				other:                                 {Balance: big.NewInt(common.Ether)},
				{1}:                                   {Code: reader.Bytes()},
				{2}:                                   {Code: reader.Bytes()},
			})
			m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(key))
			signer := types.LatestSignerForChainID(genesis.Config.ChainID)
			var txns []types.Transaction
			for nonce, address := range []common.Address{{1}, {2}} {
				tx := types.NewTransaction(uint64(nonce), address, new(uint256.Int), 2_000_000, m.Genesis.BaseFee(), nil)
				signed, err := types.SignTx(tx, *signer, key)
				require.NoError(t, err)
				signed.SetSender(accounts.InternAddress(m.Address))
				txns = append(txns, signed)
			}
			tx := types.NewTransaction(0, common.Address{1}, new(uint256.Int), 2_000_000, m.Genesis.BaseFee(), nil)
			last, err := types.SignTx(tx, *signer, otherKey)
			require.NoError(t, err)
			last.SetSender(accounts.InternAddress(other))
			txns = append(txns, last)
			params := pqBlockParams(m, txns)
			built, err := m.BlockBuilder.Build(t.Context(), params, nil)
			require.NoError(t, err)
			require.Len(t, built.Block.Transactions(), tc.wantTxns)
			require.Len(t, built.Receipts, tc.wantTxns)
			receipt := built.Receipts[tc.wantTxns-1]
			require.Equal(t, last.Hash(), receipt.TxHash)
			require.Len(t, receipt.Logs, 1)
			require.Equal(t, hexutil.Uint(tc.wantTxns-1), receipt.Logs[0].Index)
			if tc.wantTxns < len(txns) {
				params.RequireAllTransactions = true
				_, err = m.BlockBuilder.Build(t.Context(), params, nil)
				require.ErrorContains(t, err, "block access list too large")
			}
			require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), []*types.Block{built.Block}))
		})
	}
}

func TestPQRegistrationBALRefillsBlobSlot(t *testing.T) {
	// Full queues leave 752 BAL items. The first two blob transactions each read 800 slots.
	reader := storageReader(800)
	// The sender can afford the transfer and only one blob transaction.
	// Each rejection must free both the reserved balance and the blob slot.
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	genesis := pqRegistrationGenesis(0, 1024, types.GenesisAlloc{
		{1}:    {Code: reader.Bytes()},
		{2}:    {Code: reader.Bytes()},
		sender: {Balance: big.NewInt(7_000_000_000_000_000)},
	})
	signer := types.LatestSignerForChainID(genesis.Config.ChainID)
	blobTx := func(id byte) types.Transaction {
		t.Helper()
		to := common.Address{id}
		tx, err := types.SignNewTx(key, *signer, &types.BlobTx{
			DynamicFeeTransaction: types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{To: &to, GasLimit: 3_000_000},
				ChainID:  *genesis.Config.ChainID,
				TipCap:   *uint256.NewInt(1),
				FeeCap:   *uint256.NewInt(2_000_000_000),
			},
			MaxFeePerBlobGas:    *uint256.NewInt(1),
			BlobVersionedHashes: []common.Hash{{1, id}},
		})
		require.NoError(t, err)
		tx.SetSender(accounts.InternAddress(sender))
		return tx
	}
	original, alsoRejected, replacement := blobTx(1), blobTx(2), blobTx(3)
	transfer := types.NewTransaction(1, common.Address{4}, new(uint256.Int), params.TxGas, uint256.NewInt(2_000_000_000), nil)
	successor, err := types.SignTx(transfer, *signer, key)
	require.NoError(t, err)
	successor.SetSender(accounts.InternAddress(sender))
	txns := []types.Transaction{original, successor, alsoRejected, replacement}

	var interrupted atomic.Bool
	interrupted.Store(true)
	// With one blob slot, the provider offers one alternative per fetch.
	// The builder retries the transfer only after a replacement succeeds.
	// With three slots, the provider offers all alternatives at once and
	// offers the transfer again with the remaining alternatives after each rejection.
	for _, tc := range []struct {
		name       string
		maxBlobs   uint64
		interrupt  *atomic.Bool
		batchSizes []int
	}{
		{"next batch", 1, nil, []int{2, 1, 1, 1}},
		{"next batch interrupted", 1, &interrupted, []int{2, 1, 1, 1}},
		{"same batch", 3, nil, []int{4, 3, 2}},
		{"same batch interrupted", 3, &interrupted, []int{4, 3, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			genesis.Config.BlobSchedule = map[string]*params.BlobConfig{
				"gloas": {Target: 1, Max: tc.maxBlobs, BaseFeeUpdateFraction: params.DefaultPragueBlobConfig.BaseFeeUpdateFraction},
			}
			m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis))
			request := pqBlockParams(m, txns)
			built, err := m.BlockBuilder.Build(t.Context(), request, tc.interrupt)
			require.NoError(t, err)
			require.Equal(t, tc.batchSizes, request.CustomTxnProvider.(*orderedTxnProvider).batchSizes)
			require.Len(t, built.Block.Transactions(), 2)
			require.Equal(t, replacement.Hash(), built.Block.Transactions()[0].Hash())
			require.Equal(t, successor.Hash(), built.Block.Transactions()[1].Hash())
			require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), []*types.Block{built.Block}))
		})
	}
}

func TestPQRegistrationBALOverlap(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	validator := chain.AllProtocolChanges.GetValidatorPQRegistrationContract().Value()
	readerAddr, a, b := common.Address{1}, common.Address{2}, common.Address{3}

	// Initialization and full queues use 9,248 of 10,000 items. The sender,
	// fee recipient, reader and 748 slots leave space for one more address.
	reader := storageReader(748)
	for _, tc := range []struct {
		name       string
		recipients []common.Address
		calls      []common.Address
		wantTxns   int
	}{
		{"distinct recipients", []common.Address{a, b}, []common.Address{readerAddr}, 0},
		{"repeated recipient", []common.Address{a, a}, []common.Address{readerAddr}, 1},
		{"sender receives withdrawal", []common.Address{a, sender}, []common.Address{readerAddr}, 1},
		{"fee query first", []common.Address{a}, []common.Address{validator, readerAddr}, 2},
		{"fee query last", []common.Address{a}, []common.Address{readerAddr, validator}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			genesis := pqRegistrationGenesis(0, 1024, types.GenesisAlloc{
				sender:     {Balance: big.NewInt(common.Ether)},
				readerAddr: {Code: reader.Bytes()},
			})
			m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(key))
			signer := types.LatestSignerForChainID(genesis.Config.ChainID)
			txns := make([]types.Transaction, len(tc.calls))
			for nonce, addr := range tc.calls {
				tx := types.NewTransaction(uint64(nonce), addr, new(uint256.Int), 2_000_000, uint256.NewInt(2_000_000_000), nil)
				signed, err := types.SignTx(tx, *signer, key)
				require.NoError(t, err)
				signed.SetSender(accounts.InternAddress(sender))
				txns[nonce] = signed
			}
			params := pqBlockParams(m, txns)
			params.Withdrawals = make([]*types.Withdrawal, len(tc.recipients))
			for i, addr := range tc.recipients {
				params.Withdrawals[i] = &types.Withdrawal{Index: hexutil.Uint64(i), Validator: hexutil.Uint64(i), Address: addr, Amount: 1}
			}
			built, err := m.BlockBuilder.Build(t.Context(), params, nil)
			require.NoError(t, err)
			require.Len(t, built.Block.Transactions(), tc.wantTxns)
			for _, receipt := range built.Receipts {
				require.Equal(t, types.ReceiptStatusSuccessful, receipt.Status)
			}
			require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), []*types.Block{built.Block}))
		})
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
