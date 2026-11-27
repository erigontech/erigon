package stagedsync

import (
	"bytes"
	"context"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/blockreplay"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func balanceCreditFixture(t *testing.T, n int) *blockreplay.Fixture {
	t.Helper()
	fx := counterChainFixture(t, n)
	orig, err := fx.Block()
	require.NoError(t, err)
	code := []byte{0x00}
	account := fx.Accounts[counterAddr]
	account.CodeHash = crypto.Keccak256Hash(code)
	account.Balance = uint256.NewInt(100).Bytes32()
	fx.Accounts[counterAddr] = account
	fx.Code[counterAddr] = code
	txs := make([]types.Transaction, n)
	receipts := make([]*types.Receipt, n)
	routerCode := append([]byte{0x5f, 0x5f, 0x5f, 0x5f, 0x60, 0x01, 0x73}, counterAddr[:]...)
	routerCode = append(routerCode, 0x61, 0x27, 0x10, 0xf1, 0x50, 0x00)
	for i, old := range orig.Transactions() {
		router := common.BigToAddress(uint256.NewInt(uint64(0x6e0000 + i)).ToBig())
		routerAccount := account
		routerAccount.CodeHash = crypto.Keccak256Hash(routerCode)
		fx.Accounts[router] = routerAccount
		fx.Code[router] = routerCode
		prev := old.(*types.LegacyTx)
		tx := &types.LegacyTx{CommonTx: types.CommonTx{To: &router, GasLimit: prev.GasLimit, V: prev.V, R: prev.R, S: prev.S}, GasPrice: prev.GasPrice}
		tx.SetSender(accounts.InternAddress(fx.Senders[i]))
		txs[i] = tx
		receipts[i] = &types.Receipt{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: uint64(i+1) * 30319}
	}
	h := types.CopyHeader(orig.HeaderNoCopy())
	h.GasUsed = uint64(n) * 30319
	block := types.NewBlock(h, txs, nil, receipts, orig.Withdrawals(), nil)
	var buf bytes.Buffer
	require.NoError(t, block.EncodeRLP(&buf))
	fx.BlockRLP = buf.Bytes()
	return fx
}

func TestParallelBalanceDeltaCredits(t *testing.T) {
	const txs = 20
	fx := balanceCreditFixture(t, txs)
	c := countPool(t)
	err := runPoolReplay(t, context.Background(), fx, "16", func(r *state.ReaderV3) {
		account, err := r.ReadAccountData(accounts.InternAddress(counterAddr))
		require.NoError(t, err)
		require.NotNil(t, account)
		require.Equal(t, uint64(100+txs), account.Balance.Uint64())
	})
	require.NoError(t, err)
	require.Equal(t, 1, c.runs(), "maximum runs per transaction")
}

func balanceCreditHubCode(t *testing.T, fx *blockreplay.Fixture, code []byte, gas uint64) {
	t.Helper()
	block, err := fx.Block()
	require.NoError(t, err)
	account := fx.Accounts[counterAddr]
	account.CodeHash = crypto.Keccak256Hash(code)
	fx.Accounts[counterAddr] = account
	fx.Code[counterAddr] = code
	receipts := make([]*types.Receipt, len(block.Transactions()))
	for i := range receipts {
		receipts[i] = &types.Receipt{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: uint64(i+1) * gas}
	}
	h := types.CopyHeader(block.HeaderNoCopy())
	h.GasUsed = uint64(len(receipts)) * gas
	updated := types.NewBlock(h, block.Transactions(), nil, receipts, block.Withdrawals(), nil)
	var buf bytes.Buffer
	require.NoError(t, updated.EncodeRLP(&buf))
	fx.BlockRLP = buf.Bytes()
}

func TestParallelBalanceDeltaObservedCredit(t *testing.T) {
	const txs = 20
	fx := balanceCreditFixture(t, txs)
	balanceCreditHubCode(t, fx, []byte{0x47, 0x50, 0x00}, 30326)
	c := countPool(t)
	err := runPoolReplay(t, context.Background(), fx, "16", func(r *state.ReaderV3) {
		account, err := r.ReadAccountData(accounts.InternAddress(counterAddr))
		require.NoError(t, err)
		require.NotNil(t, account)
		require.Equal(t, uint64(100+txs), account.Balance.Uint64())
	})
	require.NoError(t, err)
	require.Greater(t, c.runs(), 1, "an observed balance must re-run")
}

func TestParallelBalanceDeltaRevertedCredit(t *testing.T) {
	const txs = 20
	fx := balanceCreditFixture(t, txs)
	balanceCreditHubCode(t, fx, []byte{0x5f, 0x5f, 0xfd}, 30323)
	err := runPoolReplay(t, context.Background(), fx, "16", func(r *state.ReaderV3) {
		account, err := r.ReadAccountData(accounts.InternAddress(counterAddr))
		require.NoError(t, err)
		require.NotNil(t, account)
		require.Equal(t, uint64(100), account.Balance.Uint64())
	})
	require.NoError(t, err)
}

func TestParallelBalanceDeltaTopLevelCredit(t *testing.T) {
	const txs = 20
	fx := balanceCreditFixture(t, txs)
	block, err := fx.Block()
	require.NoError(t, err)
	code := []byte{0x60, 0x00, 0x50, 0x00}
	account := fx.Accounts[counterAddr]
	account.CodeHash = crypto.Keccak256Hash(code)
	fx.Accounts[counterAddr] = account
	fx.Code[counterAddr] = code
	transactions := make([]types.Transaction, txs)
	receipts := make([]*types.Receipt, txs)
	for i, original := range block.Transactions() {
		prev := original.(*types.LegacyTx)
		tx := &types.LegacyTx{CommonTx: types.CommonTx{To: &counterAddr, Value: *uint256.NewInt(1), GasLimit: prev.GasLimit, V: prev.V, R: prev.R, S: prev.S}, GasPrice: prev.GasPrice}
		tx.SetSender(accounts.InternAddress(fx.Senders[i]))
		transactions[i] = tx
		receipts[i] = &types.Receipt{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: uint64(i+1) * 21005}
	}
	h := types.CopyHeader(block.HeaderNoCopy())
	h.GasUsed = txs * 21005
	updated := types.NewBlock(h, transactions, nil, receipts, block.Withdrawals(), nil)
	var buf bytes.Buffer
	require.NoError(t, updated.EncodeRLP(&buf))
	fx.BlockRLP = buf.Bytes()
	c := countPool(t)
	err = runPoolReplay(t, context.Background(), fx, "16", func(r *state.ReaderV3) {
		account, err := r.ReadAccountData(accounts.InternAddress(counterAddr))
		require.NoError(t, err)
		require.NotNil(t, account)
		require.Equal(t, uint64(100+txs), account.Balance.Uint64())
	})
	require.NoError(t, err)
	require.Equal(t, 1, c.runs(), "maximum runs per transaction")
}
