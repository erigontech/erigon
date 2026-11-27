package stagedsync

import (
	"bytes"
	"context"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestParallelBalanceDeltaCoinbaseCredit(t *testing.T) {
	testParallelBalanceDeltaCoinbaseCredit(t, false)
}

func TestParallelBalanceDeltaEOACoinbaseCredit(t *testing.T) {
	testParallelBalanceDeltaCoinbaseCredit(t, true)
}

func testParallelBalanceDeltaCoinbaseCredit(t *testing.T, eoa bool) {
	t.Helper()
	const txs = 20
	fx := balanceCreditFixture(t, txs)
	if eoa {
		account := fx.Accounts[counterAddr]
		account.CodeHash = crypto.Keccak256Hash(nil)
		fx.Accounts[counterAddr] = account
		delete(fx.Code, counterAddr)
	}
	block, err := fx.Block()
	require.NoError(t, err)
	h := types.CopyHeader(block.HeaderNoCopy())
	h.Coinbase = counterAddr
	h.GasUsed = txs * 27819
	receipts := make([]*types.Receipt, txs)
	for i := range receipts {
		receipts[i] = &types.Receipt{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: uint64(i+1) * 27819}
	}
	updated := types.NewBlock(h, block.Transactions(), nil, receipts, block.Withdrawals(), nil)
	var buf bytes.Buffer
	require.NoError(t, updated.EncodeRLP(&buf))
	fx.BlockRLP = buf.Bytes()
	want := new(uint256.Int).Mul(h.BaseFee, uint256.NewInt(txs*27819))
	want.Add(want, uint256.NewInt(100+txs))
	c := countPool(t)
	err = runPoolReplay(t, context.Background(), fx, "16", func(r *state.ReaderV3) {
		account, err := r.ReadAccountData(accounts.InternAddress(counterAddr))
		require.NoError(t, err)
		require.NotNil(t, account)
		require.Equal(t, *want, account.Balance)
	})
	require.NoError(t, err)
	require.Equal(t, 1, c.runs(), "maximum runs per transaction")
}

func TestParallelBalanceDeltaCoinbaseAfterFee(t *testing.T) {
	const txs = 20
	fx := balanceCreditFixture(t, txs)
	block, err := fx.Block()
	require.NoError(t, err)
	firstRouter := *block.Transactions()[0].GetTo()
	account := fx.Accounts[firstRouter]
	account.CodeHash = crypto.Keccak256Hash([]byte{0x00})
	fx.Accounts[firstRouter] = account
	fx.Code[firstRouter] = []byte{0x00}
	h := types.CopyHeader(block.HeaderNoCopy())
	h.Coinbase = counterAddr
	h.GasUsed = 21000 + (txs-1)*27819
	receipts := make([]*types.Receipt, txs)
	for i := range receipts {
		receipts[i] = &types.Receipt{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: uint64(21000 + i*27819)}
	}
	updated := types.NewBlock(h, block.Transactions(), nil, receipts, block.Withdrawals(), nil)
	var buf bytes.Buffer
	require.NoError(t, updated.EncodeRLP(&buf))
	fx.BlockRLP = buf.Bytes()
	want := new(uint256.Int).Mul(h.BaseFee, uint256.NewInt(h.GasUsed))
	want.Add(want, uint256.NewInt(100+txs-1))
	c := countPool(t)
	err = runPoolReplay(t, context.Background(), fx, "16", func(r *state.ReaderV3) {
		account, err := r.ReadAccountData(accounts.InternAddress(counterAddr))
		require.NoError(t, err)
		require.NotNil(t, account)
		require.Equal(t, *want, account.Balance)
	})
	require.NoError(t, err)
	require.Equal(t, 1, c.runs(), "maximum runs per transaction")
}
