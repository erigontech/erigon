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
