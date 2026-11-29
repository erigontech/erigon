package stagedsync

import (
	"context"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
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
	h := rewriteFixtureBlock(t, fx, block, block.Transactions(), &counterAddr, func(i int) uint64 { return uint64(i+1) * 27819 })
	want := new(uint256.Int).Mul(h.BaseFee, uint256.NewInt(txs*27819))
	want.Add(want, uint256.NewInt(100+txs))
	c := countPool(t)
	err = runPoolReplay(t, context.Background(), fx, "16", counterBalanceIs(t, *want))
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
	h := rewriteFixtureBlock(t, fx, block, block.Transactions(), &counterAddr, func(i int) uint64 { return uint64(21000 + i*27819) })
	want := new(uint256.Int).Mul(h.BaseFee, uint256.NewInt(h.GasUsed))
	want.Add(want, uint256.NewInt(100+txs-1))
	c := countPool(t)
	err = runPoolReplay(t, context.Background(), fx, "16", counterBalanceIs(t, *want))
	require.NoError(t, err)
	require.Equal(t, 1, c.runs(), "maximum runs per transaction")
}
