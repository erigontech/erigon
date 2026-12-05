package stagedsync

import (
	"context"
	"math/big"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

func TestDelegationChangeDiscardsSpeculativeReceipt(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	authority := crypto.PubkeyToAddress(key.PublicKey)
	oldDelegate, newDelegate := common.Address{0xd1}, common.Address{0xd2}
	caller := senderIsCoinbaseKey.rawAddress
	config := chain.TestChainOsakaConfig
	// The old delegate takes a jump and reverts. Its unique tail keeps the hash out of the cache until the first replay.
	oldCode := program.New().Jump(3).Op(vm.JUMPDEST).Push0().Push0().Op(vm.REVERT).Bytes()
	alloc := types.GenesisAlloc{
		authority:   {Balance: big.NewInt(common.Ether), Code: types.AddressToDelegation(accounts.InternAddress(oldDelegate))},
		caller:      {Balance: big.NewInt(common.Ether)},
		oldDelegate: {Balance: new(big.Int), Nonce: 1, Code: append(oldCode, authority[:]...)},
		newDelegate: {Balance: new(big.Int), Nonce: 1, Code: program.New().Sstore(0, 42).Op(vm.STOP).Bytes()},
		config.GetWithdrawalRequestContract().Value():    {Balance: new(big.Int), Nonce: 1, Code: []byte{byte(vm.STOP)}},
		config.GetConsolidationRequestContract().Value(): {Balance: new(big.Int), Nonce: 1, Code: []byte{byte(vm.STOP)}},
	}
	genesis, ibs, err := genesiswrite.GenesisToBlock(&types.Genesis{Config: config, GasLimit: 30_000_000, Alloc: alloc})
	require.NoError(t, err)
	ibs.Close()
	engine := merge.New(ethash.NewFaker())
	t.Cleanup(func() { engine.Close() })
	fx := &resumeBALFixture{config: config, engine: engine, alloc: alloc, genesis: genesis, senders: []common.Address{authority, caller}}

	// The authority sponsors its own delegation change, so its authorization uses nonce 1.
	auth, err := types.SignAuthorization(key, *config.ChainID, newDelegate, 1)
	require.NoError(t, err)
	signer := types.LatestSignerForChainID(config.ChainID)
	price := uint256.NewInt(1_000_000_000)
	change, err := types.SignTx(&types.SetCodeTransaction{
		DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{To: &newDelegate, GasLimit: 100_000}, ChainID: *config.ChainID, FeeCap: *price,
		},
		Authorizations: []types.Authorization{auth},
	}, *signer, key)
	require.NoError(t, err)
	call, err := types.SignTx(types.NewTransaction(0, authority, uint256.NewInt(0), 100_000, price, nil), *signer, senderIsCoinbaseKey.key)
	require.NoError(t, err)

	// Serial execution supplies the reference receipt and state roots.
	block, receipts := fx.assembleBlock(t, types.Transactions{change, call}, common.Address{0xc0}, 10)
	require.Equal(t, types.ReceiptStatusSuccessful, receipts[1].Status)

	// Each replay starts from genesis. The first fills the old delegate's jump cache for the second.
	for _, cache := range []string{"cold", "warm"} {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		t.Cleanup(cancel)
		oldReverted := make(chan struct{})
		var sawRevert atomic.Bool
		fx.hooks = &tracing.Hooks{OnOpcode: func(_ uint64, op byte, _, _ uint64, scope tracing.OpContext, _ []byte, _ int, _ error) {
			switch scope.Address().Value() {
			case newDelegate:
				// Let the later call run the old code before this transaction publishes the new delegation.
				select {
				case <-oldReverted:
				case <-ctx.Done():
				}
			case authority:
				if vm.OpCode(op) == vm.REVERT && sawRevert.CompareAndSwap(false, true) {
					close(oldReverted)
				}
			}
		}}
		verdict, err := fx.exec(t, block, fromBlockStart)
		require.NoError(t, err)
		require.NoError(t, ctx.Err())
		require.True(t, sawRevert.Load(), "the speculative call must run the old delegate")
		require.Nil(t, verdict, "the retry with a %s cache must match the serial receipt and state roots", cache)
	}
}
