package execmodule_test

import (
	"math/big"
	"testing"
	"testing/synctest"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
)

// An unwind, a side-fork payload, an invalid block and a reorg leave the kept executor
// in a state that the next payload can use, and closing the module stops its goroutines.
func TestForkPayloadsThenCloseLeaveNoExecGoroutines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		sender := crypto.PubkeyToAddress(key.PublicKey)
		genesis := &types.Genesis{
			Config: chain.AllProtocolChanges,
			Alloc:  types.GenesisAlloc{sender: {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)}},
		}
		m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(key))
		baseFee := m.Genesis.BaseFee().Uint64()
		transfer := func(nonce, amount uint64) func(int, *blockgen.BlockGen) {
			return func(i int, b *blockgen.BlockGen) {
				tx, err := types.SignTx(types.NewTransaction(nonce+uint64(i), common.Address{0xaa}, uint256.NewInt(amount), 50000, uint256.NewInt(baseFee), nil),
					*types.LatestSignerForChainID(nil), key)
				require.NoError(t, err)
				b.AddTx(tx)
			}
		}
		prefix, err := m.GenerateChain(2, transfer(0, 1_000))
		require.NoError(t, err)
		require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), prefix.Blocks))
		tip, err := m.GenerateChainFrom(prefix.Blocks[1], 1, transfer(2, 1_000))
		require.NoError(t, err)
		fork, err := m.GenerateChainFrom(prefix.Blocks[1], 2, transfer(2, 2_000))
		require.NoError(t, err)
		require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), tip.Blocks))
		next, err := m.GenerateChainFrom(tip.Blocks[0], 1, transfer(3, 1_000))
		require.NoError(t, err)

		status, err := m.InsertBlocks(t.Context(), fork.Blocks)
		require.NoError(t, err)
		require.Equal(t, execmodule.ExecutionStatusSuccess, status)
		requireValid(t, m, fork.Blocks[0]) // unwinds block 3
		requireValid(t, m, fork.Blocks[1]) // extends the side fork

		bad := types.CopyHeader(next.Blocks[0].HeaderNoCopy())
		bad.Root = common.Hash{0x01}
		invalid := next.Blocks[0].WithSeal(bad)
		status, err = m.InsertBlocks(t.Context(), []*types.Block{invalid})
		require.NoError(t, err)
		require.Equal(t, execmodule.ExecutionStatusSuccess, status)
		validation, err := m.ValidateChain(t.Context(), invalid)
		require.NoError(t, err)
		require.NotEqual(t, execmodule.ExecutionStatusSuccess, validation.ValidationStatus)

		require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), next.Blocks))
		for _, b := range fork.Blocks {
			fcu, err := m.UpdateForkChoice(t.Context(), b.Header())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, fcu.Status)
		}
		m.Close()
	})
}
