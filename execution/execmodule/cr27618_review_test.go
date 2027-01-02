package execmodule_test

import (
	"math/big"
	"slices"
	"testing"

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

func TestCR27618GasUsedOutranksSeedViolation(t *testing.T) {
	for name, wrongCode := range map[string]bool{"wrongCode": true, "wrongNonce": false} {
		t.Run(name, func(t *testing.T) { cr27618Gas(t, wrongCode) })
	}
}

func cr27618Gas(t *testing.T, wrongCode bool) {
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	genesis := &types.Genesis{
		Config:   chain.AllProtocolChanges.Copy(),
		GasLimit: 10_000_000,
		Alloc: types.GenesisAlloc{
			sender: {Balance: new(big.Int).Mul(big.NewInt(100), big.NewInt(common.Ether))},
		},
	}
	m := execmoduletester.New(t,
		execmoduletester.WithGenesisSpec(genesis),
		execmoduletester.WithKey(key),
		execmoduletester.WithExecWorkerCount(2),
	)
	// initcode that deploys runtime code [0x60, 0x2a] (PUSH1 0x2a): push the two-byte
	// word, store it, return its last two bytes.
	initcode := []byte{0x61, 0x60, 0x2a, 0x60, 0x00, 0x52, 0x60, 0x02, 0x60, 0x1e, 0xf3}
	created := types.CreateAddress(sender, 0)
	pack, err := m.GenerateChain(1, func(_ int, gen *blockgen.BlockGen) {
		tx, err := types.SignTx(
			types.NewContractCreation(0, uint256.NewInt(0), 300_000, uint256.NewInt(m.Genesis.BaseFee().Uint64()*2), initcode),
			*types.LatestSignerForChainID(genesis.Config.ChainID), key)
		require.NoError(t, err)
		gen.AddTx(tx)
	})
	require.NoError(t, err)
	block := pack.TopBlock

	bal := block.BlockAccessList().Copy()
	idx := slices.IndexFunc(bal, func(ac types.AccountChanges) bool { return ac.Address == created })
	require.NotEqual(t, -1, idx, "the created contract must have a BAL entry")
	require.NotEmpty(t, bal[idx].CodeChanges, "the created contract must have a BAL code change")
	if wrongCode {
		bal[idx].CodeChanges[0].Bytecode = []byte{0x60, 0x99}
	} else {
		bal[idx].NonceChanges[0].Value++
	}
	require.NoError(t, bal.Validate())
	require.NoError(t, bal.ValidateMaxItems(block.GasLimit(), false))
	header := block.Header()
	header.GasUsed++
	h := bal.Hash()
	header.BlockAccessListHash = &h
	block = types.NewBlockFromNetwork(header, block.Body(), types.NewBlockAccessListSidecar(bal))

	_, err = m.InsertBlocks(t.Context(), []*types.Block{block})
	require.NoError(t, err)
	result, err := m.ValidateChain(t.Context(), block)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusBadBlock, result.ValidationStatus, result.ValidationError)
	t.Log(result.ValidationError)
	require.Contains(t, result.ValidationError, "gas used")
}
