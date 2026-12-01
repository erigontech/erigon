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

package execmoduletester

import (
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

func TestBlockWithUnresolvableCodeAdoptionIsBad(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = common.NewUint64(0)
	template, adopter := common.Address{0xbb}, common.Address{0xa1}
	m := New(t, WithKey(key), WithExperimentalBAL(), WithGenesisSpec(&types.Genesis{Config: config, Alloc: types.GenesisAlloc{
		crypto.PubkeyToAddress(key.PublicKey): {Balance: big.NewInt(common.Ether)},
		template:                              {Code: []byte{byte(vm.STOP)}, Nonce: 1},
		adopter:                               {Code: program.New().Push(template).Op(vm.SETCODEFROM).Bytes(), Nonce: 1},
	}}))
	signer := *types.LatestSignerForChainID(config.ChainID)
	gasPrice := uint256.NewInt(m.Genesis.BaseFee().Uint64() * 2)
	pack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		txn, err := types.SignTx(types.NewTransaction(0, adopter, uint256.NewInt(0), 200_000, gasPrice, nil), signer, key)
		require.NoError(t, err)
		b.AddTx(txn)
	})
	require.NoError(t, err)

	block := pack.Blocks[0]
	list := block.BlockAccessList().Copy()
	replaced := false
	for i := range list {
		if list[i].Address == adopter {
			require.Len(t, list[i].CodeChanges, 1)
			require.False(t, list[i].CodeChanges[0].CodeHash.IsNil())
			list[i].CodeChanges[0].CodeHash = accounts.InternCodeHash(common.Hash{1})
			replaced = true
		}
	}
	require.True(t, replaced)
	raw, err := types.EncodeBlockAccessListBytes(list)
	require.NoError(t, err)
	sidecar, err := types.DecodeBlockAccessListSidecarForBlock(raw, block.GasLimit(), len(block.Transactions()))
	require.NoError(t, err)
	hash, err := sidecar.Hash()
	require.NoError(t, err)
	header := block.Header()
	header.BlockAccessListHash = &hash
	bad := block.WithSeal(header).WithBlockAccessListSidecar(sidecar)

	status, err := m.InsertBlocks(t.Context(), []*types.Block{bad})
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status)
	result, err := m.UpdateForkChoice(t.Context(), bad.Header())
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusBadBlock, result.Status, result.ValidationError)
}
