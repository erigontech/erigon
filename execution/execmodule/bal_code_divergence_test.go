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
	"github.com/erigontech/erigon/execution/types/accounts"
)

// TestValidateChainReportsBALCodeDivergence pins the precedence spec (P2b over P3,
// block_validation_errors.md): a BAL that lists wrong code for an in-block contract
// creation is a block access list mismatch, not a generic wrong trie root. R16 pins
// the wrong code in the seed so the computed-BAL hash is blind to it (P2a passes);
// only the seed violation (P2b) sees the divergence, and it must win over the
// committer's BAL-driven wrong-root (P3).
func TestValidateChainReportsBALCodeDivergence(t *testing.T) {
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
	wrong := []byte{0x60, 0x99}
	// A creation deploy is a non-adoption code change: Bytecode set, CodeHash nil.
	bal[idx].CodeChanges[0].Bytecode = wrong
	bal[idx].CodeChanges[0].CodeHash = accounts.CodeHash{}
	require.NoError(t, bal.Validate())
	require.NoError(t, bal.ValidateMaxItems(block.GasLimit()))
	header := block.Header()
	h := bal.Hash()
	header.BlockAccessListHash = &h
	block = types.NewBlockFromNetwork(header, block.Body(), types.NewBlockAccessListSidecar(bal))

	_, err = m.InsertBlocks(t.Context(), []*types.Block{block})
	require.NoError(t, err)
	result, err := m.ValidateChain(t.Context(), block)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusBadBlock, result.ValidationStatus, result.ValidationError)
	require.Contains(t, result.ValidationError, "block access list mismatch",
		"a BAL listing wrong code for a created contract is a block access list mismatch (P2b), not a wrong trie root (P3)")
}
