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
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
)

// debug_setHead's own precondition bounds the target against the forkchoice
// overlay, because during a flush the committed head lags the executed one and
// bounding against MDBX rejected targets that were really behind the head.
// Nothing at that layer can tell an overlay block about to be committed from
// one that never will, so refusing a target past the committed head is this
// one's job: it runs inside the write transaction the flush serialises
// against, and so reads a head that cannot still be moving.
func TestSetHeadRefusesATargetPastTheCommittedHead(t *testing.T) {
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	addr := crypto.PubkeyToAddress(key.PublicKey)
	gspec := &types.Genesis{
		Config:   chain.TestChainBerlinConfig,
		Alloc:    types.GenesisAlloc{addr: {Balance: big.NewInt(common.Ether)}},
		GasLimit: 10_000_000,
	}
	m := execmoduletester.New(t,
		execmoduletester.WithGenesisSpec(gspec),
		execmoduletester.WithKey(key),
		execmoduletester.WithAdminUnwindWired(),
	)
	ctx := m.Ctx

	signer := types.LatestSignerForChainID(nil)
	to := common.Address{0x42}
	pack, err := blockgen.GenerateChain(m.ChainConfig, m.Genesis, m.Engine, m.DB, 8, func(i int, b *blockgen.BlockGen) {
		txn, err := types.SignTx(
			types.NewTransaction(uint64(i), to, uint256.NewInt(1_000_000), 21_000, new(uint256.Int), nil),
			*signer, key,
		)
		require.NoError(t, err)
		b.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))

	tip := pack.Blocks[len(pack.Blocks)-1].Header()
	_, err = m.UpdateForkChoice(ctx, tip)
	require.NoError(t, err)

	head := tip.Number.Uint64()
	require.ErrorContains(t, m.ExecModule.SetHead(ctx, head+1), "future",
		"a target above the committed head must be refused here, not unwound to")

	// The refusal leaves the chain where it was.
	require.NoError(t, m.ExecModule.SetHead(ctx, head-1))
}
