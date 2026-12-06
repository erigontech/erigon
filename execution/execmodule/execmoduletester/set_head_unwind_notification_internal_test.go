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
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

// A mode-B unwind commits the new head and then spends minutes in
// FinalizeUnwind trimming files and reconciling the inventory. The txpool must
// already know the chain rewound by the time that starts: until it does it
// keeps serving and gossiping txns the target state can no longer validate,
// and nothing in the post-commit work makes the target readable that was not
// readable at the commit.
func TestSetHeadModeB_AnnouncesUnwindBeforeFinalize(t *testing.T) {
	const stepSize uint64 = 8

	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	addr := crypto.PubkeyToAddress(key.PublicKey)
	gspec := &types.Genesis{
		Config:   chain.TestChainBerlinConfig,
		Alloc:    types.GenesisAlloc{addr: {Balance: big.NewInt(common.Ether)}},
		GasLimit: 10_000_000,
	}

	var announcedAtFinalize func()
	m := New(t,
		WithGenesisSpec(gspec),
		WithKey(key),
		WithStepSize(stepSize),
		WithAdminUnwindWired(),
		WithUnwindFinalizeHook(func() { announcedAtFinalize() }),
	)
	ctx := m.Ctx
	require.NotNil(t, m.AdminUnwindProvider)

	signer := types.LatestSignerForChainID(nil)
	to := common.Address{0x42}
	pack, err := blockgen.GenerateChain(m.ChainConfig, m.Genesis, m.Engine, m.DB, 16, func(i int, b *blockgen.BlockGen) {
		txn, err := types.SignTx(
			types.NewTransaction(uint64(i), to, uint256.NewInt(1_000_000), 21_000, new(uint256.Int), nil),
			*signer, key,
		)
		require.NoError(t, err)
		b.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	m.RescanAdminUnwindInventory(t)

	// WipeWritableShadowPast only accepts a target whose last txNum closes a
	// step, and per-block txn counts depend on the system txns, so probe.
	var targetBlock uint64
	require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
		for b := uint64(1); b < 16 && targetBlock == 0; b++ {
			lastTxNum, err := rawdbv3.TxNums.Max(ctx, tx, b)
			require.NoError(t, err)
			if (lastTxNum+1)%stepSize == 0 {
				targetBlock = b
			}
		}
		return nil
	}))
	require.NotZero(t, targetBlock)

	// Lift CanUnwindToBlockNum past the target so SetHead routes to mode B.
	m.TruncateChangeSetsBelow(t, targetBlock+2)

	var targetHash common.Hash
	require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
		var err error
		targetHash, err = rawdb.ReadCanonicalHash(tx, targetBlock)
		return err
	}))
	require.NotEqual(t, common.Hash{}, targetHash)

	waitForBatchWithHead := subscribeStateChangeHeads(t, m)
	announcedAtFinalize = func() {
		batch := waitForBatchWithHead(targetHash)
		last := batch.ChangeBatch[len(batch.ChangeBatch)-1]
		require.Equal(t, remoteproto.Direction_UNWIND, last.Direction)
		require.Equal(t, targetBlock, last.BlockHeight)
	}

	require.NoError(t, m.ExecModule.SetHead(ctx, targetBlock))
}
