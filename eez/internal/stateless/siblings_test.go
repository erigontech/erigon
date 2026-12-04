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

package stateless

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/execution/types"
)

// TestSiblingsSettledRoots seals the siblings of each recorded terminal block
// that carry the prefixes its batch's entries end at: the empty block, then
// each user transaction and each system transaction not followed by its user
// transaction. They must be the newRoot of each entry, in order.
func TestSiblingsSettledRoots(t *testing.T) {
	for _, name := range []string{
		"captured-devnet-window-84", "captured-devnet-window-468", "captured-devnet-anchor-402",
		"captured-devnet-inbound-624", "captured-devnet-outbound-630", "captured-devnet-outbound-678", "captured-devnet-mixed-774",
	} {
		t.Run(name, func(t *testing.T) {
			w := loadWindow(t, name)
			b, err := protocol.DecodePostAndVerifyBatch(w.PostBatch)
			require.NoError(t, err)
			last := len(w.blocks) - 1
			terminal := w.blocks[last]
			txs := terminal.Transactions()
			prefixes := []int{0}
			for i, tx := range txs {
				if tx.Type() != protocol.SystemTxType || i+1 == len(txs) || txs[i+1].Type() == protocol.SystemTxType {
					prefixes = append(prefixes, i+1)
				}
			}
			full, hashes, err := Siblings(w.config, w.engine, terminal, w.witness(last), prefixes)
			require.NoError(t, err)
			require.Equal(t, terminal.Root(), full.StateRoot)
			require.Equal(t, terminal.Hash(), hashes[len(hashes)-1])
			roots := make([]common.Hash, len(b.Entries))
			for i, e := range b.Entries {
				require.Len(t, e.RollupUpdates, 1)
				roots[i] = e.RollupUpdates[0].NewRoot
			}
			require.Equal(t, roots, hashes)
		})
	}
}

func TestSiblingsRefusesALongerPrefix(t *testing.T) {
	w := loadWindow(t, "captured-devnet-outbound-630")
	last := len(w.blocks) - 1
	_, _, err := Siblings(w.config, w.engine, w.blocks[last], w.witness(last), []int{0, len(w.blocks[last].Transactions()) + 1})
	require.ErrorContains(t, err, "prefix of 3 of 2 transactions")
}

// TestSiblingsAsExecutedPrefixes: the siblings one execution seals are those
// of each prefix executed as a block of its own, on every recorded window.
func TestSiblingsAsExecutedPrefixes(t *testing.T) {
	for _, name := range []string{
		"captured-devnet-window-84", "captured-devnet-window-468", "captured-devnet-anchor-402",
		"captured-devnet-inbound-624", "captured-devnet-outbound-630", "captured-devnet-outbound-678", "captured-devnet-mixed-774",
	} {
		t.Run(name, func(t *testing.T) {
			w := loadWindow(t, name)
			last := len(w.blocks) - 1
			block := w.blocks[last]
			txs := block.Transactions()
			prefixes := []int{0}
			for i, tx := range txs {
				if tx.Type() != protocol.SystemTxType || i+1 == len(txs) || txs[i+1].Type() == protocol.SystemTxType {
					prefixes = append(prefixes, i+1)
				}
			}
			full, hashes, err := Siblings(w.config, w.engine, block, w.witness(last), prefixes)
			require.NoError(t, err)
			for i, n := range prefixes {
				h := types.CopyHeader(block.Header())
				h.TxHash = types.DeriveSha(txs[:n])
				h.ReceiptHash = types.DeriveSha(full.Receipts[:n])
				h.Bloom = types.CreateBloom(full.Receipts[:n])
				h.GasUsed = 0
				if n > 0 {
					h.GasUsed = full.Receipts[n-1].CumulativeGasUsed
				}
				res, err := Execute(w.config, w.engine, types.NewBlockFromStorage(h.Hash(), h, txs[:n], nil, block.Withdrawals(), nil), w.witness(last))
				require.NoError(t, err, "prefix of %d", n)
				sealed := types.CopyHeader(h)
				sealed.Root = res.StateRoot
				require.Equal(t, sealed.Hash(), hashes[i], "prefix of %d", n)
			}
		})
	}
}

// TestSiblingsRefuseAStatefulFinalization: where finalization changes the
// state, the roots before it are not the prefixes' as blocks.
func TestSiblingsRefuseAStatefulFinalization(t *testing.T) {
	w := loadWindow(t, "captured-devnet-outbound-630")
	last := len(w.blocks) - 1
	block := w.blocks[last]
	prefixes := []int{0, len(block.Transactions())}
	res, err := Verify(w.config, w.engine, block, w.witness(last), WithPrefixRoots(append(slices.Clone(prefixes), len(block.Transactions()))))
	require.NoError(t, err)
	_, err = siblingHashes(block, res, prefixes)
	require.NoError(t, err)
	res.StateRoot[0] ^= 1
	_, err = siblingHashes(block, res, prefixes)
	require.ErrorIs(t, err, errFinalization)
}
