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

package deriver

import (
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/types"
)

func systemTx(t *testing.T, nonce uint64, input []byte) types.Transaction {
	t.Helper()
	systemtx.Register()
	raw, err := (&protocol.SystemTx{ChainID: 1, Nonce: nonce, To: protocol.EEZL2Address, Input: input}).MarshalBinary()
	require.NoError(t, err)
	txs, err := DecodeTxs([][]byte{raw})
	require.NoError(t, err)
	return txs[0]
}

// TestCrossChainUserTxs: only a user transaction right after a table load
// is cross-chain.
func TestCrossChainUserTxs(t *testing.T) {
	load := func(nonce uint64) types.Transaction {
		return systemTx(t, nonce, slices.Concat(protocol.LoadExecutionTableSelector[:], []byte{1}))
	}
	user := func(nonce uint64) types.Transaction {
		return types.NewTransaction(nonce, common.Address{0xb}, uint256.NewInt(1), 21_000, uint256.NewInt(1), nil)
	}
	other := systemTx(t, 9, []byte{1, 2, 3, 4})
	txs := []types.Transaction{user(0), load(0), user(1), user(2), other, user(3), load(1), load(2), user(4)}
	require.Equal(t, []common.Hash{txs[2].Hash(), txs[8].Hash()}, CrossChainUserTxs(txs))
}

// TestRefusals: a refused transaction is turned away until the head passes
// its window; a later refusal never shortens it.
func TestRefusals(t *testing.T) {
	r := NewRefusals()
	a, b := common.Hash{0xa}, common.Hash{0xb}
	r.Refuse([]common.Hash{a, b}, 10)
	r.Refuse([]common.Hash{a}, 4)
	require.True(t, r.Refuses(a, 10+RefusedBlocks-1))
	require.False(t, r.Refuses(common.Hash{0xc}, 0))
	require.False(t, r.Refuses(a, 10+RefusedBlocks), "its window closed")
	r.Advance(10 + RefusedBlocks)
	require.False(t, r.Refuses(b, 0), "expired with the head that closed it")
	r.Refuse([]common.Hash{a}, 20)
	require.True(t, r.Refuses(a, 20))
}

// TestRefusalWithdrawn: a withdrawn refusal leaves the window an earlier one
// set and one set since.
func TestRefusalWithdrawn(t *testing.T) {
	r := NewRefusals()
	a, b, c := common.Hash{0xa}, common.Hash{0xb}, common.Hash{0xc}
	r.Refuse([]common.Hash{a}, 10)
	withdraw := r.refuse([]common.Hash{a, b, c}, 20)
	require.True(t, r.Refuses(a, 20+RefusedBlocks-1))
	r.Refuse([]common.Hash{c}, 30)
	withdraw()
	require.Equal(t, map[common.Hash]uint64{a: 10 + RefusedBlocks, c: 30 + RefusedBlocks}, r.until)
}

// TestRefusalsForThePool: Refused answers on the head of the latest Advance.
func TestRefusalsForThePool(t *testing.T) {
	r := NewRefusals()
	a := common.Hash{0xa}
	r.Refuse([]common.Hash{a}, 10)
	require.True(t, r.Refused(a))
	require.False(t, r.Refused(common.Hash{0xb}))
	r.Advance(10 + RefusedBlocks - 1)
	require.True(t, r.Refused(a))
	r.Advance(10 + RefusedBlocks)
	require.False(t, r.Refused(a), "the head closed its window")
}

// TestRefusalsCloseWithTheHead: windows close as the head advances, on a node
// that never builds too.
func TestRefusalsCloseWithTheHead(t *testing.T) {
	r := NewRefusals()
	a, b := common.Hash{0xa}, common.Hash{0xb}
	r.Refuse([]common.Hash{a}, 10)
	r.Refuse([]common.Hash{b}, 20)
	r.Advance(10 + RefusedBlocks)
	require.False(t, r.Refused(a))
	require.True(t, r.Refused(b))
	require.Len(t, r.until, 1, "the closed window is gone")
}

// TestRefusesLeavesTheWindows: a builder's query on a later parent leaves the
// head's answer.
func TestRefusesLeavesTheWindows(t *testing.T) {
	r := NewRefusals()
	a := common.Hash{0xa}
	r.Refuse([]common.Hash{a}, 10)
	require.False(t, r.Refuses(a, 10+RefusedBlocks))
	require.True(t, r.Refused(a))
}
