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

package scid

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

func forkGenesis(t *testing.T, from *ForkRef) *Genesis {
	t.Helper()
	cur, err := crypto.GenerateKey()
	require.NoError(t, err)
	next, err := crypto.GenerateKey()
	require.NoError(t, err)
	g, err := NewChainGenesis(GenesisParams{
		Chain: ChainRef{
			Name:        "rollup",
			GenesisHash: common.HexToHash("0xf0f0"),
			ForkedFrom:  from,
		},
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&cur.PublicKey)},
		NextKeyHashes: [][]byte{KeyHash(crypto.CompressPubkey(&next.PublicKey))},
		Time:          time.Unix(1700000000, 0).UTC(),
	})
	require.NoError(t, err)
	return g
}

// A block is a view over transactions, and chains package transactions into
// blocks differently. The edge that joins a child to its parent is therefore
// the transaction it was confirmed in, which survives that difference.
func TestForkRef_CarriesTheConfirmingTransaction(t *testing.T) {
	want := &ForkRef{
		SCID:       "parentScid",
		AtBlock:    900,
		AtTxNum:    123456,
		TxHash:     common.HexToHash("0xdeadbeef"),
		ParentHash: common.HexToHash("0xabcd"),
	}
	g := forkGenesis(t, want)
	require.Equal(t, want, g.ChainRef().ForkedFrom)
}

// Two children confirmed in the same block are different children. Their
// identities must differ, which they cannot if the edge only names a block.
func TestForkRef_SameBlockDifferentTransactionIsADifferentIdentity(t *testing.T) {
	a := forkGenesis(t, &ForkRef{
		SCID: "p", AtBlock: 900, AtTxNum: 10,
		TxHash: common.HexToHash("0xaa"), ParentHash: common.HexToHash("0xabcd"),
	})
	b := forkGenesis(t, &ForkRef{
		SCID: "p", AtBlock: 900, AtTxNum: 11,
		TxHash: common.HexToHash("0xbb"), ParentHash: common.HexToHash("0xabcd"),
	})
	require.NotEqual(t, a.SCID, b.SCID)
}

// A document written before the edge named a transaction still reads back,
// with the transaction coordinates absent rather than wrong.
func TestForkRef_BlockOnlyEdgeStillReads(t *testing.T) {
	g := forkGenesis(t, &ForkRef{
		SCID: "p", AtBlock: 900,
		ParentHash: common.HexToHash("0xabcd"),
	})
	got := g.ChainRef().ForkedFrom
	require.NotNil(t, got)
	require.Equal(t, uint64(900), got.AtBlock)
	require.Zero(t, got.AtTxNum)
	require.Equal(t, common.Hash{}, got.TxHash)
}

// The edge round-trips through the bytes the document travels as, because
// that is how every consumer receives it.
func TestForkRef_SurvivesTheWire(t *testing.T) {
	want := &ForkRef{
		SCID: "p", AtBlock: 900, AtTxNum: 123456,
		TxHash: common.HexToHash("0xdeadbeef"), ParentHash: common.HexToHash("0xabcd"),
	}
	g := forkGenesis(t, want)

	raw, err := MarshalLog([]map[string]any{g.Doc})
	require.NoError(t, err)
	entries, err := ParseLog(raw)
	require.NoError(t, err)
	_, err = VerifyLog(entries)
	require.NoError(t, err)
	require.Equal(t, want, ChainRefOf(entries[0]).ForkedFrom)
}
