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
package protocol

import (
	"bytes"
	"math"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/eez/protocol/da"
)

var testSyncCtx = SyncTxContext{ChainID: 1, RollupID: 1, EEZL2: EEZL2Address}

// TestSyncPairsGolden rebuilds the reference client's golden inbound system
// transaction, built there at system nonce 7.
func TestSyncPairsGolden(t *testing.T) {
	s, err := NewInboundSidecar(goldenIncomingCall())
	require.NoError(t, err)
	pairs, err := BuildSyncPairs(nil, []ExecutionEntry{*s}, testSyncCtx, 7)
	require.NoError(t, err)
	require.Equal(t, []SyncPair{{SystemTx: common.FromHex(goldenInboundSystemTx)}}, pairs)
}

func outboundEntry(t *testing.T, value uint64, data []byte) *ExecutionEntry {
	t.Helper()
	e, err := EntryFromAction(&da.Action{
		SourceRollupID: testSyncCtx.RollupID,
		TargetRollupID: MainnetRollupID,
		SourceAddress:  common.HexToAddress("0xee"),
		TargetAddress:  common.HexToAddress("0xdd"),
		Value:          *uint256.NewInt(value),
		Data:           data,
		Success:        true,
		ReturnData:     []byte{0x01},
	}, testSyncCtx.RollupID)
	require.NoError(t, err)
	return e
}

func inboundSidecar(t *testing.T, rollup, value uint64) ExecutionEntry {
	t.Helper()
	c := goldenIncomingCall()
	c.RollupID, c.Value = rollup, new(big.Int).SetUint64(value)
	s, err := NewInboundSidecar(c)
	require.NoError(t, err)
	return *s
}

// TestSyncPairsOrder checks the Sync-block layout [load_i, user_i]…,
// deliver_j… and the system nonce sequence on synthetic entries.
func TestSyncPairsOrder(t *testing.T) {
	outbound := []OutboundSettlement{
		{Entry: outboundEntry(t, 0, []byte{0xa0}), UserTx: []byte{0xf0}},
		{Entry: outboundEntry(t, 5, []byte{0xa1}), UserTx: []byte{0xf1}},
	}
	inbound := []ExecutionEntry{inboundSidecar(t, 1, 0), inboundSidecar(t, 2, 3), inboundSidecar(t, 1, 9)}
	pairs, err := BuildSyncPairs(outbound, inbound, testSyncCtx, 10)
	require.NoError(t, err)
	require.Len(t, pairs, 4)

	for i, o := range outbound {
		tx, err := DecodeSystemTx(pairs[i].SystemTx)
		require.NoError(t, err)
		require.Equal(t, uint64(10+i), tx.Nonce)
		require.True(t, tx.Value.IsZero())
		require.Equal(t, o.UserTx, pairs[i].UserTx)
		c := &o.Entry.L2ToL1Calls[0]
		want, err := BuildOutgoingEntry(&OutgoingCall{c.SourceAddress, testSyncCtx.RollupID, c.TargetAddress, c.Value, c.Data, o.Entry.ReturnData})
		require.NoError(t, err)
		table, err := DecodeLoadExecutionTable(tx.Input)
		require.NoError(t, err)
		require.Len(t, table.Entries, 1)
		require.Equal(t, want.ProxyEntryHash, table.Entries[0].ProxyEntryHash)
		require.Equal(t, want.RollingHash, table.Entries[0].RollingHash)
	}
	for j, want := range []uint64{0, 9} {
		p := pairs[2+j]
		require.Nil(t, p.UserTx)
		tx, err := DecodeSystemTx(p.SystemTx)
		require.NoError(t, err)
		require.Equal(t, uint64(12+j), tx.Nonce)
		require.Equal(t, want, tx.Value.Uint64())
		table, err := DecodeExecuteIncomingCrossChainCall(tx.Input)
		require.NoError(t, err)
		require.Equal(t, 0, table.Entries[0].IncomingCalls[0].Value.Cmp(new(big.Int).SetUint64(want)))
	}

	require.Equal(t, [][]byte{
		pairs[0].SystemTx, {0xf0}, pairs[1].SystemTx, {0xf1}, pairs[2].SystemTx, pairs[3].SystemTx,
	}, SyncBlockTxs(pairs))
}

func TestSyncPairsRejects(t *testing.T) {
	user := []byte{0xf0}
	failed := outboundEntry(t, 0, nil)
	failed.Success = false
	withGas := outboundEntry(t, 0, nil)
	withGas.L2ToL1Calls[0].Gas = 1
	noCall := &ExecutionEntry{Success: true}
	for name, o := range map[string]OutboundSettlement{
		"failed outbound":  {Entry: failed, UserTx: user},
		"outbound gas":     {Entry: withGas, UserTx: user},
		"outbound no call": {Entry: noCall, UserTx: user},
		"no user tx":       {Entry: outboundEntry(t, 0, nil)},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := BuildSyncPairs([]OutboundSettlement{o}, nil, testSyncCtx, 0)
			require.ErrorIs(t, err, ErrEntryShape)
		})
	}

	tampered := inboundSidecar(t, 2, 0)
	tampered.RollingHash[0] ^= 1
	_, err := BuildSyncPairs(nil, []ExecutionEntry{tampered}, testSyncCtx, 0)
	require.ErrorIs(t, err, ErrEntryShape, "foreign sidecars are validated too")

	_, err = BuildSyncPairs(nil, []ExecutionEntry{inboundSidecar(t, 1, 0)}, testSyncCtx, math.MaxUint64)
	require.ErrorIs(t, err, errNonceOverflow)
}

// TestRollup0NativeVectors checks the reference client's Rollup0 vectors:
// the SOURCE_ENTRY_V1 hash of (1, 0x99…99, 7), and the envelope of a
// type-0x45 call to EEZL2 and its hash.
func TestRollup0NativeVectors(t *testing.T) {
	require.Equal(t, common.HexToHash("0x67fb5da1784078579c726c542563b4577c50fb90652c54566d49b9f170784d37"),
		SourceHash(1, common.BytesToHash(bytes.Repeat([]byte{0x99}, 32)), 7))
	tx := NativeTx{ChainID: 1, SourceHash: common.BytesToHash(bytes.Repeat([]byte{0x11}, 32)), GasLimit: NativeTxGasCap, To: EEZL2Address, Input: []byte{1, 2, 3, 4}}
	enc, err := tx.MarshalBinary()
	require.NoError(t, err)
	want := common.FromHex("45f84201a011111111111111111111111111111111111111111111111111111111111111118401000000944200000000000000000000000000000000000007808401020304")
	require.Equal(t, want, enc)
	hash, err := tx.Hash()
	require.NoError(t, err)
	require.Equal(t, crypto.Keccak256Hash(want), hash)
	enc[45] ^= 1
	_, err = DecodeNativeTx(enc)
	require.ErrorIs(t, err, ErrNativeTx, "another target")
}

// TestNativeLowering: a load and a delivery make the calls of their type-0x76
// lowering, under the source hash of their group and the gas cap; a load
// carries no value. Another rollup's delivery is validated and has no
// transaction.
func TestNativeLowering(t *testing.T) {
	parent := common.Hash{0x99}
	o := OutboundSettlement{Entry: outboundEntry(t, 5, []byte{0xa1}), UserTx: []byte{0xf1}}
	in := inboundSidecar(t, 1, 9)
	legacy, err := BuildSyncPairs([]OutboundSettlement{o}, []ExecutionEntry{in}, testSyncCtx, 0)
	require.NoError(t, err)
	call := func(enc []byte) []byte {
		tx, err := DecodeSystemTx(enc)
		require.NoError(t, err)
		return tx.Input
	}

	load, err := NativeLoad([]ExecutionEntry{*o.Entry}, o.UserTx, testSyncCtx, parent, 4)
	require.NoError(t, err)
	tx, err := DecodeNativeTx(load)
	require.NoError(t, err)
	require.Equal(t, NativeTx{ChainID: 1, SourceHash: SourceHash(1, parent, 4), GasLimit: NativeTxGasCap, To: EEZL2Address, Input: call(legacy[0].SystemTx)}, *tx)

	delivery, err := NativeDelivery(&in, testSyncCtx, parent, 6)
	require.NoError(t, err)
	tx, err = DecodeNativeTx(delivery)
	require.NoError(t, err)
	require.Equal(t, NativeTx{ChainID: 1, SourceHash: SourceHash(1, parent, 6), GasLimit: NativeTxGasCap, To: EEZL2Address, Value: *uint256.NewInt(9), Input: call(legacy[1].SystemTx)}, *tx)

	foreign := inboundSidecar(t, 2, 3)
	none, err := NativeDelivery(&foreign, testSyncCtx, parent, 7)
	require.NoError(t, err)
	require.Nil(t, none)
	foreign.RollingHash[0] ^= 1
	_, err = NativeDelivery(&foreign, testSyncCtx, parent, 7)
	require.ErrorIs(t, err, ErrEntryShape)
	failed := outboundEntry(t, 0, nil)
	failed.Success = false
	_, err = NativeLoad([]ExecutionEntry{*failed}, []byte{0xf0}, testSyncCtx, parent, 0)
	require.ErrorIs(t, err, ErrEntryShape)
	_, err = NativeLoad(nil, []byte{0xf0}, testSyncCtx, parent, 0)
	require.ErrorIs(t, err, ErrEntryShape, "no call")
	_, err = NativeLoad([]ExecutionEntry{*o.Entry}, nil, testSyncCtx, parent, 0)
	require.ErrorIs(t, err, ErrEntryShape, "no user transaction")

	// Sibling calls load in one table, a row each in order.
	second := outboundEntry(t, 0, []byte{0xa2})
	group, err := NativeLoad([]ExecutionEntry{*o.Entry, *second}, o.UserTx, testSyncCtx, parent, 4)
	require.NoError(t, err)
	tx, err = DecodeNativeTx(group)
	require.NoError(t, err)
	table, err := DecodeLoadExecutionTable(tx.Input)
	require.NoError(t, err)
	single, err := DecodeLoadExecutionTable(call(legacy[0].SystemTx))
	require.NoError(t, err)
	require.Len(t, table.Entries, 2)
	require.Equal(t, single.Entries[0], table.Entries[0])
	require.True(t, tx.Value.IsZero())
}
