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
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/eez/protocol/da"
)

var testSyncCtx = SyncTxContext{ChainID: 1, RollupID: 1, EEZL2: EEZL2Address}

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

// TestNativeDeliveryGolden: a delivery makes the call of the reference
// client's golden inbound system transaction, of type 0x76, under the source
// hash of its group and the gas cap.
func TestNativeDeliveryGolden(t *testing.T) {
	golden, err := DecodeSystemTx(common.FromHex(goldenInboundSystemTx))
	require.NoError(t, err)
	s, err := NewInboundSidecar(goldenIncomingCall())
	require.NoError(t, err)
	parent := common.Hash{0x99}
	enc, err := NativeDelivery(s, testSyncCtx, parent, 6)
	require.NoError(t, err)
	tx, err := DecodeNativeTx(enc)
	require.NoError(t, err)
	require.Equal(t, NativeTx{ChainID: 1, SourceHash: SourceHash(1, parent, 6), GasLimit: NativeTxGasCap, To: EEZL2Address, Value: golden.Value, Input: golden.Input}, *tx)
}

// TestNativeLowering: a load makes the call of its EEZL2 entry, one row per
// sibling call in order, without value, under the source hash of its group
// and the gas cap. Another rollup's delivery is validated and has no
// transaction; malformed entries are refused.
func TestNativeLowering(t *testing.T) {
	parent := common.Hash{0x99}
	first, second := outboundEntry(t, 5, []byte{0xa1}), outboundEntry(t, 0, []byte{0xa2})
	row := func(e *ExecutionEntry) L2ExecutionEntry {
		c := &e.L2ToL1Calls[0]
		l2, err := BuildOutgoingEntry(&OutgoingCall{c.SourceAddress, testSyncCtx.RollupID, c.TargetAddress, c.Value, c.Data, e.ReturnData})
		require.NoError(t, err)
		return *l2
	}
	input, err := EncodeLoadExecutionTable(&L2ExecutionTable{Entries: []L2ExecutionEntry{row(first), row(second)}})
	require.NoError(t, err)
	load, err := NativeLoad([]ExecutionEntry{*first, *second}, []byte{0xf1}, testSyncCtx, parent, 4)
	require.NoError(t, err)
	tx, err := DecodeNativeTx(load)
	require.NoError(t, err)
	require.Equal(t, NativeTx{ChainID: 1, SourceHash: SourceHash(1, parent, 4), GasLimit: NativeTxGasCap, To: EEZL2Address, Input: input}, *tx)

	foreign := inboundSidecar(t, 2, 3)
	none, err := NativeDelivery(&foreign, testSyncCtx, parent, 7)
	require.NoError(t, err)
	require.Nil(t, none)
	foreign.RollingHash[0] ^= 1
	_, err = NativeDelivery(&foreign, testSyncCtx, parent, 7)
	require.ErrorIs(t, err, ErrEntryShape, "foreign sidecars are validated too")

	failed := outboundEntry(t, 0, nil)
	failed.Success = false
	withGas := outboundEntry(t, 0, nil)
	withGas.L2ToL1Calls[0].Gas = 1
	for name, c := range map[string]struct {
		group []ExecutionEntry
		user  []byte
	}{
		"failed outbound":  {[]ExecutionEntry{*failed}, []byte{0xf0}},
		"outbound gas":     {[]ExecutionEntry{*withGas}, []byte{0xf0}},
		"outbound no call": {[]ExecutionEntry{{Success: true}}, []byte{0xf0}},
		"no call":          {nil, []byte{0xf0}},
		"no user tx":       {[]ExecutionEntry{*first}, nil},
	} {
		_, err := NativeLoad(c.group, c.user, testSyncCtx, parent, 0)
		require.ErrorIs(t, err, ErrEntryShape, name)
	}
}
