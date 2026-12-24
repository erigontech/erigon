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

package stagedsync

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
)

const arrivalWriter, arrivalReader = 1, 3

var arrivalAddr = accounts.InternAddress(common.HexToAddress("0x0a"))

func newArrivalExecutor(t *testing.T) (*blockExecutor, *exec.TxResult) {
	vm := state.NewVersionMap(nil)
	vm.WriteBalance(arrivalAddr, state.Version{TxIndex: arrivalWriter}, *uint256.NewInt(1), true)

	var rs state.ReadSet
	rs.SetBalance(arrivalAddr, state.VersionedRead[uint256.Int]{
		ReadHeader: state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: arrivalWriter}},
		Val:        *uint256.NewInt(1),
	})
	be := &blockExecutor{
		blockState: &state.BlockState{VersionMap: vm},
		slots:      make([]taskSlot, arrivalReader+2),
		tasks:      []*exec.TxTask{{BlockContext: &exec.BlockContext{}, TxIndex: -1, Index: 0}},
	}
	be.recordReads(state.Version{TxIndex: arrivalReader}, &rs)
	tv := &exec.TxTask{BlockContext: &exec.BlockContext{}, Index: arrivalReader + 1, TxIndex: arrivalReader}
	res := &exec.TxResult{TxIn: &rs}
	valid, _, _ := be.selfLoopEvaluate(tv, res)
	require.True(t, valid)
	return be, res
}

func writeBalanceBelowReader(vm *state.VersionMap) {
	ws := &state.WriteSet{}
	ws.SetBalance(arrivalAddr, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: arrivalAddr, Version: state.Version{TxIndex: arrivalReader - 1}, Path: state.BalancePath},
		Val:         *uint256.NewInt(2),
	})
	vm.FlushWrites(ws, true)
}

// A stale read must not commit on arrival, with or without asserts.
func TestArrivalValidRejectsStaleRead(t *testing.T) {
	prev := dbg.AssertEnabled
	dbg.AssertEnabled = false
	t.Cleanup(func() { dbg.AssertEnabled = prev })
	be, _ := newArrivalExecutor(t)
	writeBalanceBelowReader(be.blockState.VersionMap)
	require.False(t, be.validateNow(arrivalReader))
}

func TestValidateWithBlockerNamesHighestStaleWriter(t *testing.T) {
	const reader = 5
	addrs := []accounts.Address{
		accounts.InternAddress(common.HexToAddress("0x0a")),
		accounts.InternAddress(common.HexToAddress("0x0b")),
	}
	// Version{TxIndex: n} belongs to task n+1, because task 0 is the block-init system tx.
	type read struct{ recorded, current state.Version }
	for name, tc := range map[string]struct {
		reads    []read
		estimate bool
		valid    bool
		blocker  int
	}{
		"clean reads": {
			reads: []read{{state.Version{TxIndex: 1}, state.Version{TxIndex: 1}}},
			valid: true, blocker: reader,
		},
		"highest of several stale writers": {
			reads: []read{
				{state.Version{TxIndex: 0}, state.Version{TxIndex: 3}},
				{state.Version{TxIndex: 0}, state.Version{TxIndex: 1}},
			},
			blocker: 4,
		},
		"dropped balance write above its replacement re-runs after tx-1": {
			reads:   []read{{state.Version{TxIndex: 2}, state.Version{TxIndex: 0}}},
			blocker: reader,
		},
		"same writer, new incarnation": {
			reads:   []read{{state.Version{TxIndex: 1}, state.Version{TxIndex: 1, Incarnation: 1}}},
			blocker: reader,
		},
		"in-flight estimate": {
			reads:    []read{{state.Version{TxIndex: 0}, state.Version{TxIndex: 2}}},
			estimate: true,
			blocker:  3,
		},
		"same writer, back to an estimate": {
			reads:    []read{{state.Version{TxIndex: 1}, state.Version{TxIndex: 1}}},
			estimate: true,
			blocker:  2,
		},
	} {
		t.Run(name, func(t *testing.T) {
			vm := state.NewVersionMap(nil)
			var rs state.ReadSet
			for i, r := range tc.reads {
				vm.WriteBalance(addrs[i], r.current, *uint256.NewInt(2), !tc.estimate)
				rs.SetBalance(addrs[i], state.VersionedRead[uint256.Int]{
					ReadHeader: state.ReadHeader{Source: state.MapRead, Version: r.recorded},
					Val:        *uint256.NewInt(1),
				})
			}
			be := &blockExecutor{
				blockState: &state.BlockState{VersionMap: vm},
				slots:      make([]taskSlot, reader+2),
				tasks:      []*exec.TxTask{{BlockContext: &exec.BlockContext{}, TxIndex: -1, Index: 0}},
			}
			be.recordReads(state.Version{TxIndex: reader}, &rs)

			valid, blocker := be.validateWithBlocker(reader)
			require.Equal(t, tc.valid, valid)
			require.Equal(t, tc.blocker, blocker)
		})
	}
}
