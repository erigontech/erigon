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

package shutter_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/abi"
	"github.com/erigontech/erigon/execution/abi/bind"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/rpc/contracts"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/txnprovider/shutter"
	shuttercontracts "github.com/erigontech/erigon/txnprovider/shutter/internal/contracts"
	"github.com/erigontech/erigon/txnprovider/shutter/internal/testhelpers"
	"github.com/erigontech/erigon/txnprovider/shutter/shuttercfg"
)

func TestEonTrackerRecoversBeforeManagerDeployment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracker, handle, notify := startEonTracker(t, context.Canceled, func(handle *PoolTestHandle) {
			handle.config.ReorgDepthAwareness = 5
		})
		initial, err := testhelpers.MockEonKeyGeneration(0, 1, 2, 1)
		require.NoError(t, err)
		handle.SimulateInitialEonRead(t, initial)
		notify(&remoteproto.StateChange{BlockHeight: 100})
		eon, ok := tracker.CurrentEon()
		require.True(t, ok)
		require.Equal(t, initial.Eon(), eon)

		manager := common.HexToAddress(handle.config.KeyperSetManagerContractAddress)
		handle.SimulateCallResult(manager, nil)
		handle.contractBackend.EXPECT().CodeAt(gomock.Any(), manager, uint256.NewInt(0)).Return(nil, nil)
		notify(&remoteproto.StateChange{})
		_, ok = tracker.CurrentEon()
		require.False(t, ok, "a reset before deployment must clear the current eon")
		_, ok = tracker.RecentEon(initial.EonIndex)
		require.False(t, ok, "eons from the old deployment must not remain cached")

		redeployed, err := testhelpers.MockEonKeyGeneration(0, 1, 2, 2)
		require.NoError(t, err)
		handle.SimulateInitialEonRead(t, redeployed)
		notify(&remoteproto.StateChange{BlockHeight: 2})
		eon, ok = tracker.CurrentEon()
		require.True(t, ok)
		require.Equal(t, redeployed.Eon(), eon)

		next, err := testhelpers.MockEonKeyGeneration(1, 1, 2, 3)
		require.NoError(t, err)
		handle.SimulateNewEonRead(t, next)
		notify(&remoteproto.StateChange{BlockHeight: 10})
		handle.SimulateCachedEonRead(t, next)
		notify(&remoteproto.StateChange{BlockHeight: 16})
		_, ok = tracker.RecentEon(redeployed.EonIndex)
		require.False(t, ok, "cleanup must resume without reaching the height of the old deployment")
		_, ok = tracker.RecentEon(next.EonIndex)
		require.True(t, ok)
	})
}

func TestEonTrackerRecoversBeforeFirstKeyperSetActivation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracker, handle, notify := startEonTracker(t, context.Canceled, nil)
		const activationBlock = 10
		initial, err := testhelpers.MockEonKeyGeneration(0, 1, 2, activationBlock)
		require.NoError(t, err)
		handle.SimulateInitialEonRead(t, initial)
		notify(&remoteproto.StateChange{BlockHeight: activationBlock})
		eon, ok := tracker.CurrentEon()
		require.True(t, ok)
		require.Equal(t, initial.Eon(), eon)

		simulateFirstKeyperSet(t, handle, activationBlock)
		notify(&remoteproto.StateChange{BlockHeight: activationBlock - 1, Direction: remoteproto.Direction_UNWIND})
		_, ok = tracker.CurrentEon()
		require.False(t, ok, "the first keyper set is no longer active")
		_, ok = tracker.RecentEon(initial.EonIndex)
		require.False(t, ok, "the old eon must not remain cached")

		replacement, err := testhelpers.MockEonKeyGeneration(0, 1, 2, activationBlock)
		require.NoError(t, err)
		handle.SimulateInitialEonRead(t, replacement)
		notify(&remoteproto.StateChange{BlockHeight: activationBlock})
		eon, ok = tracker.CurrentEon()
		require.True(t, ok)
		require.Equal(t, replacement.Eon(), eon)
	})
}

func TestEonTrackerRecoversFromNoActiveKeyperSetRevert(t *testing.T) {
	unwind := &remoteproto.StateChange{BlockHeight: 9, Direction: remoteproto.Direction_UNWIND}
	for _, tc := range []struct {
		name            string
		activationBlock uint64
		changes         []*remoteproto.StateChange
	}{
		{"unwind removes first registration with earlier activation block", 5, []*remoteproto.StateChange{unwind}},
		{"replacement head has no active set", 10, []*remoteproto.StateChange{unwind, {BlockHeight: 11}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				head := tc.changes[len(tc.changes)-1].BlockHeight
				tracker, handle, notify := startEonTracker(t, context.Canceled, func(handle *PoolTestHandle) {
					expectIndexCall(t, handle, head).Return(nil, newKeyperSetRevert(noActiveKeyperSetSelector(t)))
				})
				initial, err := testhelpers.MockEonKeyGeneration(0, 1, 2, tc.activationBlock)
				require.NoError(t, err)
				handle.SimulateInitialEonRead(t, initial)
				notify(&remoteproto.StateChange{BlockHeight: 10})
				eon, ok := tracker.CurrentEon()
				require.True(t, ok)
				require.Equal(t, initial.Eon(), eon)

				notify(tc.changes...)
				_, ok = tracker.CurrentEon()
				require.False(t, ok, "the first keyper set is no longer active")
				_, ok = tracker.RecentEon(initial.EonIndex)
				require.False(t, ok, "the old eon must not remain cached")

				replacement, err := testhelpers.MockEonKeyGeneration(0, 1, 2, 12)
				require.NoError(t, err)
				handle.SimulateInitialEonRead(t, replacement)
				notify(&remoteproto.StateChange{BlockHeight: 12})
				eon, ok = tracker.CurrentEon()
				require.True(t, ok)
				require.Equal(t, replacement.Eon(), eon)
			})
		})
	}
}

func TestEonTrackerKeyperSetIndexRevertRemainsFatal(t *testing.T) {
	stringType, err := abi.NewType("string", "", nil)
	require.NoError(t, err)
	errorMessage, err := (abi.Arguments{{Type: stringType}}).Pack("unexpected keyper set error")
	require.NoError(t, err)

	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"trailing data", append(noActiveKeyperSetSelector(t), 0)},
		{"Error(string)", append(common.FromHex("0x08c379a0"), errorMessage...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				revertErr := newKeyperSetRevert(tc.data)
				tracker, handle, notify := startEonTracker(t, revertErr, func(handle *PoolTestHandle) {
					expectIndexCall(t, handle, 9).Return(nil, revertErr)
				})
				initial, err := testhelpers.MockEonKeyGeneration(0, 1, 2, 5)
				require.NoError(t, err)
				handle.SimulateInitialEonRead(t, initial)
				notify(&remoteproto.StateChange{BlockHeight: 10})
				_, ok := tracker.CurrentEon()
				require.True(t, ok)

				notify(&remoteproto.StateChange{BlockHeight: 9, Direction: remoteproto.Direction_UNWIND})
			})
		})
	}
}

func TestEonTrackerReloadsKeysAfterReorgAcrossActivations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracker, handle, notify := startEonTracker(t, context.Canceled, nil)
		older, err := testhelpers.MockEonKeyGeneration(0, 1, 2, 5)
		require.NoError(t, err)
		earlier, err := testhelpers.MockEonKeyGeneration(1, 1, 2, 10)
		require.NoError(t, err)
		initial, err := testhelpers.MockEonKeyGeneration(2, 1, 2, 20)
		require.NoError(t, err)

		handle.SimulateInitialEonRead(t, older)
		notify(&remoteproto.StateChange{BlockHeight: 5})
		handle.SimulateNewEonRead(t, earlier)
		notify(&remoteproto.StateChange{BlockHeight: 10})
		handle.SimulateNewEonRead(t, initial)
		notify(&remoteproto.StateChange{BlockHeight: 20})
		eon, ok := tracker.CurrentEon()
		require.True(t, ok)
		require.Equal(t, initial.Eon(), eon)
		_, ok = tracker.RecentEon(older.EonIndex)
		require.True(t, ok)

		handle.SimulateCachedEonRead(t, earlier)
		notify(&remoteproto.StateChange{BlockHeight: 19, Direction: remoteproto.Direction_UNWIND})

		eon, ok = tracker.CurrentEon()
		require.True(t, ok)
		require.Equal(t, earlier.Eon(), eon)
		preserved, ok := tracker.RecentEon(older.EonIndex)
		require.True(t, ok, "the older key still exists on the canonical chain")
		require.Equal(t, older.Eon(), preserved)
		_, ok = tracker.RecentEon(initial.EonIndex)
		require.False(t, ok, "the rolled-back active eon must be reloaded")

		replacement, err := testhelpers.MockEonKeyGeneration(2, 1, 2, 20)
		require.NoError(t, err)
		handle.SimulateNewEonRead(t, replacement)
		notify(&remoteproto.StateChange{BlockHeight: 20})
		eon, ok = tracker.CurrentEon()
		require.True(t, ok)
		require.Equal(t, replacement.Eon(), eon)

		future := replacement.Eon()
		future.Index, future.ActivationBlock = 3, 30
		added := keyperSetManagerABI(t).Events["KeyperSetAdded"]
		data, err := added.Inputs.NonIndexed().Pack(future.ActivationBlock, common.Address{}, future.Members, future.Threshold, uint64(future.Index))
		require.NoError(t, err)
		broadcastABI, err := abi.JSON(strings.NewReader(shuttercontracts.KeyBroadcastContractABI))
		require.NoError(t, err)
		keyResult, err := broadcastABI.Methods["getEonKey"].Outputs.PackValues([]any{future.Key})
		require.NoError(t, err)
		handle.SimulateCallResult(common.HexToAddress(handle.config.KeyBroadcastContractAddress), keyResult)
		require.NoError(t, handle.SimulateLogEvents(t.Context(), []types.Log{{
			Address:     common.HexToAddress(handle.config.KeyperSetManagerContractAddress),
			BlockNumber: 8,
			Topics:      []common.Hash{added.ID},
			Data:        data,
		}}))
		synctest.Wait()

		handle.SimulateCachedEonRead(t, older)
		notify(&remoteproto.StateChange{BlockHeight: 9, Direction: remoteproto.Direction_UNWIND})
		eon, ok = tracker.CurrentEon()
		require.True(t, ok)
		require.Equal(t, older.Eon(), eon)
		preserved, ok = tracker.RecentEon(future.Index)
		require.True(t, ok)
		require.Equal(t, future, preserved)

		replacementEarlier, err := testhelpers.MockEonKeyGeneration(1, 1, 2, 10)
		require.NoError(t, err)
		handle.SimulateNewEonRead(t, replacementEarlier)
		notify(&remoteproto.StateChange{BlockHeight: 10})
		eon, ok = tracker.CurrentEon()
		require.True(t, ok)
		require.Equal(t, replacementEarlier.Eon(), eon)
	})
}

func TestEonTrackerReorgIntoEonWithoutKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracker, handle, notify := startEonTracker(t, context.Canceled, nil)
		older, err := testhelpers.MockEonKeyGeneration(0, 1, 2, 5)
		require.NoError(t, err)
		earlier, err := testhelpers.MockEonKeyGeneration(1, 1, 2, 10)
		require.NoError(t, err)
		// eon 2 is active from block 20, but its key is never broadcast
		initial, err := testhelpers.MockEonKeyGeneration(3, 1, 2, 30)
		require.NoError(t, err)

		handle.SimulateInitialEonRead(t, older)
		notify(&remoteproto.StateChange{BlockHeight: 5})
		handle.SimulateNewEonRead(t, earlier)
		notify(&remoteproto.StateChange{BlockHeight: 10})
		handle.SimulateNewEonRead(t, initial)
		notify(&remoteproto.StateChange{BlockHeight: 30})

		simulateEonReadWithoutKey(t, handle, 2)
		notify(&remoteproto.StateChange{BlockHeight: 29, Direction: remoteproto.Direction_UNWIND})
		eon, ok := tracker.CurrentEon()
		require.True(t, ok, "the last eon with a key must stay current")
		require.Equal(t, earlier.Eon(), eon)

		handle.SimulateCachedEonRead(t, older)
		notify(&remoteproto.StateChange{BlockHeight: 8, Direction: remoteproto.Direction_UNWIND})
		eon, ok = tracker.CurrentEon()
		require.True(t, ok)
		require.Equal(t, older.Eon(), eon)
		_, ok = tracker.RecentEon(earlier.EonIndex)
		require.False(t, ok, "the second unwind must drop the rolled-back eon")
	})
}

func startEonTracker(t *testing.T, wantErr error, prepare func(*PoolTestHandle)) (*shutter.KsmEonTracker, *PoolTestHandle, func(...*remoteproto.StateChange)) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	logger := log.New()
	handle := &PoolTestHandle{
		config:          shuttercfg.ConfigByChainName(networkname.Chiado),
		contractBackend: NewMockContractBackend(gomock.NewController(t), logger),
	}
	if prepare != nil {
		prepare(handle)
	}
	handle.contractBackend.PrepareMocks()
	batches := make(chan *remoteproto.StateChangeBatch)
	listener := shutter.NewBlockListener(logger, testhelpers.NewStateChangesClientMock(ctx, batches))
	tracker := shutter.NewKsmEonTracker(logger, handle.config, listener, handle.contractBackend)
	eg, runCtx := errgroup.WithContext(ctx)
	eg.Go(func() error { return listener.Run(runCtx) })
	eg.Go(func() error { return tracker.Run(runCtx) })
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, eg.Wait(), wantErr)
	})
	synctest.Wait()
	return tracker, handle, func(changes ...*remoteproto.StateChange) {
		batches <- &remoteproto.StateChangeBatch{ChangeBatch: changes}
		synctest.Wait()
	}
}

func newKeyperSetRevert(data []byte) error {
	return ethapi.NewRevertError(&evmtypes.ExecutionResult{Reverted: true, ReturnData: data})
}

func keyperSetManagerABI(t *testing.T) abi.ABI {
	t.Helper()
	managerABI, err := abi.JSON(strings.NewReader(shuttercontracts.KeyperSetManagerABI))
	require.NoError(t, err)
	return managerABI
}

func noActiveKeyperSetSelector(t *testing.T) []byte {
	t.Helper()
	noActiveSet, ok := keyperSetManagerABI(t).Errors["NoActiveKeyperSet"]
	require.True(t, ok)
	return noActiveSet.ID[:4:4]
}

func simulateFirstKeyperSet(t *testing.T, handle *PoolTestHandle, activationBlock uint64) {
	t.Helper()
	manager := common.HexToAddress(handle.config.KeyperSetManagerContractAddress)
	managerABI := keyperSetManagerABI(t)
	countResult, err := managerABI.Methods["getNumKeyperSets"].Outputs.PackValues([]any{uint64(1)})
	require.NoError(t, err)
	activationResult, err := managerABI.Methods["getKeyperSetActivationBlock"].Outputs.PackValues([]any{activationBlock})
	require.NoError(t, err)
	handle.SimulateCallResult(manager, countResult)
	handle.SimulateCallResult(manager, activationResult)
}

func simulateEonReadWithoutKey(t *testing.T, handle *PoolTestHandle, index uint64) {
	t.Helper()
	pack := func(contractABI, method string, value any) []byte {
		parsed, err := abi.JSON(strings.NewReader(contractABI))
		require.NoError(t, err)
		res, err := parsed.Methods[method].Outputs.PackValues([]any{value})
		require.NoError(t, err)
		return res
	}
	manager := common.HexToAddress(handle.config.KeyperSetManagerContractAddress)
	keyperSet := common.HexToAddress("0x0000000000000000000000000000000000005555")
	handle.SimulateCallResult(manager, pack(shuttercontracts.KeyperSetManagerABI, "getKeyperSetIndexByBlock", index))
	handle.SimulateCallResult(manager, pack(shuttercontracts.KeyperSetManagerABI, "getKeyperSetAddress", keyperSet))
	handle.SimulateCallResult(keyperSet, pack(shuttercontracts.KeyperSetABI, "getThreshold", uint64(1)))
	handle.SimulateCallResult(keyperSet, pack(shuttercontracts.KeyperSetABI, "getMembers", []common.Address{}))
	handle.SimulateCallResult(common.HexToAddress(handle.config.KeyBroadcastContractAddress), pack(shuttercontracts.KeyBroadcastContractABI, "getEonKey", []byte{}))
}

func expectIndexCall(t *testing.T, handle *PoolTestHandle, block uint64) *contracts.MockBackendCallContractCall {
	t.Helper()
	manager := common.HexToAddress(handle.config.KeyperSetManagerContractAddress)
	managerABI := keyperSetManagerABI(t)
	input, err := managerABI.Pack("getKeyperSetIndexByBlock", block)
	require.NoError(t, err)
	return handle.contractBackend.EXPECT().CallContract(gomock.Any(), gomock.Cond(func(msg bind.CallMsg) bool {
		return msg.To != nil && *msg.To == manager && bytes.Equal(msg.Data, input)
	}), uint256.NewInt(block))
}
