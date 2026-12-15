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

package stages

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	network2 "github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

func answerWith(status execution_client.PayloadStatus, err error) func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
	return func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		return status, err
	}
}

func requireNoAnchorVerdict(t *testing.T, store *forkchoice.ForkChoiceStore, root common.Hash) {
	t.Helper()
	require.False(t, store.HasEnvelope(root))
	_, found := store.GetRecentExecutionPayloadStatusByRoot(root)
	require.False(t, found, "no engine verdict must record no status")
	require.False(t, store.IsEnvelopeRejected(root))
}

func TestEnsureAnchorEnvelopeWaitsForEngineVerdict(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer func(ctx context.Context, cancel context.CancelFunc) func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error)
	}{
		{name: "transport error", answer: func(context.Context, context.CancelFunc) func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
			return answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))
		}},
		{name: "no status and no error", answer: func(context.Context, context.CancelFunc) func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
			return answerWith(execution_client.PayloadStatusNone, nil)
		}},
		{name: "error with a status", answer: func(context.Context, context.CancelFunc) func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
			return answerWith(execution_client.PayloadStatusNotValidated, errors.New("engine failed"))
		}},
		{name: "interrupted", answer: func(ctx context.Context, cancel context.CancelFunc) func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
			return func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
				cancel()
				return execution_client.PayloadStatusNone, ctx.Err()
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := newAnchorGateFixture(t)
			f.cfg.caplinConfig.DisabledCheckpointSync = true
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			engine.newPayloadFn = tc.answer(ctx, cancel)
			anchorRoot := store.AnchorRoot()

			require.Error(t, ensureAnchorEnvelopeOnce(ctx, f.cfg, nil))

			require.Equal(t, 1, engine.newPayloadCalls)
			requireNoAnchorVerdict(t, store, anchorRoot)
			require.False(t, store.IsPayloadVerified(anchorRoot))
			require.Equal(t, 1, f.sentinel.calls)
		})
	}
}

func TestEnsureAnchorEnvelopeStoresAfterLaterVerdict(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status execution_client.PayloadStatus
	}{
		{name: "valid", status: execution_client.PayloadStatusValidated},
		{name: "syncing or accepted", status: execution_client.PayloadStatusNotValidated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := newAnchorGateFixture(t)
			f.cfg.caplinConfig.DisabledCheckpointSync = true
			anchorRoot := store.AnchorRoot()
			engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))
			require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil))
			requireNoAnchorVerdict(t, store, anchorRoot)

			engine.newPayloadFn = answerWith(tc.status, nil)
			require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil))

			require.True(t, store.HasEnvelope(anchorRoot))
			status, found := store.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
			require.True(t, found)
			require.EqualValues(t, tc.status, status)
			require.Equal(t, 2, engine.newPayloadCalls)
			require.Equal(t, 1, f.sentinel.calls, "the held envelope must not be downloaded again")

			require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil))
			require.Equal(t, 1, f.sentinel.calls)
		})
	}
}

func TestEnsureAnchorEnvelopeKeepsHeldEnvelopeWhenStoreFails(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	f.cfg.caplinConfig.DisabledCheckpointSync = true
	anchorRoot := store.AnchorRoot()
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	storeErr := errors.New("disk full")
	f.graph.dumpErr = storeErr

	require.ErrorIs(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil), storeErr)
	requireNoAnchorVerdict(t, store, anchorRoot)

	f.graph.dumpErr = nil
	require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil))
	require.True(t, store.IsPayloadVerified(anchorRoot))
	require.Equal(t, 1, f.sentinel.calls, "the held envelope must not be downloaded again")
}

func TestEnsureAnchorEnvelopeDoesNotStoreInvalidPayload(t *testing.T) {
	for _, tc := range []struct {
		name           string
		err            error
		rejectEnvelope bool
	}{
		{name: "invalid envelope", err: execution_client.ErrInvalidEnvelope, rejectEnvelope: true},
		{name: "invalid payload", err: errors.New("engine says invalid")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := newAnchorGateFixture(t)
			f.cfg.caplinConfig.DisabledCheckpointSync = true
			anchorRoot := store.AnchorRoot()
			engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))
			require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil))

			engine.newPayloadFn = answerWith(execution_client.PayloadStatusInvalidated, tc.err)
			require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil))

			require.False(t, store.HasEnvelope(anchorRoot))
			require.Equal(t, tc.rejectEnvelope, store.IsEnvelopeRejected(anchorRoot))
			if !tc.rejectEnvelope {
				status, found := store.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
				require.True(t, found)
				require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
			}
			calls := engine.newPayloadCalls

			require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil))
			require.Equal(t, calls, engine.newPayloadCalls)
			require.Equal(t, 1, f.sentinel.calls)
		})
	}
}

func TestRetryUnverifiedAnchorPayloadResolvesHeldEnvelope(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	f.cfg.caplinConfig.DisabledCheckpointSync = true
	anchorRoot := store.AnchorRoot()
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))
	require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil))
	requireNoAnchorVerdict(t, store, anchorRoot)

	retryUnverifiedAnchorPayload(t.Context(), f.cfg)
	requireNoAnchorVerdict(t, store, anchorRoot)

	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	retryUnverifiedAnchorPayload(t.Context(), f.cfg)

	require.True(t, store.HasEnvelope(anchorRoot))
	require.True(t, store.IsPayloadVerified(anchorRoot))
	require.Equal(t, 1, f.sentinel.calls)
}

func TestAnchorFullChildWaitsForEngineVerdict(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	f.cfg.caplinConfig.DisabledCheckpointSync = true
	recover := func(ctx context.Context) error { return ensureAnchorEnvelopeOnce(ctx, f.cfg, nil) }
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))

	require.False(t, ensureAnchorEnvelopeForChild(t.Context(), store, recover, f.full))
	requireNoAnchorVerdict(t, store, store.AnchorRoot())

	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	require.True(t, ensureAnchorEnvelopeForChild(t.Context(), store, recover, f.full))
	require.Equal(t, 1, f.sentinel.calls)
}

func TestEnsureAnchorEnvelopeWithoutEngineStoresWithoutVerdict(t *testing.T) {
	f, store, _ := newAnchorGateFixture(t)
	f.cfg.caplinConfig.DisabledCheckpointSync = true
	f.cfg.executionClient = nil
	f.cfg.gloasPayloadValidator = nil

	require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil))

	require.True(t, store.HasEnvelope(store.AnchorRoot()))
}

func TestEnsureAnchorEnvelopeWithInsertingEngineStoresOptimistically(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	f.cfg.caplinConfig.DisabledCheckpointSync = true
	engine.supportInsertion = true
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("parent's total difficulty not found"))
	anchorRoot := store.AnchorRoot()
	recover := func(ctx context.Context) error { return ensureAnchorEnvelopeOnce(ctx, f.cfg, nil) }

	require.True(t, ensureAnchorEnvelopeForChild(t.Context(), store, recover, f.full))

	require.True(t, store.HasEnvelope(anchorRoot))
	status, found := store.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
	require.True(t, found)
	require.EqualValues(t, execution_client.PayloadStatusNotValidated, status)
}

func TestForwardSyncBatchWithAnchorEnvelopeWaitsForEngineVerdict(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	f.cfg.caplinConfig.DisabledCheckpointSync = true
	anchorRoot := store.AnchorRoot()
	signTestBlock(t, f.graph.parentState, testProposerKey(t), f.full)
	batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
	envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: f.envelope}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))

	frontier, err := processDownloadedBlockBatches(ctx, log.Root(), f.cfg, f.parent.Block.Slot, false, batch, envelopes)

	require.NoError(t, err)
	require.Equal(t, f.parent.Block.Slot, frontier)
	requireNoAnchorVerdict(t, store, anchorRoot)

	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	frontier, err = processDownloadedBlockBatches(ctx, log.Root(), f.cfg, frontier, false, batch, envelopes)
	require.NoError(t, err)
	require.True(t, store.HasEnvelope(anchorRoot))

	frontier, err = processDownloadedBlockBatches(ctx, log.Root(), f.cfg, frontier, false, batch, envelopes)
	require.NoError(t, err)
	require.Equal(t, f.full.Block.Slot, frontier)
}

func TestForwardSyncBatchWithRejectedAnchorEnvelopeIsUnattributable(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		heldFirst bool
	}{
		{name: "rejected on first answer", err: execution_client.ErrInvalidEnvelope},
		{name: "held first, rejected on retry", err: execution_client.ErrInvalidEnvelope, heldFirst: true},
		{name: "payload invalidated", err: errors.New("engine says invalid")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := newAnchorGateFixture(t)
			f.cfg.caplinConfig.DisabledCheckpointSync = true
			anchorRoot := store.AnchorRoot()
			signTestBlock(t, f.graph.parentState, testProposerKey(t), f.full)
			batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
			envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: f.envelope}
			if tc.heldFirst {
				engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))
				require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil))
			}
			engine.newPayloadFn = answerWith(execution_client.PayloadStatusInvalidated, tc.err)
			require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil))
			require.False(t, store.HasEnvelope(anchorRoot))

			_, err := processDownloadedBlockBatches(t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, false, batch, envelopes)

			require.ErrorIs(t, err, network2.ErrUnattributableProcess)
		})
	}
}

func TestForwardSyncUsesAnchorEnvelopeFromBatch(t *testing.T) {
	for _, supportInsertion := range []bool{false, true} {
		t.Run(fmt.Sprintf("supportInsertion=%t", supportInsertion), func(t *testing.T) {
			f, store, engine := newAnchorGateFixture(t)
			f.cfg.caplinConfig.DisabledCheckpointSync = true
			f.sentinel.onRequest = func(context.Context) error { return errors.New("no peer serves the envelope") }
			engine.supportInsertion = supportInsertion
			engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
			anchorRoot := store.AnchorRoot()
			signTestBlock(t, f.graph.parentState, testProposerKey(t), f.full)
			batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
			envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: f.envelope}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()

			_, err := processDownloadedBlockBatches(ctx, log.Root(), f.cfg, f.parent.Block.Slot, false, batch, envelopes)

			require.NoError(t, err)
			require.True(t, store.IsPayloadVerified(anchorRoot))
			require.Zero(t, f.sentinel.calls)
			require.Nil(t, f.cfg.gloasHeldAnchorEnvelope)
		})
	}
}

func TestForwardSyncFetchesWhenBatchAnchorEnvelopeIsInvalid(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	f.cfg.caplinConfig.DisabledCheckpointSync = true
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	anchorRoot := store.AnchorRoot()
	signTestBlock(t, f.graph.parentState, testProposerKey(t), f.full)
	batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
	forged := *f.envelope
	forged.Signature[0] ^= 1
	envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: &forged}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	_, err := processDownloadedBlockBatches(ctx, log.Root(), f.cfg, f.parent.Block.Slot, false, batch, envelopes)

	require.NoError(t, err)
	require.Equal(t, 1, f.sentinel.calls)
	require.True(t, store.IsPayloadVerified(anchorRoot))
	stored, err := store.ReadEnvelopeFromDisk(anchorRoot)
	require.NoError(t, err)
	require.Equal(t, f.envelope.Signature, stored.Signature)
}

func TestForwardSyncKeepsHeldAnchorEnvelopeOverBatch(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	f.cfg.caplinConfig.DisabledCheckpointSync = true
	anchorRoot := store.AnchorRoot()
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))
	require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil))
	held := f.cfg.gloasHeldAnchorEnvelope
	require.NotNil(t, held)
	forged := *f.envelope
	forged.Signature[0] ^= 1
	envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: &forged}

	_, err := processDownloadedBlockBatches(t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, false, []*cltypes.SignedBeaconBlock{f.parent}, envelopes)

	require.NoError(t, err)
	require.Same(t, held, f.cfg.gloasHeldAnchorEnvelope)
}

type failingIndexDB struct{ kv.RwDB }

var errIndexWrite = errors.New("index write failed")

func (failingIndexDB) Update(context.Context, func(kv.RwTx) error) error { return errIndexWrite }
func (failingIndexDB) View(context.Context, func(kv.Tx) error) error     { return errIndexWrite }

func TestEnsureAnchorEnvelopeRecordsVerdictWhenIndicesArePending(t *testing.T) {
	newFixture := func(t *testing.T, status execution_client.PayloadStatus) (*envelopeGateFixture, *forkchoice.ForkChoiceStore, *testExecutionEngine) {
		f, store, engine := newAnchorGateFixtureWithDB(t, failingIndexDB{})
		f.cfg.caplinConfig.DisabledCheckpointSync = true
		engine.newPayloadFn = answerWith(status, nil)
		err := ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil)
		require.ErrorIs(t, err, forkchoice.ErrExecutionPayloadEnvelopeIndicesPending)
		require.ErrorIs(t, err, errIndexWrite)
		require.True(t, store.HasEnvelope(store.AnchorRoot()))
		require.Nil(t, f.cfg.gloasHeldAnchorEnvelope)
		return f, store, engine
	}
	t.Run("valid", func(t *testing.T) {
		_, store, _ := newFixture(t, execution_client.PayloadStatusValidated)
		require.True(t, store.IsPayloadVerified(store.AnchorRoot()))
	})
	t.Run("accepted, then invalid", func(t *testing.T) {
		f, store, engine := newFixture(t, execution_client.PayloadStatusNotValidated)
		anchorRoot := store.AnchorRoot()
		engine.newPayloadFn = answerWith(execution_client.PayloadStatusInvalidated, execution_client.ErrInvalidEnvelope)

		retryUnverifiedAnchorPayload(t.Context(), f.cfg)

		require.False(t, store.IsEnvelopeRejected(anchorRoot))
		status, found := store.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
		require.True(t, found)
		require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
	})
}
