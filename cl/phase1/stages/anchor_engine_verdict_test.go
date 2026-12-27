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
	"runtime/debug"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	network2 "github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

func answerWith(status execution_client.PayloadStatus, err error) func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
	return func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		return status, err
	}
}

// validatedAfterFetchDeadline answers VALID only after fetchDeadline has passed, so a test can show that payload
// validation does not run under the fetch deadline.
func validatedAfterFetchDeadline(fetchDeadline time.Duration) func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
	return func(ctx context.Context, _ *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		if err := common.Sleep(ctx, 2*fetchDeadline); err != nil {
			return execution_client.PayloadStatusNone, err
		}
		return execution_client.PayloadStatusValidated, nil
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
		name        string
		status      execution_client.PayloadStatus
		err         error
		interrupted bool
	}{
		{name: "transport error", err: errors.New("engine unreachable")},
		{name: "no status and no error"},
		{name: "not validated with an error", status: execution_client.PayloadStatusNotValidated, err: errors.New("engine failed")},
		{name: "valid with an error", status: execution_client.PayloadStatusValidated, err: errors.New("engine failed")},
		{name: "interrupted", err: context.Canceled, interrupted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := newAnchorGateFixture(t)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			engine.newPayloadFn = func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
				if tc.interrupted {
					cancel()
				}
				return tc.status, tc.err
			}
			anchorRoot := store.AnchorRoot()

			require.Error(t, ensureAnchorEnvelopeOnce(ctx, ctx, f.cfg, nil))

			require.Equal(t, 1, engine.newPayloadCalls)
			requireNoAnchorVerdict(t, store, anchorRoot)
			require.False(t, store.IsPayloadVerified(anchorRoot))
			require.Equal(t, 1, f.sentinel.calls)
			require.NotNil(t, f.cfg.gloasHeldAnchor.envelope)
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
			f, store, engine := holdAnchorEnvelope(t)
			anchorRoot := store.AnchorRoot()
			requireNoAnchorVerdict(t, store, anchorRoot)

			engine.newPayloadFn = answerWith(tc.status, nil)
			require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil))

			require.True(t, store.HasEnvelope(anchorRoot))
			status, found := store.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
			require.True(t, found)
			require.EqualValues(t, tc.status, status)
			require.Equal(t, 2, engine.newPayloadCalls)
			require.Equal(t, 1, f.sentinel.calls, "the held envelope must not be downloaded again")

			require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil))
			require.Equal(t, 1, f.sentinel.calls)
		})
	}
}

func TestEnsureAnchorEnvelopeKeepsHeldEnvelopeWhenStoreFails(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	anchorRoot := store.AnchorRoot()
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	storeErr := errors.New("disk full")
	f.graph.dumpErr = storeErr

	require.ErrorIs(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil), storeErr)
	requireNoAnchorVerdict(t, store, anchorRoot)

	f.graph.dumpErr = nil
	require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil))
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
			f, store, engine := holdAnchorEnvelope(t)
			anchorRoot := store.AnchorRoot()

			engine.newPayloadFn = answerWith(execution_client.PayloadStatusInvalidated, tc.err)
			require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil))

			require.False(t, store.HasEnvelope(anchorRoot))
			require.Equal(t, tc.rejectEnvelope, store.IsEnvelopeRejected(anchorRoot))
			if !tc.rejectEnvelope {
				status, found := store.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
				require.True(t, found)
				require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
			}
			calls := engine.newPayloadCalls

			require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil))
			require.Equal(t, calls, engine.newPayloadCalls)
			require.Equal(t, 1, f.sentinel.calls)
		})
	}
}

func TestRetryUnverifiedAnchorPayloadResolvesHeldEnvelope(t *testing.T) {
	f, store, engine := holdAnchorEnvelope(t)
	anchorRoot := store.AnchorRoot()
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
	recover := func(ctx context.Context) error { return ensureAnchorEnvelopeOnce(ctx, ctx, f.cfg, nil) }
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))

	require.False(t, ensureAnchorEnvelopeForChild(t.Context(), store, recover, f.full))
	requireNoAnchorVerdict(t, store, store.AnchorRoot())

	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	require.True(t, ensureAnchorEnvelopeForChild(t.Context(), store, recover, f.full))
	require.Equal(t, 1, f.sentinel.calls)
}

func TestEnsureAnchorEnvelopeWithoutEngineStoresWithoutVerdict(t *testing.T) {
	f, store, _ := newAnchorGateFixture(t)
	f.cfg.executionClient = nil
	f.cfg.gloasPayloadValidator = nil

	require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil))

	require.True(t, store.HasEnvelope(store.AnchorRoot()))
}

func TestEnsureAnchorEnvelopeWithInsertingEngineStoresOptimistically(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	engine.supportInsertion = true
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("parent's total difficulty not found"))
	anchorRoot := store.AnchorRoot()
	recover := func(ctx context.Context) error { return ensureAnchorEnvelopeOnce(ctx, ctx, f.cfg, nil) }

	require.True(t, ensureAnchorEnvelopeForChild(t.Context(), store, recover, f.full))

	require.True(t, store.HasEnvelope(anchorRoot))
	status, found := store.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
	require.True(t, found)
	require.EqualValues(t, execution_client.PayloadStatusNotValidated, status)
}

func TestForwardSyncBatchWithAnchorEnvelopeWaitsForEngineVerdict(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	anchorRoot := store.AnchorRoot()
	f.sign(t, f.full)
	batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
	envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: f.envelope}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))

	frontier, _, err := processDownloadedBlockBatches(ctx, ctx, log.Root(), f.cfg, f.parent.Block.Slot, false, batch, envelopes)

	require.NoError(t, err)
	require.Equal(t, f.parent.Block.Slot, frontier)
	requireNoAnchorVerdict(t, store, anchorRoot)

	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	frontier, _, err = processDownloadedBlockBatches(ctx, ctx, log.Root(), f.cfg, frontier, false, batch, envelopes)
	require.NoError(t, err)
	require.True(t, store.HasEnvelope(anchorRoot))

	frontier, _, err = processDownloadedBlockBatches(ctx, ctx, log.Root(), f.cfg, frontier, false, batch, envelopes)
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
			anchorRoot := store.AnchorRoot()
			f.sign(t, f.full)
			batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
			envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: f.envelope}
			if tc.heldFirst {
				engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))
				require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil))
			}
			engine.newPayloadFn = answerWith(execution_client.PayloadStatusInvalidated, tc.err)
			require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil))
			require.False(t, store.HasEnvelope(anchorRoot))

			_, _, err := processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, false, batch, envelopes)

			require.ErrorIs(t, err, network2.ErrUnattributableProcess)
		})
	}
}

func TestForwardSyncUsesAnchorEnvelopeFromBatch(t *testing.T) {
	for _, supportInsertion := range []bool{false, true} {
		t.Run(fmt.Sprintf("supportInsertion=%t", supportInsertion), func(t *testing.T) {
			f, store, engine := newAnchorGateFixture(t)
			f.sentinel.onRequest = func(context.Context) error { return errors.New("no peer serves the envelope") }
			engine.supportInsertion = supportInsertion
			engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
			anchorRoot := store.AnchorRoot()
			f.cfg.blockCollector = &gloasCollectorTest{}
			f.sign(t, f.full)
			batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
			envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: f.envelope}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()

			_, _, err := processDownloadedBlockBatches(ctx, ctx, log.Root(), f.cfg, f.parent.Block.Slot, supportInsertion, batch, envelopes)

			require.NoError(t, err)
			require.True(t, store.IsPayloadVerified(anchorRoot))
			require.Zero(t, f.sentinel.calls)
			require.Nil(t, f.cfg.gloasHeldAnchor.envelope)
		})
	}
}

func TestForwardSyncFetchesWhenBatchAnchorEnvelopeIsInvalid(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	anchorRoot := store.AnchorRoot()
	f.sign(t, f.full)
	batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
	forged := *f.envelope
	forged.Signature[0] ^= 1
	envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: &forged}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	_, _, err := processDownloadedBlockBatches(ctx, ctx, log.Root(), f.cfg, f.parent.Block.Slot, false, batch, envelopes)

	require.NoError(t, err)
	require.Equal(t, 1, f.sentinel.calls)
	require.True(t, store.IsPayloadVerified(anchorRoot))
	stored, err := store.ReadEnvelopeFromDisk(anchorRoot)
	require.NoError(t, err)
	require.Equal(t, f.envelope.Signature, stored.Signature)
}

func TestForwardSyncBatchAnchorEnvelopeFailureAttribution(t *testing.T) {
	badSignature := func(env *cltypes.SignedExecutionPayloadEnvelope) { env.Signature[0] ^= 1 }
	for _, tc := range []struct {
		name         string
		corrupt      func(env *cltypes.SignedExecutionPayloadEnvelope)
		shouldInsert bool
		banned       bool
		wantErr      bool
	}{
		{name: "bad signature, insert", corrupt: badSignature, shouldInsert: true, banned: true, wantErr: true},
		{name: "bid mismatch, insert", corrupt: func(env *cltypes.SignedExecutionPayloadEnvelope) { env.Message.BuilderIndex++ }, shouldInsert: true, wantErr: true},
		{name: "bad signature, no insert", corrupt: badSignature},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := newAnchorGateFixture(t)
			engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
			f.cfg.blockCollector = &gloasCollectorTest{}
			anchorRoot := store.AnchorRoot()
			f.sign(t, f.full)
			batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
			bad := *f.envelope
			tc.corrupt(&bad)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()

			_, _, err := processDownloadedBlockBatches(ctx, ctx, log.Root(), f.cfg, f.parent.Block.Slot, tc.shouldInsert, batch,
				map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: &bad})

			invalid, isInvalid := errors.AsType[*network2.InvalidEnvelopeError](err)
			require.Equal(t, tc.banned, isInvalid)
			if tc.banned {
				require.Equal(t, anchorRoot, invalid.Root)
			}
			if tc.wantErr {
				require.ErrorIs(t, err, network2.ErrUnattributableProcess)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestForwardSyncRecoversFromForgedAnchorEnvelopeWithFullChild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, store, engine := newAnchorGateFixture(t)
		f.sentinel.onRequest = func(context.Context) error { return errors.New("no peer serves the envelope") }
		engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
		anchorRoot := store.AnchorRoot()
		f.sign(t, f.full)
		batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
		forged := *f.envelope
		forged.Signature[0] ^= 1
		process := func(env *cltypes.SignedExecutionPayloadEnvelope) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, _, err := processDownloadedBlockBatches(ctx, ctx, log.Root(), f.cfg, f.parent.Block.Slot, false, batch,
				map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: env})
			require.NoError(t, err)
		}

		process(&forged)
		require.False(t, store.HasEnvelope(anchorRoot))
		process(f.envelope)

		require.True(t, store.IsPayloadVerified(anchorRoot))
	})
}

func TestForwardSyncDoesNotBlamePeerForChildOfInvalidAnchor(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"envelope rejected", execution_client.ErrInvalidEnvelope},
		{"payload invalidated", errors.New("engine says invalid")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := holdAnchorEnvelope(t)
			f.sign(t, f.full)
			engine.newPayloadFn = answerWith(execution_client.PayloadStatusInvalidated, tc.err)
			tip := []*cltypes.SignedBeaconBlock{f.full}

			for range 2 {
				progress, _, err := processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, false, tip, nil)
				require.ErrorIs(t, err, network2.ErrUnattributableProcess)
				require.Equal(t, f.parent.Block.Slot, progress)
			}
			require.False(t, store.HasEnvelope(store.AnchorRoot()))
		})
	}
}

func TestForwardSyncCollectsAnchorPayloadFromBatch(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	engine.supportInsertion = true
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("parent's total difficulty not found"))
	collector := &gloasCollectorTest{}
	f.cfg.blockCollector = collector
	anchorRoot := store.AnchorRoot()

	_, _, err := processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, true, []*cltypes.SignedBeaconBlock{f.parent},
		map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: f.envelope})

	require.NoError(t, err)
	require.True(t, store.HasEnvelope(anchorRoot))
	require.Equal(t, 1, collector.calls)
	require.Zero(t, f.sentinel.calls)
}

func TestForwardSyncEmbeddedEngineKeepsAnchorPayload(t *testing.T) {
	for _, tc := range []struct {
		name    string
		breakIt func(f *envelopeGateFixture, env *cltypes.SignedExecutionPayloadEnvelope)
	}{
		{name: "store fails", breakIt: func(f *envelopeGateFixture, _ *cltypes.SignedExecutionPayloadEnvelope) {
			f.graph.dumpErr = errors.New("disk full")
		}},
		{name: "forged envelope", breakIt: func(_ *envelopeGateFixture, env *cltypes.SignedExecutionPayloadEnvelope) {
			env.Signature[0] ^= 1
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := newAnchorGateFixture(t)
			engine.supportInsertion = true
			engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
			collector := &gloasCollectorTest{}
			f.cfg.blockCollector = collector
			anchorRoot := store.AnchorRoot()
			f.sign(t, f.full)
			batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
			envelope := *f.envelope
			tc.breakIt(f, &envelope)
			envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: &envelope}

			progress, _, err := processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, true, batch, envelopes)

			require.ErrorIs(t, err, network2.ErrUnattributableProcess)
			require.Equal(t, f.parent.Block.Slot, progress)
			require.Zero(t, f.sentinel.calls)
			require.Zero(t, collector.calls)
			require.Nil(t, f.cfg.gloasHeldAnchor.envelope)

			f.graph.dumpErr = nil
			envelopes[anchorRoot] = f.envelope
			_, _, err = processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, true, batch, envelopes)
			require.NoError(t, err)
			require.Equal(t, 1, collector.calls)
			require.True(t, store.HasEnvelope(anchorRoot))
		})
	}
}

func TestForwardSyncValidBatchEnvelopeReplacesForgedOne(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	f.sentinel.onRequest = func(context.Context) error { return errors.New("no peer serves the envelope") }
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	anchorRoot := store.AnchorRoot()
	f.sign(t, f.full)
	forged := *f.envelope
	forged.Signature[0] ^= 1
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	progress, _, err := processDownloadedBlockBatches(ctx, ctx, log.Root(), f.cfg, f.parent.Block.Slot, false, []*cltypes.SignedBeaconBlock{f.parent},
		map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: &forged})
	require.NoError(t, err)
	require.Nil(t, f.cfg.gloasHeldAnchor.envelope)
	_, _, err = processDownloadedBlockBatches(ctx, ctx, log.Root(), f.cfg, progress, false, []*cltypes.SignedBeaconBlock{f.parent, f.full},
		map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: f.envelope})

	require.NoError(t, err)
	require.True(t, store.IsPayloadVerified(anchorRoot))
	require.Zero(t, f.sentinel.calls)
}

func TestForwardSyncBlamesPeerForOwnDefectOfChildOfInvalidAnchor(t *testing.T) {
	f, store, engine := holdAnchorEnvelope(t)
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusInvalidated, errors.New("engine says invalid"))
	require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil))
	require.True(t, payloadInvalid(store, store.AnchorRoot()))
	empty := f.childOf(f.parent, f.full.Block.Slot, false)

	_, _, err := processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, false, []*cltypes.SignedBeaconBlock{empty}, nil)

	require.Error(t, err)
	require.NotErrorIs(t, err, network2.ErrUnattributableProcess)
}

func TestChainTipBatchDoesNotFetchHeldAnchorEnvelope(t *testing.T) {
	f, store, engine := holdAnchorEnvelope(t)
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	f.sign(t, f.full)
	calls := f.sentinel.calls

	f.run(t, 2*time.Second, f.parent, f.full)

	require.True(t, store.IsPayloadVerified(store.AnchorRoot()))
	require.Equal(t, calls, f.sentinel.calls)
}

func TestForwardSyncKeepsHeldAnchorEnvelopeOverBatch(t *testing.T) {
	f, store, _ := holdAnchorEnvelope(t)
	anchorRoot := store.AnchorRoot()
	held := f.cfg.gloasHeldAnchor
	require.NotNil(t, held.envelope)
	forged := *f.envelope
	forged.Signature[0] ^= 1
	envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: &forged}

	_, _, err := processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, false, []*cltypes.SignedBeaconBlock{f.parent}, envelopes)

	require.NoError(t, err)
	require.Equal(t, held, f.cfg.gloasHeldAnchor)
}

type failingIndexDB struct{ kv.RwDB }

var errIndexWrite = errors.New("index write failed")

func (failingIndexDB) Update(context.Context, func(kv.RwTx) error) error { return errIndexWrite }
func (failingIndexDB) View(context.Context, func(kv.Tx) error) error     { return errIndexWrite }

func TestEnsureAnchorEnvelopeRecordsVerdictWhenIndicesArePending(t *testing.T) {
	newFixture := func(t *testing.T, status execution_client.PayloadStatus) (*envelopeGateFixture, *forkchoice.ForkChoiceStore, *testExecutionEngine) {
		f, store, engine := newAnchorGateFixtureWithDB(t, failingIndexDB{})
		engine.newPayloadFn = answerWith(status, nil)
		err := ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil)
		require.ErrorIs(t, err, forkchoice.ErrExecutionPayloadEnvelopeIndicesPending)
		require.ErrorIs(t, err, errIndexWrite)
		require.True(t, store.HasEnvelope(store.AnchorRoot()))
		require.Nil(t, f.cfg.gloasHeldAnchor.envelope)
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

func holdAnchorEnvelope(t *testing.T) (*envelopeGateFixture, *forkchoice.ForkChoiceStore, *testExecutionEngine) {
	t.Helper()
	f, store, engine := newAnchorGateFixture(t)
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))
	require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil))
	require.NotNil(t, f.cfg.gloasHeldAnchor.envelope)
	return f, store, engine
}

func TestEnsureAnchorEnvelopeKeepsHeldEnvelopeWhenCancelled(t *testing.T) {
	f, store, engine := holdAnchorEnvelope(t)
	held := f.cfg.gloasHeldAnchor.envelope
	ctx, cancel := context.WithCancel(t.Context())
	engine.newPayloadFn = func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		cancel()
		return execution_client.PayloadStatusNone, context.Canceled
	}

	require.Error(t, ensureAnchorEnvelopeOnce(ctx, ctx, f.cfg, nil))

	requireNoAnchorVerdict(t, store, store.AnchorRoot())
	require.Same(t, held, f.cfg.gloasHeldAnchor.envelope)
	require.Equal(t, 1, f.sentinel.calls)
}

func TestHeldAnchorEnvelopeRetryChecksChildProposer(t *testing.T) {
	f, store, engine := holdAnchorEnvelope(t)
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	calls := engine.newPayloadCalls

	_, rejected := f.run(t, 2*time.Second, f.full)

	require.ErrorIs(t, rejected[rootOf(t, f.full)], errUnexpectedProposerSignature)
	require.Equal(t, calls, engine.newPayloadCalls)
	requireNoAnchorVerdict(t, store, store.AnchorRoot())

	f.sign(t, f.full)
	f.run(t, 2*time.Second, f.full)
	require.Equal(t, calls+1, engine.newPayloadCalls)
	require.True(t, store.IsPayloadVerified(store.AnchorRoot()))
}

func TestBatchAnchorEnvelopeWaitsForSignedChild(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
	envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{store.AnchorRoot(): f.envelope}

	_, _, err := processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, false, batch, envelopes)

	require.NoError(t, err)
	require.Zero(t, engine.newPayloadCalls)
	require.Zero(t, f.sentinel.calls)
}

func TestHeldAnchorEnvelopeRetryDoesNotCopyState(t *testing.T) {
	f, _, engine := holdAnchorEnvelope(t)
	f.sign(t, f.full)
	f.graph.onState = func() {
		require.NotContains(t, string(debug.Stack()), ".copyCurrentState")
	}
	calls := engine.newPayloadCalls

	f.run(t, 2*time.Second, f.full)
	retryUnverifiedAnchorPayload(t.Context(), f.cfg)

	require.Equal(t, calls+2, engine.newPayloadCalls)
}

func TestForwardSyncAnchorEnvelopeSource(t *testing.T) {
	f, store, engine := holdAnchorEnvelope(t)
	anchorRoot := store.AnchorRoot()
	require.Same(t, f.cfg.gloasHeldAnchor.envelope, localAnchorEnvelope(f.cfg, anchorRoot))
	require.Nil(t, localAnchorEnvelope(f.cfg, rootOf(t, f.full)))

	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil))

	require.Nil(t, f.cfg.gloasHeldAnchor.envelope)
	require.NotNil(t, localAnchorEnvelope(f.cfg, anchorRoot))
}

func TestForwardSyncPassesAnchorWhenPeersStopServingItsEnvelope(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, store, engine := holdAnchorEnvelope(t)
		f.sign(t, f.full)
		lookahead := f.childOf(f.full, f.full.Block.Slot+1, false)
		lookahead.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = f.full.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash
		clock := &steppedClock{EthereumClock: eth_clock.NewEthereumClock(0, common.Hash{}, f.cfg.beaconCfg), slotsPerEpoch: f.cfg.beaconCfg.SlotsPerEpoch}
		clock.slot.Store(lookahead.Block.Slot)
		f.cfg.ethClock = clock
		digest, err := clock.ComputeForkDigest(f.parent.Block.Slot / f.cfg.beaconCfg.SlotsPerEpoch)
		require.NoError(t, err)
		encoder := &forwardSyncTipFixture{digest: digest}
		blocks := encoder.encode(t, f.parent)
		for _, block := range []*cltypes.SignedBeaconBlock{f.full, lookahead} {
			blocks = append(append(blocks, 0), encoder.encode(t, block)...)
		}
		f.cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), &forwardSyncTipSentinel{firstBlocks: blocks, laterBlocks: blocks}, f.cfg.beaconCfg, clock)
		f.cfg.syncedData = synced_data.NewSyncedDataManager(f.cfg.beaconCfg, true)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		answers := 0
		engine.newPayloadFn = func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
			if answers++; answers == 1 {
				return execution_client.PayloadStatusNone, errors.New("engine unreachable")
			}
			return execution_client.PayloadStatusValidated, nil
		}

		require.NoError(t, forwardSync(ctx, log.Root(), f.cfg, Args{}))

		_, imported := store.GetHeader(rootOf(t, f.full))
		require.True(t, imported)
		require.Equal(t, 2, answers)
	})
}
