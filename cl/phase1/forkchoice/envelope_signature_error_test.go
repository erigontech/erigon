package forkchoice

import (
	"errors"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
)

func TestEnvelopeSignatureErrorsAreClassified(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sign    func(*testing.T, *cltypes.SignedExecutionPayloadEnvelope)
		wantBLS error
	}{
		{
			name: "not decompressible",
			sign: func(_ *testing.T, e *cltypes.SignedExecutionPayloadEnvelope) {
				for i := range e.Signature {
					e.Signature[i] = 0xff
				}
			},
			wantBLS: bls.ErrDeserializeSignature,
		},
		{
			name: "not in G2 subgroup",
			sign: func(_ *testing.T, e *cltypes.SignedExecutionPayloadEnvelope) {
				e.Signature = common.Bytes96{}
				e.Signature[0] = 0x80
				e.Signature[95] = 2
			},
			wantBLS: bls.ErrNotGroupSignature,
		},
		{name: "wrong key"},
	} {
		for _, validatePayload := range []bool{false, true} {
			t.Run(tc.name+"/validatePayload="+strconv.FormatBool(validatePayload), func(t *testing.T) {
				cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
				if tc.sign != nil {
					tc.sign(t, envelope)
				} else {
					signAdmissionEnvelopeWithKey(t, cfg, blockState, envelope, otherSigningKey)
				}
				if tc.wantBLS != nil {
					_, err := bls.NewSignatureFromBytes(envelope.Signature[:])
					require.ErrorIs(t, err, tc.wantBLS)
				}
				store, _ := newEnvelopeApplicationTestStore(t, cfg, blockState, block)

				err := store.OnExecutionPayload(t.Context(), envelope, false, validatePayload)

				require.ErrorIs(t, err, eth2.ErrInvalidEnvelopeSignature)
			})
		}
	}
}

func TestEnvelopeSignatureLookupFailuresAreNotClassified(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	store, _ := newEnvelopeApplicationTestStore(t, cfg, blockState, block)

	envelope.Message.BuilderIndex = 99
	err := store.verifyEnvelopeBuilderSignature(envelope, blockState, block.Block.Slot)
	require.Error(t, err)
	require.NotErrorIs(t, err, eth2.ErrInvalidEnvelopeSignature)

	envelope.Message.BuilderIndex = clparams.BuilderIndexSelfBuild
	header := blockState.LatestBlockHeader()
	header.ProposerIndex = 99
	blockState.SetLatestBlockHeader(&header)
	err = store.verifyEnvelopeBuilderSignature(envelope, blockState, block.Block.Slot)
	require.Error(t, err)
	require.NotErrorIs(t, err, eth2.ErrInvalidEnvelopeSignature)
}

func TestValidateExecutionPayloadEnvelopeForGossipReplayFailureIsNotPeerInvalid(t *testing.T) {
	cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
	stateErr := errors.New("temporary state read failure")
	store := &ForkChoiceStore{beaconCfg: cfg, forkGraph: dataAvailabilityForkGraph{block: block, stateErr: &stateErr}}
	store.finalizedCheckpoint.Store(solid.Checkpoint{})

	err := store.ValidateExecutionPayloadEnvelopeForGossip(envelope)

	require.ErrorIs(t, err, ErrExecutionPayloadEnvelopeStateReplayFailed)
	require.NotErrorIs(t, err, eth2.ErrInvalidEnvelopeSignature)
	require.NotErrorIs(t, err, cltypes.ErrEnvelopeBidMismatch)

	signAdmissionEnvelopeWithKey(t, cfg, blockState, envelope, otherSigningKey)
	store.forkGraph = dataAvailabilityForkGraph{block: block, state: blockState}

	err = store.ValidateExecutionPayloadEnvelopeForGossip(envelope)

	require.ErrorIs(t, err, eth2.ErrInvalidEnvelopeSignature)
}

func TestEnvelopeRejectionsAreNotPeerInvalid(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, *ForkChoiceStore, *cltypes.SignedExecutionPayloadEnvelope)
		blob  bool
	}{
		{
			name: "execution engine invalid",
			setup: func(t *testing.T, store *ForkChoiceStore, _ *cltypes.SignedExecutionPayloadEnvelope) {
				engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
				engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
					Return(execution_client.PayloadStatusInvalidated, errors.New("bad payload"))
				store.engine = engine
			},
		},
		{
			name: "previously rejected",
			setup: func(_ *testing.T, store *ForkChoiceStore, envelope *cltypes.SignedExecutionPayloadEnvelope) {
				store.RejectEnvelope(envelope.Message.BeaconBlockRoot)
			},
		},
		{name: "blob mismatch", blob: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, blockState, block, envelope := validAdmissionCancellationFixture(t)
			if tc.blob {
				block.Block.Body.SignedExecutionPayloadBid.Message.BlobKzgCommitments.Append(&cltypes.KZGCommitment{0xc0})
				rebindAdmissionBlockRoot(t, blockState, block, envelope)
				resignAdmissionEnvelope(t, cfg, blockState, envelope)
			}
			store, _ := newEnvelopeApplicationTestStore(t, cfg, blockState, block)
			if tc.setup != nil {
				tc.setup(t, store, envelope)
			}

			err := store.OnExecutionPayload(t.Context(), envelope, false, true)

			require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
			require.NotErrorIs(t, err, eth2.ErrInvalidEnvelopeSignature)
			require.NotErrorIs(t, err, cltypes.ErrEnvelopeBidMismatch)
		})
	}
}
