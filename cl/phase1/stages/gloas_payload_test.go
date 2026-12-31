package stages

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	state2 "github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	network2 "github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
)

type selectedHeadEnvelopeTestStore struct {
	mu                    sync.Mutex
	envelopes             map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope
	onExecutionPayloadErr error
	onExecutionPayload    func(*cltypes.SignedExecutionPayloadEnvelope) error
	rejected              bool
	invalid               bool
}

type anchorEnvelopeTestStore struct {
	root     common.Hash
	state    *state2.CachingBeaconState
	envelope *cltypes.SignedExecutionPayloadEnvelope
	rejected bool
}

func (s *anchorEnvelopeTestStore) IsEnvelopeRejected(root common.Hash) bool {
	return root == s.root && s.rejected
}

func (*anchorEnvelopeTestStore) GetRecentExecutionPayloadStatusByRoot(common.Hash) (execution_client.PayloadStatus, bool) {
	return execution_client.PayloadStatusNone, false
}

func (*selectedHeadEnvelopeTestStore) GetRecentExecutionPayloadStatusByRoot(common.Hash) (execution_client.PayloadStatus, bool) {
	return execution_client.PayloadStatusNone, false
}

func (*anchorEnvelopeTestStore) IsBlockInvalid(common.Hash) bool { return false }

func (s *anchorEnvelopeTestStore) AnchorRoot() common.Hash {
	return s.root
}

func (s *anchorEnvelopeTestStore) HasEnvelope(root common.Hash) bool {
	return root == s.root && s.envelope != nil
}

func (s *anchorEnvelopeTestStore) ViewStateAtBlockRoot(root common.Hash, fn func(*state2.CachingBeaconState) error) error {
	if root != s.root || s.state == nil {
		return errors.New("block state not found")
	}
	return fn(s.state)
}

func (s *selectedHeadEnvelopeTestStore) HasEnvelope(root common.Hash) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.envelopes[root] != nil
}

func (s *selectedHeadEnvelopeTestStore) IsEnvelopeRejected(common.Hash) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rejected
}

func (s *selectedHeadEnvelopeTestStore) IsBlockInvalid(common.Hash) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.invalid
}

func TestWaitForSelectedHeadEnvelopeSkipsTerminalRoot(t *testing.T) {
	for _, verdict := range []string{"rejected", "invalidated"} {
		t.Run(verdict, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &selectedHeadEnvelopeTestStore{rejected: verdict == "rejected", invalid: verdict == "invalidated"}
				requests := 0
				done := make(chan struct{})
				waitForSelectedHeadEnvelope(t.Context(), store, func(context.Context, [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
					requests++
					return nil, nil, nil
				}, common.Hash{1}, time.Second, true, true, selectedHeadEnvelopeRequestHooks{done: func() { close(done) }})
				<-done
				require.Zero(t, requests)
			})
		})
	}
}

func TestWaitForSelectedHeadEnvelopeStopsOnTerminalVerdict(t *testing.T) {
	for _, verdict := range []string{"rejected", "invalidated"} {
		t.Run(verdict, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &selectedHeadEnvelopeTestStore{}
				done := make(chan struct{})
				start := time.Now()
				waitForSelectedHeadEnvelope(t.Context(), store, func(context.Context, [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
					store.mu.Lock()
					store.rejected = verdict == "rejected"
					store.invalid = verdict == "invalidated"
					store.mu.Unlock()
					return nil, nil, nil
				}, common.Hash{1}, time.Second, true, true, selectedHeadEnvelopeRequestHooks{done: func() { close(done) }})
				<-done
				require.Less(t, time.Since(start), time.Second)
			})
		})
	}
}

func (s *selectedHeadEnvelopeTestStore) OnExecutionPayload(_ context.Context, envelope *cltypes.SignedExecutionPayloadEnvelope, _, _ bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.onExecutionPayload != nil {
		if err := s.onExecutionPayload(envelope); err != nil {
			return err
		}
	}
	if s.onExecutionPayloadErr != nil {
		return s.onExecutionPayloadErr
	}
	s.envelopes[envelope.Message.BeaconBlockRoot] = envelope
	return nil
}

func TestWaitForSelectedHeadEnvelopeRequestsAndAppliesPeerEnvelope(t *testing.T) {
	headRoot := common.HexToHash("0x1234")
	store := &selectedHeadEnvelopeTestStore{envelopes: make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: headRoot}}
	requests := make(chan [][32]byte, 1)

	waitForSelectedHeadEnvelope(context.Background(), store, func(_ context.Context, roots [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
		requests <- roots
		return map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{headRoot: envelope}, nil, nil
	}, headRoot, time.Second, true, false, selectedHeadEnvelopeRequestHooks{})

	require.Equal(t, [][32]byte{headRoot}, <-requests)
	require.True(t, store.HasEnvelope(headRoot))
}

func TestSelectedHeadEnvelopeRequestRetriesAfterLateResponse(t *testing.T) {
	cfg := &Cfg{}
	headRoot := common.HexToHash("0x1234")
	claim, request, wait := claimSelectedHeadEnvelopeRequest(cfg, headRoot)
	require.True(t, request)
	require.True(t, wait)
	store := &selectedHeadEnvelopeTestStore{envelopes: make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: headRoot}}
	requestStarted := make(chan struct{})
	releaseResponse := make(chan struct{})
	requestDone := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	helpDone := make(chan struct{})
	go func() {
		defer close(helpDone)
		waitForSelectedHeadEnvelope(ctx, store, func(context.Context, [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
			close(requestStarted)
			<-releaseResponse
			return map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{headRoot: envelope}, nil, nil
		}, headRoot, time.Second, true, false, selectedHeadEnvelopeRequestHooks{
			done: func() {
				releaseSelectedHeadEnvelopeRequest(cfg, claim)
				close(requestDone)
			},
		})
	}()
	<-requestStarted
	cancel()
	<-helpDone
	close(releaseResponse)
	<-requestDone

	_, request, wait = claimSelectedHeadEnvelopeRequest(cfg, headRoot)
	require.True(t, request)
	require.True(t, wait)
}

func TestSelectedHeadEnvelopeRequestRetriesAfterCanceledApply(t *testing.T) {
	cfg := &Cfg{}
	headRoot := common.HexToHash("0x1234")
	claim, request, wait := claimSelectedHeadEnvelopeRequest(cfg, headRoot)
	require.True(t, request)
	require.True(t, wait)
	store := &selectedHeadEnvelopeTestStore{
		envelopes:             make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope),
		onExecutionPayloadErr: context.DeadlineExceeded,
	}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: headRoot}}
	requestDone := make(chan struct{})
	waitForSelectedHeadEnvelope(context.Background(), store, func(context.Context, [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
		return map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{headRoot: envelope}, nil, nil
	}, headRoot, 20*time.Millisecond, true, false, selectedHeadEnvelopeRequestHooks{
		done: func() {
			releaseSelectedHeadEnvelopeRequest(cfg, claim)
			close(requestDone)
		},
	})
	<-requestDone

	_, request, wait = claimSelectedHeadEnvelopeRequest(cfg, headRoot)
	require.True(t, request)
	require.True(t, wait)
}

func TestClaimedSelectedHeadEnvelopeRetriesEachCycleAfterAttemptDeadline(t *testing.T) {
	cfg := &Cfg{}
	headRoot := common.HexToHash("0x1234")
	store := &selectedHeadEnvelopeTestStore{envelopes: make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)}
	requestCalls := 0
	request := func(requestCtx context.Context, _ [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
		requestCalls++
		<-requestCtx.Done()
		return nil, nil, requestCtx.Err()
	}

	for range 3 {
		waitForClaimedSelectedHeadEnvelope(context.Background(), cfg, store, request, nil, headRoot, 10*time.Millisecond, false)
		require.Eventually(t, func() bool {
			cfg.gloasHeadEnvelopeRequestMu.Lock()
			defer cfg.gloasHeadEnvelopeRequestMu.Unlock()
			_, active := cfg.gloasHeadEnvelopeRequests[headRoot]
			return !active
		}, time.Second, time.Millisecond)
	}

	require.Equal(t, 3, requestCalls)
}

func TestClaimedSelectedHeadEnvelopeRetriesAfterParentCancellation(t *testing.T) {
	cfg := &Cfg{}
	headRoot := common.HexToHash("0x1234")
	store := &selectedHeadEnvelopeTestStore{envelopes: make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)}
	requestStarted := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		waitForClaimedSelectedHeadEnvelope(ctx, cfg, store, func(requestCtx context.Context, _ [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
			close(requestStarted)
			<-requestCtx.Done()
			return nil, nil, requestCtx.Err()
		}, nil, headRoot, time.Second, false)
	}()
	<-requestStarted
	cancel()
	<-done
	require.Eventually(t, func() bool {
		cfg.gloasHeadEnvelopeRequestMu.Lock()
		defer cfg.gloasHeadEnvelopeRequestMu.Unlock()
		_, active := cfg.gloasHeadEnvelopeRequests[headRoot]
		return !active
	}, time.Second, time.Millisecond)

	_, request, wait := claimSelectedHeadEnvelopeRequest(cfg, headRoot)
	require.True(t, request)
	require.True(t, wait)
}

func TestClaimedSelectedHeadEnvelopeRetriesEachCycleAfterApplyFailure(t *testing.T) {
	cfg := &Cfg{}
	headRoot := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: headRoot}}
	store := &selectedHeadEnvelopeTestStore{
		envelopes:             make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope),
		onExecutionPayloadErr: errors.New("invalid envelope"),
	}
	requestCalls := 0
	request := func(context.Context, [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
		requestCalls++
		return map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{headRoot: envelope}, nil, nil
	}

	for range 3 {
		waitForClaimedSelectedHeadEnvelope(context.Background(), cfg, store, request, nil, headRoot, 10*time.Millisecond, false)
		require.Eventually(t, func() bool {
			cfg.gloasHeadEnvelopeRequestMu.Lock()
			defer cfg.gloasHeadEnvelopeRequestMu.Unlock()
			_, active := cfg.gloasHeadEnvelopeRequests[headRoot]
			return !active
		}, time.Second, time.Millisecond)
	}

	require.Equal(t, 3, requestCalls)
}

func TestClaimedSelectedHeadEnvelopeRetriesEachCycleAfterEmptyResponse(t *testing.T) {
	cfg := &Cfg{}
	headRoot := common.HexToHash("0x1234")
	store := &selectedHeadEnvelopeTestStore{envelopes: make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)}
	requestCalls := 0
	request := func(context.Context, [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
		requestCalls++
		return map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}, nil, nil
	}

	for range 3 {
		waitForClaimedSelectedHeadEnvelope(context.Background(), cfg, store, request, nil, headRoot, 10*time.Millisecond, false)
		require.Eventually(t, func() bool {
			cfg.gloasHeadEnvelopeRequestMu.Lock()
			defer cfg.gloasHeadEnvelopeRequestMu.Unlock()
			_, active := cfg.gloasHeadEnvelopeRequests[headRoot]
			return !active
		}, time.Second, time.Millisecond)
	}

	require.Equal(t, 3, requestCalls)
}

func TestSelectedHeadEnvelopeRequestRetriesAfterHardApplyFailure(t *testing.T) {
	cfg := &Cfg{}
	headRoot := common.HexToHash("0x1234")
	claim, request, wait := claimSelectedHeadEnvelopeRequest(cfg, headRoot)
	require.True(t, request)
	require.True(t, wait)
	store := &selectedHeadEnvelopeTestStore{
		envelopes:             make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope),
		onExecutionPayloadErr: errors.New("invalid envelope"),
	}
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: headRoot}}
	requestDone := make(chan struct{})
	waitForSelectedHeadEnvelope(context.Background(), store, func(context.Context, [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
		return map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{headRoot: envelope}, nil, nil
	}, headRoot, 20*time.Millisecond, true, false, selectedHeadEnvelopeRequestHooks{
		done: func() {
			releaseSelectedHeadEnvelopeRequest(cfg, claim)
			close(requestDone)
		},
	})
	<-requestDone

	_, request, wait = claimSelectedHeadEnvelopeRequest(cfg, headRoot)
	require.True(t, request)
	require.True(t, wait)
}

func TestClaimedSelectedHeadEnvelopeRetriesTransientApplyFailure(t *testing.T) {
	cfg := &Cfg{}
	headRoot := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: headRoot}}
	applyCalls := 0
	store := &selectedHeadEnvelopeTestStore{
		envelopes: make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope),
		onExecutionPayload: func(*cltypes.SignedExecutionPayloadEnvelope) error {
			applyCalls++
			if applyCalls == 1 {
				return forkchoice.ErrEIP7594ColumnDataNotAvailable
			}
			return nil
		},
	}
	requestCalls := 0
	request := func(context.Context, [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
		requestCalls++
		return map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{headRoot: envelope}, nil, nil
	}

	waitForClaimedSelectedHeadEnvelope(context.Background(), cfg, store, request, nil, headRoot, 10*time.Millisecond, false)
	require.Eventually(t, func() bool {
		cfg.gloasHeadEnvelopeRequestMu.Lock()
		defer cfg.gloasHeadEnvelopeRequestMu.Unlock()
		_, active := cfg.gloasHeadEnvelopeRequests[headRoot]
		return !active
	}, time.Second, time.Millisecond)
	waitForClaimedSelectedHeadEnvelope(context.Background(), cfg, store, request, nil, headRoot, 60*time.Millisecond, false)

	require.Equal(t, 2, requestCalls)
	require.Equal(t, 2, applyCalls)
	require.True(t, store.HasEnvelope(headRoot))
}

func TestClaimedSelectedHeadEnvelopeRetriesUntilSuccessAfterTwoEmptyResponses(t *testing.T) {
	cfg := &Cfg{}
	headRoot := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: headRoot}}
	store := &selectedHeadEnvelopeTestStore{envelopes: make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)}
	requestCalls := 0
	request := func(context.Context, [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
		requestCalls++
		if requestCalls < 3 {
			return map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{}, nil, nil
		}
		return map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{headRoot: envelope}, nil, nil
	}

	for range 3 {
		waitForClaimedSelectedHeadEnvelope(context.Background(), cfg, store, request, nil, headRoot, 10*time.Millisecond, false)
		require.Eventually(t, func() bool {
			cfg.gloasHeadEnvelopeRequestMu.Lock()
			defer cfg.gloasHeadEnvelopeRequestMu.Unlock()
			_, active := cfg.gloasHeadEnvelopeRequests[headRoot]
			return !active
		}, time.Second, time.Millisecond)
	}

	require.Equal(t, 3, requestCalls)
	require.True(t, store.HasEnvelope(headRoot))
}

func TestSelectedHeadEnvelopeRequestReleasesUnusedClaim(t *testing.T) {
	cfg := &Cfg{}
	headRoot := common.HexToHash("0x1234")
	claim, request, wait := claimSelectedHeadEnvelopeRequest(cfg, headRoot)
	require.True(t, request)
	require.True(t, wait)
	store := &selectedHeadEnvelopeTestStore{envelopes: map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{
		headRoot: {Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: headRoot}},
	}}

	waitForSelectedHeadEnvelope(context.Background(), store, nil, headRoot, time.Second, true, false, selectedHeadEnvelopeRequestHooks{
		done: func() { releaseSelectedHeadEnvelopeRequest(cfg, claim) },
	})

	cfg.gloasHeadEnvelopeRequestMu.Lock()
	_, claimed := cfg.gloasHeadEnvelopeRequests[headRoot]
	cfg.gloasHeadEnvelopeRequestMu.Unlock()
	require.False(t, claimed)
}

func TestGloasRecoveryUsesTargetForkVersion(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 9
	cfg.GloasForkEpoch = 10
	cfg.GloasForkVersion = 0x80000038
	cfg.InitializeForkSchedule()

	require.False(t, shouldRecoverMissingEnvelopes(&cfg, cfg.GloasForkEpoch*cfg.SlotsPerEpoch-1))
	require.True(t, shouldRecoverMissingEnvelopes(&cfg, cfg.GloasForkEpoch*cfg.SlotsPerEpoch))
}

func TestChainTipAnchorEnvelopeRetriesAfterUnavailableResponse(t *testing.T) {
	beaconCfg, anchorState, anchorBid, envelope, anchorRoot := validAnchorEnvelopeFixture(t, 1)
	anchorState.SetLatestExecutionPayloadBid(anchorBid)
	child := cltypes.NewSignedBeaconBlock(beaconCfg, clparams.GloasVersion)
	child.Block.Slot = anchorBid.Slot + 1
	child.Block.ParentRoot = anchorRoot
	child.Block.Body.SyncAggregate = cltypes.NewSyncAggregate()
	child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = anchorBid.BlockHash
	store := &anchorEnvelopeTestStore{root: anchorRoot, state: anchorState}
	requests := 0
	recoverAnchor := func(context.Context) error {
		requests++
		if requests == 2 {
			store.envelope = envelope
		}
		return nil
	}

	require.False(t, ensureAnchorEnvelopeForChild(context.Background(), store, recoverAnchor, child))
	require.False(t, store.HasEnvelope(anchorRoot))
	require.True(t, ensureAnchorEnvelopeForChild(context.Background(), store, recoverAnchor, child))
	require.True(t, store.HasEnvelope(anchorRoot))
	require.Equal(t, 2, requests)
}

func TestChainTipAnchorEnvelopeDoesNotNeedStateForRejectedAnchor(t *testing.T) {
	root := common.Hash{1}
	store := &anchorEnvelopeTestStore{root: root, rejected: true}
	child := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	child.Block.ParentRoot = root

	require.True(t, ensureAnchorEnvelopeForChild(t.Context(), store, nil, child))
}

func TestChainTipAnchorEnvelopeStopsRecoveryForInvalidPayload(t *testing.T) {
	for _, alreadyInvalid := range []bool{false, true} {
		t.Run(fmt.Sprintf("already invalid=%t", alreadyInvalid), func(t *testing.T) {
			cfg, anchor, bid, _, _ := validAnchorEnvelopeFixture(t, 1)
			anchor.SetLatestExecutionPayloadBid(bid)
			root, err := anchor.BlockRoot()
			require.NoError(t, err)
			store := newAnchorForkChoiceStore(t, cfg, anchor, nil)
			if alreadyInvalid {
				store.MarkPayloadInvalid(root, bid.BlockHash)
			}
			child := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
			child.Block.ParentRoot = root
			child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = bid.BlockHash
			requests := 0
			recoverAnchor := func(context.Context) error {
				requests++
				store.MarkPayloadInvalid(root, bid.BlockHash)
				return forkchoice.ErrInvalidExecutionPayloadEnvelope
			}

			require.True(t, ensureAnchorEnvelopeForChild(t.Context(), store, recoverAnchor, child))
			require.True(t, ensureAnchorEnvelopeForChild(t.Context(), store, recoverAnchor, child))
			require.False(t, store.HasEnvelope(root))
			if alreadyInvalid {
				require.Zero(t, requests)
			} else {
				require.Equal(t, 1, requests)
			}
		})
	}
}

func TestSelectedHeadEnvelopeRequestCoalescesOnlyWhileRequestIsActive(t *testing.T) {
	cfg := &Cfg{}
	firstHead := common.HexToHash("0x1234")
	secondHead := common.HexToHash("0x5678")

	firstAttempt, ok, wait := claimSelectedHeadEnvelopeRequest(cfg, firstHead)
	require.True(t, ok)
	require.True(t, wait)
	_, ok, wait = claimSelectedHeadEnvelopeRequest(cfg, firstHead)
	require.False(t, ok)
	require.True(t, wait)
	releaseSelectedHeadEnvelopeRequest(cfg, firstAttempt)
	secondAttempt, ok, wait := claimSelectedHeadEnvelopeRequest(cfg, firstHead)
	require.True(t, ok)
	require.True(t, wait)
	releaseSelectedHeadEnvelopeRequest(cfg, secondAttempt)
	observeSelectedHeadEnvelopeRequest(cfg, secondHead)
	observeSelectedHeadEnvelopeRequest(cfg, firstHead)
	thirdAttempt, ok, wait := claimSelectedHeadEnvelopeRequest(cfg, firstHead)
	require.True(t, ok)
	require.True(t, wait)
	releaseSelectedHeadEnvelopeRequest(cfg, thirdAttempt)

	observeSelectedHeadEnvelopeRequest(cfg, secondHead)
	secondHeadAttempt, ok, wait := claimSelectedHeadEnvelopeRequest(cfg, secondHead)
	require.True(t, ok)
	require.True(t, wait)
	releaseSelectedHeadEnvelopeRequest(cfg, secondHeadAttempt)
	staleReleaseAttempt, ok, wait := claimSelectedHeadEnvelopeRequest(cfg, firstHead)
	require.True(t, ok)
	require.True(t, wait)
	releaseSelectedHeadEnvelopeRequest(cfg, firstAttempt)
	_, ok, wait = claimSelectedHeadEnvelopeRequest(cfg, firstHead)
	require.False(t, ok)
	require.True(t, wait)
	releaseSelectedHeadEnvelopeRequest(cfg, staleReleaseAttempt)
}

func TestGloasRecoveryRetainsFailedRootAcrossCursorReset(t *testing.T) {
	cfg := &Cfg{}
	scanRoot := common.HexToHash("0x1234")
	missingRoot := common.HexToHash("0x5678")

	require.True(t, trackGloasEnvelopeRecoveryRoot(cfg, missingRoot))
	advanceGloasEnvelopeRecoveryCursor(cfg, scanRoot, false)
	require.Equal(t, scanRoot, cfg.gloasEnvelopeRecoveryCursor)

	advanceGloasEnvelopeRecoveryCursor(cfg, scanRoot, true)
	require.Equal(t, common.Hash{}, cfg.gloasEnvelopeRecoveryCursor)

	roots := nextGloasEnvelopeRecoveryBatch(cfg)
	require.Equal(t, [][32]byte{missingRoot}, roots)
	finishGloasEnvelopeRecoveryBatch(cfg, roots, func(common.Hash) bool { return false })
	require.Equal(t, [][32]byte{missingRoot}, nextGloasEnvelopeRecoveryBatch(cfg))

	finishGloasEnvelopeRecoveryBatch(cfg, roots, func(common.Hash) bool { return true })
	require.Empty(t, nextGloasEnvelopeRecoveryBatch(cfg))
}

func TestGloasRecoveryPendingQueueIsBoundedAndRotatesFailures(t *testing.T) {
	cfg := &Cfg{}
	for i := range maxGloasEnvelopeRecoveryPending {
		require.True(t, trackGloasEnvelopeRecoveryRoot(cfg, common.Hash{byte(i), byte(i >> 8)}))
	}
	newRoot := common.HexToHash("0xffff")
	require.True(t, trackGloasEnvelopeRecoveryRoot(cfg, newRoot))
	require.Contains(t, cfg.gloasEnvelopeRecoveryPending, newRoot)
	require.Len(t, cfg.gloasEnvelopeRecoveryPending, maxGloasEnvelopeRecoveryPending)

	first := nextGloasEnvelopeRecoveryBatch(cfg)
	require.Len(t, first, maxGloasAncestorVisitsPerCycle)
	require.Contains(t, first, [32]byte(newRoot))
	finishGloasEnvelopeRecoveryBatch(cfg, first, func(common.Hash) bool { return false })
	second := nextGloasEnvelopeRecoveryBatch(cfg)
	require.NotEqual(t, first[0], second[0])
	require.Equal(t, [32]byte{maxGloasAncestorVisitsPerCycle}, second[0])
	require.Len(t, cfg.gloasEnvelopeRecoveryPending, maxGloasEnvelopeRecoveryPending)

	finishGloasEnvelopeRecoveryBatch(cfg, second, func(common.Hash) bool { return true })
	require.Len(t, cfg.gloasEnvelopeRecoveryPending, maxGloasEnvelopeRecoveryPending-maxGloasAncestorVisitsPerCycle)
	require.True(t, trackGloasEnvelopeRecoveryRoot(cfg, common.HexToHash("0xfffe")))
}

func TestGloasRecoveryReleasesTerminalPayload(t *testing.T) {
	for _, verdict := range []string{"invalidated", "invalidated during recovery", "rejected"} {
		t.Run(verdict, func(t *testing.T) {
			cfg, graph, parentRoot, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusInvalidated, false)
			parent := graph.parents[parentRoot]
			envelope := graph.envelopes[parentRoot]
			delete(graph.envelopes, parentRoot)

			headRoot := addEmptySiblingHead(t, cfg, graph, parent)
			selectedRoot, _, err := cfg.forkChoice.GetHead(nil)
			require.NoError(t, err)
			require.Equal(t, headRoot, selectedRoot)

			switch verdict {
			case "invalidated":
				cfg.forkChoice.RecordGloasPayloadResult(parentRoot, envelope.Message.Payload, execution_client.PayloadStatusInvalidated, nil)
			case "rejected":
				cfg.forkChoice.RejectEnvelope(parentRoot)
			}
			peerRPC, sentinel := newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, envelope)
			cfg.rpc = peerRPC
			cfg.gloasEnvelopeRecoveryPending = []common.Hash{parentRoot}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			if verdict == "invalidated during recovery" {
				recoverMissingEnvelopes(ctx, cfg)
				waitForGloasEnvelopeRecovery(t, cfg)
			}
			for range 2 {
				recoverMissingEnvelopes(ctx, cfg)
				require.Equal(t, verdict == "rejected", cfg.forkChoice.IsEnvelopeRejected(parentRoot))
				require.False(t, cfg.forkChoice.IsBlockInvalid(parentRoot))
				status, _ := cfg.forkChoice.GetRecentExecutionPayloadStatusByRoot(parentRoot)
				require.Equal(t, verdict != "rejected", status == execution_client.PayloadStatusInvalidated)
				require.Empty(t, cfg.gloasEnvelopeRecoveryPending)
			}
			if verdict == "invalidated during recovery" {
				require.Equal(t, 1, sentinel.calls)
				require.Equal(t, 1, engine.newPayloadCalls)
			} else {
				require.Zero(t, sentinel.calls)
				require.Zero(t, engine.newPayloadCalls)
			}
		})
	}
}

// addEmptySiblingHead adds a head that does not build on the payload of parent.
func addEmptySiblingHead(t *testing.T, cfg *Cfg, graph *chainTipBatchForkGraph, parent *cltypes.SignedBeaconBlock) common.Hash {
	t.Helper()
	head := cltypes.NewSignedBeaconBlock(cfg.beaconCfg, clparams.GloasVersion)
	head.Block.Slot = parent.Block.Slot
	head.Block.ParentRoot = parent.Block.ParentRoot
	head.Block.StateRoot = parent.Block.StateRoot
	head.Block.Body.SignedExecutionPayloadBid.Message = parent.Block.Body.SignedExecutionPayloadBid.Message.Copy()
	head.Block.Body.SignedExecutionPayloadBid.Message.BlockHash[0] ^= 1
	graph.insertOnAdd = true
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), head, false, false, false))
	headRoot, err := head.Block.HashSSZ()
	require.NoError(t, err)
	return headRoot
}

type blockedRecovery struct {
	cfg        *Cfg
	graph      *chainTipBatchForkGraph
	sentinel   *chainTipBatchEnvelopeSentinel
	parentRoot common.Hash
	headRoot   common.Hash
	requests   atomic.Int32
	release    func()
}

// newBlockedRecoveryFixture leaves one pending root whose envelope request blocks until release or its context ends.
func newBlockedRecoveryFixture(t *testing.T) *blockedRecovery {
	t.Helper()
	cfg, graph, parentRoot, _, _, _ := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	envelope := graph.envelopes[parentRoot]
	delete(graph.envelopes, parentRoot)
	f := &blockedRecovery{cfg: cfg, graph: graph, parentRoot: parentRoot}
	f.headRoot = addEmptySiblingHead(t, cfg, graph, graph.parents[parentRoot])

	peerRPC, sentinel := newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, envelope)
	f.sentinel = sentinel
	released := make(chan struct{})
	f.release = sync.OnceFunc(func() { close(released) })
	sentinel.onRequest = func(ctx context.Context) error {
		f.requests.Add(1)
		select {
		case <-released:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	cfg.rpc = peerRPC
	cfg.gloasEnvelopeRecoveryPending = []common.Hash{parentRoot}
	t.Cleanup(func() {
		f.release()
		waitForGloasEnvelopeRecovery(t, cfg)
	})
	return f
}

// waitForRequests waits until the peers got count requests.
func (f *blockedRecovery) waitForRequests(t *testing.T, count int32) {
	t.Helper()
	require.Eventually(t, func() bool { return f.requests.Load() == count }, time.Second, time.Millisecond)
}

func waitForGloasEnvelopeRecovery(t *testing.T, cfg *Cfg) {
	t.Helper()
	require.Eventually(t, func() bool { return !cfg.gloasEnvelopeRecoveryBusy.Load() }, 5*time.Second, time.Millisecond)
}

func TestChainTipSyncDoesNotWaitForEnvelopeRecovery(t *testing.T) {
	f := newBlockedRecoveryFixture(t)
	cfg := f.cfg
	// The head has an envelope, so only the recovery asks peers.
	f.graph.envelopes[f.headRoot] = &cltypes.SignedExecutionPayloadEnvelope{}
	slot := f.graph.parents[f.parentRoot].Block.Slot
	args := Args{seenSlot: slot, targetSlot: slot}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	pass := func() {
		started := time.Now()
		require.NoError(t, chainTipSync(ctx, log.Root(), cfg, args))
		require.Less(t, time.Since(started), 2*time.Second, "chainTipSync waited for envelope recovery")
	}

	pass()
	f.waitForRequests(t, 1)
	pass()
	require.Never(t, func() bool { return f.requests.Load() > 1 }, 100*time.Millisecond, time.Millisecond)

	f.release()
	waitForGloasEnvelopeRecovery(t, cfg)
	require.True(t, cfg.forkChoice.HasEnvelope(f.parentRoot))
	pass()
	require.NotContains(t, cfg.gloasEnvelopeRecoveryPending, f.parentRoot)
}

func TestGloasRecoveryRetriesFailedBatch(t *testing.T) {
	f := newBlockedRecoveryFixture(t)

	for attempt := range int32(2) {
		ctx, cancel := context.WithCancel(t.Context())
		recoverMissingEnvelopes(ctx, f.cfg)
		f.waitForRequests(t, attempt+1)
		cancel()
		waitForGloasEnvelopeRecovery(t, f.cfg)
		require.False(t, f.cfg.forkChoice.HasEnvelope(f.parentRoot))
		require.Contains(t, f.cfg.gloasEnvelopeRecoveryPending, f.parentRoot)
	}
}

func TestGloasRecoveryKeepsStateWhileBatchIsInFlight(t *testing.T) {
	f := newBlockedRecoveryFixture(t)
	cfg := f.cfg
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	recoverMissingEnvelopes(ctx, cfg)
	f.waitForRequests(t, 1)

	// A pass would release this root and replace the head.
	unknown := common.HexToHash("0x99")
	cfg.gloasEnvelopeRecoveryPending = []common.Hash{unknown}
	cfg.gloasEnvelopeRecoveryCursor = unknown
	cfg.gloasEnvelopeRecoveryHead = unknown
	cfg.gloasEnvelopeRecoveryReplace = 5
	recoverMissingEnvelopes(ctx, cfg)

	require.Equal(t, []common.Hash{unknown}, cfg.gloasEnvelopeRecoveryPending)
	require.Equal(t, unknown, cfg.gloasEnvelopeRecoveryCursor)
	require.Equal(t, unknown, cfg.gloasEnvelopeRecoveryHead)
	require.Equal(t, 5, cfg.gloasEnvelopeRecoveryReplace)
	require.Never(t, func() bool { return f.requests.Load() > 1 }, 100*time.Millisecond, time.Millisecond)
}

func TestGloasRecoverySurvivesPanic(t *testing.T) {
	f := newBlockedRecoveryFixture(t)
	f.sentinel.onRequest = func(context.Context) error {
		f.requests.Add(1)
		panic("bad peer response")
	}

	for attempt := range int32(2) {
		recoverMissingEnvelopes(t.Context(), f.cfg)
		f.waitForRequests(t, attempt+1)
		waitForGloasEnvelopeRecovery(t, f.cfg)
	}
}

func TestGloasRecoveryAsksUntriedRootsFirstAfterFailedBatch(t *testing.T) {
	f := newBlockedRecoveryFixture(t)
	parent := f.graph.parents[f.parentRoot]
	var pending []common.Hash
	for i := range maxGloasAncestorVisitsPerCycle + 8 {
		block := cltypes.NewSignedBeaconBlock(f.cfg.beaconCfg, clparams.GloasVersion)
		block.Block.Slot = parent.Block.Slot
		block.Block.ProposerIndex = uint64(i + 1)
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		f.graph.parents[root] = block
		pending = append(pending, root)
	}
	f.cfg.gloasEnvelopeRecoveryPending = slices.Clone(pending)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	recoverMissingEnvelopes(ctx, f.cfg)
	f.waitForRequests(t, 1)
	cancel()
	waitForGloasEnvelopeRecovery(t, f.cfg)

	want := append(slices.Clone(pending[maxGloasAncestorVisitsPerCycle:]), pending[:maxGloasAncestorVisitsPerCycle]...)
	require.Equal(t, want, f.cfg.gloasEnvelopeRecoveryPending)
}

func TestFetchParentEnvelopesAsksOnceForRootWithUnknownBlock(t *testing.T) {
	cfg, graph, parentRoot, _, _, _ := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	peerRPC, sentinel := newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, graph.envelopes[parentRoot])
	cfg.rpc = peerRPC
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	unknownBlock := func(common.Hash) (*cltypes.SignedBeaconBlock, bool) { return nil, false }
	envelopes := make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)

	fetchParentEnvelopes(ctx, cfg, [][32]byte{parentRoot}, envelopes, make(map[common.Hash]string), network2.NewEnvelopeBlockValidator(cfg.beaconCfg, unknownBlock), cfg.rpc.BanPeerForInvalidData)

	require.Empty(t, envelopes)
	require.Equal(t, 1, sentinel.calls)
}

func TestGloasRecoveryPendingReleasesOnlyRootsOutsideForkChoiceOwnership(t *testing.T) {
	finalizedRoot := common.HexToHash("0x01")
	missingRoot := common.HexToHash("0x02")
	completeRoot := common.HexToHash("0x03")
	activeRoot := common.HexToHash("0x04")
	pending := []common.Hash{finalizedRoot, missingRoot, completeRoot, activeRoot}
	known := map[common.Hash]bool{
		finalizedRoot: true,
		completeRoot:  true,
		activeRoot:    true,
	}

	retained := retainActionableGloasEnvelopeRecoveryRoots(
		pending,
		func(root common.Hash) bool { return root == completeRoot },
		func(root common.Hash) bool { return known[root] },
	)

	require.Equal(t, []common.Hash{finalizedRoot, activeRoot}, retained)
	for i := len(retained); i < maxGloasEnvelopeRecoveryPending; i++ {
		retained = append(retained, common.Hash{byte(i), byte(i >> 8)})
	}
	cfg := &Cfg{gloasEnvelopeRecoveryPending: retained}
	cfg.gloasEnvelopeRecoveryPending = retainActionableGloasEnvelopeRecoveryRoots(
		cfg.gloasEnvelopeRecoveryPending,
		func(common.Hash) bool { return false },
		func(root common.Hash) bool { return root == activeRoot },
	)
	require.True(t, trackGloasEnvelopeRecoveryRoot(cfg, common.HexToHash("0xffff")))
}

func TestGloasRecoveryPendingEvictedRootCanBeRediscovered(t *testing.T) {
	cfg := &Cfg{}
	for i := range maxGloasEnvelopeRecoveryPending {
		require.True(t, trackGloasEnvelopeRecoveryRoot(cfg, common.Hash{byte(i), byte(i >> 8)}))
	}
	evicted := cfg.gloasEnvelopeRecoveryPending[0]
	newRoot := common.HexToHash("0xffff")
	require.True(t, trackGloasEnvelopeRecoveryRoot(cfg, newRoot))
	require.NotContains(t, cfg.gloasEnvelopeRecoveryPending, evicted)
	require.Contains(t, cfg.gloasEnvelopeRecoveryPending, newRoot)

	advanceGloasEnvelopeRecoveryCursor(cfg, common.HexToHash("0x1234"), true)
	require.True(t, trackGloasEnvelopeRecoveryRoot(cfg, evicted))
	require.Contains(t, cfg.gloasEnvelopeRecoveryPending, evicted)
	require.Len(t, cfg.gloasEnvelopeRecoveryPending, maxGloasEnvelopeRecoveryPending)
}

func TestGloasRecoveryScanRediscoversEvictedFinalizedRootWhileBlockIsRetained(t *testing.T) {
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.AltairForkEpoch = 0
	beaconCfg.BellatrixForkEpoch = 0
	beaconCfg.CapellaForkEpoch = 0
	beaconCfg.DenebForkEpoch = 0
	beaconCfg.ElectraForkEpoch = 0
	beaconCfg.FuluForkEpoch = 0
	beaconCfg.GloasForkEpoch = 0
	finalizedRoot := common.HexToHash("0x01")
	headRoot := common.HexToHash("0x02")
	parentExecutionHash := common.HexToHash("0x03")
	parentBody := cltypes.NewBeaconBody(&beaconCfg, clparams.GloasVersion)
	parentBody.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
		BlockHash: parentExecutionHash,
	}}
	headBody := cltypes.NewBeaconBody(&beaconCfg, clparams.GloasVersion)
	headBody.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
		ParentBlockHash: parentExecutionHash,
	}}
	blocks := map[common.Hash]*cltypes.SignedBeaconBlock{
		finalizedRoot: {Block: &cltypes.BeaconBlock{Slot: 10, Body: parentBody}},
		headRoot: {
			Block: &cltypes.BeaconBlock{Slot: 11, ParentRoot: finalizedRoot, Body: headBody},
		},
	}
	cfg := &Cfg{beaconCfg: &beaconCfg}
	require.True(t, trackGloasEnvelopeRecoveryRoot(cfg, finalizedRoot))
	for i := 1; i < maxGloasEnvelopeRecoveryPending; i++ {
		require.True(t, trackGloasEnvelopeRecoveryRoot(cfg, common.Hash{byte(i + 16), byte(i >> 8)}))
	}
	require.True(t, trackGloasEnvelopeRecoveryRoot(cfg, common.HexToHash("0xffff")))
	require.NotContains(t, cfg.gloasEnvelopeRecoveryPending, finalizedRoot)

	_, completed := scanGloasEnvelopeRecoveryAncestors(
		cfg,
		blocks[headRoot],
		headRoot,
		func(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
			block, ok := blocks[root]
			return block, ok
		},
		func(common.Hash) bool { return false },
	)

	require.True(t, completed)
	require.Contains(t, cfg.gloasEnvelopeRecoveryPending, finalizedRoot)
	require.Contains(t, nextGloasEnvelopeRecoveryBatch(cfg), [32]byte(finalizedRoot))
}

func TestPersistedEnvelopeMatchesExactIdentity(t *testing.T) {
	root := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = root
	store := mock_services.NewForkChoiceStorageMock(t)
	store.Envelopes[root] = envelope

	require.True(t, persistedEnvelopeMatches(store, root, envelope))
	different := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	different.Message.BeaconBlockRoot = root
	different.Signature[0] = 1
	require.False(t, persistedEnvelopeMatches(store, root, different))
}

type envelopeReadTestStore struct {
	forkchoice.ForkChoiceStorage
	onErr     error
	calls     int
	persisted *cltypes.SignedExecutionPayloadEnvelope
	readErr   error
}

func (s *envelopeReadTestStore) OnExecutionPayload(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error {
	s.calls++
	return s.onErr
}

func (s *envelopeReadTestStore) ReadEnvelopeFromDisk(common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	return s.persisted, s.readErr
}

type gloasCollectorTest struct {
	calls      int
	flushCalls int
	flushCtx   context.Context
	err        error
	flushErr   error
	onFlush    func()
}

func (c *gloasCollectorTest) AddGloasBlock(*cltypes.BeaconBlock, *cltypes.SignedExecutionPayloadEnvelope) error {
	c.calls++
	return c.err
}

func (c *gloasCollectorTest) AddBlock(*cltypes.BeaconBlock) error {
	c.calls++
	return c.err
}

func (c *gloasCollectorTest) Flush(ctx context.Context) error {
	c.flushCalls++
	c.flushCtx = ctx
	if c.onFlush != nil {
		c.onFlush()
	}
	return c.flushErr
}

func (c *gloasCollectorTest) HasBlock(uint64) bool {
	return false
}

func (c *gloasCollectorTest) HasBlockHash(uint64, common.Hash) bool {
	return false
}

func (c *gloasCollectorTest) Close() error {
	return nil
}

func TestProcessDownloadedGloasEnvelopeCollectorReconciliation(t *testing.T) {
	root := common.HexToHash("0x1234")
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = root
	block := &cltypes.BeaconBlock{Slot: 64}

	t.Run("busy admission gives the batch back to sync", func(t *testing.T) {
		store := &envelopeReadTestStore{onErr: fmt.Errorf("apply: %w", forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy)}
		collector := &gloasCollectorTest{}
		err := processDownloadedGloasEnvelope(t.Context(), log.Root(), store, collector, block, root, envelope, false, true, false)
		require.ErrorIs(t, err, forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy)
		require.Equal(t, 1, store.calls)
		require.Zero(t, collector.calls)
	})
	t.Run("busy tip is already queued for retry", func(t *testing.T) {
		store := &envelopeReadTestStore{onErr: fmt.Errorf("apply: %w", forkchoice.ErrExecutionPayloadEnvelopeAdmissionBusy)}
		collector := &gloasCollectorTest{}
		require.NoError(t, processDownloadedGloasEnvelope(t.Context(), log.Root(), store, collector, block, root, envelope, false, true, true))
		require.Zero(t, collector.calls)
	})
	t.Run("exact persisted duplicate", func(t *testing.T) {
		store := &envelopeReadTestStore{onErr: forkchoice.ErrIgnore, persisted: envelope}
		collector := &gloasCollectorTest{}
		require.NoError(t, processDownloadedGloasEnvelope(t.Context(), log.Root(), store, collector, block, root, envelope, true, false, false))
		require.Equal(t, 1, collector.calls)
	})
	t.Run("indices pending after persistence", func(t *testing.T) {
		store := &envelopeReadTestStore{onErr: forkchoice.ErrExecutionPayloadEnvelopeIndicesPending, persisted: envelope}
		collector := &gloasCollectorTest{}
		require.NoError(t, processDownloadedGloasEnvelope(t.Context(), log.Root(), store, collector, block, root, envelope, true, false, false))
		require.Equal(t, 1, collector.calls)
	})
	t.Run("mismatch", func(t *testing.T) {
		different := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
		different.Message.BeaconBlockRoot = root
		different.Signature[0] = 1
		store := &envelopeReadTestStore{onErr: forkchoice.ErrIgnore, persisted: different}
		collector := &gloasCollectorTest{}
		require.ErrorIs(t, processDownloadedGloasEnvelope(t.Context(), log.Root(), store, collector, block, root, envelope, true, false, false), forkchoice.ErrIgnore)
		require.Zero(t, collector.calls)
	})
	t.Run("read error", func(t *testing.T) {
		store := &envelopeReadTestStore{onErr: forkchoice.ErrIgnore, readErr: errors.New("disk unavailable")}
		collector := &gloasCollectorTest{}
		require.ErrorIs(t, processDownloadedGloasEnvelope(t.Context(), log.Root(), store, collector, block, root, envelope, true, false, false), forkchoice.ErrIgnore)
		require.Zero(t, collector.calls)
	})
	t.Run("validation failure", func(t *testing.T) {
		validationErr := errors.New("invalid execution payload")
		store := &envelopeReadTestStore{onErr: validationErr}
		collector := &gloasCollectorTest{}
		require.ErrorIs(t, processDownloadedGloasEnvelope(t.Context(), log.Root(), store, collector, block, root, envelope, true, false, false), validationErr)
		require.Zero(t, collector.calls)
	})
	t.Run("collector error", func(t *testing.T) {
		store := &envelopeReadTestStore{}
		collector := &gloasCollectorTest{err: errors.New("collector failed")}
		err := processDownloadedGloasEnvelope(t.Context(), log.Root(), store, collector, block, root, envelope, true, false, false)
		require.ErrorContains(t, err, "collector failed")
	})
}

func TestProcessDownloadedBlockBatchesRetainsFrontierForEnvelopeLocalFailure(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	cfg.GloasForkEpoch = 0
	cfg.GloasForkVersion = 0x80000038
	cfg.InitializeForkSchedule()

	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	block.Block.Slot = 64
	bodyRoot, err := block.Block.Body.HashSSZ()
	require.NoError(t, err)
	anchorState := state2.New(&cfg)
	anchorState.SetVersion(clparams.GloasVersion)
	require.NoError(t, anchorState.SetSlot(block.Block.Slot))
	anchorState.SetGenesisValidatorsRoot(common.HexToHash("0x01"))
	anchorState.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{
		Slot:          block.Block.Slot,
		ProposerIndex: block.Block.ProposerIndex,
		ParentRoot:    block.Block.ParentRoot,
		Root:          block.Block.StateRoot,
		BodyRoot:      bodyRoot,
	})
	store := newAnchorForkChoiceStore(t, &cfg, anchorState, nil)
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	collector := &gloasCollectorTest{}
	stageCfg := &Cfg{
		beaconCfg:      &cfg,
		forkChoice:     store,
		indiciesDB:     mdbxtest.NewTestDB(t, dbcfg.ChainDB),
		blockCollector: collector,
	}

	frontier, _, err := processDownloadedBlockBatches(
		t.Context(), t.Context(),
		log.Root(),
		stageCfg,
		10,
		true,
		[]*cltypes.SignedBeaconBlock{block},
		map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{blockRoot: nil},
	)

	require.Error(t, err)
	require.ErrorIs(t, err, network2.ErrUnattributableProcess)
	require.ErrorContains(t, err, "nil execution payload envelope")
	require.Equal(t, uint64(10), frontier)
	require.Zero(t, collector.calls)
}

func TestGloasVerificationItemFailureOnlyStopsOnCancellation(t *testing.T) {
	completeBatch := true
	require.True(t, continueGloasVerificationAfterItemFailure(context.Background(), &completeBatch))
	require.True(t, completeBatch)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	completeBatch = true
	require.False(t, continueGloasVerificationAfterItemFailure(canceled, &completeBatch))
	require.False(t, completeBatch)
}

func TestGloasVerificationImmediateFailureDoesNotFreezeBatch(t *testing.T) {
	completeBatch := true
	processed := 0
	items := []*gloasVerificationItem{{}, {}}
	process := func(gloasVerificationItem) bool {
		processed++
		if processed == 1 {
			return continueGloasVerificationAfterItemFailure(context.Background(), &completeBatch)
		}
		return true
	}

	processImmediateGloasVerificationItems(items[0], items[1], process, &completeBatch)

	require.Equal(t, 2, processed)
	require.True(t, completeBatch)
}

func TestBlockSupportsExecutionPayloadEnvelopeUsesBlockVersion(t *testing.T) {
	require.False(t, blockSupportsExecutionPayloadEnvelope(nil))
	require.False(t, blockSupportsExecutionPayloadEnvelope(&cltypes.SignedBeaconBlock{}))
	require.False(t, blockSupportsExecutionPayloadEnvelope(&cltypes.SignedBeaconBlock{
		Block: &cltypes.BeaconBlock{Body: &cltypes.BeaconBody{Version: clparams.FuluVersion}},
	}))
	require.True(t, blockSupportsExecutionPayloadEnvelope(&cltypes.SignedBeaconBlock{
		Block: &cltypes.BeaconBlock{Body: &cltypes.BeaconBody{Version: clparams.GloasVersion}},
	}))
}

func TestGloasNewPayloadArgsUseEmptyVersionedHashes(t *testing.T) {
	cfg, anchor, bid, env, _ := validAnchorEnvelopeFixture(t, 1)
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().NewPayload(gomock.Any(), env.Message.Payload, &bid.ParentBlockRoot, []common.Hash{}, []hexutil.Bytes{}).
		Return(execution_client.PayloadStatusValidated, nil)
	store := newAnchorForkChoiceStore(t, cfg, anchor, engine)

	status, err := validateAnchorPayloadWithEL(t.Context(), &Cfg{beaconCfg: cfg, gloasPayloadValidator: store}, bid, env)
	require.NoError(t, err)
	require.EqualValues(t, execution_client.PayloadStatusValidated, status)

	block := &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Body: &cltypes.BeaconBody{Version: clparams.GloasVersion}}}
	block.Block.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: bid}
	chainTipHashes, _, err := buildGloasNewPayloadArgs(&Cfg{beaconCfg: cfg}, block, env)
	require.NoError(t, err)
	require.NotNil(t, chainTipHashes)
	require.Empty(t, chainTipHashes)
}

func TestWaitForSelectedHeadEnvelopeDoesNotRequestUnclaimedHead(t *testing.T) {
	store := &selectedHeadEnvelopeTestStore{envelopes: make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)}
	requests := make(chan struct{}, 1)
	waitForSelectedHeadEnvelope(context.Background(), store, func(context.Context, [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
		requests <- struct{}{}
		return nil, nil, nil
	}, common.HexToHash("0x1234"), time.Millisecond, false, false, selectedHeadEnvelopeRequestHooks{})

	select {
	case <-requests:
		t.Fatal("unclaimed head triggered a peer request")
	default:
	}
}

func TestWaitForSelectedHeadEnvelopeBoundsEmptyPeerResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &selectedHeadEnvelopeTestStore{envelopes: make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)}
		requests := make(chan struct{}, 1)
		start := time.Now()
		waitForSelectedHeadEnvelope(context.Background(), store, func(requestCtx context.Context, _ [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
			requests <- struct{}{}
			<-requestCtx.Done()
			return nil, nil, requestCtx.Err()
		}, common.HexToHash("0x1234"), 10*time.Millisecond, true, false, selectedHeadEnvelopeRequestHooks{})

		require.Equal(t, 10*time.Millisecond, time.Since(start))
		require.Len(t, requests, 1)
	})
}

func TestWaitForSelectedHeadEnvelopeDoesNotJoinLateRequester(t *testing.T) {
	headRoot := common.HexToHash("0x1234")
	store := &selectedHeadEnvelopeTestStore{envelopes: make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)}
	release := make(chan struct{})
	requestDone := make(chan struct{})
	returned := make(chan struct{})
	go func() {
		waitForSelectedHeadEnvelope(context.Background(), store, func(context.Context, [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
			defer close(requestDone)
			<-release
			return map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{
				headRoot: {Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: headRoot}},
			}, nil, nil
		}, headRoot, 10*time.Millisecond, true, false, selectedHeadEnvelopeRequestHooks{})
		close(returned)
	}()

	select {
	case <-returned:
	case <-time.After(100 * time.Millisecond):
		close(release)
		<-returned
		t.Fatal("selected-head wait joined a late requester")
	}
	close(release)
	<-requestDone
	require.False(t, store.HasEnvelope(headRoot))
}

func TestForwardSyncRecoversAnchorForPendingFullChild(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	f.cfg.caplinConfig.DisabledCheckpointSync = true
	cfg, child, anchorRoot, sentinel := f.cfg, f.full, f.parentRoot, f.sentinel
	anchor := f.graph.parentState
	signTestBlock(t, anchor, testProposerKey(t), child)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	frontier, _, err := processDownloadedBlockBatches(ctx, ctx, log.Root(), cfg, anchor.Slot(), false, []*cltypes.SignedBeaconBlock{child}, nil)

	require.NoError(t, err)
	require.Equal(t, anchor.Slot(), frontier)
	require.True(t, store.HasEnvelope(anchorRoot))
	require.Equal(t, 1, sentinel.calls)
	require.Equal(t, 1, engine.newPayloadCalls)

	frontier, _, err = processDownloadedBlockBatches(ctx, ctx, log.Root(), cfg, frontier, false, []*cltypes.SignedBeaconBlock{child}, nil)

	require.NoError(t, err)
	require.Equal(t, child.Block.Slot, frontier)
	require.Equal(t, 1, sentinel.calls)
	require.Equal(t, 1, engine.newPayloadCalls)
}

// The checkpoint anchor has only a header in fork choice, so a download part for a gap whose fork block is a child of the
// anchor recovers the anchor envelope from the checkpoint state first, through the child's signature gate. A child that
// does not build on the anchor's payload needs no envelope, and one whose signature cannot be checked gets the short
// fetch budget.
func TestChainTipGapDownloadPartRecoversTheAnchorEnvelope(t *testing.T) {
	for _, tc := range []gapEnvelopeCase{
		{name: "signed", signed: true, fetched: true},
		{name: "unsigned", invalid: true},
		{name: "signature not checkable", uncheckable: true, fetched: true},
		{name: "child of an empty anchor payload", empty: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _, _ := newAnchorGateFixture(t)
			fork := f.full
			if tc.empty {
				fork = f.empty
			}
			if tc.uncheckable {
				// The anchor state's proposer lookahead does not reach the slot.
				fork.Block.Slot += 3 * f.cfg.beaconCfg.SlotsPerEpoch
			}
			if tc.signed {
				signTestBlock(t, f.graph.parentState, testProposerKey(t), fork)
			}
			gap := f.openGap(fork)
			if tc.fetched {
				failed, cancel := context.WithCancel(t.Context())
				cancel()
				download := chainTipGapPart(failed, failed, log.Root(), f.cfg)
				require.False(t, download)
				require.Same(t, gap, f.cfg.chainTipGap, "a failed fetch counts towards chainTipGapEnvelopeFails")
				require.Equal(t, 1, gap.envelopeFails)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			download := chainTipGapPart(ctx, ctx, log.Root(), f.cfg)

			f.requireGapDownload(t, gap, download, tc)
		})
	}
}

func TestEnsureAnchorEnvelopeReadsDiskAfterRestart(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		t.Run(fmt.Sprintf("corrupt=%t", corrupt), func(t *testing.T) {
			cfg, anchor, bid, envelope, _ := validAnchorEnvelopeFixture(t, 1)
			cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
			cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0
			cfg.InitializeForkSchedule()
			anchor.SetLatestExecutionPayloadBid(bid)
			anchor.SetLatestBlockHash(bid.ParentBlockHash)
			root, err := anchor.BlockRoot()
			require.NoError(t, err)
			envelope.Message.BeaconBlockRoot = root
			key, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
			require.NoError(t, err)
			signAnchorEnvelope(t, anchor, key, envelope, bid.Slot)

			fs := afero.NewMemMapFs()
			graph, err := fork_graph.NewForkGraphDisk(anchor, nil, fs, beacon_router_configuration.RouterConfiguration{})
			require.NoError(t, err)
			require.NoError(t, graph.DumpEnvelopeOnDisk(root, envelope))
			require.True(t, graph.HasEnvelope(root))
			if corrupt {
				require.NoError(t, afero.WriteFile(fs, fmt.Sprintf("%x.envelope.snappy_ssz", root), []byte("corrupt"), 0o600))
			}

			restartedGraph, err := fork_graph.NewForkGraphDisk(anchor, nil, fs, beacon_router_configuration.RouterConfiguration{})
			require.NoError(t, err)
			store, err := forkchoice.NewForkChoiceStore(nil, anchor, nil, pool.NewOperationsPool(cfg), restartedGraph, beaconevents.NewEventEmitter(), nil, nil,
				public_keys_registry.NewInMemoryPublicKeysRegistry(), validator_params.NewValidatorParams(), false, nil)
			require.NoError(t, err)
			require.False(t, store.HasEnvelope(root))
			clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
			sentinel := &chainTipBatchEnvelopeSentinel{}
			if corrupt {
				sentinel.response = encodeEnvelopeResponse(t, cfg, envelope)
			}
			stageCfg := &Cfg{
				beaconCfg: cfg, forkChoice: store,
				caplinConfig: clparams.CaplinConfig{DisabledCheckpointSync: true},
				rpc:          rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock),
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			require.NoError(t, ensureAnchorEnvelopeOnce(ctx, ctx, stageCfg, nil))

			require.True(t, store.HasEnvelope(root))
			if corrupt {
				require.Equal(t, 1, sentinel.calls)
			} else {
				require.Zero(t, sentinel.calls)
			}
			stored, err := store.ReadEnvelopeFromDisk(root)
			require.NoError(t, err)
			require.Equal(t, envelope.Signature, stored.Signature)
		})
	}
}

const anchorEnvelopePath = "/eth/v1/beacon/execution_payload_envelopes/"

type checkpointEnvelopes struct {
	envelopes map[string][]byte
	paths     []string
}

func (c *checkpointEnvelopes) RoundTrip(req *http.Request) (*http.Response, error) {
	c.paths = append(c.paths, req.URL.Path)
	body, ok := c.envelopes[req.URL.Path]
	status := http.StatusOK
	if !ok {
		status = http.StatusNotFound
	}
	return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(body)), Request: req}, nil
}

func useCheckpointEnvelopes(t *testing.T, cfg *Cfg, envelopes map[string][]byte) *checkpointEnvelopes {
	transport := &checkpointEnvelopes{envelopes: envelopes}
	previous, urls := http.DefaultTransport, clparams.ConfigurableCheckpointsURLs
	t.Cleanup(func() { http.DefaultTransport, clparams.ConfigurableCheckpointsURLs = previous, urls })
	http.DefaultTransport = transport
	clparams.ConfigurableCheckpointsURLs = []string{"http://checkpoint.invalid"}
	cfg.caplinConfig.DisabledCheckpointSync = false
	return transport
}

func TestEnsureAnchorEnvelopeAsksHTTPByRoot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, store, engine := newAnchorGateFixture(t)
		engine.payloadStatus = execution_client.PayloadStatusNotValidated
		f.sentinel.response = nil
		anchorBytes, err := f.envelope.EncodeSSZ(nil)
		require.NoError(t, err)
		f.envelope.Message.BeaconBlockRoot = common.Hash{0x99}
		finalizedBytes, err := f.envelope.EncodeSSZ(nil)
		require.NoError(t, err)
		path := anchorEnvelopePath + f.parentRoot.Hex()
		checkpoint := useCheckpointEnvelopes(t, f.cfg, map[string][]byte{path: anchorBytes, anchorEnvelopePath + "finalized": finalizedBytes})

		err = ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil)

		assert.True(t, store.HasEnvelope(f.parentRoot))
		assert.Equal(t, 1, engine.newPayloadCalls)
		assert.Equal(t, []string{path}, checkpoint.paths)
		assert.Zero(t, f.sentinel.calls)
		require.NoError(t, err)
	})
}

func TestEnsureAnchorEnvelopeRejectsBlobMismatchBeforeStorage(t *testing.T) {
	for _, withEngine := range []bool{false, true} {
		for _, fromHTTP := range []bool{false, true} {
			t.Run(fmt.Sprintf("engine=%t,http=%t", withEngine, fromHTTP), func(t *testing.T) {
				cfg, anchor, bid, envelope, _ := validAnchorEnvelopeFixture(t, 1)
				cfg.AltairForkEpoch = 0
				cfg.BellatrixForkEpoch = 0
				cfg.CapellaForkEpoch = 0
				cfg.DenebForkEpoch = 0
				cfg.ElectraForkEpoch = 0
				cfg.FuluForkEpoch = 0
				cfg.InitializeForkSchedule()
				bid.BlobKzgCommitments.Append(&cltypes.KZGCommitment{1})
				anchor.SetLatestExecutionPayloadBid(bid)
				anchor.SetLatestBlockHash(bid.ParentBlockHash)
				root, err := anchor.BlockRoot()
				require.NoError(t, err)
				envelope.Message.BeaconBlockRoot = root
				key, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
				require.NoError(t, err)
				signAnchorEnvelope(t, anchor, key, envelope, bid.Slot)
				engine := &testExecutionEngine{payloadStatus: execution_client.PayloadStatusValidated}
				var executionClient execution_client.ExecutionEngine
				if withEngine {
					executionClient = engine
				}
				store := newAnchorForkChoiceStore(t, cfg, anchor, executionClient)
				clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
				digest, err := clock.ComputeForkDigest(0)
				require.NoError(t, err)
				var response bytes.Buffer
				require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, digest[:]...))
				sentinel := &chainTipBatchEnvelopeSentinel{response: response.Bytes()}
				var httpHits atomic.Int32
				if fromHTTP {
					envelopeBytes, err := envelope.EncodeSSZ(nil)
					require.NoError(t, err)
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						httpHits.Add(1)
						_, _ = w.Write(envelopeBytes)
					}))
					t.Cleanup(server.Close)
					previousURLs := clparams.ConfigurableCheckpointsURLs
					clparams.ConfigurableCheckpointsURLs = []string{server.URL, server.URL, server.URL}
					t.Cleanup(func() { clparams.ConfigurableCheckpointsURLs = previousURLs })
				}
				stageCfg := &Cfg{
					beaconCfg: cfg, forkChoice: store, executionClient: executionClient, gloasPayloadValidator: store,
					caplinConfig: clparams.CaplinConfig{DisabledCheckpointSync: !fromHTTP},
					rpc:          rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock),
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()

				err = ensureAnchorEnvelopeOnce(ctx, ctx, stageCfg, nil)

				require.ErrorIs(t, err, misc.ErrMismatchBlobHashes)
				require.True(t, store.IsEnvelopeRejected(root))
				require.False(t, store.HasEnvelope(root))
				require.Equal(t, bid.ParentBlockHash, store.GetFinalizedExecutionHash(root))
				require.Zero(t, engine.newPayloadCalls)
				wantHTTP, wantP2P := int32(0), 1
				if fromHTTP {
					wantHTTP, wantP2P = 1, 0
				}
				require.Equal(t, wantHTTP, httpHits.Load())
				require.Equal(t, wantP2P, sentinel.calls)
				sentinel.requireNoBans(t)
				require.ErrorIs(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), stageCfg, nil), forkchoice.ErrInvalidExecutionPayloadEnvelope)
				require.Equal(t, wantHTTP, httpHits.Load())
				require.Equal(t, wantP2P, sentinel.calls)
			})
		}
	}
}

func TestEnsureAnchorEnvelopeOfEmptyAnchorIsNotAnError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, store, _ := newAnchorGateFixture(t)
		f.sentinel.response = nil
		checkpoint := useCheckpointEnvelopes(t, f.cfg, nil)

		require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil))

		require.False(t, store.HasEnvelope(f.parentRoot))
		require.Equal(t, []string{anchorEnvelopePath + f.parentRoot.Hex()}, checkpoint.paths)
		require.Positive(t, f.sentinel.calls)
	})
}

func TestEnsureAnchorEnvelopeBansPeerServingInvalidEnvelope(t *testing.T) {
	bumpBlockHash := func(_ *testing.T, _ *state2.CachingBeaconState, _ *cltypes.ExecutionPayloadBid, e *cltypes.SignedExecutionPayloadEnvelope) {
		e.Message.Payload.BlockHash[0]++
	}
	for _, tc := range []struct {
		name     string
		corrupt  func(*testing.T, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid, *cltypes.SignedExecutionPayloadEnvelope)
		fromP2P  bool
		fromHTTP bool
		wantBan  bool
		wantErr  error
	}{
		{
			name:    "bid mismatch",
			fromP2P: true,
			wantBan: true,
			corrupt: bumpBlockHash,
		},
		{
			name:    "bad signature",
			fromP2P: true,
			wantBan: true,
			corrupt: func(t *testing.T, anchor *state2.CachingBeaconState, bid *cltypes.ExecutionPayloadBid, e *cltypes.SignedExecutionPayloadEnvelope) {
				wrongKey, err := bls.NewPrivateKeyFromIKM([]byte("11234567890123456789012345678901"))
				require.NoError(t, err)
				signAnchorEnvelope(t, anchor, wrongKey, e, bid.Slot)
			},
		},
		{
			name:    "derived payload mismatch",
			fromP2P: true,
			wantBan: true,
			corrupt: func(_ *testing.T, _ *state2.CachingBeaconState, _ *cltypes.ExecutionPayloadBid, e *cltypes.SignedExecutionPayloadEnvelope) {
				e.Message.Payload.GasUsed++
			},
		},
		{
			name:    "validly signed derived payload mismatch",
			fromP2P: true,
			corrupt: func(t *testing.T, anchor *state2.CachingBeaconState, bid *cltypes.ExecutionPayloadBid, e *cltypes.SignedExecutionPayloadEnvelope) {
				key, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
				require.NoError(t, err)
				e.Message.Payload.GasUsed++
				signAnchorEnvelope(t, anchor, key, e, bid.Slot)
			},
		},
		{
			name:     "http served invalid envelope",
			fromHTTP: true,
			corrupt:  bumpBlockHash,
		},
		{
			name:    "stored invalid envelope",
			wantErr: cltypes.ErrEnvelopeBidMismatch,
			corrupt: bumpBlockHash,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := func(t *testing.T) {
				cfg, anchor, bid, envelope, _ := validAnchorEnvelopeFixture(t, 1)
				anchor.SetLatestExecutionPayloadBid(bid)
				anchor.SetLatestBlockHash(bid.ParentBlockHash)
				root, err := anchor.BlockRoot()
				require.NoError(t, err)
				envelope.Message.BeaconBlockRoot = root
				key, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
				require.NoError(t, err)
				signAnchorEnvelope(t, anchor, key, envelope, bid.Slot)
				validResponse := encodeEnvelopeResponse(t, cfg, envelope)
				tc.corrupt(t, anchor, bid, envelope)
				clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
				sentinel := &chainTipBatchEnvelopeSentinel{}
				var store *forkchoice.ForkChoiceStore
				switch {
				case tc.fromP2P:
					sentinel.response = encodeEnvelopeResponse(t, cfg, envelope)
					store = newAnchorForkChoiceStore(t, cfg, anchor, nil)
				case tc.fromHTTP:
					sentinel.response = validResponse
					store = newAnchorForkChoiceStore(t, cfg, anchor, nil)
				default:
					fs := afero.NewMemMapFs()
					graph, err := fork_graph.NewForkGraphDisk(anchor, nil, fs, beacon_router_configuration.RouterConfiguration{})
					require.NoError(t, err)
					require.NoError(t, graph.DumpEnvelopeOnDisk(root, envelope))
					store, err = forkchoice.NewForkChoiceStore(nil, anchor, nil, pool.NewOperationsPool(cfg), graph, beaconevents.NewEventEmitter(), nil, nil,
						public_keys_registry.NewInMemoryPublicKeysRegistry(), validator_params.NewValidatorParams(), false, nil)
					require.NoError(t, err)
				}
				var httpHits atomic.Int64
				if tc.fromHTTP {
					envelopeBytes, err := envelope.EncodeSSZ(nil)
					require.NoError(t, err)
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						httpHits.Add(1)
						w.Header().Set("Eth-Consensus-Version", "gloas")
						_, _ = w.Write(envelopeBytes)
					}))
					t.Cleanup(server.Close)
					previousURLs := clparams.ConfigurableCheckpointsURLs
					clparams.ConfigurableCheckpointsURLs = []string{server.URL}
					t.Cleanup(func() { clparams.ConfigurableCheckpointsURLs = previousURLs })
				}
				stageCfg := &Cfg{
					beaconCfg: cfg, forkChoice: store, gloasPayloadValidator: store,
					caplinConfig: clparams.CaplinConfig{DisabledCheckpointSync: !tc.fromHTTP},
					rpc:          rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock),
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()

				err = ensureAnchorEnvelopeOnce(ctx, ctx, stageCfg, nil)
				switch {
				case tc.fromHTTP:
					require.NoError(t, err)
					require.True(t, store.HasEnvelope(root))
				case tc.wantErr != nil:
					require.ErrorIs(t, err, tc.wantErr)
				default:
					require.Error(t, err)
				}

				if tc.wantBan {
					sentinel.requireBans(t, "envelope-peer")
				} else {
					sentinel.requireNoBans(t)
				}
				switch {
				case tc.fromHTTP:
					require.Equal(t, 1, sentinel.calls)
					require.Positive(t, httpHits.Load())
				case !tc.fromP2P:
					require.Zero(t, sentinel.calls)
				}
			}
			if tc.fromHTTP {
				// A goroutine that waits on the network keeps the synctest clock from moving.
				run(t)
				return
			}
			synctest.Test(t, run)
		})
	}
}

func TestAnchorPayloadDecodeFailureIsTerminal(t *testing.T) {
	for _, tx := range []struct {
		name   string
		txType byte
	}{
		{name: "blob", txType: types.BlobTxType},
		{name: "frame", txType: types.FrameTxType},
	} {
		for _, mode := range []struct {
			name       string
			stored     bool
			withEngine bool
		}{
			{name: "recovery", withEngine: true},
			{name: "stored retry", stored: true, withEngine: true},
			{name: "recovery without engine"},
		} {
			t.Run(tx.name+"/"+mode.name, func(t *testing.T) {
				cfg, anchor, bid, envelope, _ := validAnchorEnvelopeFixture(t, 1)
				cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
				cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0
				cfg.InitializeForkSchedule()
				payload := envelope.Message.Payload
				payload.Transactions = solid.NewProgressiveTransactionsSSZFromTransactions([][]byte{{tx.txType, 0xc0}})
				requestsHash := cltypes.ComputeExecutionRequestHash(cltypes.GetExecutionRequestsList(cfg, envelope.Message.ExecutionRequests))
				var err error
				payload.BlockHash, err = payload.ComputeBlockHash(&bid.ParentBlockRoot, requestsHash, nil)
				require.NoError(t, err)
				bid.BlockHash = payload.BlockHash
				anchor.SetLatestExecutionPayloadBid(bid)
				anchor.SetLatestBlockHash(bid.ParentBlockHash)
				root, err := anchor.BlockRoot()
				require.NoError(t, err)
				envelope.Message.BeaconBlockRoot = root
				key, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
				require.NoError(t, err)
				signAnchorEnvelope(t, anchor, key, envelope, bid.Slot)
				require.NoError(t, cltypes.ValidateGloasEnvelopeAgainstBid(cfg, root, bid, envelope))
				require.NoError(t, verifyAnchorEnvelopeSignature(cfg, anchor, envelope, bid.Slot))
				err = forkchoice.ValidatePayloadBlobHashes(payload, bid.VersionedHashes())
				require.Error(t, err)
				require.NotErrorIs(t, err, misc.ErrMismatchBlobHashes)

				engine := &testExecutionEngine{payloadStatus: execution_client.PayloadStatusValidated}
				var executionClient execution_client.ExecutionEngine
				if mode.withEngine {
					executionClient = engine
				}
				store := newAnchorForkChoiceStore(t, cfg, anchor, executionClient)
				stageCfg := &Cfg{beaconCfg: cfg, forkChoice: store, executionClient: executionClient, gloasPayloadValidator: engine}
				if mode.stored {
					require.NoError(t, store.StoreAnchorEnvelope(root, envelope))
					retryUnverifiedAnchorPayload(t.Context(), stageCfg)
				} else {
					clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
					digest, err := clock.ComputeForkDigest(0)
					require.NoError(t, err)
					var response bytes.Buffer
					require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, digest[:]...))
					sentinel := &chainTipBatchEnvelopeSentinel{response: response.Bytes()}
					stageCfg.caplinConfig.DisabledCheckpointSync = true
					stageCfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), sentinel, cfg, clock)
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()

					err = ensureAnchorEnvelopeOnce(ctx, ctx, stageCfg, nil)

					require.ErrorIs(t, err, forkchoice.ErrInvalidExecutionPayloadEnvelope)
					require.Equal(t, 1, sentinel.calls)
					require.False(t, store.HasEnvelope(root))
					require.ErrorIs(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), stageCfg, nil), forkchoice.ErrInvalidExecutionPayloadEnvelope)
					require.Equal(t, 1, sentinel.calls)
				}

				status, ok := store.GetRecentExecutionPayloadStatusByRoot(root)
				require.True(t, ok)
				require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
				status, ok = store.GetRecentExecutionPayloadStatus(payload.BlockHash)
				require.True(t, ok)
				require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
				require.False(t, store.IsBlockInvalid(root))
				require.False(t, store.IsEnvelopeRejected(root))
				require.Equal(t, bid.ParentBlockHash, store.GetFinalizedExecutionHash(store.FinalizedCheckpoint().Root))
				require.Equal(t, bid.ParentBlockHash, store.GetFinalizedExecutionHash(store.JustifiedCheckpoint().Root))
				executionHead, ready := store.GetExecutionHead(forkchoice.ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusEmpty})
				require.True(t, ready)
				require.Equal(t, bid.ParentBlockHash, executionHead)
				require.Zero(t, engine.newPayloadCalls)

				retryUnverifiedAnchorPayload(t.Context(), stageCfg)
				require.Zero(t, engine.newPayloadCalls, "an invalid payload must not be validated again")
			})
		}
	}
}

func TestValidateAndRecordAnchorEnvelopeRejectsBlobMismatch(t *testing.T) {
	cfg, anchor, bid, envelope, _ := validAnchorEnvelopeFixture(t, 1)
	m := execmoduletester.New(t)
	engine, err := execution_client.NewExecutionClientEngineLocal(nil, chainreader.NewChainReaderEth1(m.ChainConfig, m.ExecModule, time.Second), nil, cfg)
	require.NoError(t, err)
	payload := envelope.Message.Payload
	payload.ParentHash = m.Genesis.Hash()
	payload.BlockNumber = 1
	payload.BlobGasUsed = misc.GetBlobGasUsed(1)
	requestsHash := cltypes.ComputeExecutionRequestHash(cltypes.GetExecutionRequestsList(cfg, envelope.Message.ExecutionRequests))
	payload.BlockHash = anchorPayloadHeaderHash(t, payload, bid.ParentBlockRoot, requestsHash)
	bid.ParentBlockHash, bid.BlockHash = payload.ParentHash, payload.BlockHash
	bid.BlobKzgCommitments.Append(&cltypes.KZGCommitment{1})
	anchor.SetLatestExecutionPayloadBid(bid)
	anchor.SetLatestBlockHash(bid.ParentBlockHash)
	root, err := anchor.BlockRoot()
	require.NoError(t, err)
	envelope.Message.BeaconBlockRoot = root
	key, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
	require.NoError(t, err)
	signAnchorEnvelope(t, anchor, key, envelope, bid.Slot)
	store := newAnchorForkChoiceStore(t, cfg, anchor, nil)
	stageCfg := &Cfg{beaconCfg: cfg, forkChoice: store, executionClient: engine}
	header, err := payload.RlpHeader(&bid.ParentBlockRoot, requestsHash, nil)
	require.NoError(t, err)
	require.NoError(t, engine.InsertBlock(t.Context(), types.NewBlockWithHeader(header, nil)))

	t.Run("wrong signing key", func(t *testing.T) {
		wrongKey, err := bls.NewPrivateKeyFromIKM([]byte("11234567890123456789012345678901"))
		require.NoError(t, err)
		invalidEnvelope := *envelope
		signAnchorEnvelope(t, anchor, wrongKey, &invalidEnvelope, bid.Slot)

		terminal, err := validateAndRecordAnchorEnvelope(stageCfg, anchor, root, bid, &invalidEnvelope)
		require.ErrorContains(t, err, "invalid builder signature")
		require.False(t, terminal)
		require.False(t, store.IsEnvelopeRejected(root))
		require.False(t, store.IsBlockInvalid(root))
		m.ExecModule.Drain()
		bodies, err := engine.GetBodiesByHashes(t.Context(), []common.Hash{payload.BlockHash})
		require.NoError(t, err)
		require.NotNil(t, bodies[0], "a bad signature must preserve the stored body")
	})

	terminal, err := validateAndRecordAnchorEnvelope(stageCfg, anchor, root, bid, envelope)
	require.ErrorIs(t, err, misc.ErrMismatchBlobHashes)
	require.True(t, terminal)
	require.True(t, store.IsEnvelopeRejected(root))
	require.False(t, store.IsBlockInvalid(root))
	m.ExecModule.Drain()
	bodies, err := engine.GetBodiesByHashes(t.Context(), []common.Hash{payload.BlockHash})
	require.NoError(t, err)
	require.Equal(t, []*types.RawBody{nil}, bodies)
}

func TestValidateAndRecordAnchorEnvelope(t *testing.T) {
	cfg, st, bid, env, anchorRoot := validAnchorEnvelopeFixture(t, 1)

	terminal, err := validateAndRecordAnchorEnvelope(&Cfg{beaconCfg: cfg}, st, anchorRoot, bid, env)
	require.NoError(t, err)
	require.False(t, terminal)

	t.Run("different fee recipients", func(t *testing.T) {
		cfg, st, bid, env, anchorRoot := validAnchorEnvelopeFixture(t, 1)
		env.Message.Payload.FeeRecipient = common.HexToAddress("0x0000000000000000000000000000000000000094")
		requestsHash := cltypes.ComputeExecutionRequestHash(cltypes.GetExecutionRequestsList(cfg, env.Message.ExecutionRequests))
		env.Message.Payload.BlockHash = anchorPayloadHeaderHash(t, env.Message.Payload, env.Message.ParentBeaconBlockRoot, requestsHash)
		bid.BlockHash = env.Message.Payload.BlockHash
		privKey, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
		require.NoError(t, err)
		signAnchorEnvelope(t, st, privKey, env, bid.Slot)

		terminal, err := validateAndRecordAnchorEnvelope(&Cfg{beaconCfg: cfg}, st, anchorRoot, bid, env)
		require.NoError(t, err)
		require.False(t, terminal)
	})

	t.Run("validly signed derived payload mismatch", func(t *testing.T) {
		cfg, st, bid, env, anchorRoot := validAnchorEnvelopeFixture(t, 1)
		env.Message.Payload.GasUsed++
		privKey, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
		require.NoError(t, err)
		signAnchorEnvelope(t, st, privKey, env, bid.Slot)

		terminal, err := validateAndRecordAnchorEnvelope(&Cfg{beaconCfg: cfg}, st, anchorRoot, bid, env)
		require.ErrorContains(t, err, "payload header: cannot derive rlp header: mismatching hash")
		require.False(t, terminal)
	})

	tests := []struct {
		name    string
		mutate  func(*cltypes.ExecutionPayloadBid, *cltypes.SignedExecutionPayloadEnvelope)
		wantErr string
	}{
		{
			name: "beacon root mismatch",
			mutate: func(_ *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) {
				env.Message.BeaconBlockRoot = common.HexToHash("0x99")
			},
			wantErr: "beacon block root mismatch",
		},
		{
			name: "parent root mismatch",
			mutate: func(_ *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) {
				env.Message.ParentBeaconBlockRoot = common.HexToHash("0x98")
			},
			wantErr: "parent beacon block root mismatch",
		},
		{
			name: "builder index mismatch",
			mutate: func(_ *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) {
				env.Message.BuilderIndex++
			},
			wantErr: "builder index mismatch",
		},
		{
			name: "block hash mismatch",
			mutate: func(bid *cltypes.ExecutionPayloadBid, _ *cltypes.SignedExecutionPayloadEnvelope) {
				bid.BlockHash = common.HexToHash("0x97")
			},
			wantErr: "block hash mismatch",
		},
		{
			name: "parent block hash mismatch",
			mutate: func(_ *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) {
				env.Message.Payload.ParentHash = common.HexToHash("0x96")
			},
			wantErr: "parent block hash mismatch",
		},
		{
			name: "prev randao mismatch",
			mutate: func(_ *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) {
				env.Message.Payload.PrevRandao = common.HexToHash("0x95")
			},
			wantErr: "prev randao mismatch",
		},
		{
			name: "fee recipient mutation with stale block hash",
			mutate: func(_ *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) {
				env.Message.Payload.FeeRecipient = common.HexToAddress("0x0000000000000000000000000000000000000094")
			},
			wantErr: "invalid builder signature",
		},
		{
			name: "gas limit mismatch",
			mutate: func(_ *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) {
				env.Message.Payload.GasLimit++
			},
			wantErr: "gas limit mismatch",
		},
		{
			name: "slot mismatch",
			mutate: func(_ *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) {
				env.Message.Payload.SlotNumber++
			},
			wantErr: "slot mismatch",
		},
		{
			name: "nil execution requests",
			mutate: func(_ *cltypes.ExecutionPayloadBid, env *cltypes.SignedExecutionPayloadEnvelope) {
				env.Message.ExecutionRequests = nil
			},
			wantErr: "nil execution requests",
		},
		{
			name: "execution requests root mismatch",
			mutate: func(bid *cltypes.ExecutionPayloadBid, _ *cltypes.SignedExecutionPayloadEnvelope) {
				bid.ExecutionRequestsRoot = common.HexToHash("0x93")
			},
			wantErr: "execution requests root mismatch",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, st, bid, env, anchorRoot := validAnchorEnvelopeFixture(t, 1)
			tt.mutate(bid, env)
			terminal, err := validateAndRecordAnchorEnvelope(&Cfg{beaconCfg: cfg}, st, anchorRoot, bid, env)
			require.ErrorContains(t, err, tt.wantErr)
			require.False(t, terminal)
		})
	}
}

func TestValidateDownloadedGloasEnvelopeRejectsBidMismatch(t *testing.T) {
	cfg, _, bid, env, _ := validAnchorEnvelopeFixture(t, 1)
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	block.Block.Slot = bid.Slot
	block.Block.Body.GetSignedExecutionPayloadBid().Message = bid
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	env.Message.BeaconBlockRoot = blockRoot

	require.NoError(t, network2.ValidateDownloadedGloasEnvelope(cfg, block, env))
	env.Message.Payload.BlockHash = common.HexToHash("0x99")
	require.ErrorContains(t, network2.ValidateDownloadedGloasEnvelope(cfg, block, env), "block hash mismatch")
}

func TestFetchParentEnvelopesKeepsValidEnvelopesWhenAnotherRootStaysInvalid(t *testing.T) {
	cfg, st, bid, envelopeA, _ := validAnchorEnvelopeFixture(t, 1)
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	blockA := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	blockA.Block.Slot = bid.Slot
	blockA.Block.Body.GetSignedExecutionPayloadBid().Message = bid.Copy()
	rootA, err := blockA.Block.HashSSZ()
	require.NoError(t, err)
	envelopeA.Message.BeaconBlockRoot = rootA

	blockB := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	blockB.Block.Slot = bid.Slot
	blockB.Block.ProposerIndex = 1
	blockB.Block.Body.GetSignedExecutionPayloadBid().Message = bid.Copy()
	rootB, err := blockB.Block.HashSSZ()
	require.NoError(t, err)
	encodedEnvelope, err := envelopeA.EncodeSSZ(nil)
	require.NoError(t, err)
	envelopeB := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
	require.NoError(t, envelopeB.DecodeSSZ(encodedEnvelope, int(clparams.GloasVersion)))
	envelopeB.Message.BeaconBlockRoot = rootB
	bogusA := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
	require.NoError(t, bogusA.DecodeSSZ(encodedEnvelope, int(clparams.GloasVersion)))
	bogusA.Message.Payload.BlockHash[0] ^= 0xff
	require.Error(t, network2.ValidateDownloadedGloasEnvelope(cfg, blockA, bogusA))
	require.NoError(t, network2.ValidateDownloadedGloasEnvelope(cfg, blockB, envelopeB))

	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg)
	digest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, bogusA, digest[:]...))
	require.NoError(t, response.WriteByte(0))
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelopeB, digest[:]...))
	store := newAnchorForkChoiceStore(t, cfg, st, nil)
	stageCfg := &Cfg{
		rpc:        rpc.NewBeaconRpcP2P(t.Context(), &chainTipBatchEnvelopeSentinel{response: response.Bytes()}, cfg, clock),
		beaconCfg:  cfg,
		forkChoice: store,
	}
	blocks := map[common.Hash]*cltypes.SignedBeaconBlock{rootA: blockA, rootB: blockB}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()

	envelopes := make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope)
	servedBy := make(map[common.Hash]string)
	fetchParentEnvelopes(ctx, stageCfg, [][32]byte{rootA, rootB}, envelopes, servedBy, network2.NewEnvelopeBlockValidator(cfg, func(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
		block, ok := blocks[root]
		return block, ok
	}), stageCfg.rpc.BanPeerForInvalidData)

	require.Contains(t, envelopes, common.Hash(rootB))
	require.NotContains(t, envelopes, common.Hash(rootA))
	require.Equal(t, map[common.Hash]string{rootB: "envelope-peer"}, servedBy)
}

func TestAnchorEnvelopeMatches(t *testing.T) {
	_, _, _, env, anchorRoot := validAnchorEnvelopeFixture(t, 1)

	require.True(t, anchorEnvelopeMatches(env, anchorRoot))

	// Server finalized ahead of the local anchor: the HTTP endpoint returns a valid
	// envelope for a newer block, which must be rejected so we fall back to a
	// root-specific P2P request instead of failing anchor validation.
	require.False(t, anchorEnvelopeMatches(env, common.HexToHash("0x99")))
	require.False(t, anchorEnvelopeMatches(nil, anchorRoot))
	require.False(t, anchorEnvelopeMatches(&cltypes.SignedExecutionPayloadEnvelope{}, anchorRoot))
}

func TestVerifyAnchorEnvelopeSignature(t *testing.T) {
	_, st, bid, env, _ := validAnchorEnvelopeFixture(t, 2)
	require.NoError(t, verifyAnchorEnvelopeSignature(st.BeaconConfig(), st, env, bid.Slot))

	cfg, st, bid, env, _ := validAnchorEnvelopeFixture(t, clparams.BuilderIndexSelfBuild)
	require.NoError(t, verifyAnchorEnvelopeSignature(cfg, st, env, bid.Slot))

	t.Run("invalid signature", func(t *testing.T) {
		cfg, st, bid, env, _ := validAnchorEnvelopeFixture(t, 1)
		env.Signature[0] ^= 0x01
		require.Error(t, verifyAnchorEnvelopeSignature(cfg, st, env, bid.Slot))
	})

	t.Run("undecodable builder public key is a local failure", func(t *testing.T) {
		cfg, st, bid, env, _ := validAnchorEnvelopeFixture(t, 1)
		st.GetBuilders().Get(1).Pubkey = common.Bytes48(bytes.Repeat([]byte{0xff}, 48))
		err := verifyAnchorEnvelopeSignature(cfg, st, env, bid.Slot)
		require.ErrorContains(t, err, "builder signature check")
		require.NotContains(t, err.Error(), "invalid builder signature")
		require.NotErrorIs(t, err, eth2.ErrInvalidEnvelopeSignature)
		require.ErrorIs(t, err, bls.ErrDeserializePublicKey)
	})

	t.Run("builder index out of range", func(t *testing.T) {
		cfg, st, bid, env, _ := validAnchorEnvelopeFixture(t, 1)
		env.Message.BuilderIndex = 63
		require.ErrorContains(t, verifyAnchorEnvelopeSignature(cfg, st, env, bid.Slot), "builder index 63 out of range")
	})

	t.Run("nil builders", func(t *testing.T) {
		cfg, st, bid, env, _ := validAnchorEnvelopeFixture(t, 1)
		st.SetBuilders(nil)
		require.ErrorContains(t, verifyAnchorEnvelopeSignature(cfg, st, env, bid.Slot), "builders not found")
	})
}

func TestGloasPayloadHelpers(t *testing.T) {
	require.False(t, validPendingGloasPayload(forkchoice.PendingELPayload{}))
	require.False(t, validPendingGloasPayload(forkchoice.PendingELPayload{Block: &cltypes.SignedBeaconBlock{}}))

	hash, ok := gloasEnvelopePayloadHash(&cltypes.SignedExecutionPayloadEnvelope{})
	require.False(t, ok)
	require.Equal(t, common.Hash{}, hash)

	want := common.HexToHash("0x1234")
	hash, ok = gloasEnvelopePayloadHash(&cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			Payload: &cltypes.Eth1Block{BlockHash: want},
		},
	})
	require.True(t, ok)
	require.Equal(t, want, hash)
}

func TestGloasVerificationHeadUsesForkChoiceHead(t *testing.T) {
	want := common.HexToHash("0x22")
	fc := &mock_services.ForkChoiceStorageMock{HeadVal: want}

	got, err := gloasVerificationHeadRoot(fc)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestGloasPayloadValidationRequiresExecutionClient(t *testing.T) {
	require.False(t, canValidateGloasPayloads(&Cfg{}))
	require.True(t, canValidateGloasPayloads(&Cfg{executionClient: &testExecutionEngine{supportInsertion: false}}))
	require.True(t, canValidateGloasPayloads(&Cfg{executionClient: &testExecutionEngine{supportInsertion: true}}))
}

func TestForwardSyncValidatesOnlyWhenInsertionIsUnavailable(t *testing.T) {
	localEL := &Cfg{executionClient: &testExecutionEngine{supportInsertion: true}}
	remoteEL := &Cfg{executionClient: &testExecutionEngine{supportInsertion: false}}

	require.False(t, shouldValidateForwardSyncPayload(localEL, true))
	require.True(t, shouldValidateForwardSyncPayload(remoteEL, false))
	require.False(t, shouldValidateForwardSyncPayload(&Cfg{}, false))
}

// An anchor validation cut short by our own context is not the EL's answer and records nothing.
func TestValidateAnchorPayloadWithExecutionClientIgnoresAnInterruptedCall(t *testing.T) {
	cfg, st, bid, env, _ := validAnchorEnvelopeFixture(t, 1)
	anchorRoot, err := st.BlockRoot()
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	engine := &testExecutionEngine{newPayloadFn: func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		cancel()
		return execution_client.PayloadStatusNone, ctx.Err()
	}}
	store := newAnchorForkChoiceStore(t, cfg, st, nil)
	stageCfg := &Cfg{beaconCfg: cfg, forkChoice: store, executionClient: engine, gloasPayloadValidator: engine}

	require.NoError(t, validateAnchorPayloadWithExecutionClient(ctx, stageCfg, anchorRoot, bid, env))

	require.Equal(t, 1, engine.newPayloadCalls)
	_, found := store.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
	require.False(t, found, "an interrupted call is not a verdict")
}

func TestEnsureAnchorEnvelopeReportsEngineRejection(t *testing.T) {
	cfg, st, bid, env, _ := validAnchorEnvelopeFixture(t, 1)
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
	cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0
	cfg.InitializeForkSchedule()
	st.SetLatestExecutionPayloadBid(bid)
	st.SetLatestBlockHash(bid.ParentBlockHash)
	root, err := st.BlockRoot()
	require.NoError(t, err)
	env.Message.BeaconBlockRoot = root
	key, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
	require.NoError(t, err)
	signAnchorEnvelope(t, st, key, env, bid.Slot)
	for _, tc := range []struct {
		name           string
		priorStatus    execution_client.PayloadStatus
		priorErr       error
		rejectEnvelope bool
	}{
		{name: "first EL verdict", rejectEnvelope: true},
		{name: "retry after EL error", priorErr: errors.New("EL unavailable"), rejectEnvelope: true},
		{name: "retry after optimistic EL verdict", priorStatus: execution_client.PayloadStatusNotValidated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := &testExecutionEngine{}
			store := newAnchorForkChoiceStore(t, cfg, st, engine)
			require.NoError(t, store.StoreAnchorEnvelope(root, env))
			stageCfg := &Cfg{beaconCfg: cfg, forkChoice: store, executionClient: engine, gloasPayloadValidator: store}
			if tc.priorStatus != execution_client.PayloadStatusNone || tc.priorErr != nil {
				engine.newPayloadFn = func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
					return tc.priorStatus, tc.priorErr
				}
				require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), stageCfg, nil))
			}
			require.NoError(t, ensureStoredParentPayloadAccepted(t.Context(), stageCfg, store, root, env))
			calls := engine.newPayloadCalls
			engine.newPayloadFn = func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
				return execution_client.PayloadStatusInvalidated, execution_client.ErrInvalidEnvelope
			}

			err := ensureAnchorEnvelopeOnce(t.Context(), t.Context(), stageCfg, nil)
			require.Error(t, err)
			require.Equal(t, tc.rejectEnvelope, store.IsEnvelopeRejected(root))
			require.False(t, store.IsBlockInvalid(root))
			status, found := store.GetRecentExecutionPayloadStatus(env.Message.Payload.BlockHash)
			require.True(t, found)
			if tc.rejectEnvelope {
				require.EqualValues(t, execution_client.PayloadStatusNotValidated, status)
				require.ErrorIs(t, err, forkchoice.ErrInvalidExecutionPayloadEnvelope)
				require.ErrorIs(t, err, execution_client.ErrInvalidEnvelope)
			} else {
				require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
			}
			require.ErrorIs(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), stageCfg, nil), forkchoice.ErrInvalidExecutionPayloadEnvelope)
			require.Equal(t, calls+1, engine.newPayloadCalls)
		})
	}
}

func TestValidateAnchorPayloadWithAnyExecutionClient(t *testing.T) {
	cfg, st, bid, env, _ := validAnchorEnvelopeFixture(t, 1)
	anchorRoot, err := st.BlockRoot()
	require.NoError(t, err)
	env.Message.BeaconBlockRoot = anchorRoot

	for _, test := range []struct {
		name   string
		engine *testExecutionEngine
	}{
		{name: "remote EL", engine: &testExecutionEngine{payloadStatus: execution_client.PayloadStatusValidated}},
		{name: "local EL", engine: &testExecutionEngine{supportInsertion: true, payloadStatus: execution_client.PayloadStatusValidated}},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newAnchorForkChoiceStore(t, cfg, st, nil)
			require.NoError(t, store.StoreAnchorEnvelope(anchorRoot, env))
			stageCfg := &Cfg{beaconCfg: cfg, forkChoice: store, executionClient: test.engine, gloasPayloadValidator: test.engine}
			err := validateAnchorPayloadWithExecutionClient(context.Background(), stageCfg, anchorRoot, bid, env)
			require.Equal(t, 1, test.engine.newPayloadCalls)
			require.NoError(t, err)
			gasLimit, ok := store.GetExecutionPayloadGasLimit(env.Message.Payload.BlockHash)
			require.True(t, ok)
			require.Equal(t, env.Message.Payload.GasLimit, gasLimit)
		})
	}
}

func TestRetryUnverifiedAnchorPayloadRejectsStoredBlobMismatch(t *testing.T) {
	cfg, anchor, bid, envelope, _ := validAnchorEnvelopeFixture(t, 1)
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.InitializeForkSchedule()
	bid.BlobKzgCommitments.Append(&cltypes.KZGCommitment{1})
	anchor.SetLatestExecutionPayloadBid(bid)
	anchor.SetLatestBlockHash(bid.ParentBlockHash)
	root, err := anchor.BlockRoot()
	require.NoError(t, err)
	envelope.Message.BeaconBlockRoot = root
	key, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
	require.NoError(t, err)
	signAnchorEnvelope(t, anchor, key, envelope, bid.Slot)
	engine := &testExecutionEngine{payloadStatus: execution_client.PayloadStatusValidated}
	store := newAnchorForkChoiceStore(t, cfg, anchor, engine)
	require.NoError(t, store.StoreAnchorEnvelope(root, envelope))
	require.Equal(t, bid.BlockHash, store.GetEth1Hash(root))
	stageCfg := &Cfg{beaconCfg: cfg, forkChoice: store, executionClient: engine, gloasPayloadValidator: store}

	retryUnverifiedAnchorPayload(t.Context(), stageCfg)
	retryUnverifiedAnchorPayload(t.Context(), stageCfg)

	require.True(t, store.IsEnvelopeRejected(root))
	require.False(t, store.HasEnvelope(root))
	require.False(t, store.IsBlockInvalid(root))
	require.Zero(t, engine.newPayloadCalls)
	status, ok := store.GetRecentExecutionPayloadStatus(envelope.Message.Payload.BlockHash)
	require.True(t, ok)
	require.EqualValues(t, execution_client.PayloadStatusNotValidated, status)

	t.Run("execution head on EMPTY branch", func(t *testing.T) {
		hash, ready := store.GetExecutionHead(forkchoice.ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusEmpty})
		if !ready {
			hash = store.GetEth1Hash(root)
		}
		require.Equal(t, bid.ParentBlockHash, hash)
	})
	t.Run("safe checkpoint", func(t *testing.T) {
		require.Equal(t, common.Hash(root), store.JustifiedCheckpoint().Root)
		require.Equal(t, bid.ParentBlockHash, store.GetFinalizedExecutionHash(store.JustifiedCheckpoint().Root))
	})
	t.Run("finalized checkpoint", func(t *testing.T) {
		require.Equal(t, common.Hash(root), store.FinalizedCheckpoint().Root)
		require.Equal(t, bid.ParentBlockHash, store.GetFinalizedExecutionHash(store.FinalizedCheckpoint().Root))
	})
	t.Run("late validation", func(t *testing.T) {
		status, recorded := store.RecordGloasPayloadResult(root, envelope.Message.Payload, execution_client.PayloadStatusValidated, nil)
		require.EqualValues(t, execution_client.PayloadStatusNone, status)
		require.False(t, recorded)
		require.True(t, store.IsEnvelopeRejected(root))
	})
	t.Run("redelivery", func(t *testing.T) {
		err := store.OnExecutionPayload(t.Context(), envelope, false, false)
		require.ErrorIs(t, err, forkchoice.ErrInvalidExecutionPayloadEnvelope)
		err = store.StoreAnchorEnvelope(root, envelope)
		require.ErrorIs(t, err, forkchoice.ErrInvalidExecutionPayloadEnvelope)
		err = store.ApplyLocalSelfBuildEnvelope(t.Context(), envelope)
		require.ErrorIs(t, err, forkchoice.ErrInvalidExecutionPayloadEnvelope)
	})
}

func newAnchorForkChoiceStore(t *testing.T, cfg *clparams.BeaconChainConfig, st *state2.CachingBeaconState, engine execution_client.ExecutionEngine) *forkchoice.ForkChoiceStore {
	t.Helper()
	forkGraph, err := fork_graph.NewForkGraphDisk(st, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(nil, st, engine, pool.NewOperationsPool(cfg), forkGraph, beaconevents.NewEventEmitter(), nil, nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(), validator_params.NewValidatorParams(), false, nil)
	require.NoError(t, err)
	return store
}

// The direct client must keep implementing the capability, or the depth rule silently turns off.
var _ validationDepthEL = (*execution_client.ExecutionClientDirect)(nil)

// validationDepthEngine reports a validation depth, as the direct EL client does.
type validationDepthEngine struct {
	*testExecutionEngine
	below   uint64
	unknown bool // the EL head could not be read
	reads   *int
}

func (e validationDepthEngine) SkipsValidationBelow(context.Context) (uint64, bool) {
	if e.reads != nil {
		*e.reads++
	}
	return e.below, !e.unknown
}

// An empty drain does not read the EL head for the depth.
func TestDrainPendingGloasPayloadsSkipsTheDepthReadWithoutPayloads(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	reads := 0
	engine := validationDepthEngine{testExecutionEngine: &testExecutionEngine{}, below: 1, reads: &reads}

	drainPendingGloasPayloads(t.Context(), &Cfg{beaconCfg: &cfg, executionClient: engine, gloasPayloadValidator: engine, forkChoice: &forkchoice.ForkChoiceStore{}})

	require.Zero(t, reads)
}

// A NotValidated answer is requeued unless the block is below the EL's validation depth: the direct
// client inserts such a block but does not validate it, and no retry changes that. The EL is asked
// either way, so the block reaches it.
func TestDrainPendingGloasPayloadsDoesNotRequeueBelowTheELValidationDepth(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	const below = 97
	for _, tc := range []struct {
		name     string
		number   uint64
		depth    bool
		calls    int
		requeued bool
	}{
		{name: "deep below the direct EL head", number: below - 1, depth: true, calls: 1, requeued: false},
		{name: "at the direct EL boundary", number: below, depth: true, calls: 1, requeued: true},
		{name: "an EL without a validation depth", number: below - 1, depth: false, calls: 1, requeued: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := &forkchoice.ForkChoiceStore{}
			base := &testExecutionEngine{supportInsertion: true, payloadStatus: execution_client.PayloadStatusNotValidated}
			var engine execution_client.ExecutionEngine = base
			if tc.depth {
				engine = validationDepthEngine{testExecutionEngine: base, below: below}
			}
			payload := cltypes.NewEth1Block(clparams.GloasVersion, &cfg)
			payload.BlockHash = common.HexToHash("0x9abc")
			payload.BlockNumber = tc.number
			fc.RequeuePendingELPayload(forkchoice.PendingELPayload{
				Block: &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Slot: 1, Body: &cltypes.BeaconBody{
					Version: clparams.GloasVersion,
					SignedExecutionPayloadBid: &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
						BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
					}},
				}}},
				Envelope: &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: common.HexToHash("0x1234"), Payload: payload}},
			})

			drainPendingGloasPayloads(context.Background(), &Cfg{beaconCfg: &cfg, executionClient: engine, gloasPayloadValidator: base, forkChoice: fc})

			require.Equal(t, tc.calls, base.newPayloadCalls, "the EL is asked")
			require.Equal(t, tc.requeued, len(fc.DrainPendingELPayloads()) == 1)
		})
	}
}

// Below the EL's validation depth the anchor's payload is sent to the EL, which inserts it, once:
// its NotValidated answer does not change while the anchor stays below the depth.
func TestRetryUnverifiedAnchorPayloadAsksTheELOnceBelowItsValidationDepth(t *testing.T) {
	cfg, st, bid, env, _ := validAnchorEnvelopeFixture(t, 1)
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
	cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0
	st.SetLatestExecutionPayloadBid(bid)
	anchorRoot, err := st.BlockRoot()
	require.NoError(t, err)
	env.Message.BeaconBlockRoot = anchorRoot
	privKey, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
	require.NoError(t, err)
	signAnchorEnvelope(t, st, privKey, env, bid.Slot)
	base := &testExecutionEngine{payloadStatus: execution_client.PayloadStatusNotValidated}
	store := newAnchorForkChoiceStore(t, cfg, st, base)
	require.NoError(t, store.StoreAnchorEnvelope(anchorRoot, env))
	gasLimit, ok := store.GetExecutionPayloadGasLimit(env.Message.Payload.BlockHash)
	require.True(t, ok, "bids on the anchor need its gas limit before the EL answers")
	require.Equal(t, env.Message.Payload.GasLimit, gasLimit)
	stageCfg := &Cfg{
		beaconCfg:             cfg,
		forkChoice:            store,
		executionClient:       validationDepthEngine{testExecutionEngine: base, below: env.Message.Payload.BlockNumber + 1},
		gloasPayloadValidator: base,
	}

	retryUnverifiedAnchorPayload(t.Context(), stageCfg)
	retryUnverifiedAnchorPayload(t.Context(), stageCfg)
	require.Equal(t, 1, base.newPayloadCalls)
	status, ok := store.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
	require.True(t, ok)
	require.EqualValues(t, execution_client.PayloadStatusNotValidated, status)

	// An unreadable EL head (depth 0) keeps the remembered answer, as in the sweep.
	stageCfg.executionClient = validationDepthEngine{testExecutionEngine: base, unknown: true}
	retryUnverifiedAnchorPayload(t.Context(), stageCfg)
	require.Equal(t, 1, base.newPayloadCalls)

	// An EL head at the first blocks validates every block (a known zero depth), so the anchor is
	// asked again.
	stageCfg.executionClient = validationDepthEngine{testExecutionEngine: base}
	retryUnverifiedAnchorPayload(t.Context(), stageCfg)
	require.Equal(t, 2, base.newPayloadCalls)

	noDepth := &Cfg{beaconCfg: cfg, forkChoice: store, executionClient: base, gloasPayloadValidator: base}
	retryUnverifiedAnchorPayload(t.Context(), noDepth)
	retryUnverifiedAnchorPayload(t.Context(), noDepth)
	require.Equal(t, 4, base.newPayloadCalls, "an EL without a validation depth is asked every time")
}

// Only the EL's own NotValidated answer ends the anchor retries below the depth. A call cut short
// by our own context, or an error answer, leaves the next cycle to ask the EL again.
func TestRetryUnverifiedAnchorPayloadRetriesWithoutANotValidatedAnswer(t *testing.T) {
	for _, tc := range []struct {
		name        string
		interrupted bool
	}{
		{name: "interrupted", interrupted: true},
		{name: "error answer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, st, bid, env, _ := validAnchorEnvelopeFixture(t, 1)
			cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
			cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0
			st.SetLatestExecutionPayloadBid(bid)
			anchorRoot, err := st.BlockRoot()
			require.NoError(t, err)
			env.Message.BeaconBlockRoot = anchorRoot
			privKey, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
			require.NoError(t, err)
			signAnchorEnvelope(t, st, privKey, env, bid.Slot)
			ctx, cancel := context.WithCancel(t.Context())
			base := &testExecutionEngine{newPayloadFn: func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
				if tc.interrupted {
					cancel()
					return execution_client.PayloadStatusNone, ctx.Err()
				}
				return execution_client.PayloadStatusNone, errors.New("insert failed")
			}}
			store := newAnchorForkChoiceStore(t, cfg, st, base)
			require.NoError(t, store.StoreAnchorEnvelope(anchorRoot, env))
			stageCfg := &Cfg{
				beaconCfg:             cfg,
				forkChoice:            store,
				executionClient:       validationDepthEngine{testExecutionEngine: base, below: env.Message.Payload.BlockNumber + 1},
				gloasPayloadValidator: base,
			}

			retryUnverifiedAnchorPayload(ctx, stageCfg)
			require.Zero(t, stageCfg.gloasSkippedAnchorValidation)

			base.newPayloadFn = nil
			base.payloadStatus = execution_client.PayloadStatusNotValidated
			retryUnverifiedAnchorPayload(t.Context(), stageCfg)
			require.Equal(t, 2, base.newPayloadCalls, "the first call did not end the retries")
		})
	}
}

func TestDrainPendingGloasPayloadsRequeuesNotValidatedPayload(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	blockRoot := common.HexToHash("0x1234")
	parentRoot := common.HexToHash("0x5678")
	execHash := common.HexToHash("0x9abc")
	fc := &forkchoice.ForkChoiceStore{}
	engine := &testExecutionEngine{
		supportInsertion: true,
		payloadStatus:    execution_client.PayloadStatusNotValidated,
	}
	payload := cltypes.NewEth1Block(clparams.GloasVersion, &cfg)
	payload.BlockHash = execHash
	pending := forkchoice.PendingELPayload{
		Block: &cltypes.SignedBeaconBlock{
			Block: &cltypes.BeaconBlock{
				Slot:       1,
				ParentRoot: parentRoot,
				Body: &cltypes.BeaconBody{
					Version: clparams.GloasVersion,
					SignedExecutionPayloadBid: &cltypes.SignedExecutionPayloadBid{
						Message: &cltypes.ExecutionPayloadBid{
							BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
						},
					},
				},
			},
		},
		Envelope: &cltypes.SignedExecutionPayloadEnvelope{
			Message: &cltypes.ExecutionPayloadEnvelope{
				BeaconBlockRoot: blockRoot,
				Payload:         payload,
			},
		},
	}
	fc.RequeuePendingELPayload(pending)

	drainPendingGloasPayloads(context.Background(), &Cfg{
		beaconCfg:             &cfg,
		executionClient:       engine,
		gloasPayloadValidator: engine,
		forkChoice:            fc,
	})

	require.Equal(t, 1, engine.newPayloadCalls)
	queued := fc.DrainPendingELPayloads()
	require.Len(t, queued, 1)
	require.Equal(t, blockRoot, queued[0].Envelope.Message.BeaconBlockRoot)
}

func TestDrainPendingGloasPayloadsStopsAfterCancellation(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	engine := &testExecutionEngine{supportInsertion: false}
	engine.newPayloadFn = func(ctx context.Context, _ *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		<-ctx.Done()
		return execution_client.PayloadStatusNone, ctx.Err()
	}
	fc := &forkchoice.ForkChoiceStore{}
	for i := byte(1); i <= 3; i++ {
		root := common.Hash{i}
		payload := cltypes.NewEth1Block(clparams.GloasVersion, cfg)
		payload.BlockHash = common.Hash{i + 10}
		envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
		envelope.Message.BeaconBlockRoot = root
		envelope.Message.Payload = payload
		body := cltypes.NewBeaconBody(cfg, clparams.GloasVersion)
		body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{Message: &cltypes.ExecutionPayloadBid{
			BlobKzgCommitments: *solid.NewStaticListSSZ[*cltypes.KZGCommitment](0, 48),
		}}
		fc.RequeuePendingELPayload(forkchoice.PendingELPayload{
			Block:    &cltypes.SignedBeaconBlock{Block: &cltypes.BeaconBlock{Body: body}},
			Envelope: envelope,
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	drainPendingGloasPayloads(ctx, &Cfg{beaconCfg: cfg, executionClient: engine, gloasPayloadValidator: engine, forkChoice: fc})

	require.Equal(t, 1, engine.newPayloadCalls)
	require.Len(t, fc.DrainPendingELPayloads(), 3)
}

func TestGloasPayloadRetryPhasesRotateFirstClass(t *testing.T) {
	calls := [3]int{}
	for offset := range uint32(3) {
		phases := make([]func(context.Context), 3)
		for i := range phases {
			index := i
			phases[i] = func(ctx context.Context) {
				calls[index]++
				<-ctx.Done()
			}
		}
		runGloasPayloadRetryPhases(context.Background(), 20*time.Millisecond, offset, phases...)
	}
	require.Equal(t, [3]int{1, 1, 1}, calls)
}

func validAnchorEnvelopeFixture(t *testing.T, builderIndex uint64) (*clparams.BeaconChainConfig, *state2.CachingBeaconState, *cltypes.ExecutionPayloadBid, *cltypes.SignedExecutionPayloadEnvelope, common.Hash) {
	t.Helper()

	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	cfg.GloasForkVersion = 0x80000038
	cfg.InitializeForkSchedule()

	st := state2.New(&cfg)
	st.SetVersion(clparams.GloasVersion)
	require.NoError(t, st.SetSlot(64))
	st.SetGenesisValidatorsRoot(common.HexToHash("0x01"))
	st.SetFork(&cltypes.Fork{
		PreviousVersion: utils.Uint32ToBytes4(uint32(cfg.GloasForkVersion)),
		CurrentVersion:  utils.Uint32ToBytes4(uint32(cfg.GloasForkVersion)),
		Epoch:           0,
	})
	st.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{ProposerIndex: 0})

	privKey, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
	require.NoError(t, err)
	pubkey := common.Bytes48(bls.CompressPublicKey(privKey.PublicKey()))

	require.NoError(t, st.AddValidator(solid.NewValidatorFromParameters(pubkey, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch), cfg.MaxEffectiveBalance))
	builders := solid.NewStaticListSSZ[*cltypes.Builder](64, new(cltypes.Builder).EncodingSizeSSZ())
	if builderIndex != clparams.BuilderIndexSelfBuild {
		for i := uint64(0); i <= builderIndex; i++ {
			builders.Append(&cltypes.Builder{Pubkey: pubkey})
		}
	}
	st.SetBuilders(builders)

	anchorRoot := common.HexToHash("0x12")
	parentRoot := common.HexToHash("0x11")
	parentHash := common.HexToHash("0x10")
	prevRandao := common.HexToHash("0x13")
	feeRecipient := common.HexToAddress("0x0000000000000000000000000000000000000014")
	requests := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.GloasVersion)
	requestsRoot, err := requests.HashSSZ()
	require.NoError(t, err)
	requestsHash := cltypes.ComputeExecutionRequestHash(cltypes.GetExecutionRequestsList(&cfg, requests))

	payload := cltypes.NewEth1Block(clparams.GloasVersion, &cfg)
	payload.ParentHash = parentHash
	payload.FeeRecipient = feeRecipient
	payload.PrevRandao = prevRandao
	payload.GasLimit = 30_000_000
	payload.SlotNumber = 64
	payload.Extra = solid.NewExtraData()
	payload.Transactions = &solid.TransactionsSSZ{}
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	require.NoError(t, payload.BlockAccessList.SetBytes([]byte{0xc0}))
	payload.BlockHash = anchorPayloadHeaderHash(t, payload, parentRoot, requestsHash)

	bid := &cltypes.ExecutionPayloadBid{
		ParentBlockHash:       parentHash,
		ParentBlockRoot:       parentRoot,
		BlockHash:             payload.BlockHash,
		PrevRandao:            prevRandao,
		FeeRecipient:          feeRecipient,
		GasLimit:              payload.GasLimit,
		BuilderIndex:          builderIndex,
		Slot:                  payload.SlotNumber,
		BlobKzgCommitments:    *solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
		ExecutionRequestsRoot: requestsRoot,
	}
	env := &cltypes.SignedExecutionPayloadEnvelope{
		Message: &cltypes.ExecutionPayloadEnvelope{
			Payload:               payload,
			ExecutionRequests:     requests,
			BuilderIndex:          builderIndex,
			BeaconBlockRoot:       anchorRoot,
			ParentBeaconBlockRoot: parentRoot,
		},
	}
	signAnchorEnvelope(t, st, privKey, env, bid.Slot)
	return &cfg, st, bid, env, anchorRoot
}

func signAnchorEnvelope(t *testing.T, st *state2.CachingBeaconState, privKey *bls.PrivateKey, env *cltypes.SignedExecutionPayloadEnvelope, slot uint64) {
	t.Helper()

	domain, err := st.GetDomain(st.BeaconConfig().DomainBeaconBuilder, state2.GetEpochAtSlot(st.BeaconConfig(), slot))
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(env.Message, domain)
	require.NoError(t, err)
	copy(env.Signature[:], privKey.Sign(signingRoot[:]).Bytes())
}

func anchorPayloadHeaderHash(t *testing.T, payload *cltypes.Eth1Block, parentRoot common.Hash, requestsHash common.Hash) common.Hash {
	t.Helper()

	withdrawalsHash := types.DeriveSha(types.Withdrawals(nil))
	blobGasUsed := payload.BlobGasUsed
	excessBlobGas := payload.ExcessBlobGas
	blockAccessListHash := empty.BlockAccessListHash
	slotNumber := payload.SlotNumber
	header := &types.Header{
		ParentHash:            payload.ParentHash,
		UncleHash:             empty.UncleHash,
		Coinbase:              payload.FeeRecipient,
		Root:                  payload.StateRoot,
		TxHash:                types.DeriveSha(types.BinaryTransactions(nil)),
		ReceiptHash:           payload.ReceiptsRoot,
		Bloom:                 payload.LogsBloom,
		Difficulty:            *merge.ProofOfStakeDifficulty,
		GasLimit:              payload.GasLimit,
		GasUsed:               payload.GasUsed,
		Time:                  payload.Time,
		Extra:                 nil,
		MixDigest:             payload.PrevRandao,
		Nonce:                 merge.ProofOfStakeNonce,
		BaseFee:               new(uint256.Int),
		WithdrawalsHash:       &withdrawalsHash,
		ParentBeaconBlockRoot: &parentRoot,
		BlobGasUsed:           &blobGasUsed,
		ExcessBlobGas:         &excessBlobGas,
		RequestsHash:          &requestsHash,
		BlockAccessListHash:   &blockAccessListHash,
		SlotNumber:            &slotNumber,
	}
	header.Number.SetUint64(payload.BlockNumber)
	return header.Hash()
}

type testExecutionEngine struct {
	supportInsertion bool
	notReady         bool
	payloadStatus    execution_client.PayloadStatus
	newPayloadCalls  int
	newPayloadFn     func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error)
	forkChoiceHeads  []common.Hash
	forkChoiceErr    error
	forkChoiceFn     func(context.Context, common.Hash, common.Hash, common.Hash, *engine_types.PayloadAttributes, clparams.StateVersion) ([]byte, error)
}

func (t *testExecutionEngine) NewPayload(ctx context.Context, payload *cltypes.Eth1Block, _ *common.Hash, _ []common.Hash, _ []hexutil.Bytes) (execution_client.PayloadStatus, error) {
	t.newPayloadCalls++
	if t.newPayloadFn != nil {
		return t.newPayloadFn(ctx, payload)
	}
	return t.payloadStatus, nil
}

func (t *testExecutionEngine) NewPayloadWithAdmission(ctx context.Context, payload *cltypes.Eth1Block, parentRoot *common.Hash, hashes []common.Hash, requests []hexutil.Bytes) (execution_client.PayloadStatus, error) {
	return admitted(ctx)(t.NewPayload(ctx, payload, parentRoot, hashes, requests))
}

// admitted wraps a NewPayload result the way the fork-choice admission does: a call that ended
// with its context carries ErrPayloadValidationInterrupted.
func admitted(ctx context.Context) func(execution_client.PayloadStatus, error) (execution_client.PayloadStatus, error) {
	return func(status execution_client.PayloadStatus, err error) (execution_client.PayloadStatus, error) {
		if execution_client.ValidationInterrupted(ctx, status, err) {
			return status, fmt.Errorf("%w: %w", forkchoice.ErrPayloadValidationInterrupted, err)
		}
		return status, err
	}
}

func (t *testExecutionEngine) ForkChoiceUpdate(ctx context.Context, finalized, safe, head common.Hash, attr *engine_types.PayloadAttributes, version clparams.StateVersion) ([]byte, error) {
	t.forkChoiceHeads = append(t.forkChoiceHeads, head)
	if t.forkChoiceFn != nil {
		return t.forkChoiceFn(ctx, finalized, safe, head, attr, version)
	}
	return nil, t.forkChoiceErr
}

func (t *testExecutionEngine) ForkChoiceUpdateHead(ctx context.Context, finalized, safe, head common.Hash, version clparams.StateVersion) (bool, error) {
	_, err := t.ForkChoiceUpdate(ctx, finalized, safe, head, nil, version)
	return false, err
}

func (t *testExecutionEngine) SupportInsertion() bool { return t.supportInsertion }

func (t *testExecutionEngine) InsertBlocks(context.Context, []*types.Block) error {
	return nil
}

func (t *testExecutionEngine) InsertBlock(context.Context, *types.Block) error { return nil }

func (t *testExecutionEngine) CurrentHeader(context.Context) (*types.Header, error) { return nil, nil }

func (t *testExecutionEngine) GetHeaderByHash(context.Context, common.Hash) (*types.Header, error) {
	return nil, nil
}

func (t *testExecutionEngine) IsCanonicalHash(context.Context, common.Hash) (bool, error) {
	return false, nil
}

func (t *testExecutionEngine) Ready(context.Context) (bool, error) { return !t.notReady, nil }

func (t *testExecutionEngine) GetBodiesByRange(context.Context, uint64, uint64) ([]*types.RawBody, error) {
	return nil, nil
}

func (t *testExecutionEngine) GetBodiesByHashes(context.Context, []common.Hash) ([]*types.RawBody, error) {
	return nil, nil
}

func (t *testExecutionEngine) GetPayloadBodiesByHash(context.Context, []common.Hash) ([]*engine_types.ExecutionPayloadBodyV2, error) {
	return nil, nil
}

func (t *testExecutionEngine) HasBlock(context.Context, common.Hash) (bool, error) { return false, nil }

func (t *testExecutionEngine) FrozenBlocks(context.Context) uint64 { return 0 }

func (t *testExecutionEngine) HasGapInSnapshots(context.Context) bool { return false }

func (t *testExecutionEngine) GetAssembledBlock(context.Context, []byte, clparams.StateVersion) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
	return nil, nil, nil, nil, nil
}

func (t *testExecutionEngine) GetBlobs(context.Context, []common.Hash, clparams.StateVersion) ([][]byte, [][][]byte, error) {
	return nil, nil, nil
}

func (t *testExecutionEngine) GetClientVersionV1(context.Context, *engine_types.ClientVersionV1) ([]engine_types.ClientVersionV1, error) {
	return nil, nil
}

var _ execution_client.ExecutionEngine = (*testExecutionEngine)(nil)

func TestValidateGloasEnvelopeAgainstBidRequiresRequestsVersionOfBidFork(t *testing.T) {
	t.Run("heze slot with gloas requests", func(t *testing.T) {
		cfg, _, bid, env, anchorRoot := validAnchorEnvelopeFixture(t, 1)
		hezeCfg := *cfg
		hezeCfg.HezeForkEpoch = 0
		hezeCfg.HezeForkVersion = 0x90000038
		hezeCfg.InitializeForkSchedule()

		err := cltypes.ValidateGloasEnvelopeAgainstBid(&hezeCfg, anchorRoot, bid, env)
		require.ErrorContains(t, err, "execution requests version")
	})

	t.Run("gloas slot with heze requests", func(t *testing.T) {
		cfg, _, bid, env, anchorRoot := validAnchorEnvelopeFixture(t, 1)
		require.NoError(t, cltypes.ValidateGloasEnvelopeAgainstBid(cfg, anchorRoot, bid, env))

		env.Message.ExecutionRequests = env.Message.ExecutionRequests.ToHeze()
		root, err := env.Message.ExecutionRequests.HashSSZ()
		require.NoError(t, err)
		bid.ExecutionRequestsRoot = root

		err = cltypes.ValidateGloasEnvelopeAgainstBid(cfg, anchorRoot, bid, env)
		require.ErrorContains(t, err, "execution requests version")
	})
}
