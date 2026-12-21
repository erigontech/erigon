// Copyright 2024 The Erigon Authors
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

package handler

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	"golang.org/x/sync/singleflight"

	"github.com/erigontech/erigon/cl/aggregation"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/beaconhttp"
	"github.com/erigontech/erigon/cl/beacon/builder"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	"github.com/erigontech/erigon/cl/p2p"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/phase1/envelope_history"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/network/gossip"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/telemetry"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/attestation_producer"
	"github.com/erigontech/erigon/cl/validator/committee_subscription"
	"github.com/erigontech/erigon/cl/validator/sync_contribution_pool"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	commonlru "github.com/erigontech/erigon/common/lru"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

const (
	minBlobBundleCacheSize                = 48
	maxPendingBuilderPayloads             = 4
	maxExecutionPayloadEnvelopeRetries    = 1024
	maxExecutionPayloadEnvelopeBroadcasts = 4096
)

// BlobBundle holds a blob with its commitment and KZG proofs: one blob proof before Fulu, one proof
// per cell from Fulu on.
type BlobBundle struct {
	Commitment common.Bytes48
	Blob       *cltypes.Blob
	KzgProofs  []common.Bytes48
	Cells      []cltypes.Cell // the blob's cells, from Fulu on, when already computed
}

// blobBundleCacheSize fits two full blocks at the highest blob limit in the schedule, so the bundles
// of one block are not evicted before that block is published.
func blobBundleCacheSize(cfg *clparams.BeaconChainConfig) int {
	if cfg == nil {
		return minBlobBundleCacheSize
	}
	return max(minBlobBundleCacheSize, 2*int(cfg.MaxBlobsPerBlockUpperBound()))
}

type selfBuildPayload struct {
	Payload           *cltypes.Eth1Block
	ExecutionRequests *cltypes.ExecutionRequests
	BlobBundles       []BlobBundle
}

type selfBuildPayloadCache interface {
	Add(common.Hash, *selfBuildPayload) bool
	Get(common.Hash) (*selfBuildPayload, bool)
}

type blobBundleCache interface {
	Add(common.Bytes48, BlobBundle) bool
	Get(common.Bytes48) (BlobBundle, bool)
}

type pendingBuilderPayload struct {
	bid     *cltypes.ExecutionPayloadBid
	payload *selfBuildPayload
}

type pendingBuilderPayloadRequest struct {
	slot            uint64
	parentBlockHash common.Hash
	parentBlockRoot common.Hash
	prevRandao      common.Hash
	feeRecipient    common.Address
	gasLimit        uint64
}

type pendingBuilderPayloadStore struct {
	mu       sync.Mutex
	capacity int
	entries  map[pendingBuilderPayloadRequest]pendingBuilderPayload
}

func newPendingBuilderPayloadStore(capacity int) *pendingBuilderPayloadStore {
	return &pendingBuilderPayloadStore{
		capacity: capacity,
		entries:  make(map[pendingBuilderPayloadRequest]pendingBuilderPayload, capacity),
	}
}

func (s *pendingBuilderPayloadStore) Add(currentSlot uint64, bid *cltypes.ExecutionPayloadBid, payload *selfBuildPayload) (*cltypes.ExecutionPayloadBid, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prune(currentSlot)
	if bid == nil {
		return nil, false
	}
	request := pendingBuilderPayloadRequestFromBid(bid)
	if entry, ok := s.entries[request]; ok {
		coalescedBid := entry.bid.Copy()
		coalescedBid.BuilderIndex = bid.BuilderIndex
		return coalescedBid, true
	}
	if len(s.entries) >= s.capacity {
		return nil, false
	}
	storedBid := bid.Copy()
	s.entries[request] = pendingBuilderPayload{bid: storedBid, payload: payload}
	return storedBid.Copy(), true
}

func (s *pendingBuilderPayloadStore) Get(currentSlot uint64, bid *cltypes.ExecutionPayloadBid) (*selfBuildPayload, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prune(currentSlot)
	if bid == nil {
		return nil, false
	}
	entry, ok := s.entries[pendingBuilderPayloadRequestFromBid(bid)]
	if !ok {
		return nil, false
	}
	expectedBid := entry.bid.Copy()
	expectedBid.BuilderIndex = bid.BuilderIndex
	expectedRoot, err := expectedBid.HashSSZ()
	if err != nil {
		return nil, false
	}
	actualRoot, err := bid.HashSSZ()
	return entry.payload, err == nil && expectedRoot == actualRoot
}

func (s *pendingBuilderPayloadStore) prune(currentSlot uint64) {
	for request := range s.entries {
		if request.slot < currentSlot {
			delete(s.entries, request)
		}
	}
}

func pendingBuilderPayloadRequestFromBid(bid *cltypes.ExecutionPayloadBid) pendingBuilderPayloadRequest {
	return pendingBuilderPayloadRequest{
		slot:            bid.Slot,
		parentBlockHash: bid.ParentBlockHash,
		parentBlockRoot: bid.ParentBlockRoot,
		prevRandao:      bid.PrevRandao,
		feeRecipient:    bid.FeeRecipient,
		gasLimit:        bid.GasLimit,
	}
}

type selfBuildEnvelopeKey struct {
	Slot            uint64
	BeaconBlockRoot common.Hash
}

type executionPayloadEnvelopeGossipKey struct {
	BeaconBlockRoot common.Hash
	BuilderIndex    uint64
}

type executionPayloadEnvelopeRetry struct {
	EnvelopeRoot     [32]byte
	GossipRequired   bool
	ContentsRequired bool
}

type ApiHandler struct {
	o   sync.Once
	mux *chi.Mux

	blockReader          freezeblocks.BeaconSnapshotReader
	envelopeRebuilder    envelopeRebuilder
	peerHeads            *p2p.PeerHeads
	indiciesDB           kv.RwDB
	netConfig            *clparams.NetworkConfig
	ethClock             eth_clock.EthereumClock
	beaconChainCfg       *clparams.BeaconChainConfig
	forkchoiceStore      forkchoice.ForkChoiceStorage
	operationsPool       pool.OperationsPool
	syncedData           synced_data.SyncedData
	stateReader          *historical_states_reader.HistoricalStatesReader
	sentinel             sentinelproto.SentinelClient
	blobStoage           blob_storage.BlobStorage
	columnStorage        blob_storage.DataColumnStorage
	caplinSnapshots      caplinBlobSnapshotReader
	caplinStateSnapshots *snapshotsync.CaplinStateSnapshots
	emptySlotStates      *emptySlotStateCache

	peerDas das.PeerDas
	version string // Node's version

	// caches
	lighthouseInclusionCache sync.Map
	emitters                 *beaconevents.EventEmitter

	routerCfg *beacon_router_configuration.RouterConfiguration
	logger    log.Logger

	preparedPayload              preparedPayload
	payloadPreparationGate       payloadPreparationGate
	parentExecutionRequests      *commonlru.Cache[common.Hash, *cltypes.ExecutionRequests]
	parentExecutionRequestsGroup singleflight.Group

	// Validator data structures
	validatorParams *validator_params.ValidatorParams
	// Bounded cache for fee-recipient warnings; eviction permits a later warning for a proposer.
	unregisteredProposers     *lru.Cache[uint64, struct{}]
	stallProposerDuties       *lru.Cache[stallDutiesKey, []proposerDuties]
	blobBundles               blobBundleCache // Keep recent bundled blobs from the execution layer.
	engine                    execution_client.ExecutionEngine
	elClientVersion           atomic.Pointer[engine_types.ClientVersionV1] // Cached execution client version for default graffiti.
	elClientVersionFetching   atomic.Bool                                  // Guards a single in-flight background elClientVersion fetch.
	justifiedDescent          atomic.Pointer[justifiedDescent]             // Last resolved descendsFromJustified answer.
	elIdentificationLogOnce   sync.Once                                    // Logs the resolved default graffiti identification exactly once.
	graffitiTruncatedWarnOnce sync.Once                                    // Warns that graffiti was truncated exactly once.
	syncMessagePool           sync_contribution_pool.SyncContributionPool
	committeeSub              committee_subscription.CommitteeSubscribe
	attestationProducer       attestation_producer.AttestationDataProducer
	importWait                time.Duration
	// Each endpoint that waits for an import has its own per-slot budget, so a caller of one does not cut the wait of the other.
	attestationDataWaitedSlot atomic.Uint64
	headRootWaitedSlot        atomic.Uint64
	aggregatePool             aggregation.AggregationPool

	// services
	syncCommitteeMessagesService     services.SyncCommitteeMessagesService
	syncContributionAndProofsService services.SyncContributionService
	aggregateAndProofsService        services.AggregateAndProofService
	attestationService               services.AttestationService
	voluntaryExitService             services.VoluntaryExitService
	blsToExecutionChangeService      services.BLSToExecutionChangeService
	proposerSlashingService          services.ProposerSlashingService
	blockService                     services.BlockService
	builderClient                    builder.BuilderClient
	gossipManager                    gossip.Gossip
	enableMemoizedHeadState          bool

	// [New in Gloas:EIP7732]
	epbsPool                   *pool.EpbsPool
	executionPayloadBidService services.ExecutionPayloadBidService
	payloadAttestationService  services.PayloadAttestationService
	proposerPreferencesService services.ProposerPreferencesService
	selfBuildPayloads          selfBuildPayloadCache
	pendingBuilderPayloads     *pendingBuilderPayloadStore
	// selfBuildEnvelopes caches the unsigned ExecutionPayloadEnvelope by slot so
	// the validator client can retrieve it via
	// GET /eth/v1/validator/execution_payload_envelope/{slot}/{builder_index}.
	// Populated during block production alongside selfBuildPayloads.
	// [New in Gloas:EIP7732]
	selfBuildEnvelopes                      *lru.Cache[selfBuildEnvelopeKey, *cltypes.ExecutionPayloadEnvelope]
	executionPayloadEnvelopeRetryMu         sync.Mutex
	executionPayloadEnvelopeRetries         *lru.Cache[executionPayloadEnvelopeGossipKey, executionPayloadEnvelopeRetry]
	executionPayloadEnvelopeRetriesInFlight map[executionPayloadEnvelopeGossipKey]struct{}
	builderRoutes                           *builderRouteStore
	// Keyed by envelope root: it covers the block root and builder index, so a second envelope for the same block and builder does not hide the first.
	executionPayloadEnvelopeBroadcasts *lru.Cache[[32]byte, struct{}]

	pqBlockProofs pqBlockPacker
	pqAggregates  pqAggregateSource
	telemetry     *telemetry.CL
	pqTelemetry   *telemetry.PQ
}

// pqBlockPacker gives the attestations and the proof of a PQ block for the parent state advanced to the block slot.
type pqBlockPacker interface {
	Pack(s *state.CachingBeaconState, parentRoot common.Hash, deadline time.Time) ([]*solid.Attestation, []byte, error)
}

// pqAggregateSource gives the aggregate the node proved for a committee and data root, or nil if it has none, and links
// a submitted aggregate to its local duty.
type pqAggregateSource interface {
	Aggregate(ctx context.Context, slot, committeeIndex uint64, dataRoot common.Hash) (*pool.PQAggregate, error)
	Link(aggregatorIndex uint64, att *solid.Attestation) telemetry.DutyLink
}

type envelopeRebuilder interface {
	Prepare(context.Context, kv.Tx, uint64, common.Hash) (*envelope_history.PreparedRebuild, error)
	Rebuild(context.Context, *envelope_history.PreparedRebuild) (*cltypes.SignedExecutionPayloadEnvelope, error)
}

func NewApiHandler(
	logger log.Logger,
	netConfig *clparams.NetworkConfig,
	ethClock eth_clock.EthereumClock,
	beaconChainConfig *clparams.BeaconChainConfig,
	indiciesDB kv.RwDB,
	forkchoiceStore forkchoice.ForkChoiceStorage,
	operationsPool pool.OperationsPool,
	rcsn freezeblocks.BeaconSnapshotReader,
	syncedData synced_data.SyncedData,
	stateReader *historical_states_reader.HistoricalStatesReader,
	sentinel sentinelproto.SentinelClient,
	version string,
	routerCfg *beacon_router_configuration.RouterConfiguration,
	emitters *beaconevents.EventEmitter,
	blobStoage blob_storage.BlobStorage,
	columnStorage blob_storage.DataColumnStorage,
	caplinSnapshots *freezeblocks.CaplinSnapshots,
	validatorParams *validator_params.ValidatorParams,
	attestationProducer attestation_producer.AttestationDataProducer,
	engine execution_client.ExecutionEngine,
	syncMessagePool sync_contribution_pool.SyncContributionPool,
	committeeSub committee_subscription.CommitteeSubscribe,
	aggregatePool aggregation.AggregationPool,
	syncCommitteeMessagesService services.SyncCommitteeMessagesService,
	syncContributionAndProofs services.SyncContributionService,
	aggregateAndProofs services.AggregateAndProofService,
	attestationService services.AttestationService,
	voluntaryExitService services.VoluntaryExitService,
	blsToExecutionChangeService services.BLSToExecutionChangeService,
	proposerSlashingService services.ProposerSlashingService,
	blockService services.BlockService,
	builderClient builder.BuilderClient,
	caplinStateSnapshots *snapshotsync.CaplinStateSnapshots,
	gossipManager gossip.Gossip,
	enableMemoizedHeadState bool,
	peerDas das.PeerDas,
	epbsPool *pool.EpbsPool,
	executionPayloadBidService services.ExecutionPayloadBidService,
	payloadAttestationService services.PayloadAttestationService,
	proposerPreferencesService services.ProposerPreferencesService,
	rebuilder envelopeRebuilder,
	pqBlockProofs pqBlockPacker,
	pqAggregates pqAggregateSource,
	peerHeads *p2p.PeerHeads,
) *ApiHandler {
	blobBundles, err := lru.New[common.Bytes48, BlobBundle]("blobs", blobBundleCacheSize(beaconChainConfig))
	if err != nil {
		panic(err)
	}
	stallProposerDuties, err := lru.New[stallDutiesKey, []proposerDuties]("stallProposerDuties", stallProposerDutiesCacheSize)
	if err != nil {
		panic(err)
	}
	var blobSnapshots caplinBlobSnapshotReader
	if caplinSnapshots != nil {
		blobSnapshots = caplinSnapshots
	}

	unregisteredProposers, err := lru.New[uint64, struct{}]("unregisteredProposers", 1024)
	if err != nil {
		panic(err)
	}
	selfBuildPayloads, err := lru.New[common.Hash, *selfBuildPayload]("selfBuildPayloads", 4)
	if err != nil {
		panic(err)
	}
	selfBuildEnvelopes, err := lru.New[selfBuildEnvelopeKey, *cltypes.ExecutionPayloadEnvelope]("selfBuildEnvelopes", 4)
	if err != nil {
		panic(err)
	}
	executionPayloadEnvelopeRetries, err := lru.New[executionPayloadEnvelopeGossipKey, executionPayloadEnvelopeRetry]("executionPayloadEnvelopeRetries", maxExecutionPayloadEnvelopeRetries)
	if err != nil {
		panic(err)
	}
	executionPayloadEnvelopeBroadcasts, err := lru.New[[32]byte, struct{}]("executionPayloadEnvelopeBroadcasts", maxExecutionPayloadEnvelopeBroadcasts)
	if err != nil {
		panic(err)
	}
	builderRoutes := newBuilderRouteStore(builderRouteCapacity, builderRouteTTL, time.Now)
	parentExecutionRequests := commonlru.NewCache[common.Hash, *cltypes.ExecutionRequests](maxCachedParentExecutionRequests)
	return &ApiHandler{
		logger:                             logger,
		validatorParams:                    validatorParams,
		o:                                  sync.Once{},
		netConfig:                          netConfig,
		ethClock:                           ethClock,
		beaconChainCfg:                     beaconChainConfig,
		indiciesDB:                         indiciesDB,
		forkchoiceStore:                    forkchoiceStore,
		operationsPool:                     operationsPool,
		blockReader:                        rcsn,
		envelopeRebuilder:                  rebuilder,
		peerHeads:                          peerHeads,
		syncedData:                         syncedData,
		stateReader:                        stateReader,
		caplinStateSnapshots:               caplinStateSnapshots,
		emptySlotStates:                    newEmptySlotStateCache(),
		peerDas:                            peerDas,
		unregisteredProposers:              unregisteredProposers,
		sentinel:                           sentinel,
		version:                            version,
		routerCfg:                          routerCfg,
		emitters:                           emitters,
		blobStoage:                         blobStoage,
		columnStorage:                      columnStorage,
		caplinSnapshots:                    blobSnapshots,
		attestationProducer:                attestationProducer,
		importWait:                         defaultImportWait,
		blobBundles:                        blobBundles,
		stallProposerDuties:                stallProposerDuties,
		engine:                             engine,
		syncMessagePool:                    syncMessagePool,
		committeeSub:                       committeeSub,
		aggregatePool:                      aggregatePool,
		syncCommitteeMessagesService:       syncCommitteeMessagesService,
		syncContributionAndProofsService:   syncContributionAndProofs,
		aggregateAndProofsService:          aggregateAndProofs,
		attestationService:                 attestationService,
		voluntaryExitService:               voluntaryExitService,
		blsToExecutionChangeService:        blsToExecutionChangeService,
		proposerSlashingService:            proposerSlashingService,
		blockService:                       blockService,
		builderClient:                      builderClient,
		gossipManager:                      gossipManager,
		enableMemoizedHeadState:            enableMemoizedHeadState,
		epbsPool:                           epbsPool,
		executionPayloadBidService:         executionPayloadBidService,
		payloadAttestationService:          payloadAttestationService,
		proposerPreferencesService:         proposerPreferencesService,
		selfBuildPayloads:                  selfBuildPayloads,
		pendingBuilderPayloads:             newPendingBuilderPayloadStore(maxPendingBuilderPayloads),
		selfBuildEnvelopes:                 selfBuildEnvelopes,
		executionPayloadEnvelopeRetries:    executionPayloadEnvelopeRetries,
		builderRoutes:                      builderRoutes,
		parentExecutionRequests:            parentExecutionRequests,
		executionPayloadEnvelopeBroadcasts: executionPayloadEnvelopeBroadcasts,
		pqBlockProofs:                      pqBlockProofs,
		pqAggregates:                       pqAggregates,
	}
}

func (a *ApiHandler) SetTelemetry(cl *telemetry.CL) {
	a.telemetry = cl
}

func (a *ApiHandler) SetPQTelemetry(pq *telemetry.PQ) {
	a.pqTelemetry = pq
}

func (a *ApiHandler) claimExecutionPayloadEnvelopeRetry(
	key executionPayloadEnvelopeGossipKey,
	envelopeRoot [32]byte,
) (executionPayloadEnvelopeRetry, bool, bool) {
	a.executionPayloadEnvelopeRetryMu.Lock()
	defer a.executionPayloadEnvelopeRetryMu.Unlock()
	retry, ok := a.executionPayloadEnvelopeRetries.Peek(key)
	if !ok || retry.EnvelopeRoot != envelopeRoot {
		return executionPayloadEnvelopeRetry{}, false, false
	}
	if _, ok := a.executionPayloadEnvelopeRetriesInFlight[key]; ok {
		return executionPayloadEnvelopeRetry{}, true, false
	}
	if a.executionPayloadEnvelopeRetriesInFlight == nil {
		a.executionPayloadEnvelopeRetriesInFlight = make(map[executionPayloadEnvelopeGossipKey]struct{})
	}
	a.executionPayloadEnvelopeRetriesInFlight[key] = struct{}{}
	return retry, true, true
}

func (a *ApiHandler) executionPayloadEnvelopeContentsRequired(key executionPayloadEnvelopeGossipKey, envelope *cltypes.SignedExecutionPayloadEnvelope) bool {
	a.executionPayloadEnvelopeRetryMu.Lock()
	retry, ok := a.executionPayloadEnvelopeRetries.Peek(key)
	a.executionPayloadEnvelopeRetryMu.Unlock()
	if !ok || !retry.ContentsRequired {
		return false
	}
	envelopeRoot, err := envelope.HashSSZ()
	return err == nil && envelopeRoot == retry.EnvelopeRoot
}

func (a *ApiHandler) executionPayloadEnvelopeBroadcastOnly(key executionPayloadEnvelopeGossipKey, envelope *cltypes.SignedExecutionPayloadEnvelope) bool {
	envelopeRoot, err := envelope.HashSSZ()
	if err != nil || !a.executionPayloadEnvelopeBroadcasts.Contains(envelopeRoot) {
		return false
	}
	a.executionPayloadEnvelopeRetryMu.Lock()
	retry, ok := a.executionPayloadEnvelopeRetries.Peek(key)
	a.executionPayloadEnvelopeRetryMu.Unlock()
	return !ok || retry.EnvelopeRoot != envelopeRoot
}

func (a *ApiHandler) finishExecutionPayloadEnvelopeRetry(key executionPayloadEnvelopeGossipKey) {
	a.executionPayloadEnvelopeRetryMu.Lock()
	defer a.executionPayloadEnvelopeRetryMu.Unlock()
	delete(a.executionPayloadEnvelopeRetriesInFlight, key)
}

func (a *ApiHandler) recordExecutionPayloadEnvelopeRetry(key executionPayloadEnvelopeGossipKey, retry executionPayloadEnvelopeRetry) {
	a.executionPayloadEnvelopeRetryMu.Lock()
	defer a.executionPayloadEnvelopeRetryMu.Unlock()
	a.executionPayloadEnvelopeRetries.Add(key, retry)
}

func (a *ApiHandler) clearExecutionPayloadEnvelopeContentsRequired(key executionPayloadEnvelopeGossipKey) {
	a.executionPayloadEnvelopeRetryMu.Lock()
	defer a.executionPayloadEnvelopeRetryMu.Unlock()
	if retry, ok := a.executionPayloadEnvelopeRetries.Peek(key); ok && retry.ContentsRequired {
		retry.ContentsRequired = false
		a.executionPayloadEnvelopeRetries.Add(key, retry)
	}
}

func (a *ApiHandler) clearExecutionPayloadEnvelopeRetry(key executionPayloadEnvelopeGossipKey) {
	a.executionPayloadEnvelopeRetryMu.Lock()
	defer a.executionPayloadEnvelopeRetryMu.Unlock()
	a.executionPayloadEnvelopeRetries.Remove(key)
}

const defaultRequestBodyLimit = 32 << 20

type defaultLimitedBody struct {
	io.ReadCloser
	original io.ReadCloser
}

func withDefaultBodyLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil && r.Body != http.NoBody {
			r.Body = defaultLimitedBody{
				ReadCloser: http.MaxBytesReader(w, r.Body, defaultRequestBodyLimit),
				original:   r.Body,
			}
		}
		next.ServeHTTP(w, r)
	})
}

// bodyForExplicitLimit unwraps only the router's default body reader, preserving any limit set by an outer server.
// Wrapping r.Body directly keeps the router limit in force even when an endpoint allows a larger body.
func bodyForExplicitLimit(r *http.Request) io.ReadCloser {
	if body, ok := r.Body.(defaultLimitedBody); ok {
		return body.original
	}
	return r.Body
}

func limitedRequestBody(w http.ResponseWriter, r *http.Request, limit int64) io.ReadCloser {
	return http.MaxBytesReader(w, bodyForExplicitLimit(r), limit)
}

func (a *ApiHandler) init() {
	r := chi.NewRouter()
	r.Use(withDefaultBodyLimit)
	a.mux = r

	r.Get("/", a.GetEthV1NodeHealth)

	if a.routerCfg.Lighthouse {
		r.Route("/lighthouse", func(r chi.Router) {
			r.Get("/validator_inclusion/{epoch}/global", beaconhttp.HandleEndpointFunc(a.GetLighthouseValidatorInclusionGlobal))
			r.Get("/validator_inclusion/{epoch}/{validator_id}", beaconhttp.HandleEndpointFunc(a.GetLighthouseValidatorInclusion))
		})
	}
	r.Route("/eth", func(r chi.Router) {
		r.Route("/v1", func(r chi.Router) {
			if a.routerCfg.Builder {
				r.Get("/builder/states/{state_id}/expected_withdrawals", beaconhttp.HandleEndpointFunc(a.GetEth1V1BuilderStatesExpectedWithdrawals))
			}
			if a.routerCfg.Events {
				r.Get("/events", a.EventSourceGetV1Events)
			}
			if a.routerCfg.Node {
				r.Route("/node", func(r chi.Router) {
					r.Get("/health", a.GetEthV1NodeHealth)
					r.Get("/version", beaconhttp.HandleEndpointFunc(a.GetEthV1NodeVersion))
					r.Get("/peer_count", beaconhttp.HandleEndpointFunc(a.GetEthV1NodePeerCount))
					r.Get("/peers", beaconhttp.HandleEndpointFunc(a.GetEthV1NodePeersInfos))
					r.Get("/peers/{peer_id}", beaconhttp.HandleEndpointFunc(a.GetEthV1NodePeerInfos))
					r.Get("/identity", beaconhttp.HandleEndpointFunc(a.GetEthV1NodeIdentity))
					r.Get("/syncing", beaconhttp.HandleEndpointFunc(a.GetEthV1NodeSyncing))
				})
			}

			if a.routerCfg.Debug {
				r.Get("/debug/fork_choice", a.GetEthV1DebugBeaconForkChoice)
				r.Get("/debug/beacon/data_column_sidecars/{block_id}", beaconhttp.HandleEndpointFunc(a.GetEthV1DebugBeaconDataColumnSidecars))
			}
			if a.routerCfg.Config {
				r.Route("/config", func(r chi.Router) {
					r.Get("/spec", beaconhttp.HandleEndpointFunc(a.getSpec))
					r.Get("/deposit_contract", beaconhttp.HandleEndpointFunc(a.getDepositContract))
					r.Get("/fork_schedule", beaconhttp.HandleEndpointFunc(a.getForkSchedule))
				})
			}
			if a.routerCfg.Beacon {
				r.Route("/beacon", func(r chi.Router) {
					if a.builderRelayEnabled() {
						r.Post("/blinded_blocks", beaconhttp.HandleEndpointFunc(a.PostEthV1BlindedBlocks))
					}
					r.Get("/blobs/{block_id}", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconBlobs))
					r.Route("/rewards", func(r chi.Router) {
						r.Post("/sync_committee/{block_id}", beaconhttp.HandleEndpointFunc(a.PostEthV1BeaconRewardsSyncCommittees))
						r.Get("/blocks/{block_id}", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconRewardsBlocks))
						r.Post("/attestations/{epoch}", beaconhttp.HandleEndpointFunc(a.PostEthV1BeaconRewardsAttestations))
					})
					r.Route("/headers", func(r chi.Router) {
						r.Get("/", beaconhttp.HandleEndpointFunc(a.getHeaders))
						r.Get("/{block_id}", beaconhttp.HandleEndpointFunc(a.getHeader))
					})
					r.Route("/blocks", func(r chi.Router) {
						r.Post("/", beaconhttp.HandleEndpointFunc(a.PostEthV1BeaconBlocks))
						r.Get("/{block_id}", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconBlock))
						r.Get("/{block_id}/attestations", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconBlockAttestations))
						r.Get("/{block_id}/root", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconBlockRoot))
					})
					r.Get("/genesis", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconGenesis))
					r.Get("/blinded_blocks/{block_id}", beaconhttp.HandleEndpointFunc(a.GetEthV1BlindedBlock))
					r.Route("/pool", func(r chi.Router) {
						r.Get("/voluntary_exits", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconPoolVoluntaryExits))
						r.Post("/voluntary_exits", a.PostEthV1BeaconPoolVoluntaryExits)
						r.Get("/attester_slashings", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconPoolAttesterSlashings))
						r.Post("/attester_slashings", a.PostEthV1BeaconPoolAttesterSlashings)
						r.Get("/proposer_slashings", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconPoolProposerSlashings))
						r.Post("/proposer_slashings", a.PostEthV1BeaconPoolProposerSlashings)
						r.Get("/bls_to_execution_changes", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconPoolBLSExecutionChanges))
						r.Post("/bls_to_execution_changes", a.PostEthV1BeaconPoolBlsToExecutionChanges)
						r.Get("/attestations", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconPoolAttestations))
						r.Post("/attestations", a.PostEthV1BeaconPoolAttestations) // deprecate after electra fork
						r.Post("/sync_committees", a.PostEthV1BeaconPoolSyncCommittees)
						// [New in Gloas:EIP7732]
						r.Get("/payload_attestations", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconPoolPayloadAttestations))
						r.Post("/payload_attestations", a.PostEthV1BeaconPoolPayloadAttestations)
						r.Get("/proposer_preferences", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconPoolProposerPreferences))
						r.Post("/proposer_preferences", a.PostEthV1BeaconPoolProposerPreferences)
					})
					r.Route("/light_client", func(r chi.Router) {
						r.Get("/bootstrap/{block_id}", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconLightClientBootstrap))
						r.Get("/optimistic_update", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconLightClientOptimisticUpdate))
						r.Get("/finality_update", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconLightClientFinalityUpdate))
						r.Get("/updates", a.GetEthV1BeaconLightClientUpdates)
					})
					r.Get("/blob_sidecars/{block_id}", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconBlobSidecars))
					// [New in Gloas:EIP7732]
					r.Get("/execution_payload_envelope/{block_id}", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconExecutionPayloadEnvelope))
					r.Get("/execution_payload_envelopes/{block_id}", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconExecutionPayloadEnvelope))
					r.Post("/execution_payload_envelope", a.postEthV1BeaconExecutionPayloadEnvelopeLegacy)
					r.Post("/execution_payload_envelopes", a.PostEthV1BeaconExecutionPayloadEnvelope)
					r.Post("/execution_payload_bid", a.postEthV1BeaconExecutionPayloadBidLegacy)
					r.Post("/execution_payload_bids", a.PostEthV1BeaconExecutionPayloadBid)
					r.Route("/states", func(r chi.Router) {
						r.Route("/{state_id}", func(r chi.Router) {
							r.Get("/randao", beaconhttp.HandleEndpointFunc(a.getRandao))
							r.Get("/committees", beaconhttp.HandleEndpointFunc(a.getCommittees))
							r.Get("/sync_committees", beaconhttp.HandleEndpointFunc(a.getSyncCommittees)) // otterscan
							r.Get("/finality_checkpoints", beaconhttp.HandleEndpointFunc(a.getFinalityCheckpoints))
							r.Get("/root", beaconhttp.HandleEndpointFunc(a.getStateRoot))
							r.Get("/fork", beaconhttp.HandleEndpointFunc(a.getStateFork))
							r.Get("/validators", a.GetEthV1BeaconStatesValidators)
							r.Post("/validators", a.PostEthV1BeaconStatesValidators)
							r.Post("/builders", beaconhttp.HandleEndpointFunc(a.PostEthV1BeaconStatesBuilders))
							r.Get("/validator_balances", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconValidatorsBalances))
							r.Post("/validator_balances", beaconhttp.HandleEndpointFunc(a.PostEthV1BeaconValidatorsBalances))
							r.Get("/validators/{validator_id}", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconStatesValidator))
							r.Get("/validator_identities", beaconhttp.HandleEndpointFunc(a.GetEthV1ValidatorIdentities))
							r.Post("/validator_identities", beaconhttp.HandleEndpointFunc(a.PostEthV1ValidatorIdentities))
							r.Get("/pending_consolidations", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconStatesPendingConsolidations))
							r.Get("/pending_deposits", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconStatesPendingDeposits))
							r.Get("/pending_partial_withdrawals", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconStatesPendingPartialWithdrawals))
							r.Get("/proposer_lookahead", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconStatesProposerLookahead))
						})
					})
				})
			}
			if a.routerCfg.Validator {
				r.Route("/validator", func(r chi.Router) {
					r.Route("/duties", func(r chi.Router) {
						r.Post("/attester/{epoch}", beaconhttp.HandleEndpointFunc(a.getAttesterDuties))
						r.Get("/proposer/{epoch}", beaconhttp.HandleEndpointFunc(a.getDutiesProposer))
						r.Post("/sync/{epoch}", beaconhttp.HandleEndpointFunc(a.getSyncDuties))
						// [New in Gloas:EIP7732]
						r.Post("/ptc/{epoch}", beaconhttp.HandleEndpointFunc(a.PostEthV1ValidatorDutiesPtc))
					})
					r.Get("/blinded_blocks/{slot}", http.NotFound) // deprecated
					r.Get("/attestation_data", beaconhttp.HandleEndpointFunc(a.GetEthV1ValidatorAttestationData))
					r.Get("/aggregate_attestation", beaconhttp.HandleEndpointFunc(a.GetEthV1ValidatorAggregateAttestation)) // deprecated
					r.Post("/aggregate_and_proofs", a.PostEthV1ValidatorAggregatesAndProof)
					r.Post("/beacon_committee_subscriptions", a.PostEthV1ValidatorBeaconCommitteeSubscription)
					r.Post("/sync_committee_subscriptions", a.PostEthV1ValidatorSyncCommitteeSubscriptions)
					r.Get("/sync_committee_contribution", beaconhttp.HandleEndpointFunc(a.GetEthV1ValidatorSyncCommitteeContribution))
					r.Post("/contribution_and_proofs", a.PostEthV1ValidatorContributionsAndProofs)
					r.Post("/prepare_beacon_proposer", a.PostEthV1ValidatorPrepareBeaconProposal)
					r.Post("/liveness/{epoch}", beaconhttp.HandleEndpointFunc(a.liveness))
					// [New in Gloas:EIP7732]
					r.Get("/payload_attestation_data", beaconhttp.HandleEndpointFunc(a.GetEthV1ValidatorPayloadAttestationData))
					r.Get("/payload_attestation_data/{slot}", beaconhttp.HandleEndpointFunc(a.GetEthV1ValidatorPayloadAttestationData))
					r.Post("/proposer_preferences", a.PostEthV1ValidatorProposerPreferences)
					r.Post("/builder_preferences", a.PostEthV1ValidatorBuilderPreferences)
					r.Get("/execution_payload_bid/{slot}/{builder_index}", beaconhttp.HandleEndpointFunc(a.GetEthV1ValidatorExecutionPayloadBid))
					r.Get("/execution_payload_bids/{slot}/{builder_index}", beaconhttp.HandleEndpointFunc(a.GetEthV1ValidatorExecutionPayloadBid))
					r.Get("/execution_payload_envelope/{slot}/{builder_index}", beaconhttp.HandleEndpointFunc(a.GetEthV1ValidatorExecutionPayloadEnvelope))
					r.Get("/execution_payload_envelopes/{slot}/{beacon_block_root}", beaconhttp.HandleEndpointFunc(a.GetEthV1ValidatorExecutionPayloadEnvelopeByBlockRoot))
					r.Get("/execution_payload_envelopes/{slot}", beaconhttp.HandleEndpointFunc(a.GetEthV1ValidatorExecutionPayloadEnvelopeBySlot))
					if a.builderRelayEnabled() {
						r.Post("/register_validator", beaconhttp.HandleEndpointFunc(a.PostEthV1BuilderRegisterValidator))
					}
				})
			}
		})
		r.Route("/v2", func(r chi.Router) {
			if a.routerCfg.Debug {
				r.Route("/debug", func(r chi.Router) {
					r.Route("/beacon", func(r chi.Router) {
						r.Get("/states/{state_id}", beaconhttp.HandleEndpointFunc(a.getFullState))
						r.Get("/heads", beaconhttp.HandleEndpointFunc(a.GetEthV2DebugBeaconHeads))
					})
				})
			}
			if a.routerCfg.Beacon {
				r.Route("/beacon", func(r chi.Router) {
					r.Route("/blocks", func(r chi.Router) {
						r.Post("/", beaconhttp.HandleEndpointFunc(a.PostEthV2BeaconBlocks))
						r.Get("/{block_id}", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconBlock))
						r.Get("/{block_id}/attestations", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconBlockAttestations))
					})
					r.Route("/pool", func(r chi.Router) {
						r.Get("/attestations", beaconhttp.HandleEndpointFunc(a.GetEthV2BeaconPoolAttestations))
						r.Post("/attestations", a.PostEthV2BeaconPoolAttestations)
						r.Get("/attester_slashings", beaconhttp.HandleEndpointFunc(a.GetEthV1BeaconPoolAttesterSlashings)) // reuse
						r.Post("/attester_slashings", a.PostEthV2BeaconPoolAttesterSlashings)
					})
					if a.builderRelayEnabled() {
						r.Post("/blinded_blocks", beaconhttp.HandleEndpointFunc(a.PostEthV2BlindedBlocks))
					}
				})
			}
			if a.routerCfg.Validator {
				r.Route("/validator", func(r chi.Router) {
					r.Route("/duties", func(r chi.Router) {
						r.Get("/proposer/{epoch}", beaconhttp.HandleEndpointFunc(a.getDutiesProposerV2))
					})
					r.Get("/blocks/{slot}", beaconhttp.HandleEndpointFunc(a.GetEthV3ValidatorBlock)) // deprecate
					r.Get("/aggregate_attestation", beaconhttp.HandleEndpointFunc(a.GetEthV2ValidatorAggregateAttestation))
					r.Post("/aggregate_and_proofs", a.PostEthV1ValidatorAggregatesAndProof) // reuse
				})
			}
		})
		if a.routerCfg.Validator {
			r.Get("/v3/validator/blocks/{slot}", beaconhttp.HandleEndpointFunc(a.GetEthV3ValidatorBlock))
			r.Post("/v4/validator/blocks/{slot}", beaconhttp.HandleEndpointFunc(a.PostEthV4ValidatorBlock))
		}
	})
}

func (a *ApiHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.o.Do(func() {
		a.init()
	})
	a.mux.ServeHTTP(w, r)
}

func (a *ApiHandler) builderRelayEnabled() bool {
	return a.routerCfg.Builder && a.builderClient != nil && a.builderClient.RelayConfigured()
}

func (a *ApiHandler) getStateHead() (common.Hash, uint64, int, error) {
	if a.enableMemoizedHeadState {
		blockRoot, blockSlot, ok := a.syncedData.StateHead()
		if !ok {
			return common.Hash{}, 0, http.StatusServiceUnavailable, errors.New("beacon node is syncing")
		}
		return blockRoot, blockSlot, 0, nil
	}
	blockRoot, blockSlot, err := a.forkchoiceStore.GetHead(nil)
	if err != nil {
		return common.Hash{}, 0, http.StatusInternalServerError, err
	}
	return blockRoot, blockSlot, 0, nil
}

func (a *ApiHandler) getSelectedHead() (common.Hash, uint64, int, error) {
	if !a.enableMemoizedHeadState {
		return a.getStateHead()
	}
	stateRoot, stateSlot, stateReady := a.syncedData.StateHead()
	if !stateReady {
		return common.Hash{}, 0, http.StatusServiceUnavailable, errors.New("beacon node is syncing")
	}
	if blockRoot, blockSlot, ok := a.syncedData.SelectedHead(); ok {
		return blockRoot, blockSlot, 0, nil
	}
	return stateRoot, stateSlot, 0, nil
}

func (a *ApiHandler) viewHeadStateWithIdentity(fn synced_data.ViewHeadStateWithIdentityFn) error {
	err := a.syncedData.ViewHeadStateWithIdentity(fn)
	if errors.Is(err, synced_data.ErrNotSynced) {
		return beaconhttp.NewEndpointError(http.StatusServiceUnavailable, err)
	}
	return err
}
