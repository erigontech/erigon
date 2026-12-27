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

package consensus_tests

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/afero"

	"github.com/erigontech/erigon/cl/aggregation"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	peerdasstate "github.com/erigontech/erigon/cl/das/state"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	serviceinterface "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/p2p/enode"
)

type serviceGossipMeta struct {
	Blocks              []serviceGossipBlock              `yaml:"blocks"`
	FinalizedCheckpoint *serviceGossipFinalizedCheckpoint `yaml:"finalized_checkpoint"`
	Messages            []serviceGossipMessage            `yaml:"messages"`
}

type serviceGossipBlock struct {
	Block         string `yaml:"block"`
	Failed        bool   `yaml:"failed"`
	Late          bool   `yaml:"late"`
	Pending       bool   `yaml:"pending"`
	Payload       string `yaml:"payload"`
	PayloadStatus string `yaml:"payload_status"`
}

type serviceGossipFinalizedCheckpoint struct {
	Epoch uint64       `yaml:"epoch"`
	Root  *common.Hash `yaml:"root"`
	Block string       `yaml:"block"`
}

type serviceGossipMessage struct {
	CurrentTimeMS *uint64 `yaml:"current_time_ms"`
	SubnetID      *uint64 `yaml:"subnet_id"`
	GroupID       string  `yaml:"group_id"`
	ColumnIndex   uint64  `yaml:"column_index"`
	Message       string  `yaml:"message"`
	Expected      string  `yaml:"expected"`
}

type gossipFixtureNow struct {
	mu  sync.RWMutex
	now time.Time
}

func (n *gossipFixtureNow) Get() time.Time {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.now
}

func (n *gossipFixtureNow) Set(now time.Time) {
	n.mu.Lock()
	n.now = now
	n.mu.Unlock()
}

var errFixtureTransition = errors.New("fixture block failed its state transition")

// gossipFixtureForkGraph fails the state transition of the setup blocks that the fixture marks as failed, as some of
// them are valid blocks.
type gossipFixtureForkGraph struct {
	retainingForkGraph
	failed map[common.Hash]struct{}
}

// retainingForkGraph keeps the optional methods that fork choice looks up with a type assertion.
type retainingForkGraph interface {
	fork_graph.ForkGraph
	ReplayStateWithOwnership(common.Hash) (*state.CachingBeaconState, bool, error)
	WithRetainedBlock(common.Hash, func(func(common.Hash) bool)) bool
	IsBlockRetained(common.Hash) bool
}

func (g *gossipFixtureForkGraph) AddChainSegment(block *cltypes.SignedBeaconBlock, fullValidation bool) (*state.CachingBeaconState, fork_graph.ChainSegmentInsertionResult, error) {
	root, err := block.Block.HashSSZ()
	if err != nil {
		return nil, fork_graph.LogisticError, err
	}
	if _, failed := g.failed[root]; failed {
		return nil, fork_graph.InvalidBlock, errFixtureTransition
	}
	return g.retainingForkGraph.AddChainSegment(block, fullValidation)
}

func (g *gossipFixtureForkGraph) IsBlockInvalid(root common.Hash) bool {
	_, failed := g.failed[root]
	return failed || g.retainingForkGraph.IsBlockInvalid(root)
}

func (g *gossipFixtureForkGraph) FailedStateTransition(root common.Hash) bool {
	_, failed := g.failed[root]
	return failed || g.retainingForkGraph.FailedStateTransition(root)
}

type gossipFixtureStore struct {
	*forkchoice.ForkChoiceStore
	admissions forkchoice.ExecutionPayloadEnvelopeAdmissions
	finalized  *solid.Checkpoint
	config     *clparams.BeaconChainConfig
	engine     *forkChoiceSpectestEngine
	forkGraph  *gossipFixtureForkGraph
	timeMs     uint64
	// minTimeMs keeps fork-choice time at or after the slot of the newest imported block, which
	// Caplin requires even though fixture message times may be earlier.
	minTimeMs uint64
}

func (s *gossipFixtureStore) FinalizedCheckpoint() solid.Checkpoint {
	if s.finalized != nil {
		return *s.finalized
	}
	return s.ForkChoiceStore.FinalizedCheckpoint()
}

// Gossip fixtures start with empty seen caches even when the setup store contains envelopes.
func (s *gossipFixtureStore) ClaimExecutionPayloadEnvelopeForGossip(ctx context.Context, root common.Hash, builder uint64) (forkchoice.ExecutionPayloadEnvelopeAdmissionToken, error) {
	return s.admissions.Claim(ctx, root, builder)
}

func (s *gossipFixtureStore) FinishExecutionPayloadEnvelopeForGossip(token forkchoice.ExecutionPayloadEnvelopeAdmissionToken, seen bool) {
	s.admissions.Finish(token, seen)
}

func (s *gossipFixtureStore) ViewStateAtBlockRoot(root common.Hash, fn func(*state.CachingBeaconState) error) error {
	return s.ForkChoiceStore.ViewStateAtBlockRoot(root, func(st *state.CachingBeaconState) error {
		if s.finalized == nil {
			return fn(st)
		}
		view, err := st.Copy()
		if err != nil {
			return err
		}
		view.SetFinalizedCheckpoint(*s.finalized)
		return fn(view)
	})
}

type gossipServices struct {
	block              services.BlockService
	bid                services.ExecutionPayloadBidService
	envelope           services.ExecutionPayloadService
	payloadAttestation services.PayloadAttestationService
	preferences        services.ProposerPreferencesService
	exit               services.VoluntaryExitService
	attesterSlashing   services.AttesterSlashingService
	proposerSlashing   services.ProposerSlashingService
	attestation        services.AttestationService
	aggregate          services.AggregateAndProofService
	blob               services.BlobSidecarsService
	column             services.DataColumnSidecarService
}

func serviceGossipHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	var meta serviceGossipMeta
	if err := spectest.ReadMeta(root, "meta.yaml", &meta); err != nil {
		return err
	}
	anchorState, err := spectest.ReadBeaconState(root, c.Version(), "state.ssz_snappy")
	if err != nil {
		return err
	}
	if err := alignAnchorHeader(root, c.Version(), anchorState, meta.Blocks); err != nil {
		return err
	}
	cfg := anchorState.BeaconConfig()
	disableLaterForks(cfg, c.Version())
	// Pyspec builds the setup chain with Gloas active from genesis, but validates gossip under the
	// configured fork epoch.
	gossipCfg := *cfg
	if c.Version() >= clparams.GloasVersion {
		cfg.GloasForkEpoch = 0
	}
	if c.Version().IsHezeLineage() {
		cfg.HezeForkEpoch = 0
	}
	if c.Version() >= clparams.IzarVersion {
		cfg.IzarForkEpoch = 0
	}

	now := &gossipFixtureNow{now: time.Unix(int64(anchorState.GenesisTime()), 0)}
	clock := eth_clock.NewEthereumClockWithNow(anchorState.GenesisTime(), anchorState.GenesisValidatorsRoot(), &gossipCfg, now.Get)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	emitters := beaconevents.NewEventEmitter()
	networkCfg, _ := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blobStorage := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	columnStorage := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), cfg, emitters)
	peerDasState := peerdasstate.NewPeerDasState(cfg, networkCfg)
	peerDas := das.NewPeerDas(nil, cfg, &clparams.CaplinConfig{}, columnStorage, blobStorage, nil, enode.ID{}, clock, peerDasState, nil, nil, db)
	syncedData := synced_data.NewSyncedDataManager(cfg, true)
	diskGraph, err := fork_graph.NewForkGraphDisk(anchorState, syncedData, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	if err != nil {
		return err
	}
	retainingGraph, ok := diskGraph.(retainingForkGraph)
	if !ok {
		return fmt.Errorf("fork graph %T does not retain blocks", diskGraph)
	}
	forkGraph := &gossipFixtureForkGraph{retainingForkGraph: retainingGraph, failed: map[common.Hash]struct{}{}}
	engine := &forkChoiceSpectestEngine{statuses: map[common.Hash]ForkChoicePayloadStatus{}}
	forkStore, err := forkchoice.NewForkChoiceStore(
		clock, anchorState, engine, pool.NewOperationsPool(cfg), forkGraph,
		emitters, syncedData, blobStorage, public_keys_registry.NewInMemoryPublicKeysRegistry(),
		validator_params.NewValidatorParams(), false, db,
	)
	if err != nil {
		return err
	}
	forkStore.SetSynced(true)
	forkStore.InitPeerDas(peerDas)
	store := &gossipFixtureStore{ForkChoiceStore: forkStore, config: cfg, engine: engine, forkGraph: forkGraph}
	store.timeMs = (anchorState.GenesisTime() + anchorState.Slot()*cfg.SecondsPerSlot) * 1000
	store.minTimeMs = store.timeMs
	if err := store.setFinalizedCheckpoint(root, c, meta.FinalizedCheckpoint); err != nil {
		return err
	}
	if err := store.importBlocks(ctx, root, c.Version(), meta.Blocks); err != nil {
		return err
	}

	headRoot, _, err := store.GetHead(nil)
	if err != nil {
		return fmt.Errorf("get fixture head: %w", err)
	}
	headState, err := store.GetStateAtBlockRoot(headRoot)
	if err != nil {
		return fmt.Errorf("get fixture head state: %w", err)
	}
	if headState == nil {
		return fmt.Errorf("get fixture head state: state for %x is unavailable", headRoot)
	}
	if err := syncedData.OnHeadStateWithBlockRoot(headState, headRoot); err != nil {
		return fmt.Errorf("set synced head state: %w", err)
	}

	epbsPool := pool.NewEpbsPool()
	verifier := services.NewBatchSignatureVerifier(ctx, nil)
	verifier.Start()
	operationsPool := pool.NewOperationsPool(&gossipCfg)
	fixtureServices := gossipServices{
		block:              services.NewBlockService(ctx, db, store, nil, nil, syncedData, clock, &gossipCfg, emitters, nil),
		bid:                services.NewExecutionPayloadBidService(ctx, syncedData, store, clock, &gossipCfg, epbsPool, emitters, nil),
		envelope:           services.NewExecutionPayloadService(ctx, syncedData, store, clock, &gossipCfg, emitters, nil),
		payloadAttestation: services.NewPayloadAttestationService(ctx, store, clock, networkCfg, epbsPool, emitters, nil),
		preferences:        services.NewProposerPreferencesService(syncedData, store, clock, &gossipCfg, epbsPool, emitters),
		exit:               services.NewVoluntaryExitService(operationsPool, emitters, syncedData, &gossipCfg, clock, verifier),
		attesterSlashing:   services.NewAttesterSlashingService(forkStore, &gossipCfg),
		proposerSlashing:   services.NewProposerSlashingService(operationsPool, syncedData, &gossipCfg, clock, emitters),
		attestation: services.NewAttestationService(ctx, store, aggregation.NewAggregationPool(ctx, &gossipCfg, networkCfg, clock), operationsPool.PQAttestations,
			clock, syncedData, &gossipCfg, networkCfg, emitters, verifier, false),
		aggregate: services.NewAggregateAndProofService(ctx, syncedData, store, clock, &gossipCfg, networkCfg, operationsPool, false, verifier, false),
		blob:      services.NewBlobSidecarService(ctx, &gossipCfg, store, syncedData, clock, emitters, false),
		column:    services.NewDataColumnSidecarService(ctx, &gossipCfg, clock, store, syncedData, columnStorage, emitters, nil),
	}

	gossipCtx := serviceinterface.WithGossipPeer(ctx, "spectest")
	// Messages without a fixture time are validated at the store time.
	now.Set(time.UnixMilli(int64(store.timeMs)))
	for i, message := range meta.Messages {
		if message.CurrentTimeMS != nil {
			now.Set(time.UnixMilli(int64(*message.CurrentTimeMS)))
			store.tick(*message.CurrentTimeMS)
		}
		serviceErr, err := fixtureServices.process(gossipCtx, root, c.Version(), message)
		if err != nil {
			return fmt.Errorf("message %d %s: %w", i, message.Message, err)
		}
		actual := gossipVerdict(serviceErr)
		if actual != message.Expected {
			if serviceErr == nil {
				return fmt.Errorf("message %d %s: expected %s, got valid", i, message.Message, message.Expected)
			}
			return fmt.Errorf("message %d %s: expected %s, got %s: %w", i, message.Message, message.Expected, actual, serviceErr)
		}
	}
	return nil
}

// alignAnchorHeader sets the latest block header of an anchor state that pyspec changed without updating the header: fork
// choice takes the anchor root from it. Other states stay unchanged, as a set state root in the header would change the
// state root of the child blocks.
func alignAnchorHeader(root fs.FS, version clparams.StateVersion, anchorState *state.CachingBeaconState, blocks []serviceGossipBlock) error {
	if len(blocks) == 0 {
		return nil
	}
	anchor := cltypes.NewSignedBeaconBlock(anchorState.BeaconConfig(), version)
	if err := spectest.ReadSsz(root, version, blocks[0].Block+".ssz_snappy", anchor); err != nil {
		return fmt.Errorf("read anchor block %s: %w", blocks[0].Block, err)
	}
	anchorRoot, err := anchor.Block.HashSSZ()
	if err != nil {
		return err
	}
	latestRoot, err := anchorState.BlockRoot()
	if err != nil {
		return err
	}
	if latestRoot == anchorRoot {
		return nil
	}
	stateRoot, err := anchorState.HashSSZ()
	if err != nil {
		return err
	}
	if anchor.Block.StateRoot != stateRoot {
		return fmt.Errorf("anchor block %s state root does not match anchor state", blocks[0].Block)
	}
	anchorState.SetLatestBlockHeader(anchor.SignedBeaconBlockHeader().Header)
	return nil
}

// disableLaterForks unschedules the forks after version: the fixture config does not list them.
func disableLaterForks(cfg *clparams.BeaconChainConfig, version clparams.StateVersion) {
	for _, fork := range []struct {
		version clparams.StateVersion
		epoch   *uint64
	}{
		{clparams.AltairVersion, &cfg.AltairForkEpoch},
		{clparams.BellatrixVersion, &cfg.BellatrixForkEpoch},
		{clparams.CapellaVersion, &cfg.CapellaForkEpoch},
		{clparams.DenebVersion, &cfg.DenebForkEpoch},
		{clparams.ElectraVersion, &cfg.ElectraForkEpoch},
		{clparams.FuluVersion, &cfg.FuluForkEpoch},
	} {
		if version < fork.version {
			*fork.epoch = cfg.FarFutureEpoch
		}
	}
}

func (s *gossipFixtureStore) setFinalizedCheckpoint(root fs.FS, c spectest.TestCase, checkpoint *serviceGossipFinalizedCheckpoint) error {
	if checkpoint == nil {
		return nil
	}
	if (checkpoint.Root == nil) == (checkpoint.Block == "") {
		return errors.New("finalized checkpoint must set exactly one of root or block")
	}
	rootHash := common.Hash{}
	if checkpoint.Root != nil {
		rootHash = *checkpoint.Root
	}
	if checkpoint.Block != "" {
		block := cltypes.NewSignedBeaconBlock(s.config, c.Version())
		if err := spectest.ReadSsz(root, c.Version(), checkpoint.Block+".ssz_snappy", block); err != nil {
			return fmt.Errorf("read finalized checkpoint block %s: %w", checkpoint.Block, err)
		}
		blockRoot, err := block.Block.HashSSZ()
		if err != nil {
			return err
		}
		rootHash = common.Hash(blockRoot)
	}
	s.finalized = &solid.Checkpoint{Epoch: checkpoint.Epoch, Root: rootHash}
	return nil
}

func (s *gossipFixtureStore) importBlocks(ctx context.Context, root fs.FS, version clparams.StateVersion, blocks []serviceGossipBlock) error {
	floor := s.minTimeMs
	for i, entry := range blocks {
		block := cltypes.NewSignedBeaconBlock(s.config, version)
		if err := spectest.ReadSsz(root, version, entry.Block+".ssz_snappy", block); err != nil {
			return fmt.Errorf("read setup block %d %s: %w", i, entry.Block, err)
		}
		blockRoot, err := block.Block.HashSSZ()
		if err != nil {
			return err
		}
		if i == 0 {
			// Fork choice starts at the anchor. Verify the first fixture block against it
			// so its envelope can be stored without applying the block a second time.
			if common.Hash(blockRoot) != s.AnchorRoot() {
				return fmt.Errorf("anchor block %s root does not match anchor state", entry.Block)
			}
		}
		if err := s.setPayloadStatus(block, entry.PayloadStatus); err != nil {
			return fmt.Errorf("setup block %d %s: %w", i, entry.Block, err)
		}
		if entry.Pending {
			// A pending fixture block has no post-state yet. Importing it here would
			// make gossip treat its root as known.
			continue
		}
		arrival := (block.Block.Slot*s.config.SecondsPerSlot + s.GenesisTime()) * 1000
		if entry.Late {
			arrival += s.config.AttestationDueMs(true)
		}
		s.tick(arrival)
		if entry.Failed {
			s.forkGraph.failed[blockRoot] = struct{}{}
		}
		var importErr error
		if i > 0 {
			importErr = s.ForkChoiceStore.OnBlock(ctx, block, true, true, true)
		}
		// Caplin does not import a block whose payload the EL reports as invalid.
		payloadInvalid := entry.PayloadStatus == "INVALIDATED"
		payloadFailure := payloadInvalid && version < clparams.GloasVersion
		switch {
		case importErr == nil:
			if payloadFailure || entry.Failed {
				return fmt.Errorf("setup block %d %s: expected import failure", i, entry.Block)
			}
			floor = s.timeMs
			if entry.Payload != "" {
				envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(s.config, version)}
				if err := spectest.ReadSsz(root, version, entry.Payload+".ssz_snappy", envelope); err != nil {
					return err
				}
				if i == 0 {
					if err := s.StoreAnchorEnvelope(s.AnchorRoot(), envelope); err != nil {
						return err
					}
				} else if err := s.OnExecutionPayload(ctx, envelope, false, true); err != nil {
					return fmt.Errorf("import setup payload %s: %w", entry.Payload, err)
				}
				if payloadInvalid {
					// The fixture payloads have no real block hash, so an INVALID answer during the import is not recorded.
					// Record it as the answer to an optimistic import.
					s.RestoreGloasPayloadStatus(blockRoot, envelope.Message.Payload, execution_client.PayloadStatusInvalidated)
				}
			}
		case payloadFailure:
			if !s.forkGraph.retainingForkGraph.IsBlockInvalid(blockRoot) {
				return fmt.Errorf("setup block %d %s: expected an invalid payload, got: %w", i, entry.Block, importErr)
			}
		case entry.Failed:
			if !errors.Is(importErr, errFixtureTransition) {
				return fmt.Errorf("setup block %d %s: expected a failed state transition, got: %w", i, entry.Block, importErr)
			}
		default:
			return fmt.Errorf("setup block %d %s: %w", i, entry.Block, importErr)
		}
	}
	s.minTimeMs = floor
	return nil
}

// setPayloadStatus sets the EL verdict for the payload of a setup block. Before Gloas a block without a fixture status is
// NOT_VALIDATED, as in the spec. From Gloas on, its envelope is verified, and an INVALIDATED one is first imported
// optimistically.
func (s *gossipFixtureStore) setPayloadStatus(block *cltypes.SignedBeaconBlock, status string) error {
	if block.Version() < clparams.BellatrixVersion {
		if status != "" {
			return fmt.Errorf("unsupported payload status %q for %s", status, block.Version())
		}
		return nil
	}
	var blockHash common.Hash
	if block.Version() >= clparams.GloasVersion {
		blockHash = block.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash
		switch status {
		case "":
			status = "VALID"
		case "INVALIDATED":
			status = "NOT_VALIDATED"
		}
	} else {
		blockHash = block.Block.Body.ExecutionPayload.BlockHash
	}
	var engineStatus engine_types.EngineStatus
	switch status {
	case "VALID":
		engineStatus = engine_types.ValidStatus
	case "INVALIDATED":
		engineStatus = engine_types.InvalidStatus
	case "NOT_VALIDATED", "":
		engineStatus = engine_types.SyncingStatus
	default:
		return fmt.Errorf("unknown payload status %q", status)
	}
	s.engine.statuses[blockHash] = ForkChoicePayloadStatus{Status: string(engineStatus)}
	return nil
}

func (s *gossipFixtureStore) tick(timeMs uint64) {
	timeMs = max(timeMs, s.minTimeMs)
	if timeMs < s.timeMs {
		s.SetTimeForSpecTest(timeMs)
	} else {
		s.OnTick(timeMs)
	}
	s.timeMs = timeMs
}

func (s gossipServices) process(ctx context.Context, root fs.FS, version clparams.StateVersion, message serviceGossipMessage) (error, error) {
	name := message.Message
	compressed, err := fs.ReadFile(root, name+".ssz_snappy")
	if err != nil {
		return nil, err
	}
	data, err := utils.DecompressSnappy(compressed, false)
	if err != nil {
		return nil, err
	}
	switch {
	case strings.HasPrefix(name, "block_"):
		return processGossipBlock(ctx, s.block, data, version)
	case strings.HasPrefix(name, "execution_payload_bid_"):
		return processGossip(ctx, s.bid, nil, data, version)
	case strings.HasPrefix(name, "execution_payload_envelope_"):
		return processGossip(ctx, s.envelope, nil, data, version)
	case strings.HasPrefix(name, "payload_attestation_message_"):
		return processGossip(ctx, s.payloadAttestation, nil, data, version)
	case strings.HasPrefix(name, "proposer_preferences_"):
		return processGossip(ctx, s.preferences, nil, data, version)
	case strings.HasPrefix(name, "voluntary_exit_"):
		return processGossip(ctx, s.exit, nil, data, version)
	case strings.HasPrefix(name, "attester_slashing_"):
		return processGossip(ctx, s.attesterSlashing, nil, data, version)
	case strings.HasPrefix(name, "proposer_slashing_"):
		return processGossip(ctx, s.proposerSlashing, nil, data, version)
	case strings.HasPrefix(name, "attestation_"):
		// The service decodes only the Electra message.
		attestation := &solid.Attestation{}
		if err := attestation.DecodeSSZ(data, int(version)); err != nil {
			return nil, err
		}
		return s.attestation.ProcessMessage(ctx, message.SubnetID, &services.AttestationForGossip{Attestation: attestation}), nil
	case strings.HasPrefix(name, "single_attestation_"):
		return processGossip(ctx, s.attestation, message.SubnetID, data, version)
	case strings.HasPrefix(name, "aggregate_"):
		return processGossip(ctx, s.aggregate, nil, data, version)
	case strings.HasPrefix(name, "blob_sidecar_"):
		return processGossip(ctx, s.blob, message.SubnetID, data, version)
	case strings.HasPrefix(name, "data_column_sidecar_"):
		return processGossip(ctx, s.column, message.SubnetID, data, version)
	case strings.HasPrefix(name, "partial_data_column_sidecar_"):
		return processPartialGossip(ctx, s.column, root, message, data, version)
	default:
		return nil, fmt.Errorf("unsupported gossip message file %s", name)
	}
}

func processGossip[T any](ctx context.Context, service serviceinterface.Service[T], subnet *uint64, data []byte, version clparams.StateVersion) (error, error) {
	msg, err := service.DecodeGossipMessage("", data, version)
	if err != nil {
		return nil, err
	}
	return service.ProcessMessage(ctx, subnet, msg), nil
}

// processGossipBlock does not import the block: ProcessMessage also returns the import errors, but the state transition
// is not part of the gossip verdict.
func processGossipBlock(ctx context.Context, service services.BlockService, data []byte, version clparams.StateVersion) (error, error) {
	block, err := service.DecodeGossipMessage("", data, version)
	if err != nil {
		return nil, err
	}
	if err := service.ValidateGossip(ctx, block); err != nil {
		return err, nil
	}
	service.CommitGossipReservation(block)
	return nil, nil
}

func processPartialGossip(ctx context.Context, service services.DataColumnSidecarService, root fs.FS, message serviceGossipMessage, data []byte, version clparams.StateVersion) (error, error) {
	groupID := &cltypes.PartialDataColumnGroupID{}
	if err := spectest.ReadSsz(root, version, message.GroupID+".ssz_snappy", groupID); err != nil {
		return nil, fmt.Errorf("read group ID %s: %w", message.GroupID, err)
	}
	sidecar := cltypes.NewPartialDataColumnSidecar(version)
	if err := sidecar.DecodeSSZ(data, int(version)); err != nil {
		return nil, err
	}
	return service.ValidatePartial(ctx, message.ColumnIndex, groupID, sidecar), nil
}

func gossipVerdict(err error) string {
	if err == nil {
		return "valid"
	}
	if serviceinterface.IsIgnore(err) {
		return "ignore"
	}
	return "reject"
}
