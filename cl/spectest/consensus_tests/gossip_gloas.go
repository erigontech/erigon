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
	"flag"
	"fmt"
	"io/fs"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/afero"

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
	"github.com/erigontech/erigon/p2p/enode"
)

type gloasGossipMeta struct {
	Blocks              []gloasGossipBlock        `yaml:"blocks"`
	FinalizedCheckpoint *gloasFinalizedCheckpoint `yaml:"finalized_checkpoint"`
	Messages            []gloasGossipMessage      `yaml:"messages"`
}

type gloasGossipBlock struct {
	Block         string `yaml:"block"`
	Failed        bool   `yaml:"failed"`
	Late          bool   `yaml:"late"`
	Pending       bool   `yaml:"pending"`
	Payload       string `yaml:"payload"`
	PayloadStatus string `yaml:"payload_status"`
}

type gloasFinalizedCheckpoint struct {
	Epoch uint64       `yaml:"epoch"`
	Root  *common.Hash `yaml:"root"`
	Block string       `yaml:"block"`
}

type gloasGossipMessage struct {
	CurrentTimeMS *uint64 `yaml:"current_time_ms"`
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

type gossipFixtureStore struct {
	*forkchoice.ForkChoiceStore
	admissions forkchoice.ExecutionPayloadEnvelopeAdmissions
	// The gossip spec recognizes a bid's parent payload only after its envelope passes
	// gossip validation. Caplin's production lookup also includes payloads imported during sync.
	seenPayloadGasLimits map[common.Hash]uint64
	finalized            *solid.Checkpoint
	config               *clparams.BeaconChainConfig
	timeMs               uint64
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

func (s *gossipFixtureStore) GetExecutionPayloadGasLimit(hash common.Hash) (uint64, bool) {
	limit, ok := s.seenPayloadGasLimits[hash]
	return limit, ok
}

func (s *gossipFixtureStore) GetRecentExecutionPayloadStatus(hash common.Hash) (execution_client.PayloadStatus, bool) {
	_, seen := s.seenPayloadGasLimits[hash]
	return execution_client.PayloadStatusNotValidated, seen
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

type gloasGossipServices struct {
	store       *gossipFixtureStore
	bid         services.ExecutionPayloadBidService
	envelope    services.ExecutionPayloadService
	attestation services.PayloadAttestationService
	preferences services.ProposerPreferencesService
}

var allowGloasEnvelopeHashMismatches = flag.Bool("gloas-envelope-failure-budget", false, "allow three known execution block hash mismatches in Gloas gossip fixtures")

const mainnetGloasEnvelopeCase = "Test/mainnet/gloas/networking/gossip_execution_payload_envelope/pyspec_tests/gossip_execution_payload_envelope__"

// Budget removal is tracked in https://github.com/erigontech/erigon/issues/27044.
var gloasEnvelopeHashMismatches = map[string]string{
	mainnetGloasEnvelopeCase + "valid_max_transactions":                  "0xe294d6c9e448ffc8c6de4bda82c7d1a7e6ee8251dbbbd5c9f62277943d4aef56 != 0x2ea366f2c6c5628a586ec16b168e18e88e60031c16c786a9e179f9abd261acbb",
	mainnetGloasEnvelopeCase + "valid_max_transactions_parent_gas_limit": "0x181827a0b913923f5a3bd9248d9992e0102c586b7f123ee0d3014fc9ad5d6733 != 0x4138521767200c4b5247942cbe2a7185ae311791c719b8f62e6dce573f69cc01",
	mainnetGloasEnvelopeCase + "valid_max_transactions_withheld_parent":  "0x16e22aa1d4d2013df374dedd43aebcd37cca580d7ba53913f6bcb3e7c1b667c6 != 0x911e8e6da933d6a22985620f15d11af6bac2ab6ceb793b6d4739e96103ba7301",
}

func gloasGossipHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	var meta gloasGossipMeta
	if err := spectest.ReadMeta(root, "meta.yaml", &meta); err != nil {
		return err
	}
	anchorState, err := spectest.ReadBeaconState(root, c.Version(), "state.ssz_snappy")
	if err != nil {
		return err
	}
	cfg := anchorState.BeaconConfig()
	// Pyspec builds the setup chain with Gloas active from genesis, but validates gossip under the
	// configured fork epoch.
	gossipCfg := *cfg
	cfg.GloasForkEpoch = 0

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
	forkGraph, err := fork_graph.NewForkGraphDisk(anchorState, syncedData, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	if err != nil {
		return err
	}
	forkStore, err := forkchoice.NewForkChoiceStore(
		clock, anchorState, &forkChoiceSpectestEngine{}, pool.NewOperationsPool(cfg), forkGraph,
		emitters, syncedData, blobStorage, public_keys_registry.NewInMemoryPublicKeysRegistry(),
		validator_params.NewValidatorParams(), false, db,
	)
	if err != nil {
		return err
	}
	forkStore.SetSynced(true)
	forkStore.InitPeerDas(peerDas)
	store := &gossipFixtureStore{ForkChoiceStore: forkStore, config: cfg, seenPayloadGasLimits: make(map[common.Hash]uint64)}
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
	fixtureServices := gloasGossipServices{
		store:       store,
		bid:         services.NewExecutionPayloadBidService(ctx, syncedData, store, clock, &gossipCfg, epbsPool, emitters, nil),
		envelope:    services.NewExecutionPayloadService(ctx, store, &gossipCfg, emitters, nil),
		attestation: services.NewPayloadAttestationService(ctx, store, clock, networkCfg, epbsPool, emitters, nil),
		preferences: services.NewProposerPreferencesService(syncedData, store, clock, &gossipCfg, epbsPool, emitters),
	}

	for i, message := range meta.Messages {
		if message.CurrentTimeMS != nil {
			now.Set(time.UnixMilli(int64(*message.CurrentTimeMS)))
			store.tick(*message.CurrentTimeMS)
		}
		serviceErr, err := fixtureServices.process(ctx, root, c.Version(), message.Message)
		if err != nil {
			return fmt.Errorf("message %d %s: %w", i, message.Message, err)
		}
		actual := gossipVerdict(serviceErr)
		if actual != message.Expected {
			if serviceErr == nil {
				return fmt.Errorf("message %d %s: expected %s, got valid", i, message.Message, message.Expected)
			}
			if *allowGloasEnvelopeHashMismatches && i == 0 && message.Expected == "valid" && actual == "reject" {
				hashes, ok := gloasEnvelopeHashMismatches[t.Name()]
				if ok && serviceErr.Error() == "invalid execution payload envelope: cannot derive rlp header: mismatching hash: "+hashes+", [0 0 0 0]" {
					t.Logf("Gloas envelope failure budget used for %s: %v", c.CaseName, serviceErr)
					continue
				}
			}
			return fmt.Errorf("message %d %s: expected %s, got %s: %w", i, message.Message, message.Expected, actual, serviceErr)
		}
	}
	return nil
}

func (s *gossipFixtureStore) setFinalizedCheckpoint(root fs.FS, c spectest.TestCase, checkpoint *gloasFinalizedCheckpoint) error {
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

func (s *gossipFixtureStore) importBlocks(ctx context.Context, root fs.FS, version clparams.StateVersion, blocks []gloasGossipBlock) error {
	floor := s.minTimeMs
	for i, entry := range blocks {
		block := cltypes.NewSignedBeaconBlock(s.config, version)
		if err := spectest.ReadSsz(root, version, entry.Block+".ssz_snappy", block); err != nil {
			return fmt.Errorf("read setup block %d %s: %w", i, entry.Block, err)
		}
		if i == 0 {
			// Fork choice starts at the anchor. Verify the first fixture block against it
			// so its envelope can be stored without applying the block a second time.
			blockRoot, err := block.Block.HashSSZ()
			if err != nil {
				return err
			}
			if common.Hash(blockRoot) != s.AnchorRoot() {
				return fmt.Errorf("anchor block %s root does not match anchor state", entry.Block)
			}
		}
		if entry.PayloadStatus != "" {
			return fmt.Errorf("unsupported setup payload status %q", entry.PayloadStatus)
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
		var importErr error
		if i > 0 {
			importErr = s.ForkChoiceStore.OnBlock(ctx, block, true, true, true)
		}
		if entry.Failed && importErr == nil {
			return fmt.Errorf("setup block %d %s: expected import failure", i, entry.Block)
		}
		if !entry.Failed && importErr != nil {
			return fmt.Errorf("setup block %d %s: %w", i, entry.Block, importErr)
		}
		if importErr == nil {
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
			}
		}
	}
	s.minTimeMs = floor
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

func (s gloasGossipServices) process(ctx context.Context, root fs.FS, version clparams.StateVersion, name string) (error, error) {
	compressed, err := fs.ReadFile(root, name+".ssz_snappy")
	if err != nil {
		return nil, err
	}
	data, err := utils.DecompressSnappy(compressed, false)
	if err != nil {
		return nil, err
	}
	switch {
	case strings.HasPrefix(name, "execution_payload_bid_"):
		return processGossip(ctx, s.bid, data, version), nil
	case strings.HasPrefix(name, "execution_payload_envelope_"):
		msg, err := s.envelope.DecodeGossipMessage("", data, version)
		if err == nil {
			err = s.envelope.ProcessMessage(ctx, nil, msg)
			if err == nil {
				s.store.seenPayloadGasLimits[msg.Message.Payload.BlockHash] = msg.Message.Payload.GasLimit
			}
		}
		return err, nil
	case strings.HasPrefix(name, "payload_attestation_message_"):
		return processGossip(ctx, s.attestation, data, version), nil
	case strings.HasPrefix(name, "proposer_preferences_"):
		return processGossip(ctx, s.preferences, data, version), nil
	default:
		return nil, fmt.Errorf("unsupported gossip message file %s", name)
	}
}

func processGossip[T any](ctx context.Context, service serviceinterface.Service[T], data []byte, version clparams.StateVersion) error {
	msg, err := service.DecodeGossipMessage("", data, version)
	if err != nil {
		return err
	}
	return service.ProcessMessage(ctx, nil, msg)
}

func gossipVerdict(err error) string {
	if err == nil {
		return "valid"
	}
	if errors.Is(err, synced_data.ErrNotSynced) || strings.Contains(err.Error(), "ignore") {
		return "ignore"
	}
	return "reject"
}
