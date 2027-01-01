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

package handler

import (
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

func forkChoiceFromAnchor(t *testing.T, handler *ApiHandler, fcu *mock_services.ForkChoiceStorageMock, anchor *state.CachingBeaconState) (*forkchoice.ForkChoiceStore, func(*cltypes.SignedBeaconBlock)) {
	t.Helper()
	graph, err := fork_graph.NewForkGraphDisk(anchor, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{Lighthouse: true})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(handler.ethClock, anchor, nil, fcu.Pool, graph, beaconevents.NewEventEmitter(),
		synced_data.NewSyncedDataManager(handler.beaconChainCfg, true), nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	return store, func(block *cltypes.SignedBeaconBlock) {
		store.OnTick((anchor.GenesisTime() + block.Block.Slot*handler.beaconChainCfg.SecondsPerSlot) * 1000)
		require.NoError(t, store.OnBlock(t.Context(), block, false, false, false))
	}
}

func copyBlock(t *testing.T, handler *ApiHandler, block *cltypes.SignedBeaconBlock) *cltypes.SignedBeaconBlock {
	t.Helper()
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	out := cltypes.NewSignedBeaconBlock(handler.beaconChainCfg, block.Version())
	require.NoError(t, out.DecodeSSZ(encoded, int(block.Version())))
	return out
}

// The test chain has a block in every slot from 65 to 160.
func TestLighthouseValidatorInclusionForkChoiceMatchesHistoricalStates(t *testing.T) {
	const firstSlot, votedSlot = 65, 157
	for _, test := range []struct {
		name     string
		lastSlot uint64
	}{{"last slot has a block", 159}, {"last slot missed", 158}} {
		t.Run(test.name, func(t *testing.T) {
			db, blocks, _, preState, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.New(), true)
			chain := blocks[:test.lastSlot-firstSlot+1]
			root := func(slot uint64) common.Hash {
				root, err := chain[slot-firstSlot].Block.HashSSZ()
				require.NoError(t, err)
				return root
			}

			anchor := state.New(handler.beaconChainCfg)
			require.NoError(t, preState.CopyInto(anchor))
			store, importBlock := forkChoiceFromAnchor(t, handler, fcu, anchor)
			for _, block := range chain[:votedSlot-firstSlot+1] {
				importBlock(block)
			}

			// The votes of the chain are all one epoch old, so add votes for the current epoch.
			_, justified, _, ok := store.GetFinalityCheckpoints(root(votedSlot))
			require.True(t, ok)
			vote := chain[votedSlot+1-firstSlot].Block.Body.Attestations.Get(0).Copy()
			vote.Data = &solid.AttestationData{Slot: votedSlot, BeaconBlockRoot: root(votedSlot), Source: justified, Target: solid.Checkpoint{Epoch: 4, Root: root(128)}}
			chain[votedSlot+1-firstSlot].Block.Body.Attestations.Append(vote)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				for i, block := range chain[votedSlot+1-firstSlot:] {
					block.Block.ParentRoot = root(votedSlot + uint64(i))
					if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true); err != nil {
						return err
					}
				}
				if test.lastSlot == 159 {
					return nil
				}
				key := base_encoding.Encode64ToBytes4(159)
				if err := tx.Delete(kv.SlotData, key); err != nil {
					return err
				}
				return tx.Delete(kv.CanonicalBlockRoots, key)
			}))
			for _, block := range chain[votedSlot+1-firstSlot:] {
				importBlock(block)
			}

			get := func() map[string]string {
				answers := make(map[string]string)
				paths := []string{"global"}
				for i := range preState.ValidatorLength() {
					paths = append(paths, strconv.Itoa(i))
				}
				for _, path := range paths {
					rec := httptest.NewRecorder()
					handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/4/"+path, nil))
					require.Equal(t, http.StatusOK, rec.Code, rec.Body)
					answers[path] = rec.Body.String()
				}
				return answers
			}
			fcu.LowestAvailableSlotVal = new(uint64(math.MaxUint64))
			historical := get()
			require.NotContains(t, historical["global"], `"current_epoch_target_attesting_gwei":0`)
			handler.lighthouseInclusionCache.Clear()
			handler.forkchoiceStore = store
			require.Equal(t, historical, get())

			// A block without votes on another branch, imported last.
			last := chain[len(chain)-1]
			sibling := copyBlock(t, handler, last)
			sibling.Block.Body.Attestations.Clear()
			importBlock(sibling)
			require.Equal(t, historical, get())
		})
	}
}

// The last block of the epoch adds a validator. A block on another branch without it has shorter participation lists.
func TestLighthouseValidatorInclusionAfterAShorterListOnAnotherBranch(t *testing.T) {
	const firstSlot, lastSlot = 65, 159
	db, blocks, _, preState, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.New(), true)
	anchor := state.New(handler.beaconChainCfg)
	require.NoError(t, preState.CopyInto(anchor))
	// One vote short of the majority: the vote of the last block makes its deposit valid.
	eth1Data := &cltypes.Eth1Data{DepositCount: anchor.Eth1DepositIndex() + 1}
	for range handler.beaconChainCfg.Eth1DataVotesLength() / 2 {
		require.NoError(t, anchor.AddEth1DataVote(eth1Data))
	}
	store, importBlock := forkChoiceFromAnchor(t, handler, fcu, anchor)

	chain := blocks[:lastSlot-firstSlot+1]
	parent, err := anchor.BlockRoot()
	require.NoError(t, err)
	for _, block := range chain {
		block.Block.Body.Attestations.Clear() // they vote for the old roots
		block.Block.ParentRoot = parent
		parent, err = block.Block.HashSSZ()
		require.NoError(t, err)
	}
	last := chain[len(chain)-1]
	sibling := copyBlock(t, handler, last)
	last.Block.Body.Eth1Data = eth1Data
	last.Block.Body.Deposits.Append(signedDeposit(t, handler.beaconChainCfg))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, block := range chain {
			if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true); err != nil {
				return err
			}
		}
		return nil
	}))
	for _, block := range chain {
		importBlock(block)
	}
	importBlock(sibling)

	handler.forkchoiceStore = store
	for _, path := range []string{"global", strconv.Itoa(preState.ValidatorLength())} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/4/"+path, nil))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body)
		require.NotContains(t, rec.Body.String(), `"data":null`) // the new validator exists
	}
}

func signedDeposit(t *testing.T, cfg *clparams.BeaconChainConfig) *cltypes.Deposit {
	t.Helper()
	key, err := bls.NewPrivateKeyFromIKM(make([]byte, 32))
	require.NoError(t, err)
	data := &cltypes.DepositData{PubKey: common.Bytes48(bls.CompressPublicKey(key.PublicKey())), Amount: cfg.MaxEffectiveBalance}
	domain, err := fork.ComputeDomain(cfg.DomainDeposit[:], utils.Uint32ToBytes4(uint32(cfg.GenesisForkVersion)), [32]byte{})
	require.NoError(t, err)
	message, err := data.MessageHash()
	require.NoError(t, err)
	root := crypto.Sha256(message[:], domain)
	data.Signature = common.Bytes96(key.Sign(root[:]).Bytes())
	return &cltypes.Deposit{Proof: solid.NewHashVector(cltypes.DepositProofLength), Data: data}
}

func TestLighthouseValidatorInclusionWithoutForkChoiceParticipation(t *testing.T) {
	_, _, _, _, _, handler, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.New(), true)
	fcu.LowestAvailableSlotVal = new(uint64)
	validators := solid.NewValidatorSet(64)
	for range 64 {
		validators.Append(solid.NewValidator())
	}
	for _, test := range []struct {
		name       string
		validators *solid.ValidatorSet
		want       string
	}{
		{"phase0 state", validators, "participation not found for current epoch"},
		{"missing state", nil, "could not find beacon state"},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler.forkchoiceStore = &participationForkChoice{ForkChoiceStorageMock: fcu, validators: test.validators}
			for _, path := range []string{"global", "0"} {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/lighthouse/validator_inclusion/4/"+path, nil))
				require.Equal(t, http.StatusNotFound, rec.Code, path)
				require.Contains(t, rec.Body.String(), test.want, path)
			}
		})
	}
}
