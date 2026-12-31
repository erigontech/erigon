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

package forkchoice

import (
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
)

func BenchmarkAttesterSlashingLock(b *testing.B) {
	store, s, slashing := signedAttesterSlashingFixture(b)
	require.NoError(b, store.syncedDataManager.OnOwnedHeadStateWithBlockRoot(s, common.Hash{1}))
	stop := make(chan struct{})
	readerWait := make(chan time.Duration, 1)
	go func() {
		ticker := time.NewTicker(50 * time.Microsecond)
		defer ticker.Stop()
		var longestWait time.Duration
		for {
			select {
			case <-stop:
				readerWait <- longestWait
				return
			case <-ticker.C:
				start := time.Now()
				store.mu.RLock()
				longestWait = max(longestWait, time.Since(start))
				store.mu.RUnlock()
			}
		}
	}()
	defer func() {
		close(stop)
		b.ReportMetric(float64((<-readerWait).Nanoseconds()), "max-ns/reader-wait")
	}()

	for b.Loop() {
		store.equivocatingIndicies = nil
		store.seenAttesterSlashingIndices = nil
		store.operationsPool.AttesterSlashingsPool = pool.NewOperationPool[common.Bytes96, *cltypes.AttesterSlashing](1, "attesterSlashingsPool")
		require.NoError(b, store.OnAttesterSlashing(slashing, false, false))
	}
}

// BenchmarkAttesterSlashingFinishUnchangedHead measures finishAttesterSlashing when the
// head was not republished after verification, so it reuses the verified signing inputs
// instead of copying both key lists again. Without -short, the state and the index set are
// at the Electra limits, where the saved copy is about 12 MiB per call.
func BenchmarkAttesterSlashingFinishUnchangedHead(b *testing.B) {
	store, s, slashing := signedAttesterSlashingLargeFixture(b)
	require.NoError(b, store.syncedDataManager.OnOwnedHeadStateWithBlockRoot(s, common.Hash{1}))
	intersection, err := attesterSlashingIntersection(slashing)
	require.NoError(b, err)
	var inputs *slashingSigningInputs
	require.NoError(b, store.syncedDataManager.ViewHeadStateWithVersion(func(s *state.CachingBeaconState, headVersion synced_data.HeadStateVersion) error {
		var err error
		inputs, err = store.prepareSlashingInputsLocked(s, slashing, intersection, false)
		if err != nil {
			return err
		}
		inputs.headVersion = headVersion
		return nil
	}))
	require.NoError(b, inputs.verify(slashing))
	key := pool.ComputeKeyForAttesterSlashing(slashing)

	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		store.equivocatingIndicies = nil
		store.seenAttesterSlashingIndices = nil
		store.operationsPool.AttesterSlashingsPool = pool.NewOperationPool[common.Bytes96, *cltypes.AttesterSlashing](1, "attesterSlashingsPool")
		b.StartTimer()
		if err := store.finishAttesterSlashing(slashing, intersection, inputs, false); err != nil {
			b.Fatal(err)
		}
		if !store.operationsPool.AttesterSlashingsPool.Has(key) {
			b.Fatal("slashing was not stored")
		}
	}
}

// signedAttesterSlashingLargeFixture builds a state with the Electra maximum number of
// attesting indices and matching signing keys, so the key copies in the finish path are
// the full size.
func signedAttesterSlashingLargeFixture(b testing.TB) (*ForkChoiceStore, *state.CachingBeaconState, *cltypes.AttesterSlashing) {
	b.Helper()
	cfg := clparams.MainnetBeaconConfig
	s := state.New(&cfg)
	// Electra raises the attesting-index limit to MaxValidatorsPerCommittee * MaxCommitteesPerSlot.
	s.SetVersion(clparams.ElectraVersion)
	attesters := cfg.MaxValidatorsPerCommittee * cfg.MaxCommitteesPerSlot
	if testing.Short() {
		// One index above the pre-Electra limit, so the fixture still needs the Electra limit.
		attesters = cfg.MaxValidatorsPerCommittee + 1
	}
	indices := make([]uint64, attesters)
	keys := make([]*bls.PrivateKey, len(indices))
	for i := range indices {
		key, err := bls.GenerateKey()
		require.NoError(b, err)
		pk := [48]byte(bls.CompressPublicKey(key.PublicKey()))
		validator := solid.NewValidatorFromParameters(pk, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch)
		require.NoError(b, s.AddValidator(validator, cfg.MaxEffectiveBalance))
		indices[i] = uint64(i)
		keys[i] = key
	}
	store := attesterSlashingTestStore(s)
	slashing := &cltypes.AttesterSlashing{
		Attestation_1: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(len(indices), indices),
			Data: &solid.AttestationData{
				BeaconBlockRoot: common.Hash{1},
				Target:          solid.Checkpoint{Epoch: 0},
			},
		},
		Attestation_2: &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(len(indices), indices),
			Data: &solid.AttestationData{
				BeaconBlockRoot: common.Hash{2},
				Target:          solid.Checkpoint{Epoch: 0},
			},
		},
	}
	for _, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		domain, err := s.GetDomain(s.BeaconConfig().DomainBeaconAttester, att.Data.Target.Epoch)
		require.NoError(b, err)
		root, err := fork.ComputeSigningRoot(att.Data, domain)
		require.NoError(b, err)
		signatures := make([][]byte, len(keys))
		for i, key := range keys {
			signatures[i] = key.Sign(root[:]).Bytes()
		}
		var aggregator bls.SignatureAggregator
		for _, signature := range signatures {
			require.NoError(b, aggregator.AddValidated(signature))
		}
		att.Signature = aggregator.Compressed()
	}
	return store, s, slashing
}

// BenchmarkOnBlockAttesterSlashingJustifiedState measures the block-slashing check under f.mu. In cold-replay the
// imported block is the head, so the justified state is neither the current state nor the head and is read from a file.
// The file was just written, so the OS page cache can serve the read: the timing is a lower bound for a cold disk.
func BenchmarkOnBlockAttesterSlashingJustifiedState(b *testing.B) {
	fixture := blockSlashingFixtures[2]
	for _, tc := range []struct {
		name               string
		publishBlockAsHead bool
	}{
		{"cold-replay", true},
		{"head-copy", false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for b.Loop() {
				b.StopTimer()
				blocks, anchor, _ := fixture.load()
				block := blocks[0]
				test := newOverlapTestStoreOnFs(b, anchor, newReturningEngine(b, execution_client.PayloadStatusValidated, nil), true, afero.NewBasePathFs(afero.NewOsFs(), b.TempDir()))
				tickOverlapStore(test, block)
				require.NoError(b, test.store.OnBlock(b.Context(), block, true, false, false))
				if tc.publishBlockAsHead {
					root, err := block.Block.HashSSZ()
					require.NoError(b, err)
					publishOverlapHead(b, test, root)
				}
				store, slashing := test.store, block.Block.Body.AttesterSlashings.Get(0)
				justifiedRoot := store.justifiedCheckpoint.Load().(solid.Checkpoint).Root
				require.Nil(b, test.graph.CurrentStateLocked(justifiedRoot))
				require.Equal(b, !tc.publishBlockAsHead, test.manager.HeadRoot() == justifiedRoot)
				store.equivocatingIndicies = nil
				store.seenAttesterSlashingIndices = nil
				store.operationsPool.AttesterSlashingsPool = pool.NewOperationPool[common.Bytes96, *cltypes.AttesterSlashing](1, "attesterSlashingsPool")
				b.StartTimer()

				store.mu.Lock()
				err := store.onBlockAttesterSlashingLocked(slashing, block.Version(), block.Block.Slot)
				store.mu.Unlock()

				b.StopTimer()
				require.NoError(b, err)
				require.Equal(b, 1, store.operationsPool.AttesterSlashingsPool.Len())
				b.StartTimer()
			}
		})
	}
}
