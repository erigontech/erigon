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

package services

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	gossipnames "github.com/erigontech/erigon/cl/gossip"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	gossipmgr "github.com/erigontech/erigon/cl/phase1/network/gossip"
	gossipmock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	serviceinterface "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/common"
)

func (t *dataColumnSidecarTestSuite) TestGloasInvalidSidecarOutcome() {
	t.activateGloas()
	t.mockSyncedData.EXPECT().Syncing().Return(false).AnyTimes()
	t.mockEthClock.EXPECT().GetCurrentSlot().Return(testSlot).AnyTimes()
	service := t.dataColumnSidecarService.(*dataColumnSidecarService)

	for _, tc := range []struct {
		name    string
		prepare func() *cltypes.DataColumnSidecar
		invalid bool
	}{
		{"slot mismatch", func() *cltypes.DataColumnSidecar {
			t.importBlock(testBlockRoot, createMockGloasBlock(testSlot+1))
			return createMockGloasDataColumnSidecar(testSlot, 0, testBlockRoot)
		}, true},
		{"column over max blobs", func() *cltypes.DataColumnSidecar {
			t.importBlock(testBlockRoot, createMockGloasBlock(testSlot))
			t.beaconConfig.BlobSchedule = []clparams.BlobParameters{{Epoch: testEpoch, MaxBlobsPerBlock: 1}}
			sidecar := createMockGloasDataColumnSidecar(testSlot, 0, testBlockRoot)
			sidecar.Column.Append(&cltypes.Cell{})
			sidecar.KzgProofs.Append(&cltypes.KZGProof{})
			return sidecar
		}, true},
		{"verify_data_column_sidecar fails", func() *cltypes.DataColumnSidecar {
			t.importBlock(testBlockRoot, createMockGloasBlock(testSlot))
			verifyDataColumnSidecarWithCommitments = func(*cltypes.DataColumnSidecar, *solid.ListSSZ[*cltypes.KZGCommitment]) bool { return false }
			return createMockGloasDataColumnSidecar(testSlot, 0, testBlockRoot)
		}, true},
		{"kzg proofs fail", func() *cltypes.DataColumnSidecar {
			t.importBlock(testBlockRoot, createMockGloasBlock(testSlot))
			verifyDataColumnSidecarWithCommitments = func(*cltypes.DataColumnSidecar, *solid.ListSSZ[*cltypes.KZGCommitment]) bool { return true }
			verifyDataColumnSidecarKZGProofsWithCommitments = func(*cltypes.DataColumnSidecar, *solid.ListSSZ[*cltypes.KZGCommitment]) bool { return false }
			return createMockGloasDataColumnSidecar(testSlot, 0, testBlockRoot)
		}, true},
		{"missing bid", func() *cltypes.DataColumnSidecar {
			block := createMockGloasBlock(testSlot)
			block.Block.Body.SignedExecutionPayloadBid = nil
			t.importBlock(testBlockRoot, block)
			return createMockGloasDataColumnSidecar(testSlot, 0, testBlockRoot)
		}, false},
	} {
		t.Run(tc.name, func() {
			defer t.resetVerifiers()
			sidecar := tc.prepare()
			err := service.processGloasMessage(t.T().Context(), nil, sidecar, false)
			t.Error(err)
			t.Equal(tc.invalid, errors.Is(err, errInvalidGloasSidecar))
			t.NotErrorIs(err, ErrIgnore)
		})
	}
}

func (t *dataColumnSidecarTestSuite) resetVerifiers() {
	verifyDataColumnSidecarWithCommitments = das.VerifyDataColumnSidecarWithCommitments
	verifyDataColumnSidecarKZGProofsWithCommitments = das.VerifyDataColumnSidecarKZGProofsWithCommitments
}

var (
	otherBlockRoot = common.Hash{0x22}
	goneBlockRoot  = common.Hash{0x33}
)

type verifierCounts struct{ commitments, kzg int }

type storedColumn struct {
	root  common.Hash
	index int64
}

func peerN(i int) peer.ID { return peer.ID(fmt.Sprintf("peer-%d", i)) }

// deferredCandidate builds a sidecar whose content depends on variant. Its KZG check passes only if valid.
func deferredCandidate(index uint64, root common.Hash, variant int, valid bool) *cltypes.DataColumnSidecar {
	return deferredCandidateAt(testSlot, index, root, variant, valid)
}

func deferredCandidateAt(slot, index uint64, root common.Hash, variant int, valid bool) *cltypes.DataColumnSidecar {
	sidecar := createMockGloasDataColumnSidecar(slot, index, root)
	proof := &cltypes.KZGProof{}
	proof[0] = byte(variant)
	proof[1] = byte(variant >> 8)
	if valid {
		proof[2] = 1
	}
	sidecar.KzgProofs.Set(0, proof)
	return sidecar
}

// setupDeferred prepares a Gloas service whose sidecars on even columns share subnet 0 and on odd columns subnet 1.
func (t *dataColumnSidecarTestSuite) setupDeferred() (*dataColumnSidecarService, *verifierCounts, *[]storedColumn, *gossipmock.MockGossip) {
	return t.setupDeferredAt(testSlot)
}

func (t *dataColumnSidecarTestSuite) setupDeferredAt(currentSlot uint64) (*dataColumnSidecarService, *verifierCounts, *[]storedColumn, *gossipmock.MockGossip) {
	t.activateGloas()
	t.mockSyncedData.EXPECT().Syncing().Return(false).AnyTimes()
	t.mockEthClock.EXPECT().GetCurrentSlot().Return(currentSlot).AnyTimes()
	computeSubnetForDataColumnSidecar = func(index uint64) uint64 { return index % 2 }

	counts := &verifierCounts{}
	verifyDataColumnSidecarWithCommitments = func(*cltypes.DataColumnSidecar, *solid.ListSSZ[*cltypes.KZGCommitment]) bool {
		counts.commitments++
		return true
	}
	verifyDataColumnSidecarKZGProofsWithCommitments = func(sidecar *cltypes.DataColumnSidecar, _ *solid.ListSSZ[*cltypes.KZGCommitment]) bool {
		counts.kzg++
		return sidecar.KzgProofs.Get(0)[2] == 1
	}

	stored := &[]storedColumn{}
	t.mockColumnSidecarStorage.EXPECT().WriteColumnSidecars(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, root common.Hash, index int64, _ *cltypes.DataColumnSidecar) error {
			*stored = append(*stored, storedColumn{root, index})
			return nil
		}).AnyTimes()
	t.mockPeerDas.EXPECT().TryScheduleRecover(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	service := t.dataColumnSidecarService.(*dataColumnSidecarService)
	gossip := gossipmock.NewMockGossip(t.gomockCtrl)
	service.gossipManager = gossip
	t.importBlock(testBlockRoot, createMockGloasBlock(testSlot))
	return service, counts, stored, gossip
}

func (t *dataColumnSidecarTestSuite) admit(service *dataColumnSidecarService, from peer.ID, sidecar *cltypes.DataColumnSidecar) {
	service.scheduleSidecarForLaterProcessing(serviceinterface.WithGossipPeer(t.T().Context(), from), sidecar)
}

func (t *dataColumnSidecarTestSuite) isQueued(service *dataColumnSidecarService, sidecar *cltypes.DataColumnSidecar) bool {
	root, err := sidecar.HashSSZ()
	t.Require().NoError(err)
	_, ok := service.pendingGloasSidecars.jobs.Load(common.Hash(root))
	return ok
}

func (t *dataColumnSidecarTestSuite) backdate(service *dataColumnSidecarService, sidecar *cltypes.DataColumnSidecar, age time.Duration) {
	root, err := sidecar.HashSSZ()
	t.Require().NoError(err)
	job, ok := service.pendingGloasSidecars.jobs.Load(common.Hash(root))
	t.Require().True(ok)
	job.(*pendingJob[pendingGloasSidecar]).creationTime = time.Now().Add(-age)
}

func (t *dataColumnSidecarTestSuite) quotaUsed(service *dataColumnSidecarService, from peer.ID, subnet uint64) int {
	return service.pendingQuota.used[pendingSidecarSource{peer: from, subnet: subnet}]
}

func TestPendingGloasSidecarQuotaDerivedFromConfig(t *testing.T) {
	mainnet := clparams.MainnetBeaconConfig
	minimal := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&minimal)

	require.Equal(t, 3, pendingGloasSidecarQuota(&mainnet))
	require.Equal(t, 5, pendingGloasSidecarQuota(&minimal))
}

func (t *dataColumnSidecarTestSuite) TestGloasPendingQuotaIsPerPeerAndSubnet() {
	service, _, _, _ := t.setupDeferred()
	quota := service.pendingQuota.limit
	t.Equal(3, quota)

	for i := range quota {
		t.admit(service, peerN(1), deferredCandidate(0, testBlockRoot, i, false))
	}
	overQuota := deferredCandidate(0, testBlockRoot, quota, false)
	t.admit(service, peerN(1), overQuota)
	t.False(t.isQueued(service, overQuota))
	t.Equal(int32(quota), service.pendingGloasSidecars.count.Load())

	otherPeer := deferredCandidate(0, testBlockRoot, quota+1, false)
	t.admit(service, peerN(2), otherPeer)
	t.True(t.isQueued(service, otherPeer))

	otherSubnet := deferredCandidate(1, testBlockRoot, quota+2, false)
	t.admit(service, peerN(1), otherSubnet)
	t.True(t.isQueued(service, otherSubnet))
}

func (t *dataColumnSidecarTestSuite) TestGloasPendingQuotaIgnoresDuplicates() {
	service, _, _, _ := t.setupDeferred()
	sidecar := deferredCandidate(0, testBlockRoot, 1, false)
	t.admit(service, peerN(1), sidecar)

	t.admit(service, peerN(1), sidecar)
	t.admit(service, peerN(2), sidecar)

	t.Equal(int32(1), service.pendingGloasSidecars.count.Load())
	t.Equal(1, t.quotaUsed(service, peerN(1), 0))
	t.Equal(map[pendingSidecarSource]int{{peer: peerN(1), subnet: 0}: 1}, service.pendingQuota.used)
}

func (t *dataColumnSidecarTestSuite) TestGloasPendingQuotaReleasedWhenQueueIsFull() {
	service, _, _, _ := t.setupDeferred()
	service.pendingGloasSidecars.capacity = 1
	t.admit(service, peerN(1), deferredCandidate(0, testBlockRoot, 1, false))

	t.admit(service, peerN(2), deferredCandidate(0, testBlockRoot, 2, false))

	t.Equal(map[pendingSidecarSource]int{{peer: peerN(1), subnet: 0}: 1}, service.pendingQuota.used)
}

func (t *dataColumnSidecarTestSuite) TestGloasPendingQuotaReleasedOnExpiry() {
	service, _, _, _ := t.setupDeferred()
	delete(t.mockForkChoice.Blocks, testBlockRoot)
	delete(t.mockForkChoice.Headers, testBlockRoot)
	quota := service.pendingQuota.limit
	var candidates []*cltypes.DataColumnSidecar
	for i := range quota {
		candidates = append(candidates, deferredCandidate(0, testBlockRoot, i, false))
		t.admit(service, peerN(1), candidates[i])
		t.backdate(service, candidates[i], pendingGloasSidecarExpiry+time.Second)
	}

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Zero(service.pendingGloasSidecars.count.Load())
	t.Empty(service.pendingQuota.used)
	readmitted := deferredCandidate(0, testBlockRoot, quota, false)
	t.admit(service, peerN(1), readmitted)
	t.True(t.isQueued(service, readmitted))
}

func (t *dataColumnSidecarTestSuite) TestGloasPendingQuotaReleasedAfterProcessing() {
	service, _, stored, gossip := t.setupDeferred()
	delete(t.mockForkChoice.Blocks, testBlockRoot)
	delete(t.mockForkChoice.Headers, testBlockRoot)
	sidecar := deferredCandidate(0, testBlockRoot, 1, true)
	t.admit(service, peerN(1), sidecar)
	t.Equal(1, t.quotaUsed(service, peerN(1), 0))
	t.importBlock(testBlockRoot, createMockGloasBlock(testSlot))
	t.expectRelay(gossip, sidecar, common.Bytes4{1, 2, 3, 4})

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Len(*stored, 1)
	t.Empty(service.pendingQuota.used)
}

// blockVanishesBetweenLookups serves the block of root to the queue's lookup but not to the later validation lookups.
type blockVanishesBetweenLookups struct {
	forkchoice.ForkChoiceStorage
	root  common.Hash
	reads int
}

func (s *blockVanishesBetweenLookups) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	if root == s.root {
		s.reads++
		if s.reads%3 != 1 {
			return nil, false
		}
	}
	return s.ForkChoiceStorage.GetBlock(root)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredVerificationsAreBudgetedPerPass() {
	service, counts, _, gossip := t.setupDeferred()
	gossip.EXPECT().BanPeer(gomock.Any()).AnyTimes()
	for i := range maxPendingGloasSidecars {
		t.admit(service, peerN(i), deferredCandidate(0, testBlockRoot, i, false))
	}
	t.Require().Equal(int32(maxPendingGloasSidecars), service.pendingGloasSidecars.count.Load())

	passes := maxPendingGloasSidecars / maxPendingGloasVerificationsPerPass
	for pass := 1; pass <= passes; pass++ {
		before := counts.kzg
		service.pendingGloasSidecars.processPending(t.T().Context())
		t.Equal(maxPendingGloasVerificationsPerPass, counts.kzg-before, "pass %d", pass)
	}

	t.Zero(service.pendingGloasSidecars.count.Load())
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredBudgetDoesNotStarveAnOlderValidCandidate() {
	service, _, stored, gossip := t.setupDeferred()
	gossip.EXPECT().BanPeer(gomock.Any()).AnyTimes()
	valid := deferredCandidate(0, testBlockRoot, 0, true)
	t.admit(service, peerN(0), valid)
	t.backdate(service, valid, time.Second)
	t.expectRelay(gossip, valid, common.Bytes4{1, 2, 3, 4})

	for i := 1; i < maxPendingGloasSidecars; i++ {
		t.admit(service, peerN(i), deferredCandidate(1, testBlockRoot, i, false))
	}

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Equal([]storedColumn{{testBlockRoot, 0}}, *stored)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredBudgetReachesANewerCandidateOfAnotherBlock() {
	service, _, stored, gossip := t.setupDeferred()
	gossip.EXPECT().BanPeer(gomock.Any()).AnyTimes()
	t.importBlock(otherBlockRoot, createMockGloasBlock(testSlot))
	invalid := maxPendingGloasSidecars - 1
	for i := range invalid {
		sidecar := deferredCandidate(0, testBlockRoot, i, false)
		t.admit(service, peerN(i), sidecar)
		t.backdate(service, sidecar, time.Second)
	}
	newer := deferredCandidate(0, otherBlockRoot, invalid, true)
	t.admit(service, peerN(invalid), newer)
	t.expectRelay(gossip, newer, common.Bytes4{1, 2, 3, 4})

	for range maxPendingGloasSidecars / maxPendingGloasVerificationsPerPass {
		service.pendingGloasSidecars.processPending(t.T().Context())
	}

	t.Equal([]storedColumn{{otherBlockRoot, 0}}, *stored)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredBudgetIsNotSpentOnCommitmentMismatch() {
	service, counts, stored, gossip := t.setupDeferred()
	gossip.EXPECT().BanPeer(gomock.Any()).AnyTimes()
	t.importBlock(otherBlockRoot, createMockGloasBlock(testSlot))
	verifyDataColumnSidecarWithCommitments = func(sidecar *cltypes.DataColumnSidecar, _ *solid.ListSSZ[*cltypes.KZGCommitment]) bool {
		return sidecar.BeaconBlockRoot != testBlockRoot
	}
	const mismatched = 2 * maxPendingGloasVerificationsPerPass
	for i := range mismatched {
		sidecar := deferredCandidate(0, testBlockRoot, i, false)
		t.admit(service, peerN(i), sidecar)
		t.backdate(service, sidecar, time.Second)
	}
	matching := deferredCandidate(0, otherBlockRoot, 0, true)
	t.admit(service, peerN(mismatched), matching)
	t.expectRelay(gossip, matching, common.Bytes4{1, 2, 3, 4})

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Equal(1, counts.kzg)
	t.Equal([]storedColumn{{otherBlockRoot, 0}}, *stored)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredBansAPeerOncePerPass() {
	service, _, stored, gossip := t.setupDeferred()
	gossip.EXPECT().BanPeer(peerN(1)).Times(1)
	for i := range 3 {
		t.admit(service, peerN(1), deferredCandidate(0, testBlockRoot, i, false))
	}

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Empty(*stored)
	t.Zero(service.pendingGloasSidecars.count.Load())
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredBudgetIsNotSpentOnSeenOrVanishedCandidates() {
	service, counts, stored, gossip := t.setupDeferred()
	t.importBlock(otherBlockRoot, createMockGloasBlock(testSlot))
	t.importBlock(goneBlockRoot, createMockGloasBlock(testSlot))
	service.forkChoice = &blockVanishesBetweenLookups{ForkChoiceStorage: t.mockForkChoice, root: goneBlockRoot}
	service.seenGloas.claim(seenGloasSidecarKey{beaconBlockRoot: testBlockRoot, index: 0})

	const spoilers = 2 * maxPendingGloasVerificationsPerPass
	for i := range spoilers {
		seen := deferredCandidate(0, testBlockRoot, i, false)
		t.admit(service, peerN(i), seen)
		t.backdate(service, seen, 2*time.Second)
		vanishing := deferredCandidate(0, goneBlockRoot, i, false)
		t.admit(service, peerN(spoilers+i), vanishing)
		t.backdate(service, vanishing, time.Second)
	}
	reachable := deferredCandidate(0, otherBlockRoot, 0, true)
	t.admit(service, peerN(2*spoilers), reachable)
	t.expectRelay(gossip, reachable, common.Bytes4{1, 2, 3, 4})

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Equal(1, counts.kzg)
	t.Equal([]storedColumn{{otherBlockRoot, 0}}, *stored)
	t.Equal(int32(spoilers), service.pendingGloasSidecars.count.Load())
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredValidCandidateIsStoredAfterAnInvalidOneForTheSameColumn() {
	service, _, stored, gossip := t.setupDeferred()
	gossip.EXPECT().BanPeer(peerN(1)).Times(1)
	invalid := deferredCandidate(0, testBlockRoot, 1, false)
	t.admit(service, peerN(1), invalid)
	t.backdate(service, invalid, time.Second)
	valid := deferredCandidate(0, testBlockRoot, 2, true)
	t.admit(service, peerN(2), valid)
	t.expectRelay(gossip, valid, common.Bytes4{1, 2, 3, 4})

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Equal([]storedColumn{{testBlockRoot, 0}}, *stored)
	t.Zero(service.pendingGloasSidecars.count.Load())
}

// assertDeferredRejectBans queues a candidate whose block is unknown, lets prepare make the candidate invalid against
// the imported block, and expects one ban of its forwarding peer.
func (t *dataColumnSidecarTestSuite) assertDeferredRejectBans(blockSlot uint64, prepare func()) {
	service, _, stored, gossip := t.setupDeferred()
	delete(t.mockForkChoice.Blocks, testBlockRoot)
	delete(t.mockForkChoice.Headers, testBlockRoot)
	t.admit(service, peerN(1), deferredCandidate(0, testBlockRoot, 1, false))
	prepare()
	t.importBlock(testBlockRoot, createMockGloasBlock(blockSlot))
	gossip.EXPECT().BanPeer(peerN(1)).Times(1)

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Empty(*stored)
	t.Zero(service.pendingGloasSidecars.count.Load())
	t.Empty(service.pendingQuota.used)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredSlotMismatchBansTheForwardingPeer() {
	t.assertDeferredRejectBans(testSlot+1, func() {})
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredOversizedColumnBansTheForwardingPeer() {
	t.assertDeferredRejectBans(testSlot, func() {
		t.beaconConfig.BlobSchedule = []clparams.BlobParameters{{Epoch: testEpoch, MaxBlobsPerBlock: 0}}
	})
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredInvalidSidecarBansTheForwardingPeer() {
	t.assertDeferredRejectBans(testSlot, func() {
		verifyDataColumnSidecarWithCommitments = func(*cltypes.DataColumnSidecar, *solid.ListSSZ[*cltypes.KZGCommitment]) bool { return false }
	})
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredInvalidKZGProofsBanTheForwardingPeer() {
	t.assertDeferredRejectBans(testSlot, func() {})
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredDoesNotBanForIgnoreOrLocalErrors() {
	service, _, _, _ := t.setupDeferred()
	delete(t.mockForkChoice.Blocks, testBlockRoot)
	delete(t.mockForkChoice.Headers, testBlockRoot)
	seen := deferredCandidate(0, testBlockRoot, 1, false)
	t.admit(service, peerN(1), seen)
	service.seenGloas.claim(seenGloasSidecarKey{beaconBlockRoot: testBlockRoot, index: 0})
	missingBid := deferredCandidate(1, testBlockRoot, 2, false)
	t.admit(service, peerN(2), missingBid)
	unimportable := deferredCandidateAt(testEpoch*testSlotsPerEpoch, 2, otherBlockRoot, 3, false)
	t.admit(service, peerN(3), unimportable)
	block := createMockGloasBlock(testSlot)
	block.Block.Body.SignedExecutionPayloadBid = nil
	t.importBlock(testBlockRoot, block)
	t.mockForkChoice.FinalizedCheckpointVal = solid.Checkpoint{Epoch: testEpoch}
	t.Require().True(t.isQueued(service, missingBid))
	t.Require().False(service.isFinalizedSlot(missingBid.Slot))

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Zero(service.pendingGloasSidecars.count.Load())
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredRejectWithoutForwardingPeerDoesNotBan() {
	service, _, _, _ := t.setupDeferred()
	service.scheduleSidecarForLaterProcessing(t.T().Context(), deferredCandidate(0, testBlockRoot, 1, false))
	t.Require().Equal(int32(1), service.pendingGloasSidecars.count.Load())

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Zero(service.pendingGloasSidecars.count.Load())
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredBanKeepsTheBadPeersOtherCandidates() {
	service, _, stored, gossip := t.setupDeferred()
	gossip.EXPECT().BanPeer(peerN(1)).Times(1)
	invalid := deferredCandidate(0, testBlockRoot, 1, false)
	t.admit(service, peerN(1), invalid)
	t.backdate(service, invalid, time.Second)
	valid := deferredCandidate(1, testBlockRoot, 2, true)
	t.admit(service, peerN(1), valid)
	t.expectRelay(gossip, valid, common.Bytes4{1, 2, 3, 4})

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Equal([]storedColumn{{testBlockRoot, 1}}, *stored)
}

func (t *dataColumnSidecarTestSuite) TestGloasInvalidBlockRejectsTheSidecar() {
	t.activateGloas()
	t.mockSyncedData.EXPECT().Syncing().Return(false).AnyTimes()
	t.mockEthClock.EXPECT().GetCurrentSlot().Return(testSlot).AnyTimes()
	service := t.dataColumnSidecarService.(*dataColumnSidecarService)
	t.mockForkChoice.InvalidBlocks = map[common.Hash]struct{}{testBlockRoot: {}}

	err := service.processGloasMessage(t.T().Context(), nil, createMockGloasDataColumnSidecar(testSlot, 0, testBlockRoot), false)

	t.ErrorIs(err, errInvalidGloasSidecar)
	t.NotErrorIs(err, ErrIgnore)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredInvalidBlockBansTheForwardingPeer() {
	service, counts, stored, gossip := t.setupDeferred()
	delete(t.mockForkChoice.Blocks, testBlockRoot)
	delete(t.mockForkChoice.Headers, testBlockRoot)
	t.admit(service, peerN(1), deferredCandidate(0, testBlockRoot, 1, true))
	t.admit(service, peerN(1), deferredCandidate(1, testBlockRoot, 2, true))
	t.mockForkChoice.InvalidBlocks = map[common.Hash]struct{}{testBlockRoot: {}}
	gossip.EXPECT().BanPeer(peerN(1)).Times(1)

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Zero(counts.kzg)
	t.Empty(*stored)
	t.Zero(service.pendingGloasSidecars.count.Load())
	t.Empty(service.pendingQuota.used)
}

// isFreshRelayDeadline matches a deadline that counts from the relay, not from when the sidecar was queued.
var isFreshRelayDeadline = gomock.Cond(func(deadline time.Time) bool {
	left := time.Until(deadline)
	return left > pendingGloasSidecarExpiry-5*time.Second && left <= pendingGloasSidecarExpiry
})

// expectRelay expects the one relay of sidecar on its subnet topic under the fork digest of its epoch.
func (t *dataColumnSidecarTestSuite) expectRelay(gossip *gossipmock.MockGossip, sidecar *cltypes.DataColumnSidecar, digest common.Bytes4) *gomock.Call {
	encoded, err := sidecar.EncodeSSZ(nil)
	t.Require().NoError(err)
	t.mockEthClock.EXPECT().ComputeForkDigest(sidecar.Slot/testSlotsPerEpoch).Return(digest, nil)
	return gossip.EXPECT().RelayBackground(digest, gossipnames.TopicNameDataColumnSidecar(computeSubnetForDataColumnSidecar(sidecar.Index)),
		encoded, isFreshRelayDeadline, "slot", sidecar.Slot, "index", sidecar.Index).Times(1)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredSidecarIsRelayedOnTheDigestOfItsEpochAtTheEpochBoundary() {
	lastSlotOfEpoch := (testEpoch+1)*testSlotsPerEpoch - 1
	service, _, stored, gossip := t.setupDeferredAt((testEpoch + 2) * testSlotsPerEpoch)
	for i, tc := range []struct {
		name   string
		slot   uint64
		digest common.Bytes4
	}{
		{"last slot of epoch E", lastSlotOfEpoch, common.Bytes4{0xe0, 0, 0, 1}},
		{"first slot of epoch E+1", lastSlotOfEpoch + 1, common.Bytes4{0xe1, 0, 0, 2}},
		{"later slot of epoch E+1", lastSlotOfEpoch + 1 + 18, common.Bytes4{0xe1, 0, 0, 2}},
	} {
		t.Run(tc.name, func() {
			root := common.Hash{0x50, byte(i)}
			delete(t.mockForkChoice.Blocks, root)
			delete(t.mockForkChoice.Headers, root)
			sidecar := deferredCandidateAt(tc.slot, 1, root, i, true)
			t.admit(service, peerN(i), sidecar)
			t.importBlock(root, createMockGloasBlock(tc.slot))
			t.expectRelay(gossip, sidecar, tc.digest)

			service.pendingGloasSidecars.processPending(t.T().Context())

			t.Equal(storedColumn{root, 1}, (*stored)[len(*stored)-1])
		})
	}
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredSidecarValidatedLateGetsAFreshRelayDeadline() {
	service, _, stored, _ := t.setupDeferred()
	sidecar := deferredCandidate(0, testBlockRoot, 1, true)
	t.admit(service, peerN(1), sidecar)
	t.backdate(service, sidecar, pendingGloasSidecarExpiry/2)
	t.expectRelayOnNewGossipMock(service, sidecar)

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Len(*stored, 1)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredSidecarIsNotRelayedWhenItsClaimIsLostDuringValidation() {
	service, _, stored, _ := t.setupDeferred()
	verifyDataColumnSidecarKZGProofsWithCommitments = func(sidecar *cltypes.DataColumnSidecar, _ *solid.ListSSZ[*cltypes.KZGCommitment]) bool {
		_, claimed := service.seenGloas.claim(gloasSeenKey(sidecar))
		t.True(claimed)
		return true
	}
	t.admit(service, peerN(1), deferredCandidate(0, testBlockRoot, 1, true))

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Empty(*stored)
	t.Zero(service.pendingGloasSidecars.count.Load())
}

// expectRelayOnNewGossipMock gives the service a gossip mock that expects the one relay of sidecar.
func (t *dataColumnSidecarTestSuite) expectRelayOnNewGossipMock(service *dataColumnSidecarService, sidecar *cltypes.DataColumnSidecar) {
	computeSubnetForDataColumnSidecar = func(index uint64) uint64 { return index }
	service.gossipManager = gossipmock.NewMockGossip(t.gomockCtrl)
	t.expectRelay(service.gossipManager.(*gossipmock.MockGossip), sidecar, common.Bytes4{1, 2, 3, 4})
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredRelayIsRetriedAfterTheRelayQueueWasFull() {
	service, counts, stored, gossip := t.setupDeferred()
	sidecar := deferredCandidate(0, testBlockRoot, 1, true)
	unimported := deferredCandidate(0, otherBlockRoot, 2, true)
	digest := common.Bytes4{1, 2, 3, 4}
	t.mockEthClock.EXPECT().ComputeForkDigest(sidecar.Slot/testSlotsPerEpoch).Return(digest, nil).Times(2)
	results := []error{gossipmgr.ErrPublishQueueFull, gossipmgr.ErrPublishQueueFull, nil}
	var deadlines []time.Time
	t.expectRelay(gossip, sidecar, digest).Times(len(results)).DoAndReturn(
		func(_ common.Bytes4, _ string, _ []byte, deadline time.Time, _ ...any) error {
			deadlines = append(deadlines, deadline)
			err := results[0]
			results = results[1:]
			return err
		})
	t.admit(service, peerN(1), sidecar)
	t.admit(service, peerN(1), unimported)

	service.pendingGloasSidecars.processPending(t.T().Context())
	t.Require().True(t.isQueued(service, sidecar))
	t.Equal([]storedColumn{{testBlockRoot, 0}}, *stored)
	t.Equal(1, t.quotaUsed(service, peerN(1), 0))

	service.pendingGloasSidecars.processPending(t.T().Context())
	t.True(t.isQueued(service, sidecar))
	service.pendingGloasSidecars.processPending(t.T().Context())

	t.False(t.isQueued(service, sidecar))
	t.Empty(service.relayDeadlines)
	t.Equal([]time.Time{deadlines[0], deadlines[0], deadlines[0]}, deadlines)
	t.Equal(1, counts.kzg)
	t.Len(*stored, 1)
	t.Equal(1, t.quotaUsed(service, peerN(1), 0))
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredWaitingRelayIsSentAfterItsSlotIsFinalized() {
	service, _, stored, gossip := t.setupDeferred()
	sidecar := deferredCandidate(0, testBlockRoot, 1, true)
	digest := common.Bytes4{1, 2, 3, 4}
	// Expectations match in registration order.
	t.expectRelay(gossip, sidecar, digest).Return(gossipmgr.ErrPublishQueueFull)
	t.expectRelay(gossip, sidecar, digest)
	t.admit(service, peerN(1), sidecar)

	service.pendingGloasSidecars.processPending(t.T().Context())
	t.Require().True(t.isQueued(service, sidecar))
	t.Len(*stored, 1)

	t.mockForkChoice.FinalizedCheckpointVal = solid.Checkpoint{Epoch: testEpoch + 1}
	service.pendingGloasSidecars.processPending(t.T().Context())

	t.False(t.isQueued(service, sidecar))
	t.Empty(service.relayDeadlines)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredSidecarIsStoredWhileItsRelayWaits() {
	service, counts, stored, gossip := t.setupDeferred()
	digest := common.Bytes4{1, 2, 3, 4}
	t.mockEthClock.EXPECT().ComputeForkDigest(testSlot/testSlotsPerEpoch).Return(digest, nil)
	full := true
	attempts := 0
	var admitted []string
	for i := range uint64(2) {
		sidecar := deferredCandidate(i, testBlockRoot, int(i)+1, true)
		t.expectRelay(gossip, sidecar, digest).AnyTimes().DoAndReturn(
			func(_ common.Bytes4, topic string, _ []byte, _ time.Time, _ ...any) error {
				attempts++
				if full {
					return gossipmgr.ErrPublishQueueFull
				}
				admitted = append(admitted, topic)
				return nil
			})
		t.admit(service, peerN(1), sidecar)
	}

	service.pendingGloasSidecars.processPending(t.T().Context())
	t.Equal(2, counts.kzg)
	t.Len(*stored, 2)
	t.Equal(1, attempts)

	full = false
	service.pendingGloasSidecars.processPending(t.T().Context())
	t.ElementsMatch([]string{gossipnames.TopicNameDataColumnSidecar(0), gossipnames.TopicNameDataColumnSidecar(1)}, admitted)
	t.Equal(2, counts.kzg)
	t.Zero(service.pendingGloasSidecars.count.Load())
	t.Empty(service.relayDeadlines)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredSidecarIsStoredAndRelayedAfterAFailedWrite() {
	// Registered before setupDeferred, so it matches first.
	t.mockColumnSidecarStorage.EXPECT().WriteColumnSidecars(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(errors.New("disk full"))
	service, _, stored, gossip := t.setupDeferred()
	sidecar := deferredCandidate(0, testBlockRoot, 1, true)
	t.admit(service, peerN(1), sidecar)

	service.pendingGloasSidecars.processPending(t.T().Context())
	t.Require().True(t.isQueued(service, sidecar))
	t.Empty(*stored)
	t.Equal(1, t.quotaUsed(service, peerN(1), 0))
	t.Len(service.writeFailed, 1)

	t.expectRelay(gossip, sidecar, common.Bytes4{1, 2, 3, 4})
	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Equal([]storedColumn{{testBlockRoot, 0}}, *stored)
	t.False(t.isQueued(service, sidecar))
	t.Zero(t.quotaUsed(service, peerN(1), 0))
	t.Empty(service.writeFailed)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredFailedWriteIsStoredAfterItsSlotIsFinalized() {
	// Registered before setupDeferred, so it matches first.
	t.mockColumnSidecarStorage.EXPECT().WriteColumnSidecars(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(errors.New("disk full"))
	service, _, stored, gossip := t.setupDeferred()
	sidecar := deferredCandidate(0, testBlockRoot, 1, true)
	t.admit(service, peerN(1), sidecar)

	service.pendingGloasSidecars.processPending(t.T().Context())
	t.Require().Len(service.writeFailed, 1)

	t.mockForkChoice.FinalizedCheckpointVal = solid.Checkpoint{Epoch: testEpoch + 1}
	t.expectRelay(gossip, sidecar, common.Bytes4{1, 2, 3, 4})
	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Equal([]storedColumn{{testBlockRoot, 0}}, *stored)
	t.False(t.isQueued(service, sidecar))
	t.Zero(t.quotaUsed(service, peerN(1), 0))
	t.Empty(service.writeFailed)
}

// An archive node queues a column outside custody before it knows whether it still needs the column. If it does not,
// the validated column is still announced and relayed.
func (t *dataColumnSidecarTestSuite) assertDeferredArchiveSidecarIsRelayedWithoutStoring(blobsRecovered bool) {
	service, _, stored, _ := t.setupDeferred()
	delete(t.mockForkChoice.Blocks, testBlockRoot)
	delete(t.mockForkChoice.Headers, testBlockRoot)
	t.mockForkChoice.MockPeerDas = t.archivePeerDas(blobsRecovered)
	events := make(chan *beaconevents.EventStream, 2)
	subscription := t.emitters.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	sidecar := deferredCandidate(1, testBlockRoot, 1, true)
	t.Require().ErrorIs(service.ProcessMessage(t.T().Context(), nil, sidecar), ErrIgnore)
	t.Require().True(t.isQueued(service, sidecar))
	t.importBlock(testBlockRoot, createMockGloasBlock(testSlot))
	t.expectRelayOnNewGossipMock(service, sidecar)

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Empty(*stored)
	t.Len(events, 1)
	t.True(service.seenGloas.contains(seenGloasSidecarKey{beaconBlockRoot: testBlockRoot, index: 1}))
	t.False(t.isQueued(service, sidecar))
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredArchiveSidecarIsRelayedWithoutStoringWhenColumnsAreOverHalf() {
	t.assertDeferredArchiveSidecarIsRelayedWithoutStoring(false)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredArchiveSidecarIsRelayedWithoutStoringWhenBlobsAreRecovered() {
	t.assertDeferredArchiveSidecarIsRelayedWithoutStoring(true)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredSidecarIsDroppedWhenTheCustodyLookupFails() {
	service, counts, stored, _ := t.setupDeferred()
	sidecar := deferredCandidate(0, testBlockRoot, 1, true)
	t.admit(service, peerN(1), sidecar)
	t.Require().True(t.isQueued(service, sidecar))
	t.failCustodyLookup()

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Equal(1, counts.kzg)
	t.Empty(*stored)
	t.False(t.isQueued(service, sidecar))
	t.Zero(t.quotaUsed(service, peerN(1), 0))
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredSidecarIsRelayedWithoutStoringWhenBlobsAreRecoveredAfterAFailedWrite() {
	// Registered before setupDeferred, so it matches first.
	t.mockColumnSidecarStorage.EXPECT().WriteColumnSidecars(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(errors.New("disk full"))
	service, counts, stored, _ := t.setupDeferred()
	peerDas := t.archivePeerDasWithCustodyColumn0()
	peerDas.EXPECT().IsColumnOverHalf(testSlot, testBlockRoot).Return(false).Times(1)
	peerDas.EXPECT().IsBlobAlreadyRecovered(testBlockRoot).Return(false).Times(1)
	t.mockForkChoice.MockPeerDas = peerDas
	events := make(chan *beaconevents.EventStream, 2)
	subscription := t.emitters.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	sidecar := deferredCandidate(1, testBlockRoot, 1, true)
	t.admit(service, peerN(1), sidecar)

	service.pendingGloasSidecars.processPending(t.T().Context())
	t.Require().Len(service.writeFailed, 1)
	t.Empty(events)

	peerDas.EXPECT().IsColumnOverHalf(testSlot, testBlockRoot).Return(false).Times(1)
	peerDas.EXPECT().IsBlobAlreadyRecovered(testBlockRoot).Return(true).Times(1)
	t.expectRelayOnNewGossipMock(service, sidecar)
	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Empty(*stored)
	t.Len(events, 1)
	t.Equal(1, counts.kzg)
	t.False(t.isQueued(service, sidecar))
	t.Empty(service.writeFailed)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredFailedWritesDoNotSpendTheBudgetAgain() {
	t.mockColumnSidecarStorage.EXPECT().WriteColumnSidecars(gomock.Any(), testBlockRoot, gomock.Any(), gomock.Any()).
		Return(errors.New("disk full")).AnyTimes()
	service, counts, stored, gossip := t.setupDeferred()
	t.importBlock(otherBlockRoot, createMockGloasBlock(testSlot))
	for i := range maxPendingGloasVerificationsPerPass {
		sidecar := deferredCandidate(0, testBlockRoot, i, true)
		t.admit(service, peerN(i), sidecar)
		t.backdate(service, sidecar, time.Second)
	}
	newer := deferredCandidate(0, otherBlockRoot, maxPendingGloasVerificationsPerPass, true)
	t.admit(service, peerN(maxPendingGloasVerificationsPerPass), newer)
	t.expectRelay(gossip, newer, common.Bytes4{1, 2, 3, 4})

	for range 3 {
		service.pendingGloasSidecars.processPending(t.T().Context())
	}

	t.Equal([]storedColumn{{otherBlockRoot, 0}}, *stored)
	t.False(t.isQueued(service, newer))
	t.Equal(maxPendingGloasVerificationsPerPass+1, counts.kzg)
	t.Equal(int32(maxPendingGloasVerificationsPerPass), service.pendingGloasSidecars.count.Load())
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredRecoveredWritesAreAllRelayed() {
	const failed = 2 * gossipmgr.RelayQueueSize
	diskFull := true
	var written []storedColumn
	t.mockColumnSidecarStorage.EXPECT().WriteColumnSidecars(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, root common.Hash, index int64, _ *cltypes.DataColumnSidecar) error {
			if diskFull {
				return errors.New("disk full")
			}
			written = append(written, storedColumn{root, index})
			return nil
		}).AnyTimes()
	service, _, _, gossip := t.setupDeferred()
	relayed := map[string]int{}
	t.mockEthClock.EXPECT().ComputeForkDigest(gomock.Any()).Return(common.Bytes4{1, 2, 3, 4}, nil).AnyTimes()
	gossip.EXPECT().RelayBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ common.Bytes4, _ string, encoded []byte, _ time.Time, _ ...any) error {
			relayed[string(encoded)]++
			return nil
		}).AnyTimes()
	admitted := 0
	admit := func(count int) {
		for range count {
			// Only the four custody columns are written, so the sidecars spread over many blocks.
			root := common.Hash{0xbb, byte(admitted / 4)}
			t.importBlock(root, createMockGloasBlock(testSlot))
			t.admit(service, peerN(admitted), deferredCandidate(uint64(admitted%4), root, admitted, true))
			admitted++
		}
	}
	pass := func() { service.pendingGloasSidecars.processPending(t.T().Context()) }

	admit(failed)
	for range failed / maxPendingGloasVerificationsPerPass {
		pass()
	}
	t.Require().Len(service.writeFailed, failed)

	diskFull = false
	// The fresh sidecars fill the wait slots, so the next pass starts with no slot free.
	admit(maxPendingGloasVerificationsPerPass)
	pass()
	admit(1)
	for range 3 {
		pass()
	}

	t.Equal(admitted, len(written))
	t.Equal(admitted, len(relayed))
	for _, count := range relayed {
		t.Equal(1, count)
	}
	t.Zero(service.pendingGloasSidecars.count.Load())
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredRelayIsDroppedWithItsExpiredEntry() {
	service, _, stored, gossip := t.setupDeferred()
	sidecar := deferredCandidate(0, testBlockRoot, 1, true)
	unimported := deferredCandidate(0, otherBlockRoot, 2, true)
	t.expectRelay(gossip, sidecar, common.Bytes4{1, 2, 3, 4}).Return(gossipmgr.ErrPublishQueueFull)
	t.admit(service, peerN(1), sidecar)
	t.admit(service, peerN(1), unimported)
	service.pendingGloasSidecars.processPending(t.T().Context())
	t.Require().Len(service.relayDeadlines, 1)
	t.backdate(service, sidecar, pendingGloasSidecarExpiry+time.Second)

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.False(t.isQueued(service, sidecar))
	t.Empty(service.relayDeadlines)
	t.Equal(1, t.quotaUsed(service, peerN(1), 0))
	t.Len(*stored, 1)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredRelaysOfOnePassFitTheRelayQueue() {
	service, _, stored, gossip := t.setupDeferred()
	waiting := deferredCandidate(1, testBlockRoot, 2, true)
	for i := range gossipmgr.RelayQueueSize {
		root := common.Hash{0xee, byte(i)}
		storePendingJob(t.T(), service.pendingGloasSidecars, root, pendingGloasSidecar{sidecar: waiting}, time.Now().Add(-time.Second))
		service.relayDeadlines[root] = time.Now().Add(pendingGloasSidecarExpiry)
	}
	t.admit(service, peerN(1), deferredCandidate(0, testBlockRoot, 1, true))
	t.mockEthClock.EXPECT().ComputeForkDigest(gomock.Any()).Return(common.Bytes4{1, 2, 3, 4}, nil).AnyTimes()
	attempts := 0
	gossip.EXPECT().RelayBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(common.Bytes4, string, []byte, time.Time, ...any) error {
			attempts++
			return nil
		}).AnyTimes()

	service.pendingGloasSidecars.processPending(t.T().Context())
	t.Equal(gossipmgr.RelayQueueSize, attempts)
	t.Equal([]storedColumn{{testBlockRoot, 0}}, *stored)

	service.pendingGloasSidecars.processPending(t.T().Context())
	t.Equal(gossipmgr.RelayQueueSize+1, attempts)
	t.Zero(service.pendingGloasSidecars.count.Load())
	t.Empty(service.relayDeadlines)
}

func (t *dataColumnSidecarTestSuite) TestGloasDeferredRelayWaitsAreCappedAtTheRelayQueueSize() {
	service, _, stored, gossip := t.setupDeferred()
	waiting := deferredCandidate(1, testBlockRoot, 2, true)
	for i := range gossipmgr.RelayQueueSize {
		root := common.Hash{0xee, byte(i)}
		storePendingJob(t.T(), service.pendingGloasSidecars, root, pendingGloasSidecar{sidecar: waiting}, time.Now().Add(-time.Second))
		service.relayDeadlines[root] = time.Now().Add(pendingGloasSidecarExpiry)
	}
	sidecar := deferredCandidate(0, testBlockRoot, 1, true)
	unimported := deferredCandidate(0, otherBlockRoot, 2, true)
	t.admit(service, peerN(1), sidecar)
	t.admit(service, peerN(1), unimported)
	t.mockEthClock.EXPECT().ComputeForkDigest(gomock.Any()).Return(common.Bytes4{1, 2, 3, 4}, nil).AnyTimes()
	gossip.EXPECT().RelayBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(gossipmgr.ErrPublishQueueFull).AnyTimes()

	service.pendingGloasSidecars.processPending(t.T().Context())

	t.Equal([]storedColumn{{testBlockRoot, 0}}, *stored)
	t.False(t.isQueued(service, sidecar))
	t.Len(service.relayDeadlines, gossipmgr.RelayQueueSize)
	t.Equal(1, t.quotaUsed(service, peerN(1), 0))
}
