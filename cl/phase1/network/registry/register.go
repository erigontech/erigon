package registry

import (
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/network/gossip"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common/log/v3"
)

// RegisterGossipServices registers all the gossip services with the given gossip manager.
// Put it in a separate file to avoid circular dependency because it depends on many big packages.
func RegisterGossipServices(
	gm *gossip.GossipManager,
	forkChoiceReader forkchoice.ForkChoiceStorageReader,
	ethClock eth_clock.EthereumClock,
	beaconCfg *clparams.BeaconChainConfig,
	activeValidatorCount func() uint64,
	// services
	blockService services.BlockService,
	attesterSlashingService services.AttesterSlashingService,
	blobService services.BlobSidecarsService,
	dataColumnSidecarService services.DataColumnSidecarService,
	syncCommitteeMessagesService services.SyncCommitteeMessagesService,
	syncContributionService services.SyncContributionService,
	aggregateAndProofService services.AggregateAndProofService,
	attestationService services.AttestationService,
	voluntaryExitService services.VoluntaryExitService,
	blsToExecutionChangeService services.BLSToExecutionChangeService,
	proposerSlashingService services.ProposerSlashingService,
	executionPayloadService services.ExecutionPayloadService,
	payloadAttestationService services.PayloadAttestationService,
	proposerPreferencesService services.ProposerPreferencesService,
	executionPayloadBidService services.ExecutionPayloadBidService,
) {
	waitReady := withHeadSlotReady(forkChoiceReader, ethClock)

	var subscribed, expired int
	add := func(s, e int) {
		subscribed += s
		expired += e
	}

	// register services
	add(gossip.RegisterGossipService(gm, blockService, withRateLimiterByPeer(1, 2)))
	add(gossip.RegisterGossipService(gm, syncContributionService, waitReady, withRateLimiterByPeer(8, 16)))
	add(gossip.RegisterGossipService(gm, aggregateAndProofService, waitReady, withAggregateAndProofRateLimiter(beaconCfg)))
	add(gossip.RegisterGossipService(gm, syncCommitteeMessagesService, waitReady, withSyncCommitteeMessageRateLimiter(beaconCfg)))
	add(gossip.RegisterGossipService(gm, attesterSlashingService, waitReady, withRateLimiterByPeer(2, 8)))
	add(gossip.RegisterGossipService(gm, voluntaryExitService, waitReady, withRateLimiterByPeer(2, 8)))
	add(gossip.RegisterGossipService(gm, blsToExecutionChangeService, waitReady, withRateLimiterByPeer(2, 8)))
	add(gossip.RegisterGossipService(gm, proposerSlashingService, waitReady, withRateLimiterByPeer(2, 8)))
	attestationWindow := 6 * time.Second
	add(gossip.RegisterGossipService(gm, attestationService, waitReady, withPeerTimeBasedRateLimiter(attestationWindow, func() int {
		return max(250, int(gm.ExpectedAttestations(attestationWindow, activeValidatorCount())*3/2))
	})))
	add(gossip.RegisterGossipService(gm, blobService, withEndVersion(clparams.FuluVersion), withGlobalTimeBasedRateLimiter(6*time.Second, func() int { return 32 })))
	// fulu
	add(gossip.RegisterGossipService(gm, dataColumnSidecarService, withBeginVersion(clparams.FuluVersion), withRateLimiterByPeer(32, 64)))
	// gloas
	add(gossip.RegisterGossipService(gm, executionPayloadService, waitReady, withBeginVersion(clparams.GloasVersion), withRateLimiterByPeer(2, 4)))
	add(gossip.RegisterGossipService(gm, payloadAttestationService, waitReady, withBeginVersion(clparams.GloasVersion), withPayloadAttestationRateLimiter()))
	add(gossip.RegisterGossipService(gm, proposerPreferencesService, waitReady, withProposerPreferencesRateLimiter(beaconCfg)))
	add(gossip.RegisterGossipService(gm, executionPayloadBidService, waitReady, withBeginVersion(clparams.GloasVersion), withRateLimiterByPeer(8, 16)))

	log.Info("[GossipManager] Registered services", "subscribed", subscribed, "expired", expired)
}

func withHeadSlotReady(forkChoiceReader forkchoice.ForkChoiceStorageReader, ethClock eth_clock.EthereumClock) gossip.ConditionFunc {
	return func(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
		return forkChoiceReader.HighestSeen()+8 >= ethClock.GetCurrentSlot()
	}
}

// withBeginVersion returns a condition that checks if the current version is greater than or equal to the begin version
func withBeginVersion(beginVersion clparams.StateVersion) gossip.ConditionFunc {
	return func(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
		return curVersion >= beginVersion
	}
}

// withEndVersion returns a condition that checks if the current version is less than the end version
func withEndVersion(endVersion clparams.StateVersion) gossip.ConditionFunc {
	return func(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
		return curVersion < endVersion
	}
}

// withGlobalTimeBasedRateLimiter returns a condition that checks if the message can be processed based on the time based rate limiter
func withGlobalTimeBasedRateLimiter(duration time.Duration, maxRequests func() int) gossip.ConditionFunc {
	limiter := newTimeBasedRateLimiter(duration, maxRequests)
	return func(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
		return limiter.tryAcquire()
	}
}

// withPeerTimeBasedRateLimiter gives every peer its own budget per window. A message over the budget is ignored after
// gossipsub has marked it as seen, so it is also dropped from other peers: a shared budget would let one peer use up
// the budget of all of them.
func withPeerTimeBasedRateLimiter(duration time.Duration, maxRequests func() int) gossip.ConditionFunc {
	limiter := newPeerTimeBasedRateLimiter(duration, maxRequests)
	return func(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
		return limiter.tryAcquire(pid.String())
	}
}

// withPayloadAttestationRateLimiter lets one peer forward a whole PTC's votes at once: the votes
// are due at the same point in the slot, and a vote ignored here is also dropped from every other
// peer, because gossipsub has already marked it as seen.
func withPayloadAttestationRateLimiter() gossip.ConditionFunc {
	return withRateLimiterByPeer(float64(clparams.MaxPtcSize), int(clparams.MaxPtcSize))
}

// withAggregateAndProofRateLimiter lets one peer forward every aggregate expected in a slot at once
// (TARGET_AGGREGATORS_PER_COMMITTEE for each committee), refilled over the slot. Aggregates are
// published at the same point in the slot, and one ignored here is also dropped from every other
// peer, because gossipsub has already marked it as seen.
func withAggregateAndProofRateLimiter(beaconCfg *clparams.BeaconChainConfig) gossip.ConditionFunc {
	perSlot := beaconCfg.MaxCommitteesPerSlot * beaconCfg.TargetAggregatorsPerCommittee
	return withRateLimiterByPeer(float64(perSlot)/float64(beaconCfg.SecondsPerSlot), int(perSlot))
}

// withProposerPreferencesRateLimiter lets one peer relay one preference for every slot of the
// accepted lookahead epochs at once: as with payload attestations, an ignored preference cannot be
// redelivered by another peer.
func withProposerPreferencesRateLimiter(beaconCfg *clparams.BeaconChainConfig) gossip.ConditionFunc {
	return withRateLimiterByPeer(2, int((beaconCfg.MinSeedLookahead+1)*beaconCfg.SlotsPerEpoch))
}

// withSyncCommitteeMessageRateLimiter lets one peer forward a whole slot of each sync subnet it serves in one burst,
// refilled over the slot. Members sign at the same point in the slot.
func withSyncCommitteeMessageRateLimiter(beaconCfg *clparams.BeaconChainConfig) gossip.ConditionFunc {
	return syncCommitteeMessageCondition(newSyncCommitteeMessageRateLimiter(beaconCfg))
}

// newSyncCommitteeMessageRateLimiter lets a peer relay a slot's messages of each sync subnet in one burst.
func newSyncCommitteeMessageRateLimiter(beaconCfg *clparams.BeaconChainConfig) *tokenBucketRateLimiter {
	perSubnetSlot := beaconCfg.SyncCommitteeSize / beaconCfg.SyncCommitteeSubnetCount
	return newTokenBucketRateLimiter(float64(perSubnetSlot)/float64(beaconCfg.SecondsPerSlot), int(perSubnetSlot))
}

func syncCommitteeMessageCondition(limiter *tokenBucketRateLimiter) gossip.ConditionFunc {
	return func(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
		return limiter.acquire(pid.String() + msg.GetTopic())
	}
}

// withRateLimiterByPeer returns a condition that checks if the message can be processed based on the token bucket rate limiter
func withRateLimiterByPeer(ratePerSecond float64, burst int) gossip.ConditionFunc {
	limiter := newTokenBucketRateLimiter(ratePerSecond, burst)
	return func(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
		return limiter.acquire(pid.String())
	}
}
