package registry

import (
	"fmt"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/erigontech/erigon/cl/clparams"
	clgossip "github.com/erigontech/erigon/cl/gossip"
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
	publishedHeadMatches func() bool,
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
	stallWaitReady := withHeadSlotReadyOrStall(forkChoiceReader, ethClock, publishedHeadMatches)

	var subscribed, expired int
	add := func(s, e int) {
		subscribed += s
		expired += e
	}

	// register services
	// For the topics registered without a per-peer limiter, see withRateLimiterByPeer.
	add(gossip.RegisterGossipService(gm, blockService))
	add(gossip.RegisterGossipService(gm, syncContributionService, waitReady, gossip.WithBeginVersion(clparams.AltairVersion), gossip.WithEndVersion(clparams.IzarVersion)))
	add(gossip.RegisterGossipService(gm, aggregateAndProofService, stallWaitReady, gossip.WithEndVersion(clparams.IzarVersion), withAggregateAndProofRateLimiter(beaconCfg)))
	add(gossip.RegisterGossipService(gm, syncCommitteeMessagesService, waitReady, gossip.WithBeginVersion(clparams.AltairVersion), gossip.WithEndVersion(clparams.IzarVersion), withSyncCommitteeMessageRateLimiter(beaconCfg)))
	// Attester slashings keep a per-peer limiter: the fork-choice store verifies their signatures one slashing at a time.
	acceptsAttesterSlashings := func(peer.ID, *pubsub.Message, clparams.StateVersion) bool {
		return !forkChoiceReader.RejectsStandaloneAttesterSlashings()
	}
	add(gossip.RegisterGossipService(gm, attesterSlashingService, gossip.ConditionFunc(acceptsAttesterSlashings), waitReady, withRateLimiterByPeer(2, 8)))
	add(gossip.RegisterGossipService(gm, voluntaryExitService, waitReady, gossip.WithEndVersion(clparams.IzarVersion)))
	add(gossip.RegisterGossipService(gm, blsToExecutionChangeService, waitReady, gossip.WithBeginVersion(clparams.CapellaVersion), gossip.WithEndVersion(clparams.IzarVersion)))
	add(gossip.RegisterGossipService(gm, proposerSlashingService, waitReady))
	attestationWindow := 6 * time.Second
	add(gossip.RegisterGossipService(gm, attestationService, stallWaitReady, withAttestationSubnetsOfFork(gm.NetworkConfig()), withPeerTimeBasedRateLimiter(attestationWindow, func() int {
		return max(250, int(gm.ExpectedAttestations(attestationWindow, activeValidatorCount())*3/2))
	})))
	add(gossip.RegisterGossipService(gm, blobService, gossip.WithBeginVersion(clparams.DenebVersion), gossip.WithEndVersion(clparams.FuluVersion), withBlobSidecarSubnetsOfFork(beaconCfg), withGlobalTimeBasedRateLimiter(6*time.Second, func() int { return 32 })))
	// fulu
	add(gossip.RegisterGossipService(gm, dataColumnSidecarService, gossip.WithBeginVersion(clparams.FuluVersion)))
	// gloas
	add(gossip.RegisterGossipService(gm, executionPayloadService, waitReady, gossip.WithBeginVersion(clparams.GloasVersion), withRateLimiterByPeer(2, 4)))
	add(gossip.RegisterGossipService(gm, payloadAttestationService, waitReady, gossip.WithBeginVersion(clparams.GloasVersion), withPayloadAttestationRateLimiter()))
	add(gossip.RegisterGossipService(gm, proposerPreferencesService, waitReady, withProposerPreferencesRateLimiter(beaconCfg)))
	// Bids keep a per-peer limiter: a local proposer decodes and verifies bids past the forwarding limit.
	add(gossip.RegisterGossipService(gm, executionPayloadBidService, waitReady, gossip.WithBeginVersion(clparams.GloasVersion), withRateLimiterByPeer(8, 16)))

	log.Info("[GossipManager] Registered services", "subscribed", subscribed, "expired", expired)
}

func withAttestationSubnetsOfFork(netCfg *clparams.NetworkConfig) gossip.ServiceOption {
	return gossip.WithTopicFilter(func(name string, version clparams.StateVersion) bool {
		var subnet uint64
		_, err := fmt.Sscanf(name, clgossip.TopicNamePrefixBeaconAttestation, &subnet)
		return err == nil && subnet < netCfg.AttestationSubnetCountForVersion(version)
	})
}

func withBlobSidecarSubnetsOfFork(beaconCfg *clparams.BeaconChainConfig) gossip.ServiceOption {
	return gossip.WithTopicFilter(func(name string, version clparams.StateVersion) bool {
		var subnet uint64
		_, err := fmt.Sscanf(name, clgossip.TopicNamePrefixBlobSidecar, &subnet)
		return err == nil && subnet < beaconCfg.BlobSidecarSubnetCountByVersion(version)
	})
}

func withHeadSlotReady(forkChoiceReader forkchoice.ForkChoiceStorageReader, ethClock eth_clock.EthereumClock) gossip.ConditionFunc {
	return func(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
		return forkchoice.HeadSlotReady(forkChoiceReader.HighestSeen(), ethClock.GetCurrentSlot())
	}
}

func withHeadSlotReadyOrStall(forkChoiceReader forkchoice.ForkChoiceStorageReader, ethClock eth_clock.EthereumClock, publishedHeadMatches func() bool) gossip.ConditionFunc {
	return func(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
		currentSlot := ethClock.GetCurrentSlot()
		return forkchoice.HeadSlotReady(forkChoiceReader.HighestSeen(), currentSlot) ||
			(forkChoiceReader.StallObserved(currentSlot) && publishedHeadMatches())
	}
}

// withGlobalTimeBasedRateLimiter returns a condition that checks if the message can be processed based on the time based rate limiter
func withGlobalTimeBasedRateLimiter(duration time.Duration, maxRequests func() int) gossip.ConditionFunc {
	limiter := newTimeBasedRateLimiter(duration, maxRequests)
	return func(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
		return limiter.tryAcquire()
	}
}

// withPeerTimeBasedRateLimiter gives every peer its own budget per window, for the reason given on withRateLimiterByPeer.
func withPeerTimeBasedRateLimiter(duration time.Duration, maxRequests func() int) gossip.ConditionFunc {
	limiter := newPeerTimeBasedRateLimiter(duration, maxRequests)
	return func(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
		return limiter.tryAcquire(string(pid))
	}
}

// withPayloadAttestationRateLimiter lets one peer forward a whole PTC's votes at once: the votes
// are due at the same point in the slot.
func withPayloadAttestationRateLimiter() gossip.ConditionFunc {
	return withRateLimiterByPeer(float64(clparams.MaxPtcSize), int(clparams.MaxPtcSize))
}

// withAggregateAndProofRateLimiter lets one peer forward every aggregate expected in a slot at once
// (TARGET_AGGREGATORS_PER_COMMITTEE for each committee), refilled over the slot. Aggregates are
// published at the same point in the slot.
func withAggregateAndProofRateLimiter(beaconCfg *clparams.BeaconChainConfig) gossip.ConditionFunc {
	perSlot := beaconCfg.MaxCommitteesPerSlot * beaconCfg.TargetAggregatorsPerCommittee
	return withRateLimiterByPeer(float64(perSlot)/float64(beaconCfg.SecondsPerSlot), int(perSlot))
}

// withProposerPreferencesRateLimiter lets one peer relay one preference for every slot of the
// accepted lookahead epochs at once.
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

// withRateLimiterByPeer limits each peer with a token bucket. Gossipsub marks a message as seen before it is
// validated, so a message ignored here is also dropped when other peers relay it: the burst must cover all
// honest messages that one peer can relay at once. Messages that the service ignores use tokens too, so a peer
// can use up any burst and then relay the real message first. Topics registered without a limiter rely on the
// service's cheap IGNORE checks and the score penalty for a REJECT instead.
func withRateLimiterByPeer(ratePerSecond float64, burst int) gossip.ConditionFunc {
	limiter := newTokenBucketRateLimiter(ratePerSecond, burst)
	return func(pid peer.ID, msg *pubsub.Message, curVersion clparams.StateVersion) bool {
		return limiter.acquire(pid.String())
	}
}
