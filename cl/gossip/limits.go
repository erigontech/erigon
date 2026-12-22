package gossip

import (
	"errors"
	"math"
	"strings"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/utils"
)

const (
	sszOffsetSize            = 4
	blsSignatureSize         = 96
	attestationDataSize      = 128
	beaconBlockHeaderSize    = 3*32 + 2*8
	voluntaryExitSize        = 2 * 8
	blsToExecutionChangeSize = 8 + 48 + 20
	singleAttestationSize    = 2*8 + attestationDataSize + blsSignatureSize
	syncCommitteeMessageSize = 8 + 32 + 8 + blsSignatureSize
	executionPayloadBidSize  = 4*32 + 20 + 5*8 + 32 + sszOffsetSize
	kzgCommitmentSize        = 48
)

var errCompressedTooLarge = errors.New("gossip: compressed data exceeds max_compressed_len")

// ExtractTopicName returns the name segment of a "/eth2/<fork_digest>/<name>/<codec>" topic, or "" for any other shape.
func ExtractTopicName(topic string) string {
	tokens := strings.Split(topic, "/")
	if len(tokens) != 5 {
		return ""
	}
	return tokens[3]
}

// MaxUncompressedSize returns the lower of the network payload limit and the largest SSZ
// encoding a message on topicName can have, as the spec requires. Topics without a bound
// here use the network limit alone.
func MaxUncompressedSize(topicName string, beacon *clparams.BeaconChainConfig, network *clparams.NetworkConfig) uint64 {
	limit := MaxSSZSize(topicName, beacon)
	if pqLimit, ok := maxSSZSizePQ(topicName, beacon); ok && beacon.IzarForkEpoch != beacon.FarFutureEpoch {
		limit = pqLimit
	}
	return min(limit, network.GossipMaxSize)
}

// DecompressMessage decodes the snappy data of a gossip message on topicName, rejecting
// it before any allocation when it exceeds the spec's compressed or uncompressed limit.
func DecompressMessage(topicName string, data []byte, beacon *clparams.BeaconChainConfig, network *clparams.NetworkConfig) ([]byte, error) {
	if uint64(len(data)) > network.MaxCompressedPayloadSize() {
		return nil, errCompressedTooLarge
	}
	return utils.DecompressSnappyWithLimit(data, MaxUncompressedSize(topicName, beacon, network))
}

func MaxSSZSize(topicName string, beacon *clparams.BeaconChainConfig) uint64 {
	committees, validators := beacon.MaxCommitteesPerSlot, beacon.MaxValidatorsPerCommittee
	switch {
	case topicName == TopicNameBeaconAggregateAndProof:
		aggregateAndProof := sszOffsetSize + 8 + blsSignatureSize + electraAttestationSize(committees, validators)
		return sszOffsetSize + blsSignatureSize + aggregateAndProof
	case IsTopicBeaconAttestation(topicName):
		return max(denebAttestationSize(validators), singleAttestationSize)
	case topicName == TopicNameAttesterSlashing:
		indexedAttestation := sszOffsetSize + attestationDataSize + blsSignatureSize + 8*committees*validators
		return 2*sszOffsetSize + 2*indexedAttestation
	case topicName == TopicNameProposerSlashing:
		return 2 * (beaconBlockHeaderSize + blsSignatureSize)
	case topicName == TopicNameVoluntaryExit:
		return voluntaryExitSize + blsSignatureSize
	case topicName == TopicNameBlsToExecutionChange:
		return blsToExecutionChangeSize + blsSignatureSize
	case IsTopicSyncCommittee(topicName):
		return syncCommitteeMessageSize
	case topicName == TopicNameSyncCommitteeContributionAndProof:
		contribution := 8 + 32 + 8 + uint64(beacon.SyncCommitteeAggregationBitsSize()) + blsSignatureSize
		return blsSignatureSize + 8 + blsSignatureSize + contribution
	default:
		return math.MaxUint64
	}
}

// maxSSZSizePQ gives the bounds of the PQ types with XMSS signatures and STARK proofs. Each is at least the
// bound of the type it replaces, so a network that schedules PQ can use it for every fork digest.
func maxSSZSizePQ(topicName string, beacon *clparams.BeaconChainConfig) (uint64, bool) {
	committees, validators := beacon.MaxCommitteesPerSlotPQ, beacon.MaxValidatorsPerCommittee
	proof := sszOffsetSize + beacon.MaxStarkProofSize
	switch {
	case topicName == TopicNameBeaconAggregateAndProof:
		attestation := sszOffsetSize + attestationDataSize + (committees+7)/8 + bitlistSize(committees*validators)
		aggregateAndProof := 8 + sszOffsetSize + attestation + proof
		return sszOffsetSize + clparams.XMSSSignatureSize + aggregateAndProof, true
	case IsTopicBeaconAttestation(topicName):
		return 2*8 + attestationDataSize + clparams.XMSSSignatureSize, true
	case topicName == TopicNameAttesterSlashing:
		indexedAttestation := sszOffsetSize + 8*committees*validators + attestationDataSize + proof
		return 2*sszOffsetSize + 2*indexedAttestation, true
	case topicName == TopicNameProposerSlashing:
		return 2 * (beaconBlockHeaderSize + clparams.XMSSSignatureSize), true
	case topicName == TopicNameExecutionPayloadBid:
		return sszOffsetSize + clparams.XMSSSignatureSize + executionPayloadBidSize + beacon.MaxBlobCommittmentsPerBlock*kzgCommitmentSize, true
	default:
		return 0, false
	}
}

func electraAttestationSize(committees, validators uint64) uint64 {
	return sszOffsetSize + attestationDataSize + blsSignatureSize + (committees+7)/8 + bitlistSize(committees*validators)
}

func denebAttestationSize(validators uint64) uint64 {
	return sszOffsetSize + attestationDataSize + blsSignatureSize + bitlistSize(validators)
}

// bitlistSize includes the delimiter bit SSZ appends to every bitlist.
func bitlistSize(bits uint64) uint64 {
	return bits/8 + 1
}
