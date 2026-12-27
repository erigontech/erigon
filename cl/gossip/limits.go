package gossip

import (
	"errors"
	"math"
	"strings"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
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
	kzgProofSize             = 48
	payloadAttDataSize       = 32 + 8 + 2
	proposerPreferencesSize  = 32 + 2*8 + 20 + 8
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

func maxSSZSizePQ(topicName string, beacon *clparams.BeaconChainConfig) (uint64, bool) {
	switch {
	case IsTopicBeaconAttestation(topicName):
		return 2*8 + attestationDataSize + clparams.XMSSSignatureSize, true
	case topicName == TopicNameProposerSlashing:
		return 2 * (beaconBlockHeaderSize + clparams.XMSSSignatureSize), true
	case topicName == TopicNameExecutionPayloadBid:
		return sszOffsetSize + clparams.XMSSSignatureSize + executionPayloadBidSize + beacon.MaxBlobCommittmentsPerBlock*kzgCommitmentSize, true
	case topicName == TopicNameAttesterSlashing:
		return math.MaxUint64, true
	case topicName == TopicNamePayloadAttestation:
		return 8 + payloadAttDataSize + clparams.XMSSSignatureSize, true
	case topicName == TopicNameProposerPreferences:
		return proposerPreferencesSize + clparams.XMSSSignatureSize, true
	case IsTopicDataColumnSidecar(topicName):
		blobs := beacon.MaxBlobsPerBlockUpperBound()
		if beacon.FuluForkEpoch < beacon.GloasForkEpoch {
			return 8 + 3*sszOffsetSize + beaconBlockHeaderSize + blsSignatureSize + cltypes.KzgCommitmentsInclusionProofDepth*32 +
				blobs*(cltypes.BytesPerCell+kzgCommitmentSize+kzgProofSize), true
		}
		return 8 + 2*sszOffsetSize + 8 + 32 + blobs*(cltypes.BytesPerCell+kzgProofSize), true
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
