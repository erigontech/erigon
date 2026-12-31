package gossip_test

import (
	"encoding/binary"
	"runtime"
	"strings"
	"testing"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/gossip"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

func TestExtractTopicName(t *testing.T) {
	for topic, want := range map[string]string{
		"/eth2/6c7a2141/beacon_block/ssz_snappy": "beacon_block",
		"/eth2/6c7a2141//ssz_snappy":             "",
		"":                                       "",
		"beacon_block":                           "",
		"/eth2/6c7a2141/beacon_block":            "",
		"/eth2/6c7a2141/beacon_block/ssz_snappy/more": "",
		"a/b//c/": "c",
	} {
		require.Equal(t, want, gossip.ExtractTopicName(topic), topic)
	}
}

func TestExtractTopicNameOfALongTopicStaysCheap(t *testing.T) {
	topic := strings.Repeat("/", 1<<20)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	require.Empty(t, gossip.ExtractTopicName(topic))
	runtime.ReadMemStats(&after)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20))
}

func TestExtractTopicNameDoesNotAllocate(t *testing.T) {
	allocs := testing.AllocsPerRun(100, func() { gossip.ExtractTopicName("/eth2/6c7a2141/beacon_block/ssz_snappy") })
	require.Zero(t, allocs)
}

// Pins the hand-derived bounds to the largest encodings Erigon's own types report.
func TestMaxUncompressedSizeMatchesLargestEncoding(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	net := clparams.NetworkConfigs[chainspec.MainnetChainID]
	committees, validators := int(cfg.MaxCommitteesPerSlot), int(cfg.MaxValidatorsPerCommittee)

	fullBitlist := func(bits int) *solid.BitList {
		return solid.BitlistFromBytes(make([]byte, bits/8+1), bits)
	}
	fullIndexed := func() *cltypes.IndexedAttestation {
		n := committees * validators
		return &cltypes.IndexedAttestation{AttestingIndices: solid.NewRawUint64List(n, make([]uint64, n))}
	}
	electraAttestation := &solid.Attestation{
		AggregationBits: fullBitlist(committees * validators),
		Data:            &solid.AttestationData{},
		CommitteeBits:   solid.NewBitVector(committees),
	}
	denebAttestation := &solid.Attestation{AggregationBits: fullBitlist(validators), Data: &solid.AttestationData{}}

	largest := map[string]int{
		gossip.TopicNameBeaconAggregateAndProof: (&cltypes.SignedAggregateAndProof{
			Message: &cltypes.AggregateAndProof{Aggregate: electraAttestation},
		}).EncodingSizeSSZ(),
		gossip.TopicNameBeaconAttestation(3): max(denebAttestation.EncodingSizeSSZ(), (&solid.SingleAttestation{}).EncodingSizeSSZ()),
		gossip.TopicNameAttesterSlashing: (&cltypes.AttesterSlashing{
			Attestation_1: fullIndexed(), Attestation_2: fullIndexed(),
		}).EncodingSizeSSZ(),
		gossip.TopicNameProposerSlashing: (&cltypes.ProposerSlashing{
			Header1: &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}},
		}).EncodingSizeSSZ(),
		gossip.TopicNameVoluntaryExit:        (&cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{}}).EncodingSizeSSZ(),
		gossip.TopicNameBlsToExecutionChange: (&cltypes.SignedBLSToExecutionChange{Message: &cltypes.BLSToExecutionChange{}}).EncodingSizeSSZ(),
		gossip.TopicNameSyncCommittee(1):     (&cltypes.SyncCommitteeMessage{}).EncodingSizeSSZ(),
		gossip.TopicNameSyncCommitteeContributionAndProof: (&cltypes.SignedContributionAndProof{
			Message: &cltypes.ContributionAndProof{Contribution: &cltypes.Contribution{}},
		}).EncodingSizeSSZ(),
	}
	for topic, want := range largest {
		require.Equal(t, uint64(want), gossip.MaxUncompressedSize(topic, cfg, &net), topic)
	}
	require.Equal(t, uint64(16829), gossip.MaxUncompressedSize(gossip.TopicNameBeaconAggregateAndProof, cfg, &net))

	for _, topic := range []string{gossip.TopicNameBeaconBlock, gossip.TopicNameExecutionPayload, gossip.TopicNameDataColumnSidecar(0), ""} {
		require.Equal(t, net.GossipMaxSize, gossip.MaxUncompressedSize(topic, cfg, &net), topic)
	}
}

func TestMaxUncompressedSizeIsCappedByNetworkLimit(t *testing.T) {
	net := clparams.NetworkConfigs[chainspec.MainnetChainID]
	net.GossipMaxSize = 1024
	require.Equal(t, uint64(1024), gossip.MaxUncompressedSize(gossip.TopicNameBeaconAggregateAndProof, &clparams.MainnetBeaconConfig, &net))
}

// Snappy allows an encoding of up to two bytes per input byte, so a payload within
// the uncompressed limit can still exceed max_compressed_len.
func TestDecompressMessageRejectsCompressedDataAboveMaxCompressedLen(t *testing.T) {
	net := clparams.NetworkConfigs[chainspec.MainnetChainID]
	net.GossipMaxSize = 1024
	payload := make([]byte, 1000)
	inefficient := binary.AppendUvarint(nil, uint64(len(payload)))
	for _, b := range payload {
		inefficient = append(inefficient, 0x00, b)
	}
	decoded, err := snappy.Decode(nil, inefficient)
	require.NoError(t, err)
	require.Equal(t, payload, decoded)

	_, err = gossip.DecompressMessage(gossip.TopicNameBeaconBlock, inefficient, &clparams.MainnetBeaconConfig, &net)
	require.Error(t, err)
	decoded, err = gossip.DecompressMessage(gossip.TopicNameBeaconBlock, snappy.Encode(nil, payload), &clparams.MainnetBeaconConfig, &net)
	require.NoError(t, err)
	require.Equal(t, payload, decoded)
}

func TestDecompressMessageOfAnEmptyPayloadIsNonNil(t *testing.T) {
	net := clparams.NetworkConfigs[chainspec.MainnetChainID]
	got, err := gossip.DecompressMessage(gossip.TopicNameBeaconBlock, snappy.Encode(nil, nil), &clparams.MainnetBeaconConfig, &net)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Empty(t, got)
}
