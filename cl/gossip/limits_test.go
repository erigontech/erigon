package gossip_test

import (
	"encoding/binary"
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
	require.Equal(t, "beacon_block", gossip.ExtractTopicName("/eth2/6c7a2141/beacon_block/ssz_snappy"))
	require.Equal(t, "", gossip.ExtractTopicName("/eth2/6c7a2141/beacon_block"))
	require.Equal(t, "", gossip.ExtractTopicName(""))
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

func TestMaxUncompressedSizePQ(t *testing.T) {
	net := clparams.NetworkConfigs[chainspec.MainnetChainID]
	mainnet := clparams.MainnetBeaconConfig
	mainnet.PQForkEpoch = 0
	minimal := mainnet
	clparams.ApplyMinimalPreset(&minimal)

	// MAX_*_SIZE_PQ values of the mainnet and minimal presets
	require.Equal(t, uint64(1055231), gossip.MaxUncompressedSize(gossip.TopicNameBeaconAggregateAndProof, &mainnet, &net))
	require.Equal(t, uint64(2621720), gossip.MaxUncompressedSize(gossip.TopicNameAttesterSlashing, &mainnet, &net))
	require.Equal(t, uint64(199240), gossip.MaxUncompressedSize(gossip.TopicNameExecutionPayloadBid, &mainnet, &net))
	require.Equal(t, uint64(1052158), gossip.MaxUncompressedSize(gossip.TopicNameBeaconAggregateAndProof, &minimal, &net))
	require.Equal(t, uint64(2228504), gossip.MaxUncompressedSize(gossip.TopicNameAttesterSlashing, &minimal, &net))
	require.Equal(t, uint64(199240), gossip.MaxUncompressedSize(gossip.TopicNameExecutionPayloadBid, &minimal, &net))

	header := &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}}
	require.NoError(t, header.DecodeSSZ(make([]byte, 112+clparams.XMSSSignatureSize), int(clparams.PQVersion)))
	proposerSlashing := &cltypes.ProposerSlashing{Header1: header, Header2: header}
	require.Equal(t, uint64(proposerSlashing.EncodingSizeSSZ()), gossip.MaxUncompressedSize(gossip.TopicNameProposerSlashing, &mainnet, &net))

	attestation := &solid.SingleAttestation{}
	require.NoError(t, attestation.DecodeSSZ(make([]byte, 16+128+clparams.XMSSSignatureSize), int(clparams.PQVersion)))
	require.Equal(t, uint64(attestation.EncodingSizeSSZ()), gossip.MaxUncompressedSize(gossip.TopicNameBeaconAttestation(3), &mainnet, &net))
}

func TestIsTopicRemoved(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	removedAtPQ := []string{
		gossip.TopicNameVoluntaryExit,
		gossip.TopicNameBlsToExecutionChange,
		gossip.TopicNameSyncCommitteeContributionAndProof,
		gossip.TopicNameLightClientFinalityUpdate,
		gossip.TopicNameLightClientOptimisticUpdate,
		gossip.TopicNameSyncCommittee(0),
		gossip.TopicNameBeaconAttestation(16),
		gossip.TopicNameBeaconAttestation(63),
	}
	kept := []string{
		gossip.TopicNameBeaconBlock,
		gossip.TopicNameBeaconAggregateAndProof,
		gossip.TopicNameProposerSlashing,
		gossip.TopicNameAttesterSlashing,
		gossip.TopicNameExecutionPayload,
		gossip.TopicNameExecutionPayloadBid,
		gossip.TopicNamePayloadAttestation,
		gossip.TopicNameProposerPreferences,
		gossip.TopicNameDataColumnSidecar(5),
		gossip.TopicNameBeaconAttestation(0),
		gossip.TopicNameBeaconAttestation(15),
	}
	for _, name := range removedAtPQ {
		require.True(t, gossip.IsTopicRemoved(name, clparams.PQVersion, cfg), name)
		require.False(t, gossip.IsTopicRemoved(name, clparams.GloasVersion, cfg), name)
	}
	for _, name := range kept {
		require.False(t, gossip.IsTopicRemoved(name, clparams.PQVersion, cfg), name)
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
