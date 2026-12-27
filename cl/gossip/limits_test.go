package gossip_test

import (
	"encoding/binary"
	"testing"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/assert"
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
	mainnet.IzarForkEpoch = 0
	minimal := mainnet
	clparams.ApplyMinimalPreset(&minimal)

	// MAX_*_SIZE_PQ values of the mainnet and minimal presets
	require.Equal(t, uint64(199100), gossip.MaxUncompressedSize(gossip.TopicNameExecutionPayloadBid, &mainnet, &net))
	require.Equal(t, uint64(199100), gossip.MaxUncompressedSize(gossip.TopicNameExecutionPayloadBid, &minimal, &net))

	header := &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}}
	require.NoError(t, header.DecodeSSZ(make([]byte, 112+clparams.XMSSSignatureSize), int(clparams.IzarVersion)))
	proposerSlashing := &cltypes.ProposerSlashing{Header1: header, Header2: header}
	require.Equal(t, uint64(proposerSlashing.EncodingSizeSSZ()), gossip.MaxUncompressedSize(gossip.TopicNameProposerSlashing, &mainnet, &net))

	attestation := &solid.SingleAttestation{}
	require.NoError(t, attestation.DecodeSSZ(make([]byte, 16+128+clparams.XMSSSignatureSize), int(clparams.IzarVersion)))
	require.Equal(t, uint64(attestation.EncodingSizeSSZ()), gossip.MaxUncompressedSize(gossip.TopicNameBeaconAttestation(3), &mainnet, &net))

	require.Equal(t, net.GossipMaxSize, gossip.MaxUncompressedSize(gossip.TopicNameAttesterSlashing, &mainnet, &net))
	require.Equal(t, net.GossipMaxSize, gossip.MaxUncompressedSize(gossip.TopicNameAttesterSlashing, &minimal, &net))
}

func TestMaxUncompressedSizePQSignedMessages(t *testing.T) {
	net := clparams.NetworkConfigs[chainspec.MainnetChainID]
	mainnet := clparams.MainnetBeaconConfig
	mainnet.IzarForkEpoch = 0
	minimal := mainnet
	clparams.ApplyMinimalPreset(&minimal)

	for _, version := range []clparams.StateVersion{clparams.GloasVersion, clparams.HezeVersion, clparams.IzarVersion} {
		attestation := &cltypes.PayloadAttestationMessage{Data: &cltypes.PayloadAttestationData{}, XMSSSignature: make([]byte, clparams.XMSSSignatureSize)}
		attestation.SetVersion(version)
		preferences := &cltypes.SignedProposerPreferences{Message: &cltypes.ProposerPreferences{}, XMSSSignature: make([]byte, clparams.XMSSSignatureSize)}
		preferences.SetVersion(version)

		for topic, message := range map[string]interface{ EncodeSSZ([]byte) ([]byte, error) }{
			gossip.TopicNamePayloadAttestation:  attestation,
			gossip.TopicNameProposerPreferences: preferences,
		} {
			encoded, err := message.EncodeSSZ(nil)
			require.NoError(t, err)
			for _, cfg := range []*clparams.BeaconChainConfig{&mainnet, &minimal} {
				if version == clparams.IzarVersion {
					assert.Equal(t, uint64(len(encoded)), gossip.MaxUncompressedSize(topic, cfg, &net), topic)
				} else {
					assert.Less(t, uint64(len(encoded)), gossip.MaxUncompressedSize(topic, cfg, &net), topic)
				}
			}
		}
	}
}

func TestMaxUncompressedSizePQDataColumnSidecar(t *testing.T) {
	net := clparams.NetworkConfigs[chainspec.MainnetChainID]
	encodedSize := func(sidecar *cltypes.DataColumnSidecar, blobs uint64) uint64 {
		for range blobs {
			sidecar.Column.Append(&cltypes.Cell{})
			sidecar.KzgProofs.Append(&cltypes.KZGProof{})
			if sidecar.KzgCommitments != nil {
				sidecar.KzgCommitments.Append(&cltypes.KZGCommitment{})
			}
		}
		encoded, err := sidecar.EncodeSSZ(nil)
		require.NoError(t, err)
		return uint64(len(encoded))
	}
	fuluSidecar := func() *cltypes.DataColumnSidecar {
		return &cltypes.DataColumnSidecar{
			Column:                       solid.NewStaticListSSZ[*cltypes.Cell](cltypes.MaxBlobsCommittmentsPerBlock, cltypes.BytesPerCell),
			KzgProofs:                    solid.NewStaticListSSZ[*cltypes.KZGProof](cltypes.MaxBlobsCommittmentsPerBlock, 48),
			KzgCommitments:               solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48),
			SignedBlockHeader:            &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}},
			KzgCommitmentsInclusionProof: solid.NewHashVector(cltypes.KzgCommitmentsInclusionProofDepth),
		}
	}

	mainnet := clparams.MainnetBeaconConfig
	minimal := mainnet
	clparams.ApplyMinimalPreset(&minimal)
	peakInTheMiddle := mainnet
	peakInTheMiddle.BlobSchedule = []clparams.BlobParameters{{Epoch: 1, MaxBlobsPerBlock: 30}, {Epoch: 2, MaxBlobsPerBlock: 12}}
	noSchedule := mainnet
	noSchedule.BlobSchedule = nil

	for _, test := range []struct {
		cfg   clparams.BeaconChainConfig
		blobs uint64
	}{{mainnet, 21}, {minimal, 21}, {peakInTheMiddle, 30}, {noSchedule, 9}} {
		topic := gossip.TopicNameDataColumnSidecar(127)
		gloas := encodedSize(cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion), test.blobs)

		fromGloas := test.cfg
		fromGloas.FuluForkEpoch, fromGloas.GloasForkEpoch, fromGloas.HezeForkEpoch, fromGloas.IzarForkEpoch = 0, 0, 0, 0
		require.Equal(t, gloas, gossip.MaxUncompressedSize(topic, &fromGloas, &net), test.blobs)

		fromFulu := test.cfg
		fromFulu.FuluForkEpoch, fromFulu.GloasForkEpoch, fromFulu.HezeForkEpoch, fromFulu.IzarForkEpoch = 0, 1, 2, 3
		bound := gossip.MaxUncompressedSize(topic, &fromFulu, &net)
		require.Equal(t, encodedSize(fuluSidecar(), test.blobs), bound, test.blobs)
		require.Less(t, gloas, bound, test.blobs)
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
