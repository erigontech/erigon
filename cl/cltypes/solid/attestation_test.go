package solid

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
)

func TestAttestationDataJSONRequiredFields(t *testing.T) {
	want := AttestationData{
		Slot: 32, CommitteeIndex: 0, BeaconBlockRoot: common.Hash{1},
		Source: Checkpoint{Epoch: 0, Root: common.Hash{2}},
		Target: Checkpoint{Epoch: 1, Root: common.Hash{3}},
	}
	complete, err := json.Marshal(want)
	require.NoError(t, err)
	var got AttestationData
	require.NoError(t, json.Unmarshal(complete, &got))
	require.Equal(t, want, got)

	before := AttestationData{
		Slot: 64, CommitteeIndex: 4, BeaconBlockRoot: common.Hash{5},
		Source: Checkpoint{Epoch: 1, Root: common.Hash{6}},
		Target: Checkpoint{Epoch: 2, Root: common.Hash{7}},
	}
	for _, path := range []string{"slot", "index", "beacon_block_root", "source", "target", "source.epoch", "source.root", "target.epoch", "target.root"} {
		t.Run(path, func(t *testing.T) {
			var body map[string]any
			require.NoError(t, json.Unmarshal(complete, &body))
			object := body
			field, nested, ok := strings.Cut(path, ".")
			if ok {
				object = body[field].(map[string]any)
				field = nested
			}
			check := func() {
				t.Helper()
				input, err := json.Marshal(body)
				require.NoError(t, err)
				got := before
				require.Error(t, json.Unmarshal(input, &got))
				require.Equal(t, before, got)
			}
			delete(object, field)
			check()
			object[field] = nil
			check()
		})
	}
}

func TestAttestationJSONAcceptsEmptyAggregationBits(t *testing.T) {
	data, err := json.Marshal(AttestationData{})
	require.NoError(t, err)
	for _, input := range []string{
		`{"aggregation_bits":"0x01","data":` + string(data) + `}`,
		`{"aggregation_bits":"0x01","data":` + string(data) + `,"committee_bits":"0x0100000000000000"}`,
	} {
		t.Run(input, func(t *testing.T) {
			attestation := new(Attestation)
			require.NoError(t, attestation.UnmarshalJSON([]byte(input)))
			require.Zero(t, attestation.AggregationBits.Bits())
		})
	}
}

func TestAttestationJSONWithoutCommitteeBitsKeepsCommitteeBits(t *testing.T) {
	committeeBits := NewBitVector(64)
	attestation := &Attestation{CommitteeBits: committeeBits}
	data, err := json.Marshal(AttestationData{})
	require.NoError(t, err)
	require.NoError(t, attestation.UnmarshalJSON([]byte(`{"aggregation_bits":"0x01","data":`+string(data)+`}`)))
	require.Same(t, committeeBits, attestation.CommitteeBits)
}

// TestSingleAttestationToAttestationRejectsOutOfRangeCommitteeIndex pins that
// a CommitteeIndex at or beyond maxCommittees is rejected instead of silently
// producing an Attestation with an empty CommitteeBits.
func TestSingleAttestationToAttestationRejectsOutOfRangeCommitteeIndex(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxCommitteesPerSlot = 4
	single := &SingleAttestation{
		CommitteeIndex: 4, // == maxCommittees, out of range for a 4-bit vector
		AttesterIndex:  0,
		Data:           &AttestationData{},
	}

	_, err := single.ToAttestation(0, 8, int(cfg.MaxCommitteesPerSlot), &cfg)
	require.Error(t, err)
}

// TestSingleAttestationToAttestationRejectsOutOfRangeMemberIndex pins that a
// member index beyond the committee is rejected instead of panicking on the
// aggregation-bits write. The dev validator feeds both values straight from a
// beacon-API duties response.
func TestSingleAttestationToAttestationRejectsOutOfRangeMemberIndex(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxCommitteesPerSlot = 4
	single := &SingleAttestation{
		CommitteeIndex: 2,
		AttesterIndex:  0,
		Data:           &AttestationData{},
	}

	for _, memberIndex := range []int{-1, 8, 64} {
		_, err := single.ToAttestation(memberIndex, 8, int(cfg.MaxCommitteesPerSlot), &cfg)
		require.Error(t, err, "member index %d", memberIndex)
	}
}

func TestSingleAttestationToAttestationSetsCommitteeBit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxCommitteesPerSlot = 4
	single := &SingleAttestation{
		CommitteeIndex: 2,
		AttesterIndex:  0,
		Data:           &AttestationData{},
	}

	att, err := single.ToAttestation(0, 8, int(cfg.MaxCommitteesPerSlot), &cfg)
	require.NoError(t, err)
	require.True(t, att.CommitteeBits.GetBitAt(2))
}
