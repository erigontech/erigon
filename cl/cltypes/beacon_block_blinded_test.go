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

package cltypes

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

func TestBlindedBeaconBlockJSONAttesterSlashingLimits(t *testing.T) {
	customCfg := clparams.MainnetBeaconConfig
	customCfg.MaxValidatorsPerCommittee = 2
	customCfg.MaxCommitteesPerSlot = 2
	for _, tc := range []struct {
		name    string
		cfg     *clparams.BeaconChainConfig
		version clparams.StateVersion
		count   int
		limit   int
	}{
		{name: "Deneb", cfg: &clparams.MainnetBeaconConfig, version: clparams.DenebVersion, count: attestingIndicesLimit, limit: attestingIndicesLimit},
		{name: "Electra", cfg: &clparams.MainnetBeaconConfig, version: clparams.ElectraVersion, count: attestingIndicesLimit + 1, limit: attestingIndicesLimitElectra},
		{name: "Fulu", cfg: &clparams.MainnetBeaconConfig, version: clparams.FuluVersion, count: attestingIndicesLimit + 1, limit: attestingIndicesLimitElectra},
		{name: "custom Electra", cfg: &customCfg, version: clparams.ElectraVersion, count: 4, limit: 4},
		{name: "custom Fulu", cfg: &customCfg, version: clparams.FuluVersion, count: 4, limit: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			block := NewSignedBlindedBeaconBlock(tc.cfg, tc.version)
			block.Block.Slot = 123
			slashing := NewAttesterSlashing(tc.version)
			slashing.SetVersionWithConfig(tc.version, tc.cfg)
			for i := range tc.count {
				slashing.Attestation_1.AttestingIndices.Append(uint64(i))
				slashing.Attestation_2.AttestingIndices.Append(uint64(i))
			}
			block.Block.Body.AttesterSlashings.Append(slashing)
			data, err := json.Marshal(block)
			require.NoError(t, err)

			decoded := NewSignedBlindedBeaconBlock(tc.cfg, tc.version)
			require.NoError(t, json.Unmarshal(data, decoded))
			got := decoded.Block.Body.AttesterSlashings.Get(0)
			for _, att := range []*IndexedAttestation{got.Attestation_1, got.Attestation_2} {
				require.Equal(t, tc.limit, att.AttestingIndices.Cap())
				require.Equal(t, tc.count, att.AttestingIndices.Length())
				require.Equal(t, tc.version, att.version)
			}
			wantRoot, err := block.HashSSZ()
			require.NoError(t, err)
			gotRoot, err := decoded.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, wantRoot, gotRoot)
		})
	}
}

func TestBlindedBeaconBlockJSONRejectsOversizedAttesterSlashings(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxValidatorsPerCommittee = 2
	cfg.MaxCommitteesPerSlot = 2
	for _, tc := range []struct {
		version clparams.StateVersion
		count   int
	}{
		{version: clparams.DenebVersion, count: attestingIndicesLimit + 1},
		{version: clparams.ElectraVersion, count: 5},
		{version: clparams.FuluVersion, count: 5},
	} {
		for _, field := range []string{"attestation_1", "attestation_2"} {
			t.Run(tc.version.String()+"/"+field, func(t *testing.T) {
				block := NewSignedBlindedBeaconBlock(&cfg, tc.version)
				slashing := NewAttesterSlashing(tc.version)
				att := slashing.Attestation_1
				if field == "attestation_2" {
					att = slashing.Attestation_2
				}
				for i := range tc.count {
					att.AttestingIndices.Append(uint64(i))
				}
				block.Block.Body.AttesterSlashings.Append(slashing)
				data, err := json.Marshal(block)
				require.NoError(t, err)

				decoded := NewSignedBlindedBeaconBlock(&cfg, tc.version)
				require.ErrorContains(t, json.Unmarshal(data, decoded), "attesting indices exceed limit")
			})
		}
	}
}

func TestBlindedBeaconBodyJSONRejectsIncompleteAttesterSlashings(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "missing both", body: `{"attester_slashings":[{}]}`},
		{name: "missing first", body: `{"attester_slashings":[{"attestation_2":{}}]}`},
		{name: "missing second", body: `{"attester_slashings":[{"attestation_1":{}}]}`},
		{name: "null first", body: `{"attester_slashings":[{"attestation_1":null,"attestation_2":{}}]}`},
		{name: "null second", body: `{"attester_slashings":[{"attestation_1":{},"attestation_2":null}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := NewBlindedBeaconBody(&clparams.MainnetBeaconConfig, clparams.ElectraVersion)
			var err error
			require.NotPanics(t, func() {
				err = json.Unmarshal([]byte(tc.body), body)
			})
			require.Error(t, err)
		})
	}
}

// EncodingSizeSSZ must grow by exactly the encoded delta when a field's
// content grows, for every field gated by a fork version.
func TestBlindedBeaconBodyEncodingSizeTracksEncoding(t *testing.T) {
	for _, v := range []clparams.StateVersion{clparams.DenebVersion, clparams.ElectraVersion} {
		t.Run(v.String(), func(t *testing.T) {
			body := NewBlindedBeaconBody(&clparams.MainnetBeaconConfig, v)
			require.Equal(t, v, body.Version, "constructor must honor the version argument")

			enc0, err := body.EncodeSSZ(nil)
			require.NoError(t, err)
			size0 := body.EncodingSizeSSZ()

			body.BlobKzgCommitments.Append(&KZGCommitment{})
			enc1, err := body.EncodeSSZ(nil)
			require.NoError(t, err)
			size1 := body.EncodingSizeSSZ()
			require.Equal(t, len(enc1)-len(enc0), size1-size0, "BlobKzgCommitments not reflected in EncodingSizeSSZ")

			body.ExecutionChanges.Append(&SignedBLSToExecutionChange{Message: &BLSToExecutionChange{}})
			enc2, err := body.EncodeSSZ(nil)
			require.NoError(t, err)
			size2 := body.EncodingSizeSSZ()
			require.Equal(t, len(enc2)-len(enc1), size2-size1, "ExecutionChanges over-counted in EncodingSizeSSZ")
		})
	}
}

func TestBlindedBeaconBodyJSONRejectsNullRequiredFields(t *testing.T) {
	bellatrix := []string{"eth1_data", "proposer_slashings", "attester_slashings", "attestations", "deposits", "voluntary_exits", "sync_aggregate", "execution_payload_header"}
	capella := slices.Concat(bellatrix, []string{"bls_to_execution_changes"})
	deneb := slices.Concat(capella, []string{"blob_kzg_commitments"})
	electra := slices.Concat(deneb, []string{"execution_requests"})
	for version, fields := range map[clparams.StateVersion][]string{
		clparams.BellatrixVersion: bellatrix,
		clparams.CapellaVersion:   capella,
		clparams.DenebVersion:     deneb,
		clparams.ElectraVersion:   electra,
		clparams.FuluVersion:      electra,
	} {
		for _, field := range fields {
			t.Run(version.String()+"/"+field, func(t *testing.T) {
				body := NewBlindedBeaconBody(&clparams.MainnetBeaconConfig, version)
				err := json.Unmarshal([]byte(`{"`+field+`":null}`), body)
				require.ErrorContains(t, err, "beacon body contains null")
			})
		}
	}
}

func TestBlindedBeaconBodyJSONAcceptsOmittedFields(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.BellatrixVersion, clparams.CapellaVersion, clparams.DenebVersion, clparams.ElectraVersion, clparams.FuluVersion} {
		t.Run(version.String(), func(t *testing.T) {
			body := NewBlindedBeaconBody(&clparams.MainnetBeaconConfig, version)
			require.NoError(t, json.Unmarshal([]byte(`{}`), body))
			_, err := body.HashSSZ()
			require.NoError(t, err)
		})
	}
}

func TestBlindedBeaconBodyJSONRejectsIncompleteOperations(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.DenebVersion, clparams.FuluVersion} {
		for _, tc := range incompleteOperationsJSON(version) {
			t.Run(version.String()+"/"+tc.input, func(t *testing.T) {
				body := NewBlindedBeaconBody(&clparams.MainnetBeaconConfig, version)
				require.ErrorContains(t, json.Unmarshal([]byte(tc.input), body), tc.wantErr)
			})
		}
	}
}

func TestBlindedBeaconBodyKzgCommitmentMerkleProofMatchesFullBody(t *testing.T) {
	const commitments = 3
	cfg := &clparams.MainnetBeaconConfig
	for _, version := range []clparams.StateVersion{clparams.DenebVersion, clparams.ElectraVersion, clparams.FuluVersion} {
		t.Run(version.String(), func(t *testing.T) {
			body := NewBeaconBlock(cfg, version).Body
			body.ExecutionPayload.BlockHash = common.Hash{1}
			body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{{1, 2, 3}, {4}})
			body.ExecutionPayload.Withdrawals = solid.NewStaticListSSZ[*Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
			body.ExecutionPayload.Withdrawals.Append(&Withdrawal{Index: 7, Amount: 9})
			for i := range commitments {
				body.BlobKzgCommitments.Append(&KZGCommitment{byte(i + 1)})
			}
			_, err := body.HashSSZ()
			require.NoError(t, err)
			blinded, err := body.Blinded()
			require.NoError(t, err)

			for i := range commitments {
				want, err := body.KzgCommitmentMerkleProof(i)
				require.NoError(t, err)
				got, err := blinded.KzgCommitmentMerkleProof(i)
				require.NoError(t, err)
				require.Len(t, got, CommitmentBranchSize)
				require.Equal(t, want, got, "commitment %d", i)
			}
			_, err = blinded.KzgCommitmentMerkleProof(commitments)
			require.Error(t, err)
		})
	}
}

func blindedBodyWithAttestation(t *testing.T, cfg *clparams.BeaconChainConfig, version clparams.StateVersion) *BlindedBeaconBody {
	t.Helper()
	body := NewBlindedBeaconBody(cfg, version)
	attestation := &solid.Attestation{
		AggregationBits: solid.BitlistFromBytes([]byte{0b00000101}, int(cfg.MaxValidatorsPerCommittee)),
		Data:            &solid.AttestationData{Slot: 1, CommitteeIndex: 1},
	}
	if version.AfterOrEqual(clparams.ElectraVersion) {
		attestation.AggregationBits = solid.BitlistFromBytes([]byte{0b00000101}, int(cfg.MaxCommitteesPerSlot*cfg.MaxValidatorsPerCommittee))
		attestation.Data.CommitteeIndex = 0
		attestation.CommitteeBits = solid.NewBitVector(int(cfg.MaxCommitteesPerSlot))
		require.NoError(t, attestation.CommitteeBits.SetBitAt(1, true))
	}
	attestation.Signature[0] = 1
	body.Attestations.Append(attestation)
	return body
}

func TestBlindedBeaconBodySetVersionRejectsAttestationsAcrossElectra(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for _, tc := range []struct{ from, to clparams.StateVersion }{
		{clparams.DenebVersion, clparams.ElectraVersion},
		{clparams.ElectraVersion, clparams.DenebVersion},
		{clparams.CapellaVersion, clparams.FuluVersion},
	} {
		t.Run(tc.from.String()+"_to_"+tc.to.String(), func(t *testing.T) {
			body := blindedBodyWithAttestation(t, cfg, tc.from)
			encoded := requireEncodedSSZ(t, body)
			root := requireSSZRoot(t, body)

			require.ErrorIs(t, (&BlindedBeaconBlock{Body: body}).SetVersion(tc.to), errAttestationsAcrossElectra)
			data, err := json.Marshal(body)
			require.NoError(t, err)
			require.Equal(t, tc.from.AfterOrEqual(clparams.ElectraVersion), strings.Contains(string(data), `"committee_bits"`))
			require.Equal(t, tc.from, body.Version)
			require.Equal(t, encoded, requireEncodedSSZ(t, body))
			require.Equal(t, root, requireSSZRoot(t, body))
			decoded := NewBlindedBeaconBody(cfg, tc.from)
			require.NoError(t, decoded.DecodeSSZ(encoded, int(tc.from)))
			require.Equal(t, root, requireSSZRoot(t, decoded))
		})
	}
}

func TestBlindedBeaconBodySetVersionKeepsAttestationLayout(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for _, tc := range []struct {
		from, to        clparams.StateVersion
		attestation     bool
		nilAttestations bool
	}{
		{clparams.DenebVersion, clparams.DenebVersion, true, false},
		{clparams.ElectraVersion, clparams.ElectraVersion, true, false},
		{clparams.CapellaVersion, clparams.DenebVersion, true, false},
		{clparams.ElectraVersion, clparams.FuluVersion, true, false},
		{clparams.DenebVersion, clparams.ElectraVersion, false, false},
		{clparams.ElectraVersion, clparams.DenebVersion, false, false},
		{clparams.DenebVersion, clparams.ElectraVersion, false, true},
	} {
		name := tc.from.String() + "_to_" + tc.to.String()
		if tc.nilAttestations {
			name += "_nil_attestations"
		}
		t.Run(name, func(t *testing.T) {
			body := NewBlindedBeaconBody(cfg, tc.from)
			var attestations []byte
			if tc.attestation {
				body = blindedBodyWithAttestation(t, cfg, tc.from)
				attestations = requireEncodedSSZ(t, body.Attestations)
			}
			if tc.nilAttestations {
				body.Attestations = nil
			}
			require.NoError(t, body.SetVersion(tc.to))
			require.Equal(t, tc.to, body.Version)
			if tc.attestation {
				require.Equal(t, attestations, requireEncodedSSZ(t, body.Attestations))
			}

			encoded := requireEncodedSSZ(t, body)
			decoded := NewBlindedBeaconBody(cfg, tc.to)
			require.NoError(t, decoded.DecodeSSZ(encoded, int(tc.to)))
			require.Equal(t, requireSSZRoot(t, decoded), requireSSZRoot(t, body))
			require.Equal(t, encoded, requireEncodedSSZ(t, decoded))

			data, err := json.Marshal(body)
			require.NoError(t, err)
			require.Equal(t, tc.attestation && tc.to.AfterOrEqual(clparams.ElectraVersion), strings.Contains(string(data), `"committee_bits"`))
			if !tc.attestation {
				require.Equal(t, requireSSZRoot(t, NewBlindedBeaconBody(cfg, tc.to)), requireSSZRoot(t, body))
			}
		})
	}
}

func TestBlindedBeaconBodySetVersionRejectsAttesterSlashingsOverTargetLimits(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for _, tc := range []struct {
		name      string
		from, to  clparams.StateVersion
		slashings int
		indices   int
		second    int
	}{
		{"too_many_slashings", clparams.DenebVersion, clparams.ElectraVersion, int(cfg.MaxAttesterSlashingsElectra) + 1, 1, 0},
		{"too_many_attesting_indices", clparams.ElectraVersion, clparams.DenebVersion, 1, int(cfg.MaxValidatorsPerCommittee) + 1, 0},
		{"too_many_attesting_indices_in_second", clparams.ElectraVersion, clparams.DenebVersion, 1, 1, int(cfg.MaxValidatorsPerCommittee)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := NewBlindedBeaconBody(cfg, tc.from)
			for range tc.slashings {
				slashing := configuredSlashing(tc.from, cfg, tc.indices)
				for i := range tc.second {
					slashing.Attestation_2.AttestingIndices.Append(uint64(tc.indices + i))
				}
				body.AttesterSlashings.Append(slashing)
			}
			encoded := requireEncodedSSZ(t, body)
			root := requireSSZRoot(t, body)

			require.ErrorIs(t, body.SetVersion(tc.to), errAttesterSlashingsOverLimit)
			require.Equal(t, tc.from, body.Version)
			require.Equal(t, encoded, requireEncodedSSZ(t, body))
			require.Equal(t, root, requireSSZRoot(t, body))
		})
	}
}

func TestBlindedBeaconBodySetVersionAcceptsAttesterSlashingsAtTargetLimits(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for _, tc := range []struct {
		name      string
		from, to  clparams.StateVersion
		slashings int
		indices   int
	}{
		{"max_slashings", clparams.DenebVersion, clparams.ElectraVersion, int(cfg.MaxAttesterSlashingsElectra), 1},
		{"max_attesting_indices", clparams.ElectraVersion, clparams.DenebVersion, 1, int(cfg.MaxValidatorsPerCommittee)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := NewBlindedBeaconBody(cfg, tc.from)
			for range tc.slashings {
				body.AttesterSlashings.Append(configuredSlashing(tc.from, cfg, tc.indices))
			}

			require.NoError(t, body.SetVersion(tc.to))
			decoded := NewBlindedBeaconBody(cfg, tc.to)
			require.NoError(t, decoded.DecodeSSZ(requireEncodedSSZ(t, body), int(tc.to)))
			require.Equal(t, tc.slashings, decoded.AttesterSlashings.Len())
		})
	}
}
