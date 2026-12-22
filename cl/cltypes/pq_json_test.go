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
	"encoding/binary"
	"encoding/json"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// The expected JSON shapes are those of the beacon API of Prysm on a PQ network.

var pqExecutionRequestsJSONKeys = []string{
	"deposits", "withdrawals", "consolidations", "builder_deposits", "builder_exits",
	"validator_pq_registrations", "builder_pq_registrations", "validator_preregistrations", "builder_preregistrations", "voluntary_exits",
}

func toJSONMap(t *testing.T, v any) map[string]any {
	t.Helper()
	enc, err := json.Marshal(v)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(enc, &out))
	return out
}

func requireJSONKeys(t *testing.T, obj any, keys ...string) {
	t.Helper()
	m, ok := obj.(map[string]any)
	require.True(t, ok, "not a JSON object: %v", obj)
	require.ElementsMatch(t, keys, slices.Collect(maps.Keys(m)))
}

func TestSignedBeaconBlockPQJSON(t *testing.T) {
	block := newPQTestBlock(t)
	got := toJSONMap(t, block)
	requireJSONKeys(t, got, "message", "signature")
	require.Equal(t, hexutil.Encode(block.XMSSSignature), got["signature"])

	body := got["message"].(map[string]any)["body"].(map[string]any)
	requireJSONKeys(t, body, "randao_reveal", "graffiti", "proposer_slashings", "attester_slashings", "attestations",
		"signed_execution_payload_bid", "parent_execution_requests", "proof")
	reveal := body["randao_reveal"].([]any)
	require.Len(t, reveal, clparams.VRFProofSize/clparams.VRFProofChunkSize)
	for i, chunk := range reveal {
		require.Equal(t, hexutil.Encode(block.Block.Body.VRFProof[i*clparams.VRFProofChunkSize:(i+1)*clparams.VRFProofChunkSize]), chunk)
	}
	require.Equal(t, hexutil.Encode(block.Block.Body.Proof.Bytes()), body["proof"])
	requireJSONKeys(t, body["attestations"].([]any)[0], "aggregation_bits", "data", "committee_bits")
	bid := body["signed_execution_payload_bid"].(map[string]any)
	require.Equal(t, hexutil.Encode(block.Block.Body.SignedExecutionPayloadBid.XMSSSignature), bid["signature"])
	requireJSONKeys(t, body["parent_execution_requests"], pqExecutionRequestsJSONKeys...)
}

func TestSignedBeaconBlockPQJSONRoundTrip(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	block := newPQTestBlock(t)
	want, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	enc, err := json.Marshal(block)
	require.NoError(t, err)

	decoded := NewSignedBeaconBlock(cfg, clparams.IzarVersion)
	require.NoError(t, json.Unmarshal(enc, decoded))
	got, err := decoded.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, want, got)

	body := toJSONMap(t, block.Block.Body)
	body["voluntary_exits"] = []any{}
	enc, err = json.Marshal(body)
	require.NoError(t, err)
	require.ErrorContains(t, json.Unmarshal(enc, NewBeaconBody(cfg, clparams.IzarVersion)), "removed field voluntary_exits")
}

func TestVRFProofJSON(t *testing.T) {
	var proof VRFProof
	chunk := hexutil.Encode(make([]byte, clparams.VRFProofChunkSize))
	chunks := slices.Repeat([]string{chunk}, clparams.VRFProofSize/clparams.VRFProofChunkSize)
	enc, err := json.Marshal(chunks[1:])
	require.NoError(t, err)
	require.ErrorContains(t, json.Unmarshal(enc, &proof), "chunks")
	chunks[0] = "0x00"
	enc, err = json.Marshal(chunks)
	require.NoError(t, err)
	require.ErrorContains(t, json.Unmarshal(enc, &proof), "chunk 0 has 1 bytes")
}

func TestSignedExecutionPayloadEnvelopePQJSON(t *testing.T) {
	env := NewSignedExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig, clparams.IzarVersion)
	env.XMSSSignature = pqFill(clparams.XMSSSignatureSize, 5)
	got := toJSONMap(t, env)
	require.Len(t, env.XMSSSignature, clparams.XMSSSignatureSize)
	require.Equal(t, hexutil.Encode(env.XMSSSignature), got["signature"])
	requireJSONKeys(t, got["message"].(map[string]any)["execution_requests"], pqExecutionRequestsJSONKeys...)
}

// PQ envelope JSON decodes to the same envelope, with the XMSS signature and the PQ request lists.
func TestSignedExecutionPayloadEnvelopePQJSONRoundTrip(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	env := NewSignedExecutionPayloadEnvelope(cfg, clparams.IzarVersion)
	env.XMSSSignature = pqFill(clparams.XMSSSignatureSize, 5)
	requests := env.Message.ExecutionRequests
	requests.ValidatorPreregistrations.Append(&solid.ValidatorPreregistrationRequest{PubKey: common.Bytes40{1}, VrfRoot: common.Bytes40{2}})
	requests.BuilderPreregistrations.Append(&solid.BuilderPreregistrationRequest{PubKey: common.Bytes40{3}})
	requests.VoluntaryExits.Append(&solid.VoluntaryExitRequest{PubKey: common.Bytes40{4}})
	want, err := env.EncodeSSZ(nil)
	require.NoError(t, err)
	enc, err := json.Marshal(env)
	require.NoError(t, err)

	decoded := NewSignedExecutionPayloadEnvelope(cfg, clparams.IzarVersion)
	require.NoError(t, json.Unmarshal(enc, decoded))
	got, err := decoded.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, want, got)

	require.Error(t, json.Unmarshal(enc, NewSignedExecutionPayloadEnvelope(cfg, clparams.GloasVersion)))
}

func TestBlockContentsPQJSON(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	block := newPQTestBlock(t)
	env := NewSignedExecutionPayloadEnvelope(cfg, clparams.IzarVersion)
	contents := NewGloasBlockContents(cfg, 0)
	contents.Block, contents.ExecutionPayloadEnvelope = block.Block, env.Message

	got := toJSONMap(t, contents)
	requireJSONKeys(t, got, "block", "execution_payload_envelope", "kzg_proofs", "blobs")
	requireJSONKeys(t, got["block"], "slot", "proposer_index", "parent_root", "state_root", "body")
	envelope := got["execution_payload_envelope"]
	requireJSONKeys(t, envelope, "payload", "execution_requests", "builder_index", "beacon_block_root", "parent_beacon_block_root")
	requireJSONKeys(t, envelope.(map[string]any)["execution_requests"], pqExecutionRequestsJSONKeys...)
}

func TestPQSignedMessagesJSON(t *testing.T) {
	xmss := hexutil.Encode(pqFill(clparams.XMSSSignatureSize, 0x90))

	header := &SignedBeaconBlockHeader{}
	require.NoError(t, header.DecodeSSZ(pqSignedHeaderSSZ(0xD0), int(clparams.IzarVersion)))
	require.Equal(t, xmss, toJSONMap(t, header)["signature"])

	slashing := &ProposerSlashing{}
	require.NoError(t, slashing.DecodeSSZ(append(pqSignedHeaderSSZ(0xD0), pqSignedHeaderSSZ(0xE0)...), int(clparams.IzarVersion)))
	got := toJSONMap(t, slashing)
	require.Equal(t, xmss, got["signed_header_1"].(map[string]any)["signature"])
	require.Equal(t, xmss, got["signed_header_2"].(map[string]any)["signature"])

	enc := binary.LittleEndian.AppendUint32(nil, 4+clparams.XMSSSignatureSize)
	enc = append(append(enc, pqFill(clparams.XMSSSignatureSize, 0x90)...), pqAggregateAndProofSSZ()...)
	aggregate := &SignedAggregateAndProof{}
	require.NoError(t, aggregate.DecodeSSZ(enc, int(clparams.IzarVersion)))
	got = toJSONMap(t, aggregate)
	require.Equal(t, xmss, got["signature"])
	message := got["message"].(map[string]any)
	requireJSONKeys(t, message, "aggregator_index", "aggregate", "proof")
	requireJSONKeys(t, message["aggregate"], "aggregation_bits", "data", "committee_bits")
	aggregateJSON, err := json.Marshal(aggregate)
	require.NoError(t, err)
	decodedAggregate := &SignedAggregateAndProof{}
	decodedAggregate.SetVersion(clparams.IzarVersion)
	require.NoError(t, json.Unmarshal(aggregateJSON, decodedAggregate))
	reencoded, err := decodedAggregate.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, reencoded)

	enc = binary.LittleEndian.AppendUint64(nil, 42)
	enc = binary.LittleEndian.AppendUint64(append(enc, pqFill(32, 0xA0)...), 11)
	enc = append(append(enc, 1, 0), pqFill(clparams.XMSSSignatureSize, 0x90)...)
	payloadAttestation := &PayloadAttestationMessage{}
	require.NoError(t, payloadAttestation.DecodeSSZ(enc, int(clparams.IzarVersion)))
	require.Equal(t, xmss, toJSONMap(t, payloadAttestation)["signature"])

	enc = binary.LittleEndian.AppendUint64(pqFill(32, 0xB0), 100)
	enc = binary.LittleEndian.AppendUint64(enc, 7)
	enc = binary.LittleEndian.AppendUint64(append(enc, pqFill(20, 0xC0)...), 60_000_000)
	enc = append(enc, pqFill(clparams.XMSSSignatureSize, 0x90)...)
	preferences := &SignedProposerPreferences{}
	require.NoError(t, preferences.DecodeSSZ(enc, int(clparams.IzarVersion)))
	require.Equal(t, xmss, toJSONMap(t, preferences)["signature"])
}

func TestAttesterSlashingPQJSON(t *testing.T) {
	s := &AttesterSlashing{}
	require.NoError(t, s.DecodeSSZStrict(hexutil.MustDecode(pqAttesterSlashingSSZ), int(clparams.IzarVersion)))
	got := toJSONMap(t, s)
	for _, key := range []string{"attestation_1", "attestation_2"} {
		requireJSONKeys(t, got[key], "attesting_indices", "data", "proof")
	}
	require.Equal(t, hexutil.Encode(s.Attestation_1.Proof.Bytes()), got["attestation_1"].(map[string]any)["proof"])
}
