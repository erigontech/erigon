// Copyright 2022 The Erigon Authors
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

package communication

import (
	"math"

	"github.com/golang/snappy"
)

const MaximumRequestClientUpdates = 128

const (
	ProtocolPrefix   = "/eth2/beacon_chain/req"
	EncodingProtocol = "/ssz_snappy"
)

// request and response versions
const (
	Schema1 = "/1"
	Schema2 = "/2"
	Schema3 = "/3"
	Schema4 = "/4"
)

// Request and Response topics
const (
	MetadataTopic                    = "/metadata"
	PingTopic                        = "/ping"
	StatusTopic                      = "/status"
	GoodbyeTopic                     = "/goodbye"
	BeaconBlocksByRangeTopic         = "/beacon_blocks_by_range"
	BeaconBlocksByRootTopic          = "/beacon_blocks_by_root"
	BeaconBlocksByHeadTopic          = "/beacon_blocks_by_head"
	BlobSidecarByRootTopic           = "/blob_sidecars_by_root"
	BlobSidecarByRangeTopic          = "/blob_sidecars_by_range"
	LightClientOptimisticUpdateTopic = "/light_client_optimistic_update"
	LightClientFinalityUpdateTopic   = "/light_client_finality_update"
	LightClientBootstrapTopic        = "/light_client_bootstrap"
	LightClientUpdatesByRangeTopic   = "/light_client_updates_by_range"
)

const (
	DataColumnSidecarsByRangeTopic = "/data_column_sidecars_by_range"
	DataColumnSidecarsByRootTopic  = "/data_column_sidecars_by_root"
)

const (
	ExecutionPayloadEnvelopesByRangeTopic = "/execution_payload_envelopes_by_range"
	ExecutionPayloadEnvelopesByRootTopic  = "/execution_payload_envelopes_by_root"
)

// Request and Response protocol ids
var (
	PingProtocolV1    = ProtocolPrefix + PingTopic + Schema1 + EncodingProtocol
	GoodbyeProtocolV1 = ProtocolPrefix + GoodbyeTopic + Schema1 + EncodingProtocol

	MetadataProtocolV1 = ProtocolPrefix + MetadataTopic + Schema1 + EncodingProtocol
	MetadataProtocolV2 = ProtocolPrefix + MetadataTopic + Schema2 + EncodingProtocol
	MetadataProtocolV3 = ProtocolPrefix + MetadataTopic + Schema3 + EncodingProtocol
	MetadataProtocolV4 = ProtocolPrefix + MetadataTopic + Schema4 + EncodingProtocol

	StatusProtocolV1 = ProtocolPrefix + StatusTopic + Schema1 + EncodingProtocol
	StatusProtocolV2 = ProtocolPrefix + StatusTopic + Schema2 + EncodingProtocol

	BeaconBlocksByRangeProtocolV1 = ProtocolPrefix + BeaconBlocksByRangeTopic + Schema1 + EncodingProtocol
	BeaconBlocksByRangeProtocolV2 = ProtocolPrefix + BeaconBlocksByRangeTopic + Schema2 + EncodingProtocol

	BeaconBlocksByRootProtocolV1 = ProtocolPrefix + BeaconBlocksByRootTopic + Schema1 + EncodingProtocol
	BeaconBlocksByRootProtocolV2 = ProtocolPrefix + BeaconBlocksByRootTopic + Schema2 + EncodingProtocol

	BeaconBlocksByHeadProtocolV1 = ProtocolPrefix + BeaconBlocksByHeadTopic + Schema1 + EncodingProtocol

	BlobSidecarByRootProtocolV1  = ProtocolPrefix + BlobSidecarByRootTopic + Schema1 + EncodingProtocol
	BlobSidecarByRangeProtocolV1 = ProtocolPrefix + BlobSidecarByRangeTopic + Schema1 + EncodingProtocol

	DataColumnSidecarsByRootProtocolV1  = ProtocolPrefix + DataColumnSidecarsByRootTopic + Schema1 + EncodingProtocol
	DataColumnSidecarsByRangeProtocolV1 = ProtocolPrefix + DataColumnSidecarsByRangeTopic + Schema1 + EncodingProtocol

	ExecutionPayloadEnvelopesByRangeProtocolV1 = ProtocolPrefix + ExecutionPayloadEnvelopesByRangeTopic + Schema1 + EncodingProtocol
	ExecutionPayloadEnvelopesByRootProtocolV1  = ProtocolPrefix + ExecutionPayloadEnvelopesByRootTopic + Schema1 + EncodingProtocol

	LightClientOptimisticUpdateProtocolV1 = ProtocolPrefix + LightClientOptimisticUpdateTopic + Schema1 + EncodingProtocol
	LightClientFinalityUpdateProtocolV1   = ProtocolPrefix + LightClientFinalityUpdateTopic + Schema1 + EncodingProtocol
	LightClientBootstrapProtocolV1        = ProtocolPrefix + LightClientBootstrapTopic + Schema1 + EncodingProtocol
	LightClientUpdatesByRangeProtocolV1   = ProtocolPrefix + LightClientUpdatesByRangeTopic + Schema1 + EncodingProtocol
)

// reqRespChunkFraming bounds the per-chunk envelope (result byte + length prefix + context
// bytes) around each snappy-framed response chunk on the wire.
const reqRespChunkFraming = 64

// MaxWireResponseBytes upper-bounds the on-wire (snappy-framed) size of numItems response chunks,
// each at most rawItemBytes before compression; snappy.MaxEncodedLen covers worst-case expansion
// so it never truncates a compliant response, and it saturates to MaxUint64 instead of wrapping.
func MaxWireResponseBytes(rawItemBytes int, numItems uint64) uint64 {
	enc := snappy.MaxEncodedLen(rawItemBytes)
	if enc < 0 {
		return math.MaxUint64
	}
	perItem := uint64(enc) + reqRespChunkFraming
	if numItems > math.MaxUint64/perItem {
		return math.MaxUint64
	}
	return numItems * perItem
}

// AllProtocols enumerates every req/resp protocol defined above with whether it streams multiple
// response chunks (by_range / by_root / by_head). It is the single source of truth for the
// response-size cap: add new protocols here, or they fail closed to the single-object cap.
var AllProtocols = []struct {
	ID         string
	MultiChunk bool
}{
	{PingProtocolV1, false},
	{GoodbyeProtocolV1, false},
	{MetadataProtocolV1, false},
	{MetadataProtocolV2, false},
	{MetadataProtocolV3, false},
	{MetadataProtocolV4, false},
	{StatusProtocolV1, false},
	{StatusProtocolV2, false},
	{LightClientOptimisticUpdateProtocolV1, false},
	{LightClientFinalityUpdateProtocolV1, false},
	{LightClientBootstrapProtocolV1, false},
	{BeaconBlocksByRangeProtocolV1, true},
	{BeaconBlocksByRangeProtocolV2, true},
	{BeaconBlocksByRootProtocolV1, true},
	{BeaconBlocksByRootProtocolV2, true},
	{BeaconBlocksByHeadProtocolV1, true},
	{BlobSidecarByRootProtocolV1, true},
	{BlobSidecarByRangeProtocolV1, true},
	{DataColumnSidecarsByRootProtocolV1, true},
	{DataColumnSidecarsByRangeProtocolV1, true},
	{ExecutionPayloadEnvelopesByRangeProtocolV1, true},
	{ExecutionPayloadEnvelopesByRootProtocolV1, true},
	{LightClientUpdatesByRangeProtocolV1, true},
}

var multiChunkProtocols = func() map[string]struct{} {
	m := make(map[string]struct{}, len(AllProtocols))
	for _, p := range AllProtocols {
		if p.MultiChunk {
			m[p.ID] = struct{}{}
		}
	}
	return m
}()

// IsMultiChunkProtocol reports whether a negotiated protocol streams multiple response chunks.
// Unknown protocols return false — fail-closed to the tight single-object response cap.
func IsMultiChunkProtocol(protocolID string) bool {
	_, ok := multiChunkProtocols[protocolID]
	return ok
}
