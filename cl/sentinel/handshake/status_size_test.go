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

package handshake

import (
	"bytes"
	"encoding/binary"
	"net/http"
	"runtime"
	"testing"

	"github.com/golang/snappy"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	communication2 "github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

func validatePeerWithStatusResponse(t *testing.T, topic string, body []byte) bool {
	t.Helper()
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("REQRESP-RESPONSE-CODE", "0")
		w.Header().Set("REQRESP-TOPIC", topic)
		_, _ = w.Write(body)
	})
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().CurrentForkDigest().Return(common.Bytes4{}, nil).AnyTimes()
	clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	handshaker := New(t.Context(), clock, &clparams.MainnetBeaconConfig, handler, nil)
	valid, err := handshaker.ValidatePeer(t.Context(), peer.ID("peer"))
	require.NoError(t, err)
	return valid
}

func encodedStatus(t *testing.T, status *cltypes.Status, extra int) []byte {
	t.Helper()
	raw, err := status.EncodeSSZ(nil)
	require.NoError(t, err)
	var body bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&body, rawSSZ(append(raw, make([]byte, extra)...))))
	return body.Bytes()
}

func TestValidatePeerAcceptsOnlyStatusOfItsVersionSize(t *testing.T) {
	v1 := &cltypes.Status{}
	v2 := &cltypes.Status{EarliestAvailableSlot: new(uint64)}
	require.True(t, validatePeerWithStatusResponse(t, communication2.StatusProtocolV1, encodedStatus(t, v1, 0)))
	require.True(t, validatePeerWithStatusResponse(t, communication2.StatusProtocolV2, encodedStatus(t, v2, 0)))
	require.False(t, validatePeerWithStatusResponse(t, communication2.StatusProtocolV1, encodedStatus(t, v1, 1)))
	require.False(t, validatePeerWithStatusResponse(t, communication2.StatusProtocolV2, encodedStatus(t, v2, 1)))
	require.False(t, validatePeerWithStatusResponse(t, communication2.StatusProtocolV2, encodedStatus(t, v1, 0)))
}

func TestValidatePeerRejectsOversizedStatusBeforeDecompressing(t *testing.T) {
	var body bytes.Buffer
	body.Write(binary.AppendUvarint(nil, clparams.MaxPayloadSize))
	sw := snappy.NewBufferedWriter(&body)
	_, err := sw.Write(make([]byte, clparams.MaxPayloadSize))
	require.NoError(t, err)
	require.NoError(t, sw.Close())

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	valid := validatePeerWithStatusResponse(t, communication2.StatusProtocolV1, body.Bytes())
	runtime.ReadMemStats(&after)
	require.False(t, valid)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(clparams.MaxPayloadSize)/4, "the response must not be decompressed")
}
