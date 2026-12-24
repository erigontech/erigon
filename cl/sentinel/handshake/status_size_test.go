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
	"net/http"
	"runtime"
	"testing"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/p2p"
	communication2 "github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

func validatePeerWithStatusResponse(t *testing.T, topic string, body []byte) bool {
	t.Helper()
	return newStatusValidator(t, topic, body)()
}

// newStatusValidator returns a function that validates a peer replying with the body.
func newStatusValidator(t *testing.T, topic string, body []byte) func() bool {
	t.Helper()
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().ComputeForkDigest(uint64(0)).Return(common.Bytes4{}, nil).AnyTimes()
	clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	clock.EXPECT().GetCurrentSlot().Return(uint64(0)).AnyTimes()
	handshaker := New(t.Context(), clock, &clparams.MainnetBeaconConfig, replyHandler(topic, body), nil, unconnectedPeerHeads(t))
	return func() bool {
		valid, err := handshaker.ValidatePeer(t.Context(), peer.ID("peer"))
		require.NoError(t, err)
		return valid
	}
}

func replyHandler(topic string, body []byte) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("REQRESP-RESPONSE-CODE", "0")
		w.Header().Set("REQRESP-TOPIC", topic)
		_, _ = w.Write(body)
	})
}

func unconnectedPeerHeads(t *testing.T) *p2p.PeerHeads {
	t.Helper()
	local, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { _ = local.Close() })
	return p2p.NewPeerHeads(local.Network())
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

	// A Status and one more byte in the same snappy frame, with the length prefix of the Status alone.
	for _, status := range []*cltypes.Status{v1, v2} {
		body := encodedStatus(t, status, 1)
		body[0]--
		topic := communication2.StatusProtocolV1
		if status.EarliestAvailableSlot != nil {
			topic = communication2.StatusProtocolV2
		}
		require.False(t, validatePeerWithStatusResponse(t, topic, body), topic)
	}
}

func TestValidatePeerRejectsOversizedStatusBeforeDecompressing(t *testing.T) {
	var body bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&body, rawSSZ(make([]byte, clparams.MaxPayloadSize))))

	validate := newStatusValidator(t, communication2.StatusProtocolV1, body.Bytes())
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	valid := validate()
	runtime.ReadMemStats(&after)
	require.False(t, valid)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(clparams.MaxPayloadSize)/4, "the response must not be decompressed")
}
