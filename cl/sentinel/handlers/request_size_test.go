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

package handlers

import (
	"bytes"
	"io"
	"runtime"
	"testing"
	"testing/iotest"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
)

type requestStream struct {
	network.Stream
	r io.Reader
	w bytes.Buffer
}

func (s *requestStream) Read(p []byte) (int, error)       { return s.r.Read(p) }
func (s *requestStream) Write(p []byte) (int, error)      { return s.w.Write(p) }
func (s *requestStream) SetWriteDeadline(time.Time) error { return nil }
func (s *requestStream) SetReadDeadline(time.Time) error  { return nil }

func TestRequestHandlersRejectOversizedRequestBeforeDecompressing(t *testing.T) {
	_, mainnetCfg := clparams.GetConfigsByNetwork(1)
	cfg := *mainnetCfg
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0, 0, 0, 0, 0
	cfg.InitializeForkSchedule()
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	c := &ConsensusHandlers{ctx: t.Context(), beaconConfig: &cfg, ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, &cfg), now: time.Now}
	// MAX_PAYLOAD_SIZE bytes of zeros, which snappy compresses about 21 times.
	var request bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&request, rawSSZ(make([]byte, clparams.MaxPayloadSize))))

	for _, test := range []struct {
		name    string
		handler func(network.Stream) error
	}{
		{name: "data column sidecars by range", handler: c.dataColumnSidecarsByRangeHandler},
		{name: "data column sidecars by root", handler: c.dataColumnSidecarsByRootHandler},
		{name: "execution payload envelopes by root", handler: c.executionPayloadEnvelopesByRootHandler},
	} {
		t.Run(test.name, func(t *testing.T) {
			stream := &requestStream{r: bytes.NewReader(request.Bytes())}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			err := test.handler(stream)
			runtime.ReadMemStats(&after)
			require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(clparams.MaxPayloadSize)/4, "the request must not be decompressed")
			require.NoError(t, err)
			require.Equal(t, []byte{InvalidRequestPrefix}, stream.w.Bytes()[:1])
		})
	}
}

func TestColumnRequestMaxSizesMatchTheLargestRequests(t *testing.T) {
	_, mainnetCfg := clparams.GetConfigsByNetwork(1)
	cfg := *mainnetCfg
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	allColumns := func() solid.Uint64ListSSZ {
		columns := solid.NewUint64ListSSZ(int(cfg.NumberOfColumns))
		for column := range cfg.NumberOfColumns {
			columns.Append(column)
		}
		return columns
	}

	byRange, err := (&cltypes.ColumnSidecarsByRangeRequest{Columns: allColumns()}).EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, columnsByRangeRequestMaxSize(&cfg), uint64(len(byRange)))

	byRootRequest := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](int(cfg.MaxRequestBlocksDeneb))
	for range cfg.MaxRequestBlocksDeneb {
		byRootRequest.Append(&cltypes.DataColumnsByRootIdentifier{Columns: allColumns()})
	}
	byRoot, err := byRootRequest.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, columnsByRootRequestMaxSize(&cfg), uint64(len(byRoot)))
}

func TestRequestHandlersAnswerMalformedRequestWithInvalidRequest(t *testing.T) {
	_, mainnetCfg := clparams.GetConfigsByNetwork(1)
	cfg := *mainnetCfg
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0, 0, 0, 0
	cfg.InitializeForkSchedule()
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	c := &ConsensusHandlers{ctx: t.Context(), beaconConfig: &cfg, ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, &cfg), now: time.Now}
	// A valid snappy frame around 3 bytes of SSZ, which no request below decodes from.
	var malformedSSZ bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&malformedSSZ, rawSSZ([]byte{1, 2, 3})))

	var invalidRequest bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&invalidRequest, &emptyString{}, InvalidRequestPrefix))

	requests := []struct {
		name    string
		payload []byte
	}{
		{name: "empty", payload: nil},
		{name: "truncated varint", payload: []byte{0x80}},
		{name: "bad snappy frame", payload: []byte{16, 0xde, 0xad, 0xbe, 0xef}},
		{name: "malformed ssz", payload: malformedSSZ.Bytes()},
	}
	for _, handler := range []struct {
		name string
		fn   func(network.Stream) error
	}{
		{name: "beacon blocks by range", fn: c.beaconBlocksByRangeHandler},
		{name: "beacon blocks by root", fn: c.beaconBlocksByRootHandler},
		{name: "beacon blocks by head", fn: c.beaconBlocksByHeadHandler},
		{name: "blob sidecars by range", fn: c.blobsSidecarsByRangeHandlerDeneb},
		{name: "blob sidecars by root", fn: c.blobsSidecarsByIdsHandlerDeneb},
		{name: "light client bootstrap", fn: c.lightClientBootstrapHandler},
		{name: "light client updates by range", fn: c.lightClientUpdatesByRangeHandler},
	} {
		for _, request := range requests {
			t.Run(handler.name+"/"+request.name, func(t *testing.T) {
				stream := &requestStream{r: bytes.NewReader(request.payload)}
				require.NoError(t, handler.fn(stream))
				require.Equal(t, invalidRequest.Bytes(), stream.w.Bytes())
			})
		}
		// A transport error is not a malformed request: it is returned so that the stream is reset, and nothing is written.
		t.Run(handler.name+"/stream reset", func(t *testing.T) {
			stream := &requestStream{r: iotest.ErrReader(network.ErrReset)}
			require.ErrorIs(t, handler.fn(stream), network.ErrReset)
			require.Empty(t, stream.w.Bytes())
		})
	}
}
