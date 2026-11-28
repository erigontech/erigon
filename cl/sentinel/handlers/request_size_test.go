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
	"encoding/binary"
	"io"
	"runtime"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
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

// zeroPayloadRequest declares MAX_PAYLOAD_SIZE bytes of zeros, which snappy compresses about 21 times.
func zeroPayloadRequest(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	buf.Write(binary.AppendUvarint(nil, clparams.MaxPayloadSize))
	sw := snappy.NewBufferedWriter(&buf)
	_, err := sw.Write(make([]byte, clparams.MaxPayloadSize))
	require.NoError(t, err)
	require.NoError(t, sw.Close())
	return buf.Bytes()
}

func TestRequestHandlersRejectOversizedRequestBeforeDecompressing(t *testing.T) {
	_, mainnetCfg := clparams.GetConfigsByNetwork(1)
	cfg := *mainnetCfg
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0, 0, 0, 0, 0
	cfg.InitializeForkSchedule()
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	c := &ConsensusHandlers{ctx: t.Context(), beaconConfig: &cfg, ethClock: eth_clock.NewEthereumClock(0, common.Hash{}, &cfg), now: time.Now}
	request := zeroPayloadRequest(t)

	for _, test := range []struct {
		name    string
		handler func(network.Stream) error
	}{
		{name: "data column sidecars by range", handler: c.dataColumnSidecarsByRangeHandler},
		{name: "data column sidecars by root", handler: c.dataColumnSidecarsByRootHandler},
		{name: "execution payload envelopes by root", handler: c.executionPayloadEnvelopesByRootHandler},
	} {
		t.Run(test.name, func(t *testing.T) {
			stream := &requestStream{r: bytes.NewReader(request)}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_ = test.handler(stream)
			runtime.ReadMemStats(&after)
			require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(clparams.MaxPayloadSize)/4, "the request must not be decompressed")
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
