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

package rpc

import (
	"bytes"
	"context"
	"encoding/binary"
	"runtime"
	"testing"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type metadataResponseSentinel struct {
	sentinelproto.SentinelClient
	response []byte
}

func (s *metadataResponseSentinel) SendPeerRequest(_ context.Context, req *sentinelproto.RequestDataWithPeer, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	return &sentinelproto.ResponseData{Data: s.response, Peer: &sentinelproto.Peer{Pid: req.Pid}}, nil
}

func requestMetadata(t *testing.T, response []byte) (*cltypes.Metadata, error) {
	t.Helper()
	peers := &columnDataPeers{sentinel: &metadataResponseSentinel{response: response}}
	metadata := &cltypes.Metadata{}
	return metadata, peers.simpleReuqest(t.Context(), "peer", "topic", metadata, nil, maxMetadataSize)
}

func encodedMetadata(t *testing.T, size int) []byte {
	t.Helper()
	cgc := uint64(4)
	raw, err := (&cltypes.Metadata{SeqNumber: 1, Syncnets: &[1]byte{}, CustodyGroupCount: &cgc}).EncodeSSZ(nil)
	require.NoError(t, err)
	raw = append(raw, make([]byte, 100)...)[:size]
	var body bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&body, rawSSZBytes(raw)))
	return body.Bytes()
}

// MetaData v1, v2 and v3 encode to 16, 17 and 25 bytes; any other length carries trailing bytes.
func TestPeerMetadataRequestAcceptsOnlyMetadataSizes(t *testing.T) {
	metadata, err := requestMetadata(t, encodedMetadata(t, 25))
	require.NoError(t, err)
	require.Equal(t, uint64(4), *metadata.CustodyGroupCount)
	metadata, err = requestMetadata(t, encodedMetadata(t, 17))
	require.NoError(t, err)
	require.Nil(t, metadata.CustodyGroupCount)
	for size := 18; size <= 26; size++ {
		if size == 25 {
			continue
		}
		_, err = requestMetadata(t, encodedMetadata(t, size))
		require.Error(t, err, "size %d", size)
	}
}

func TestPeerMetadataRequestRejectsOversizedResponseBeforeDecompressing(t *testing.T) {
	var body bytes.Buffer
	body.Write(binary.AppendUvarint(nil, clparams.MaxPayloadSize))
	sw := snappy.NewBufferedWriter(&body)
	_, err := sw.Write(make([]byte, clparams.MaxPayloadSize))
	require.NoError(t, err)
	require.NoError(t, sw.Close())

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err = requestMetadata(t, body.Bytes())
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(clparams.MaxPayloadSize)/4, "the response must not be decompressed")
}
