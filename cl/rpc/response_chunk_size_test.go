package rpc

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/ssz"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

// testClient returns a client on a copy of the mainnet config, and the fork digest of the given fork.
func testClient(t *testing.T, fork clparams.StateVersion) (*BeaconRpcP2P, common.Bytes4) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	digest, err := clock.ComputeForkDigest(cfg.GetForkEpochByVersion(fork))
	require.NoError(t, err)
	return &BeaconRpcP2P{ctx: t.Context(), beaconConfig: &cfg, ethClock: clock}, digest
}

func zeroChunk(t *testing.T, digest common.Bytes4, size int) []byte {
	t.Helper()
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, rawSSZBytes(make([]byte, size)), digest[:]...))
	return response.Bytes()
}

func TestBeaconBlocksByRangePQChunkLimits(t *testing.T) {
	client := pqBlockClient(t)
	cfg := client.beaconConfig
	slot := cfg.PQForkEpoch * cfg.SlotsPerEpoch
	heze := cltypes.NewSignedBeaconBlock(cfg, clparams.HezeVersion)
	heze.Block.Slot = slot - 1
	hezeDigest, err := client.ethClock.ComputeForkDigest(cfg.PQForkEpoch - 1)
	require.NoError(t, err)
	pq := cltypes.NewSignedBeaconBlock(cfg, clparams.PQVersion)
	pq.Block.Slot = slot
	pq.Block.ParentRoot, err = heze.Block.HashSSZ()
	require.NoError(t, err)
	pqDigest, err := client.ethClock.ComputeForkDigest(cfg.PQForkEpoch)
	require.NoError(t, err)
	proof := bytes.Repeat([]byte{1}, int(cfg.MaxStarkProofSize))
	require.NoError(t, pq.Block.Body.Proof.SetBytes(proof))
	raw, err := pq.EncodeSSZ(nil)
	require.NoError(t, err)
	offset := binary.LittleEndian.Uint32(raw)
	padded := slices.Insert(bytes.Clone(raw), int(offset), 0)
	binary.LittleEndian.PutUint32(padded, offset+1)
	encode := func(raw []byte) []byte {
		var chunk bytes.Buffer
		require.NoError(t, ssz_snappy.EncodeAndWrite(&chunk, rawSSZBytes(raw), pqDigest[:]...))
		return chunk.Bytes()
	}
	valid := encode(raw)
	oversize := binary.AppendUvarint(pqDigest[:], clparams.MaxPayloadSize+1)

	for _, tc := range []struct {
		name    string
		chunk   []byte
		wantErr error
		ban     bool
	}{
		{"maximum proof", valid, nil, false},
		{"oversize proof", encode(append(raw, 0)), ssz.ErrTooBigList, true},
		{"padding before block", encode(padded), ssz.ErrFirstOffset, true},
		{"oversize chunk", oversize, errChunkTooLarge, true},
		{"truncated chunk", valid[:len(valid)-1], ErrInvalidResponse, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var response bytes.Buffer
			require.NoError(t, ssz_snappy.EncodeAndWrite(&response, heze, hezeDigest[:]...))
			require.NoError(t, response.WriteByte(0))
			response.Write(tc.chunk)
			sentinel := &blockResponseSentinel{response: response.Bytes()}
			client.sentinel = sentinel
			blocks, peer, err := client.SendBeaconBlocksByRangeReq(t.Context(), slot-1, 2)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.ban, peer == sentinel.bannedPeer)
			if !tc.ban {
				require.Empty(t, sentinel.bannedPeer)
				require.Empty(t, sentinel.softBannedPeer)
			}
			if tc.wantErr != nil {
				require.Nil(t, blocks)
				require.Empty(t, sentinel.rewardedPeers)
				return
			}
			require.Len(t, blocks, 2)
			require.Equal(t, clparams.HezeVersion, blocks[0].Version())
			require.Equal(t, clparams.PQVersion, blocks[1].Version())
			require.Equal(t, proof, blocks[1].Block.Body.Proof.Bytes())
		})
	}
}

func TestParseResponseDataBoundsEachChunkByItemSize(t *testing.T) {
	client, digest := testClient(t, clparams.FuluVersion)
	const itemBytes = 1000
	for _, test := range []struct {
		name      string
		size      int
		wantError bool
	}{
		{name: "at item size", size: itemBytes},
		{name: "over item size", size: itemBytes + 1, wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			sentinel := &blockResponseSentinel{}
			client.sentinel = sentinel
			chunks, pid, err := client.parseResponseData(t.Context(), &sentinelproto.ResponseData{
				Data: zeroChunk(t, digest, test.size),
				Peer: &sentinelproto.Peer{Pid: "peer"},
			}, itemBytes, math.MaxUint64)
			require.Equal(t, "peer", pid)
			if !test.wantError {
				require.NoError(t, err)
				require.Len(t, chunks, 1)
				require.Empty(t, sentinel.softBannedPeer)
				return
			}
			require.ErrorIs(t, err, errChunkTooLarge)
			require.Empty(t, chunks)
			require.Equal(t, "peer", sentinel.softBannedPeer)
		})
	}
}

// A chunk that declares more bytes than the requested item can have must be rejected before it is
// decompressed: a small compressed chunk can declare up to MAX_PAYLOAD_SIZE.
func TestColumnSidecarsRequestRejectsChunkLargerThanASidecar(t *testing.T) {
	client, digest := testClient(t, clparams.FuluVersion)
	// Only the chunk header: the payload is never read.
	header := append(append([]byte{}, digest[:]...), binary.AppendUvarint(nil, clparams.MaxPayloadSize)...)
	sentinel := &emptyColumnResponseSentinel{response: header}
	client.sentinel = sentinel
	client.columnDataPeers = &columnDataPeers{beaconConfig: client.beaconConfig, peersQueue: []peerData{{pid: "peer", mask: allCustodyIndices}}}

	_, pid, _, err := client.SendColumnSidecarsByRootIdentifierReqWithSnapshot(t.Context(), columnZeroRequest(client.beaconConfig))
	require.ErrorIs(t, err, errChunkTooLarge)
	require.Equal(t, "peer", pid)
	require.Equal(t, "peer", sentinel.bannedPeer)
}

func TestColumnSidecarRawBytesIsAtMostMaxPayloadSize(t *testing.T) {
	for _, maxBlobs := range []uint64{6000, 1 << 58} {
		client, _ := testClient(t, clparams.FuluVersion)
		client.beaconConfig.BlobSchedule = append(slices.Clone(client.beaconConfig.BlobSchedule), clparams.BlobParameters{MaxBlobsPerBlock: maxBlobs})
		require.Equal(t, int(clparams.MaxPayloadSize), client.columnSidecarRawBytes(), maxBlobs)
	}
}

// MAX_PAYLOAD_SIZE bounds every chunk, whatever item size the caller passes.
func TestParseResponseDataBoundsEveryChunkByMaxPayloadSize(t *testing.T) {
	client, digest := testClient(t, clparams.FuluVersion)
	header := append(append([]byte{}, digest[:]...), binary.AppendUvarint(nil, clparams.MaxPayloadSize+1)...)
	client.sentinel = &blockResponseSentinel{}
	_, _, err := client.parseResponseData(t.Context(), &sentinelproto.ResponseData{Data: header, Peer: &sentinelproto.Peer{Pid: "peer"}}, -1, math.MaxUint64)
	require.ErrorIs(t, err, errChunkTooLarge)
}

func TestBlobSidecarsRequestRejectsChunkLargerThanASidecar(t *testing.T) {
	client, digest := testClient(t, clparams.FuluVersion)
	sentinel := &blockResponseSentinel{response: zeroChunk(t, digest, blobSidecarRawBytes()+1)}
	client.sentinel = sentinel
	req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](1, 40)
	req.Append(&cltypes.BlobIdentifier{})

	blobs, pid, err := client.SendBlobsSidecarByIdentifierReq(t.Context(), req)
	require.ErrorIs(t, err, ErrInvalidResponse)
	require.Empty(t, blobs)
	require.Equal(t, "malicious-peer", pid)
	require.Equal(t, "malicious-peer", sentinel.bannedPeer)
	require.Empty(t, sentinel.rewardedPeers)
}

func TestColumnSidecarsRequestBansPeerForUndecodableSidecar(t *testing.T) {
	client, digest := testClient(t, clparams.FuluVersion)
	sentinel := &emptyColumnResponseSentinel{response: zeroChunk(t, digest, 100)}
	client.sentinel = sentinel
	client.columnDataPeers = &columnDataPeers{beaconConfig: client.beaconConfig, peersQueue: []peerData{{pid: "peer", mask: allCustodyIndices}}}

	_, _, _, err := client.SendColumnSidecarsByRootIdentifierReqWithSnapshot(t.Context(), columnZeroRequest(client.beaconConfig))
	require.Error(t, err)
	require.Equal(t, "peer", sentinel.bannedPeer)
	require.Empty(t, sentinel.rewardedPeers)
}

func TestColumnSidecarRawBytesCoversTheLargestSidecar(t *testing.T) {
	client, _ := testClient(t, clparams.FuluVersion)
	maxBlobs := int(client.beaconConfig.MaxBlobsPerBlockUpperBound())
	for _, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion} {
		sidecar := cltypes.NewDataColumnSidecarWithVersion(version)
		for range maxBlobs {
			sidecar.Column.Append(&cltypes.Cell{})
			sidecar.KzgProofs.Append(&cltypes.KZGProof{})
			if version < clparams.GloasVersion {
				sidecar.KzgCommitments.Append(&cltypes.KZGCommitment{})
			}
		}
		encoded, err := sidecar.EncodeSSZ(nil)
		require.NoError(t, err)
		require.LessOrEqual(t, len(encoded), client.columnSidecarRawBytes(), version.String())
	}
}
