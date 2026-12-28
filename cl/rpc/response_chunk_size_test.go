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
	return encodeChunk(t, digest, rawSSZBytes(make([]byte, size)))
}

func encodeChunk(t *testing.T, digest common.Bytes4, value ssz.Marshaler) []byte {
	t.Helper()
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, value, digest[:]...))
	return response.Bytes()
}

func TestBeaconBlocksByRangeChunkLimits(t *testing.T) {
	client := blockForksClient(t)
	cfg := client.beaconConfig
	slot := cfg.HezeForkEpoch * cfg.SlotsPerEpoch
	gloas := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	gloas.Block.Slot = slot - 1
	gloasDigest, err := client.ethClock.ComputeForkDigest(cfg.HezeForkEpoch - 1)
	require.NoError(t, err)
	heze := cltypes.NewSignedBeaconBlock(cfg, clparams.HezeVersion)
	heze.Block.Slot = slot
	heze.Block.ParentRoot, err = gloas.Block.HashSSZ()
	require.NoError(t, err)
	hezeDigest, err := client.ethClock.ComputeForkDigest(cfg.HezeForkEpoch)
	require.NoError(t, err)
	raw, err := heze.EncodeSSZ(nil)
	require.NoError(t, err)
	offset := binary.LittleEndian.Uint32(raw)
	padded := slices.Insert(bytes.Clone(raw), int(offset), 0)
	binary.LittleEndian.PutUint32(padded, offset+1)
	gloasChunk := encodeChunk(t, gloasDigest, gloas)
	valid := encodeChunk(t, hezeDigest, rawSSZBytes(raw))
	oversize := binary.AppendUvarint(hezeDigest[:], clparams.MaxPayloadSize+1)

	for _, tc := range []struct {
		name    string
		chunk   []byte
		wantErr error
		ban     bool
	}{
		{"heze block", valid, nil, false},
		{"trailing byte", encodeChunk(t, hezeDigest, rawSSZBytes(append(raw, 0))), ssz.ErrBufferNotRounded, true},
		{"padding before block", encodeChunk(t, hezeDigest, rawSSZBytes(padded)), ssz.ErrFirstOffset, true},
		{"oversize chunk", oversize, errChunkTooLarge, true},
		{"truncated chunk", valid[:len(valid)-1], ErrInvalidResponse, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sentinel := &blockResponseSentinel{response: bytes.Join([][]byte{gloasChunk, tc.chunk}, []byte{0})}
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
			require.Equal(t, clparams.GloasVersion, blocks[0].Version())
			require.Equal(t, clparams.HezeVersion, blocks[1].Version())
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

func clientForForkResponse(t *testing.T, fork clparams.StateVersion, scheduled bool, value ssz.Marshaler) (*BeaconRpcP2P, *blockResponseSentinel) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = cfg.FuluForkEpoch + 1
	cfg.HezeForkEpoch = cfg.GloasForkEpoch + 1
	cfg.PQForkEpoch = cfg.BlobSchedule[len(cfg.BlobSchedule)-1].Epoch
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	digest, err := clock.ComputeForkDigest(cfg.GetForkEpochByVersion(fork))
	require.NoError(t, err)
	if !scheduled {
		cfg.PQForkEpoch = math.MaxUint64
		cfg.InitializeForkSchedule()
		clock = eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	}
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, value, digest[:]...))
	sentinel := &blockResponseSentinel{response: response.Bytes()}
	return &BeaconRpcP2P{ctx: t.Context(), beaconConfig: &cfg, ethClock: clock, sentinel: sentinel}, sentinel
}

func TestRPCRejectsPQDigest(t *testing.T) {
	sidecar := &cltypes.BlobSidecar{
		SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}},
		CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
	}
	req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](1, 40)
	req.Append(&cltypes.BlobIdentifier{})
	for _, schedule := range []string{"scheduled", "unscheduled"} {
		t.Run(schedule, func(t *testing.T) {
			scheduled := schedule == "scheduled"
			t.Run("blobs", func(t *testing.T) {
				client, sentinel := clientForForkResponse(t, clparams.PQVersion, scheduled, sidecar)
				blobs, _, err := client.SendBlobsSidecarByIdentifierReq(t.Context(), req)
				require.ErrorContains(t, err, "unknown fork digest")
				require.Empty(t, blobs)
				require.Empty(t, sentinel.rewardedPeers)
			})
			t.Run("blocks", func(t *testing.T) {
				block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
				client, sentinel := clientForForkResponse(t, clparams.PQVersion, scheduled, block)
				blocks, _, err := client.SendBeaconBlocksByRangeReq(t.Context(), 0, 1)
				require.ErrorContains(t, err, "unknown fork digest")
				require.Empty(t, blocks)
				require.Empty(t, sentinel.rewardedPeers)
			})
			t.Run("columns", func(t *testing.T) {
				column := cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)
				client, sentinel := clientForForkResponse(t, clparams.PQVersion, scheduled, column)
				client.columnDataPeers = &columnDataPeers{beaconConfig: client.beaconConfig, peersQueue: []peerData{{pid: "peer", mask: allCustodyIndices}}}
				columns, _, err := client.SendColumnSidecarsByRootIdentifierReq(t.Context(), columnZeroRequest(client.beaconConfig))
				require.ErrorContains(t, err, "unknown fork digest")
				require.Empty(t, columns)
				require.Empty(t, sentinel.rewardedPeers)
			})
		})
	}
}

func TestEnvelopeRPCForkDigestSchedule(t *testing.T) {
	disabled := clparams.MainnetBeaconConfig
	disabled.GloasForkEpoch = disabled.FuluForkEpoch + 1
	disabled.PQForkVersion = disabled.HezeForkVersion
	disabled.BlobSchedule = nil
	heze := disabled.GloasForkEpoch + 1
	boundary := heze + 1
	withBlobs := disabled
	withBlobs.BlobSchedule = []clparams.BlobParameters{{Epoch: boundary, MaxBlobsPerBlock: 15}}
	scheduled := withBlobs
	scheduled.HezeForkEpoch = heze
	reused := withBlobs
	reused.HezeForkVersion = reused.GloasForkVersion
	reused.PQForkVersion = reused.GloasForkVersion
	disabledBlobs := disabled
	disabledBlobs.BlobSchedule = []clparams.BlobParameters{{Epoch: math.MaxUint64, MaxBlobsPerBlock: 15}}
	for _, test := range []struct {
		name    string
		cfg     clparams.BeaconChainConfig
		epoch   uint64
		version clparams.StateVersion
		accept  bool
	}{
		{"disabled fork", disabled, heze, clparams.HezeVersion, false},
		{"disabled fork before blob change", withBlobs, boundary - 1, clparams.HezeVersion, false},
		{"disabled fork at blob change", withBlobs, boundary, clparams.HezeVersion, false},
		{"disabled blob change", disabledBlobs, math.MaxUint64, clparams.GloasVersion, false},
		{"Gloas reused", reused, heze, clparams.GloasVersion, true},
		{"Gloas reused at blob change", reused, boundary, clparams.GloasVersion, true},
		{"scheduled Heze", scheduled, heze, clparams.HezeVersion, true},
		{"scheduled Heze at blob change", scheduled, boundary, clparams.HezeVersion, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := test.cfg
			cfg.InitializeForkSchedule()
			sender := cfg
			if test.version == clparams.HezeVersion {
				sender.HezeForkEpoch = heze
				sender.InitializeForkSchedule()
			}
			digest, err := eth_clock.NewEthereumClock(0, common.Hash{}, &sender).ComputeForkDigest(test.epoch)
			require.NoError(t, err)
			envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(&sender, test.version)}
			envelope.Message.BeaconBlockRoot = common.Hash{1}
			envelope.Message.Payload.SlotNumber = test.epoch * cfg.SlotsPerEpoch
			var response bytes.Buffer
			require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, digest[:]...))
			sentinel := &blockResponseSentinel{response: response.Bytes()}
			clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
			client := &BeaconRpcP2P{ctx: t.Context(), beaconConfig: &cfg, ethClock: clock, sentinel: sentinel}
			got, pid, err := client.SendExecutionPayloadEnvelopesByRootReq(t.Context(), [][32]byte{envelope.Message.BeaconBlockRoot})
			if !test.accept {
				require.ErrorContains(t, err, "unknown fork digest", "digest %s, envelopes %d, rewards %v", digest, len(got), sentinel.rewardedPeers)
				require.Empty(t, got)
				require.Empty(t, sentinel.rewardedPeers)
				return
			}
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.Equal(t, test.version, got[0].Message.Payload.Version())
			require.Equal(t, []string{pid}, sentinel.rewardedPeers)
		})
	}
}

func TestExecutionPayloadEnvelopeResponseRejectsUnimplementedForkVersions(t *testing.T) {
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig)}
	envelope.Message.BeaconBlockRoot = common.Hash{1}
	envelope.Message.Payload.SlotNumber = (clparams.MainnetBeaconConfig.FuluForkEpoch + 1) * clparams.MainnetBeaconConfig.SlotsPerEpoch
	for _, version := range []clparams.StateVersion{clparams.GloasVersion, clparams.PQVersion} {
		t.Run(version.String(), func(t *testing.T) {
			client, sentinel := clientForForkResponse(t, version, true, envelope)
			got, _, err := client.SendExecutionPayloadEnvelopesByRootReq(t.Context(), [][32]byte{envelope.Message.BeaconBlockRoot})
			if version == clparams.GloasVersion {
				require.NoError(t, err)
				require.Len(t, got, 1)
				return
			}
			require.ErrorContains(t, err, "unknown fork digest")
			require.Empty(t, got)
			require.Empty(t, sentinel.rewardedPeers)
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
