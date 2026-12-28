package rpc

import (
	"bytes"
	"context"
	"errors"
	"math"
	"math/rand"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/sentinel/httpreqresp"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/ssz"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

type blockResponseSentinel struct {
	sentinelproto.SentinelClient
	response         []byte
	bannedPeer       string
	softBannedPeer   string
	maxResponseBytes []uint64
	requestData      [][]byte
	askedPeers       []string
	topics           []string
	calls            int
	rewardedPeers    []string
}

type contextRecordingSentinel struct {
	sentinelproto.SentinelClient
	deadline    time.Time
	hasDeadline bool
}

type emptyColumnResponseSentinel struct {
	sentinelproto.SentinelClient
	calls            int
	maxResponseBytes []uint64
	response         []byte
	err              error
	askedPeers       []string
	bannedPeer       string
	softBannedPeer   string
	rewardedPeers    []string
}

func (s *emptyColumnResponseSentinel) RewardPeer(_ context.Context, peer *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.rewardedPeers = append(s.rewardedPeers, peer.Pid)
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *emptyColumnResponseSentinel) BanPeer(_ context.Context, peer *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.softBannedPeer = peer.Pid
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *emptyColumnResponseSentinel) BanPeerForInvalidData(_ context.Context, peer *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.bannedPeer = peer.Pid
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *emptyColumnResponseSentinel) SendPeerRequest(_ context.Context, req *sentinelproto.RequestDataWithPeer, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	s.calls++
	s.maxResponseBytes = append(s.maxResponseBytes, req.MaxResponseBytes)
	s.askedPeers = append(s.askedPeers, req.Pid)
	if s.err != nil {
		return nil, s.err
	}
	return &sentinelproto.ResponseData{Data: s.response, Peer: &sentinelproto.Peer{Pid: req.Pid}}, nil
}

type rawSSZBytes []byte

func (r rawSSZBytes) EncodeSSZ(dst []byte) ([]byte, error) {
	return append(dst, r...), nil
}

func (r rawSSZBytes) EncodingSizeSSZ() int {
	return len(r)
}

func (s *contextRecordingSentinel) SendRequest(ctx context.Context, _ *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	s.deadline, s.hasDeadline = ctx.Deadline()
	return nil, errors.New("request stopped")
}

func (s *contextRecordingSentinel) SendPeerRequest(ctx context.Context, _ *sentinelproto.RequestDataWithPeer, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	s.deadline, s.hasDeadline = ctx.Deadline()
	return nil, errors.New("request stopped")
}

func (s *contextRecordingSentinel) RewardPeer(ctx context.Context, _ *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.deadline, s.hasDeadline = ctx.Deadline()
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *contextRecordingSentinel) BanPeerForInvalidData(ctx context.Context, _ *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.deadline, s.hasDeadline = ctx.Deadline()
	return &sentinelproto.EmptyMessage{}, nil
}

func TestBanPeerForInvalidDataBoundsContext(t *testing.T) {
	sentinel := &contextRecordingSentinel{}
	client := &BeaconRpcP2P{sentinel: sentinel}
	before := time.Now().Add(reqRespFallbackTimeout)
	client.BanPeerForInvalidData(t.Context(), "peer")
	require.True(t, sentinel.hasDeadline)
	require.False(t, sentinel.deadline.Before(before))
	require.False(t, sentinel.deadline.After(time.Now().Add(reqRespFallbackTimeout)))

	deadline := time.Now().Add(time.Hour)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	client.BanPeerForInvalidData(ctx, "peer")
	require.Equal(t, deadline, sentinel.deadline)
}

func TestRewardPeerBoundsAContextWithoutDeadline(t *testing.T) {
	sentinel := &contextRecordingSentinel{}
	client := &BeaconRpcP2P{sentinel: sentinel}
	before := time.Now().Add(reqRespFallbackTimeout)
	client.rewardPeer(t.Context(), "peer", 1)
	require.True(t, sentinel.hasDeadline)
	require.False(t, sentinel.deadline.Before(before))
	require.False(t, sentinel.deadline.After(time.Now().Add(reqRespFallbackTimeout)))
}

func TestReqRespRequestsPreserveCallerDeadline(t *testing.T) {
	deadline := time.Now().Add(time.Hour)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()

	for _, withPeer := range []bool{false, true} {
		sentinel := &contextRecordingSentinel{}
		client := &BeaconRpcP2P{sentinel: sentinel}
		if withPeer {
			_, _, _ = client.sendRequestWithPeer(ctx, "topic", nil, "peer", 0, math.MaxUint64)
		} else {
			_, _, _ = client.sendRequest(ctx, "topic", nil, 0, math.MaxUint64)
		}
		require.True(t, sentinel.hasDeadline)
		require.Equal(t, deadline, sentinel.deadline)
	}
}

func TestReqRespRequestsBoundContextsWithoutDeadline(t *testing.T) {
	for _, withPeer := range []bool{false, true} {
		sentinel := &contextRecordingSentinel{}
		client := &BeaconRpcP2P{sentinel: sentinel}
		before := time.Now().Add(30 * time.Second)
		if withPeer {
			_, _, _ = client.sendRequestWithPeer(t.Context(), "topic", nil, "peer", 0, math.MaxUint64)
		} else {
			_, _, _ = client.sendRequest(t.Context(), "topic", nil, 0, math.MaxUint64)
		}
		after := time.Now().Add(30 * time.Second)
		require.True(t, sentinel.hasDeadline)
		require.False(t, sentinel.deadline.Before(before))
		require.False(t, sentinel.deadline.After(after))
	}
}

func TestColumnSidecarsRequestSnapshotReflectsPeerMaskAndPreservesWrapper(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	sentinel := &emptyColumnResponseSentinel{}
	client := &BeaconRpcP2P{
		sentinel:     sentinel,
		beaconConfig: &cfg,
		columnDataPeers: &columnDataPeers{
			beaconConfig: &cfg,
			peersQueue: []peerData{{
				pid:  "partial-peer",
				mask: map[uint64]bool{0: true},
			}},
		},
	}
	root := common.HexToHash("0x1234")
	request := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	identifier := &cltypes.DataColumnsByRootIdentifier{
		BlockRoot: root,
		Columns:   solid.NewUint64ListSSZ(int(cfg.NumberOfColumns)),
	}
	identifier.Columns.Append(0)
	identifier.Columns.Append(1)
	request.Append(identifier)

	sidecars, pid, snapshot, err := client.SendColumnSidecarsByRootIdentifierReqWithSnapshot(t.Context(), request)
	require.NoError(t, err)
	require.Empty(t, sidecars)
	require.Equal(t, "partial-peer", pid)
	require.Equal(t, 1, snapshot.Len())
	require.Equal(t, []uint64{communication.MaxWireResponseBytes(client.columnSidecarRawBytes(), 1)}, sentinel.maxResponseBytes)
	snapshot.Range(func(_ int, item *cltypes.DataColumnsByRootIdentifier, _ int) bool {
		require.Equal(t, root, common.Hash(item.BlockRoot))
		require.Equal(t, 1, item.Columns.Length())
		require.Equal(t, uint64(0), item.Columns.Get(0))
		return true
	})

	// The empty answer put the only peer on cooldown.
	client.columnDataPeers.coolingUntil = nil
	sidecars, pid, err = client.SendColumnSidecarsByRootIdentifierReq(t.Context(), request)
	require.NoError(t, err)
	require.Empty(t, sidecars)
	require.Equal(t, "partial-peer", pid)
	require.Equal(t, 2, sentinel.calls)
}

func TestColumnSidecarsRequestSkipsPeerThatAnsweredNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := clparams.MainnetBeaconConfig
		if clparams.GetBeaconConfig() == nil {
			clparams.InitGlobalStaticConfig(&cfg)
		}
		sentinel := &emptyColumnResponseSentinel{}
		client := &BeaconRpcP2P{
			sentinel:     sentinel,
			beaconConfig: &cfg,
			columnDataPeers: &columnDataPeers{
				beaconConfig: &cfg,
				peersQueue:   []peerData{{pid: "a", mask: allCustodyIndices}, {pid: "b", mask: allCustodyIndices}},
			},
		}
		request := columnZeroRequest(&cfg)
		send := func() error {
			_, _, _, err := client.SendColumnSidecarsByRootIdentifierReqWithSnapshot(t.Context(), request)
			return err
		}

		require.NoError(t, send())
		require.NoError(t, send())
		require.ElementsMatch(t, []string{"a", "b"}, sentinel.askedPeers, "the other peer is asked at once")
		require.ErrorIs(t, send(), ErrNoGoodPeer)
		time.Sleep(2 * time.Second)
		require.NoError(t, send())
		require.Len(t, sentinel.askedPeers, 3, "a peer is asked again after the cooldown")
	})
}

// A failed request says nothing about the columns the peer has: it also fails on our own stream
// limit or when the caller's context ends.
func TestColumnSidecarsRequestKeepsPeerAfterFailedRequest(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	sentinel := &emptyColumnResponseSentinel{err: errors.New("stream reset")}
	client := &BeaconRpcP2P{
		sentinel:     sentinel,
		beaconConfig: &cfg,
		columnDataPeers: &columnDataPeers{
			beaconConfig: &cfg,
			peersQueue:   []peerData{{pid: "a", mask: allCustodyIndices}},
		},
	}
	request := columnZeroRequest(&cfg)
	for range 2 {
		_, _, _, err := client.SendColumnSidecarsByRootIdentifierReqWithSnapshot(t.Context(), request)
		require.ErrorIs(t, err, sentinel.err)
	}
	require.Equal(t, []string{"a", "a"}, sentinel.askedPeers)
}

func columnZeroRequest(cfg *clparams.BeaconChainConfig) *solid.ListSSZ[*cltypes.DataColumnsByRootIdentifier] {
	request := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	identifier := &cltypes.DataColumnsByRootIdentifier{
		BlockRoot: common.HexToHash("0x1234"),
		Columns:   solid.NewUint64ListSSZ(int(cfg.NumberOfColumns)),
	}
	identifier.Columns.Append(0)
	request.Append(identifier)
	return request
}

func TestColumnSidecarsRequestRejectsOverCardinalityBeforeSidecarDecode(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	digest, err := clock.ComputeForkDigest(cfg.FuluForkEpoch)
	require.NoError(t, err)
	valid := cltypes.NewDataColumnSidecarWithVersion(clparams.FuluVersion)
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, valid, digest[:]...))
	require.NoError(t, response.WriteByte(0))
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, rawSSZBytes{0xff}, digest[:]...))

	sentinel := &emptyColumnResponseSentinel{response: response.Bytes()}
	client := &BeaconRpcP2P{
		sentinel:     sentinel,
		beaconConfig: &cfg,
		ethClock:     clock,
		columnDataPeers: &columnDataPeers{
			beaconConfig: &cfg,
			peersQueue: []peerData{{
				pid:  "cap-ignoring-peer",
				mask: map[uint64]bool{0: true},
			}},
		},
	}
	request := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	identifier := &cltypes.DataColumnsByRootIdentifier{
		BlockRoot: common.HexToHash("0x1234"),
		Columns:   solid.NewUint64ListSSZ(int(cfg.NumberOfColumns)),
	}
	identifier.Columns.Append(0)
	request.Append(identifier)

	sidecars, pid, snapshot, err := client.SendColumnSidecarsByRootIdentifierReqWithSnapshot(t.Context(), request)
	require.ErrorContains(t, err, "more chunks than requested")
	require.Nil(t, sidecars)
	require.Equal(t, "cap-ignoring-peer", pid)
	require.Equal(t, 1, snapshot.Len())
	require.Equal(t, "cap-ignoring-peer", sentinel.bannedPeer)
}

func TestColumnSidecarsRequestAcceptsExactGloasForkDigest(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 1
	cfg.GloasForkEpoch = 2
	cfg.InitializeForkSchedule()
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	digest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)
	sidecar.Slot = cfg.GloasForkEpoch * cfg.SlotsPerEpoch
	sidecar.BeaconBlockRoot = common.HexToHash("0x1234")
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, sidecar, digest[:]...))

	sentinel := &emptyColumnResponseSentinel{response: response.Bytes()}
	client := &BeaconRpcP2P{
		sentinel:     sentinel,
		beaconConfig: &cfg,
		ethClock:     clock,
		columnDataPeers: &columnDataPeers{
			beaconConfig: &cfg,
			peersQueue: []peerData{{
				pid:  "gloas-peer",
				mask: map[uint64]bool{0: true},
			}},
		},
	}
	request := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	identifier := &cltypes.DataColumnsByRootIdentifier{
		BlockRoot: sidecar.BeaconBlockRoot,
		Columns:   solid.NewUint64ListSSZ(int(cfg.NumberOfColumns)),
	}
	identifier.Columns.Append(0)
	request.Append(identifier)

	sidecars, pid, snapshot, err := client.SendColumnSidecarsByRootIdentifierReqWithSnapshot(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, "gloas-peer", pid)
	require.Equal(t, 1, snapshot.Len())
	require.Len(t, sidecars, 1)
	require.Equal(t, clparams.GloasVersion, sidecars[0].Version())
	require.Equal(t, sidecar.Slot, sidecars[0].Slot)
	require.Empty(t, sentinel.bannedPeer)
	require.Empty(t, sentinel.softBannedPeer)
	require.Equal(t, []string{"gloas-peer"}, sentinel.rewardedPeers)
}

func TestColumnSidecarsRequestRejectsUnknownForkDigest(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	unknownDigest := common.Bytes4{0xde, 0xad, 0xbe, 0xef}
	_, err := clock.StateVersionByForkDigest(unknownDigest)
	require.Error(t, err)
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, rawSSZBytes{0}, unknownDigest[:]...))

	sentinel := &emptyColumnResponseSentinel{response: response.Bytes()}
	client := &BeaconRpcP2P{
		sentinel:     sentinel,
		beaconConfig: &cfg,
		ethClock:     clock,
		columnDataPeers: &columnDataPeers{
			beaconConfig: &cfg,
			peersQueue: []peerData{{
				pid:  "unknown-digest-peer",
				mask: map[uint64]bool{0: true},
			}},
		},
	}
	request := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	identifier := &cltypes.DataColumnsByRootIdentifier{
		BlockRoot: common.HexToHash("0x1234"),
		Columns:   solid.NewUint64ListSSZ(int(cfg.NumberOfColumns)),
	}
	identifier.Columns.Append(0)
	request.Append(identifier)

	sidecars, pid, snapshot, err := client.SendColumnSidecarsByRootIdentifierReqWithSnapshot(t.Context(), request)
	require.ErrorContains(t, err, "unknown fork digest deadbeef")
	require.Nil(t, sidecars)
	require.Equal(t, "unknown-digest-peer", pid)
	require.Equal(t, 1, snapshot.Len())
}

func TestColumnSidecarsSparseMultiRootCapPreservesFilteredOrderAndWrapper(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&cfg)
	}
	sentinel := &emptyColumnResponseSentinel{}
	client := &BeaconRpcP2P{
		sentinel:     sentinel,
		beaconConfig: &cfg,
		columnDataPeers: &columnDataPeers{
			beaconConfig: &cfg,
			peersQueue: []peerData{{
				pid:  "sparse-peer",
				mask: map[uint64]bool{1: true, 7: true},
			}},
		},
	}
	request := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](2)
	rootA := common.HexToHash("0xa")
	rootB := common.HexToHash("0xb")
	for _, item := range []struct {
		root    common.Hash
		columns []uint64
	}{
		{root: rootB, columns: []uint64{9, 7}},
		{root: rootA, columns: []uint64{7, 1, 3}},
	} {
		identifier := &cltypes.DataColumnsByRootIdentifier{
			BlockRoot: item.root,
			Columns:   solid.NewUint64ListSSZ(int(cfg.NumberOfColumns)),
		}
		for _, column := range item.columns {
			identifier.Columns.Append(column)
		}
		request.Append(identifier)
	}

	_, _, snapshot, err := client.SendColumnSidecarsByRootIdentifierReqWithSnapshot(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, 2, snapshot.Len())
	require.Equal(t, rootB, common.Hash(snapshot.Get(0).BlockRoot))
	require.Equal(t, rootA, common.Hash(snapshot.Get(1).BlockRoot))
	filtered := make(map[common.Hash][]uint64)
	snapshot.Range(func(_ int, item *cltypes.DataColumnsByRootIdentifier, _ int) bool {
		columns := make([]uint64, item.Columns.Length())
		item.Columns.Range(func(i int, column uint64, _ int) bool {
			columns[i] = column
			return true
		})
		filtered[item.BlockRoot] = columns
		return true
	})
	require.Equal(t, []uint64{7, 1}, filtered[rootA])
	require.Equal(t, []uint64{7}, filtered[rootB])
	wantCap := communication.MaxWireResponseBytes(client.columnSidecarRawBytes(), 3)
	require.Equal(t, []uint64{wantCap}, sentinel.maxResponseBytes)

	// The empty answer put the only peer on cooldown.
	client.columnDataPeers.coolingUntil = nil
	_, _, err = client.SendColumnSidecarsByRootIdentifierReq(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, []uint64{wantCap, wantCap}, sentinel.maxResponseBytes)
}

func (s *blockResponseSentinel) SendRequest(_ context.Context, req *sentinelproto.RequestData, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	s.calls++
	s.maxResponseBytes = append(s.maxResponseBytes, req.MaxResponseBytes)
	s.requestData = append(s.requestData, bytes.Clone(req.Data))
	return &sentinelproto.ResponseData{
		Data: s.response,
		Peer: &sentinelproto.Peer{Pid: "malicious-peer"},
	}, nil
}

func (s *blockResponseSentinel) SendPeerRequest(_ context.Context, req *sentinelproto.RequestDataWithPeer, _ ...grpc.CallOption) (*sentinelproto.ResponseData, error) {
	s.calls++
	s.askedPeers = append(s.askedPeers, req.Pid)
	s.topics = append(s.topics, req.Topic)
	s.maxResponseBytes = append(s.maxResponseBytes, req.MaxResponseBytes)
	s.requestData = append(s.requestData, bytes.Clone(req.Data))
	return &sentinelproto.ResponseData{Data: s.response, Peer: &sentinelproto.Peer{Pid: req.Pid}}, nil
}

func (s *blockResponseSentinel) BanPeer(_ context.Context, peer *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.softBannedPeer = peer.Pid
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *blockResponseSentinel) RewardPeer(_ context.Context, peer *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.rewardedPeers = append(s.rewardedPeers, peer.Pid)
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *blockResponseSentinel) BanPeerForInvalidData(_ context.Context, peer *sentinelproto.Peer, _ ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	s.bannedPeer = peer.Pid
	return &sentinelproto.EmptyMessage{}, nil
}

func excessChunksClient(t *testing.T) (*BeaconRpcP2P, *blockResponseSentinel) {
	t.Helper()
	client, digest := testClient(t, clparams.GloasVersion)
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(client.beaconConfig)}
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, digest[:]...))
	require.NoError(t, response.WriteByte(0))
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, digest[:]...))
	sentinel := &blockResponseSentinel{response: response.Bytes()}
	client.sentinel = sentinel
	return client, sentinel
}

func TestBlocksByRangeRejectsMoreChunksThanRequested(t *testing.T) {
	client, sentinel := excessChunksClient(t)

	_, pid, err := client.SendBeaconBlocksByRangeReq(t.Context(), 1, 1)
	require.ErrorContains(t, err, "more chunks than requested")
	require.Equal(t, pid, sentinel.bannedPeer, "block callers do not ban, so the request must")
}

func TestBlobsRejectMoreChunksThanRequested(t *testing.T) {
	client, sentinel := excessChunksClient(t)

	_, pid, err := client.sendBlobsSidecar(t.Context(), "topic", nil, 1)
	require.ErrorContains(t, err, "more chunks than requested")
	require.Equal(t, pid, sentinel.bannedPeer, "blob callers do not ban, so the request must")
}

func TestBlobSidecarDecodeErrorReportsInvalidData(t *testing.T) {
	client, digest := testClient(t, clparams.DenebVersion)
	sentinel := &blockResponseSentinel{response: zeroChunk(t, digest, 72)}
	client.sentinel = sentinel
	request := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](1, 40)
	request.Append(&cltypes.BlobIdentifier{})

	blobs, pid, err := client.SendBlobsSidecarByIdentifierReq(t.Context(), request)
	require.ErrorIs(t, err, ssz.ErrLowBufferSize)
	require.Nil(t, blobs)
	require.Equal(t, "malicious-peer", pid)
	require.Equal(t, pid, sentinel.bannedPeer)
	require.Empty(t, sentinel.rewardedPeers)
}

func TestBlockDecodeErrorReportsInvalidData(t *testing.T) {
	client, digest := testClient(t, clparams.DenebVersion)
	sentinel := &blockResponseSentinel{response: zeroChunk(t, digest, 72)}
	client.sentinel = sentinel

	blocks, pid, err := client.SendBeaconBlocksByRangeReq(t.Context(), 1, 1)
	require.ErrorIs(t, err, ssz.ErrLowBufferSize)
	require.Nil(t, blocks)
	require.Equal(t, "malicious-peer", pid)
	require.Equal(t, pid, sentinel.bannedPeer)
	require.Empty(t, sentinel.rewardedPeers)
}

func TestExecutionPayloadEnvelopesByRootRejectsOverLimit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxRequestPayloads = 1
	rpc := &BeaconRpcP2P{beaconConfig: &cfg}

	_, _, err := rpc.SendExecutionPayloadEnvelopesByRootReq(context.Background(), make([][32]byte, 2))
	require.ErrorContains(t, err, "MAX_REQUEST_PAYLOADS")
}

func TestExecutionPayloadEnvelopesByRangeAllowsSpanAboveResponseLimit(t *testing.T) {
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.MaxRequestPayloads = 1
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	gloasDigest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	envelope := gloasEnvelope(&cfg)

	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, gloasDigest[:]...))

	sentinel := &blockResponseSentinel{response: response.Bytes()}
	client := &BeaconRpcP2P{ctx: t.Context(), sentinel: sentinel, beaconConfig: &cfg, ethClock: clock}
	envelopes, pid, err := client.SendExecutionPayloadEnvelopesByRangeReq(t.Context(), 1, 2)
	require.NoError(t, err)
	require.Len(t, envelopes, 1)
	require.Equal(t, "malicious-peer", pid)
	require.Empty(t, sentinel.bannedPeer)
	require.Empty(t, sentinel.softBannedPeer)
	require.Equal(t, []uint64{communication.MaxWireResponseBytes(int(clparams.MaxPayloadSize), 1)}, sentinel.maxResponseBytes)
	require.Len(t, sentinel.requestData, 1)

	wireRequest := &cltypes.ExecutionPayloadEnvelopesByRangeRequest{}
	require.NoError(t, ssz_snappy.DecodeAndReadNoForkDigest(bytes.NewReader(sentinel.requestData[0]), wireRequest, clparams.GloasVersion))
	require.Equal(t, uint64(1), wireRequest.StartSlot)
	require.Equal(t, uint64(2), wireRequest.Count)
}

// With MAX_REQUEST_PAYLOADS above what one response can hold, a compliant response to a longer span could be over the
// response cap, so the request asks for no more slots than the response can hold.
func TestExecutionPayloadEnvelopesByRangeSpanStaysWithinTheLocalResponseLimit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	require.Greater(t, cfg.MaxRequestPayloadsLimit(), uint64(httpreqresp.MaxResponseChunks))
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	sentinel := &blockResponseSentinel{}
	client := &BeaconRpcP2P{ctx: t.Context(), sentinel: sentinel, beaconConfig: &cfg, ethClock: clock}
	_, _, _ = client.SendExecutionPayloadEnvelopesByRangeReq(t.Context(), 1, cfg.MaxRequestPayloadsLimit())
	require.Len(t, sentinel.requestData, 1)

	wireRequest := &cltypes.ExecutionPayloadEnvelopesByRangeRequest{}
	require.NoError(t, ssz_snappy.DecodeAndReadNoForkDigest(bytes.NewReader(sentinel.requestData[0]), wireRequest, clparams.GloasVersion))
	require.Equal(t, uint64(httpreqresp.MaxResponseChunks), wireRequest.Count)
	require.Equal(t, []uint64{communication.MaxWireResponseBytes(int(clparams.MaxPayloadSize), httpreqresp.MaxResponseChunks)}, sentinel.maxResponseBytes)
}

func TestExecutionPayloadEnvelopesByRangeCapsResponseBelowSlotSpan(t *testing.T) {
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.MaxRequestPayloads = 1
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	gloasDigest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	envelope := gloasEnvelope(&cfg)

	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, gloasDigest[:]...))
	require.NoError(t, response.WriteByte(0))
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, gloasDigest[:]...))

	sentinel := &blockResponseSentinel{response: response.Bytes()}
	client := &BeaconRpcP2P{ctx: t.Context(), sentinel: sentinel, beaconConfig: &cfg, ethClock: clock}
	envelopes, pid, err := client.SendExecutionPayloadEnvelopesByRangeReq(t.Context(), 1, 2)
	require.ErrorContains(t, err, "more chunks than requested")
	require.Len(t, envelopes, 1)
	require.Equal(t, "malicious-peer", pid)
	require.Equal(t, pid, sentinel.softBannedPeer)
	require.Empty(t, sentinel.bannedPeer, "a span above the limit can hold more envelopes, so an honest peer may send them")

	sentinel = &blockResponseSentinel{response: response.Bytes()}
	client.sentinel = sentinel
	_, _, err = client.SendExecutionPayloadEnvelopesByRangeReq(t.Context(), 1, 1)
	require.ErrorContains(t, err, "more chunks than requested")
	require.Equal(t, "malicious-peer", sentinel.bannedPeer, "a peer that sends more envelopes than the span holds is not honest")
}

func TestExecutionPayloadEnvelopesByRangeRejectsOnlyOverflowingRanges(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxRequestPayloads = 1
	tests := []struct {
		name      string
		start     uint64
		count     uint64
		wantError bool
	}{
		{name: "zero count at maximum start", start: math.MaxUint64, count: 0},
		{name: "range ends at maximum slot", start: math.MaxUint64 - 1, count: 1},
		{name: "maximum count from genesis", start: 0, count: math.MaxUint64},
		{name: "minimum wrapping range", start: math.MaxUint64, count: 1, wantError: true},
		{name: "maximum count wraps after genesis", start: 1, count: math.MaxUint64, wantError: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sentinel := &blockResponseSentinel{}
			client := &BeaconRpcP2P{ctx: t.Context(), sentinel: sentinel, beaconConfig: &cfg}

			_, _, err := client.SendExecutionPayloadEnvelopesByRangeReq(t.Context(), tt.start, tt.count)
			if tt.wantError {
				require.ErrorContains(t, err, "overflows")
				require.Zero(t, sentinel.calls)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, sentinel.calls)
		})
	}
}

func TestExecutionPayloadEnvelopeRequestsRejectPreGloasResponseVersion(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	fuluDigest, err := clock.ComputeForkDigest(cfg.FuluForkEpoch)
	require.NoError(t, err)
	envelope := &cltypes.SignedExecutionPayloadEnvelope{
		Message: cltypes.NewExecutionPayloadEnvelope(&cfg),
	}
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, fuluDigest[:]...))

	for _, request := range []func(*BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error){
		func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
			return client.SendExecutionPayloadEnvelopesByRangeReq(context.Background(), 1, 1)
		},
		func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
			return client.SendExecutionPayloadEnvelopesByRootReq(context.Background(), [][32]byte{{1}})
		},
	} {
		client := &BeaconRpcP2P{
			ctx:          context.Background(),
			sentinel:     &blockResponseSentinel{response: response.Bytes()},
			beaconConfig: &cfg,
			ethClock:     clock,
		}
		envelopes, pid, err := request(client)
		require.ErrorContains(t, err, "unsupported execution payload envelope consensus version")
		require.ErrorIs(t, err, ErrInvalidResponse)
		require.Empty(t, envelopes)
		require.Equal(t, "malicious-peer", pid)
	}
}

func TestExecutionPayloadEnvelopeRequestsRejectConfiguredRequestLimit(t *testing.T) {
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.MaxBuilderDepositRequestsPerPayload = 1
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	gloasDigest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&cfg)}
	envelope.Message.ExecutionRequests.BuilderDeposits.Append(&solid.BuilderDepositRequest{})
	envelope.Message.ExecutionRequests.BuilderDeposits.Append(&solid.BuilderDepositRequest{})
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, gloasDigest[:]...))

	for _, request := range []func(*BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error){
		func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
			return client.SendExecutionPayloadEnvelopesByRangeReq(context.Background(), 1, 1)
		},
		func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
			return client.SendExecutionPayloadEnvelopesByRootReq(context.Background(), [][32]byte{{1}})
		},
	} {
		client := &BeaconRpcP2P{ctx: context.Background(), sentinel: &blockResponseSentinel{response: response.Bytes()}, beaconConfig: &cfg, ethClock: clock}
		envelopes, pid, err := request(client)
		require.ErrorContains(t, err, "list too big")
		require.ErrorIs(t, err, ErrInvalidResponse)
		require.Empty(t, envelopes)
		require.Equal(t, "malicious-peer", pid)
	}
}

func TestExecutionPayloadEnvelopeRequestsRejectOversizedDecompressedChunk(t *testing.T) {
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	gloasDigest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)

	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, rawSSZ(make([]byte, clparams.MaxPayloadSize+1)), gloasDigest[:]...))

	for _, request := range []func(*BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error){
		func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
			return client.SendExecutionPayloadEnvelopesByRangeReq(context.Background(), 1, 1)
		},
		func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
			return client.SendExecutionPayloadEnvelopesByRootReq(context.Background(), [][32]byte{{1}})
		},
	} {
		sentinel := &blockResponseSentinel{response: response.Bytes()}
		client := &BeaconRpcP2P{
			ctx:          context.Background(),
			sentinel:     sentinel,
			beaconConfig: &cfg,
			ethClock:     clock,
		}
		envelopes, pid, err := request(client)
		require.ErrorIs(t, err, errChunkTooLarge)
		require.ErrorIs(t, err, ErrInvalidResponse)
		require.Empty(t, envelopes)
		require.Equal(t, "malicious-peer", pid)
		require.Equal(t, pid, sentinel.bannedPeer, "the ban must not depend on the grace threshold or the caller")
	}
}

func TestParseResponseDataRejectsOversizedCompressedChunk(t *testing.T) {
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	digest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	firstPayload := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	secondPayload := []byte{9, 10, 11, 12, 13, 14, 15, 16}

	var encoded bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&encoded, rawSSZ(firstPayload), digest[:]...))
	const prefixSize = 5
	const streamIdentifierSize = 10
	prefix, body := encoded.Bytes()[:prefixSize], encoded.Bytes()[prefixSize:]
	maxCompressedSize := snappy.MaxEncodedLen(len(firstPayload))
	for _, tc := range []struct {
		name      string
		extraByte int
		wantError bool
	}{
		{name: "at limit"},
		{name: "over limit", extraByte: 1, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			padding := make([]byte, maxCompressedSize-len(body)+tc.extraByte)
			padding[0] = 0xfe
			padding[1] = byte(len(padding) - 4)
			response := append(append(append(append([]byte{}, prefix...), body[:streamIdentifierSize]...), padding...), body[streamIdentifierSize:]...)
			require.Len(t, response, prefixSize+maxCompressedSize+tc.extraByte)
			if !tc.wantError {
				var second bytes.Buffer
				require.NoError(t, ssz_snappy.EncodeAndWrite(&second, rawSSZ(secondPayload), digest[:]...))
				response = append(response, 0)
				response = append(response, second.Bytes()...)
			}

			client := &BeaconRpcP2P{ethClock: clock}
			chunks, pid, err := client.parseResponseData(t.Context(), &sentinelproto.ResponseData{
				Data: response,
				Peer: &sentinelproto.Peer{Pid: "malicious-peer"},
			}, int(clparams.MaxPayloadSize), math.MaxUint64)
			if tc.wantError {
				require.ErrorContains(t, err, "read error")
				require.ErrorIs(t, err, ErrInvalidResponse)
				require.Empty(t, chunks)
				require.Equal(t, "malicious-peer", pid)
				return
			}
			require.NoError(t, err)
			require.Len(t, chunks, 2)
			require.Equal(t, firstPayload, chunks[0].raw)
			require.Equal(t, secondPayload, chunks[1].raw)
			require.Equal(t, "malicious-peer", pid)
		})
	}
}

func TestParseResponseDataAcceptsMaxPayloadSize(t *testing.T) {
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	digest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	payload := make([]byte, clparams.MaxPayloadSize)
	_, err = rand.New(rand.NewSource(1)).Read(payload)
	require.NoError(t, err)

	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, rawSSZ(payload), digest[:]...))
	client := &BeaconRpcP2P{ethClock: clock}
	chunks, pid, err := client.parseResponseData(t.Context(), &sentinelproto.ResponseData{
		Data: response.Bytes(),
		Peer: &sentinelproto.Peer{Pid: "peer"},
	}, int(clparams.MaxPayloadSize), math.MaxUint64)
	require.NoError(t, err)
	require.Len(t, chunks, 1)
	require.Len(t, chunks[0].raw, int(clparams.MaxPayloadSize))
	require.Equal(t, payload, chunks[0].raw)
	require.Equal(t, "peer", pid)
}

func TestExecutionPayloadEnvelopeRequestsRejectExcessResponseChunks(t *testing.T) {
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	gloasDigest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	envelope := gloasEnvelope(&cfg)

	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, gloasDigest[:]...))
	require.NoError(t, response.WriteByte(0))
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, gloasDigest[:]...))

	for _, request := range []func(*BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error){
		func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
			return client.SendExecutionPayloadEnvelopesByRangeReq(t.Context(), 1, 1)
		},
		func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
			return client.SendExecutionPayloadEnvelopesByRootReq(t.Context(), [][32]byte{{1}})
		},
	} {
		sentinel := &blockResponseSentinel{response: response.Bytes()}
		client := &BeaconRpcP2P{ctx: t.Context(), sentinel: sentinel, beaconConfig: &cfg, ethClock: clock}
		envelopes, pid, err := request(client)
		require.ErrorContains(t, err, "more chunks than requested")
		require.ErrorIs(t, err, ErrInvalidResponse)
		require.Len(t, envelopes, 1)
		require.NotNil(t, envelopes[0].Message)
		require.Equal(t, "malicious-peer", pid)
		require.Equal(t, pid, sentinel.softBannedPeer)
		require.Equal(t, pid, sentinel.bannedPeer)
		require.Empty(t, sentinel.rewardedPeers, "a decoded prefix of an invalid answer earns no reward")
	}
}

func TestExecutionPayloadEnvelopeRequestsRejectResponseForEmptyRequest(t *testing.T) {
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	gloasDigest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&cfg)}
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, gloasDigest[:]...))

	for _, request := range []func(*BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error){
		func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
			return client.SendExecutionPayloadEnvelopesByRangeReq(t.Context(), 1, 0)
		},
		func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
			return client.SendExecutionPayloadEnvelopesByRootReq(t.Context(), nil)
		},
	} {
		sentinel := &blockResponseSentinel{response: response.Bytes()}
		client := &BeaconRpcP2P{ctx: t.Context(), sentinel: sentinel, beaconConfig: &cfg, ethClock: clock}
		envelopes, pid, err := request(client)
		require.ErrorContains(t, err, "more chunks than requested")
		require.ErrorIs(t, err, ErrInvalidResponse)
		require.Empty(t, envelopes)
		require.Equal(t, pid, sentinel.softBannedPeer)
	}
}

func TestExecutionPayloadEnvelopeRequestsRequireTheForkDigestOfTheSlot(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = cfg.FuluForkEpoch + 1
	cfg.HezeForkEpoch = cfg.GloasForkEpoch + 2
	cfg.BlobSchedule = []clparams.BlobParameters{
		{Epoch: cfg.GloasForkEpoch + 1, MaxBlobsPerBlock: 15},
		{Epoch: cfg.HezeForkEpoch + 1, MaxBlobsPerBlock: 18},
	}
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	gloas, heze := cfg.GloasForkEpoch, cfg.HezeForkEpoch
	for _, test := range []struct {
		name        string
		layout      clparams.StateVersion
		slotEpoch   uint64
		digestEpoch uint64
	}{
		{"Gloas", clparams.GloasVersion, gloas, gloas},
		{"Gloas after the blob change", clparams.GloasVersion, gloas + 1, gloas + 1},
		{"Heze", clparams.HezeVersion, heze, heze},
		{"Heze after the blob change", clparams.HezeVersion, heze + 1, heze + 1},
		{"digest from before the blob change", clparams.GloasVersion, gloas + 1, gloas},
		{"digest from after the blob change", clparams.HezeVersion, heze, heze + 1},
		{"Gloas digest and layout for a Heze slot", clparams.GloasVersion, heze, gloas + 1},
		{"Heze digest and layout for a Gloas slot", clparams.HezeVersion, gloas, heze},
	} {
		envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(&cfg, test.layout)}
		envelope.Message.BeaconBlockRoot = common.Hash{1}
		envelope.Message.Payload.SlotNumber = (test.slotEpoch+1)*cfg.SlotsPerEpoch - 1
		digest, err := clock.ComputeForkDigest(test.digestEpoch)
		require.NoError(t, err)
		slotDigest, err := clock.ComputeForkDigest(test.slotEpoch)
		require.NoError(t, err)
		accept := test.slotEpoch == test.digestEpoch
		require.Equal(t, accept, digest == slotDigest, test.name)
		var response bytes.Buffer
		require.NoError(t, ssz_snappy.EncodeAndWrite(&response, envelope, digest[:]...))

		for requestName, request := range map[string]func(*BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error){
			"by range": func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
				return client.SendExecutionPayloadEnvelopesByRangeReq(t.Context(), envelope.Message.Payload.SlotNumber, 1)
			},
			"by root": func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
				return client.SendExecutionPayloadEnvelopesByRootReq(t.Context(), [][32]byte{envelope.Message.BeaconBlockRoot})
			},
		} {
			t.Run(test.name+" "+requestName, func(t *testing.T) {
				sentinel := &blockResponseSentinel{response: response.Bytes()}
				client := &BeaconRpcP2P{ctx: t.Context(), sentinel: sentinel, beaconConfig: &cfg, ethClock: clock}
				got, pid, err := request(client)
				if accept {
					require.NoError(t, err)
					require.Len(t, got, 1)
					require.Equal(t, test.layout, got[0].Message.Payload.Version())
					require.Empty(t, sentinel.bannedPeer)
					require.Equal(t, []string{pid}, sentinel.rewardedPeers)
					return
				}
				require.ErrorIs(t, err, ErrInvalidResponse)
				require.ErrorContains(t, err, "fork digest")
				require.Empty(t, got)
				require.Empty(t, sentinel.bannedPeer)
				require.Empty(t, sentinel.rewardedPeers)
			})
		}
	}
}

type rawSSZ []byte

func (r rawSSZ) EncodeSSZ(dst []byte) ([]byte, error) {
	return append(dst, r...), nil
}

func (r rawSSZ) EncodingSizeSSZ() int {
	return len(r)
}

func TestSendExecutionPayloadEnvelopesByRangeReqReturnsValidatedPrefixOnError(t *testing.T) {
	testExecutionPayloadEnvelopeRequestReturnsValidatedPrefixOnError(t, func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
		return client.SendExecutionPayloadEnvelopesByRangeReq(context.Background(), 1, 2)
	})
}

func TestSendExecutionPayloadEnvelopesByRootReqReturnsValidatedPrefixOnError(t *testing.T) {
	testExecutionPayloadEnvelopeRequestReturnsValidatedPrefixOnError(t, func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
		return client.SendExecutionPayloadEnvelopesByRootReq(context.Background(), [][32]byte{{1}, {2}})
	})
}

func TestSendExecutionPayloadEnvelopesByRangeReqReturnsValidatedPrefixOnFramingError(t *testing.T) {
	testExecutionPayloadEnvelopeRequestReturnsValidatedPrefixOnFramingError(t, func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
		return client.SendExecutionPayloadEnvelopesByRangeReq(context.Background(), 1, 2)
	})
}

func TestSendExecutionPayloadEnvelopesByRootReqReturnsValidatedPrefixOnFramingError(t *testing.T) {
	testExecutionPayloadEnvelopeRequestReturnsValidatedPrefixOnFramingError(t, func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
		return client.SendExecutionPayloadEnvelopesByRootReq(context.Background(), [][32]byte{{1}, {2}})
	})
}

func TestExecutionPayloadEnvelopeRequestsPreservePrefixOnPeerError(t *testing.T) {
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	digest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	valid := gloasEnvelope(&cfg)
	for _, request := range []struct {
		name string
		call func(*BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error)
	}{
		{"by-root", func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
			return client.SendExecutionPayloadEnvelopesByRootReq(t.Context(), [][32]byte{{1}, {2}})
		}},
		{"by-range", func(client *BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
			return client.SendExecutionPayloadEnvelopesByRangeReq(t.Context(), 1, 2)
		}},
	} {
		for _, code := range []httpreqresp.ResponseCode{httpreqresp.ResponseCodeInvalidRequest, httpreqresp.ResponseCodeServerError, httpreqresp.ResponseCodeResourceUnavailable} {
			t.Run(request.name+"/"+code.String(), func(t *testing.T) {
				var response bytes.Buffer
				require.NoError(t, ssz_snappy.EncodeAndWrite(&response, valid, digest[:]...))
				require.NoError(t, ssz_snappy.EncodeAndWrite(&response, rawSSZ("unavailable"), byte(code)))
				sentinel := &blockResponseSentinel{response: response.Bytes()}
				client := &BeaconRpcP2P{ctx: t.Context(), sentinel: sentinel, beaconConfig: &cfg, ethClock: clock}
				envelopes, pid, err := request.call(client)
				var peerErr *httpreqresp.PeerResponseError
				require.ErrorAs(t, err, &peerErr)
				require.Equal(t, code, peerErr.Code)
				require.NotErrorIs(t, err, ErrInvalidResponse)
				require.Equal(t, "malicious-peer", pid)
				require.Len(t, envelopes, 1)
				require.Empty(t, sentinel.bannedPeer)
				require.Empty(t, sentinel.softBannedPeer)
			})
		}
	}
}

func testExecutionPayloadEnvelopeRequestReturnsValidatedPrefixOnFramingError(
	t *testing.T,
	request func(*BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error),
) {
	t.Helper()
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	gloasDigest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)

	valid := gloasEnvelope(&cfg)
	valid.Message.BeaconBlockRoot = common.HexToHash("0x01")
	for _, test := range []struct {
		name string
		tail []byte
	}{
		{"dangling response code", []byte{0}},
		{"truncated fork digest", []byte{0, 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var response bytes.Buffer
			require.NoError(t, ssz_snappy.EncodeAndWrite(&response, valid, gloasDigest[:]...))
			_, err := response.Write(test.tail)
			require.NoError(t, err)

			client := &BeaconRpcP2P{
				ctx:          context.Background(),
				sentinel:     &blockResponseSentinel{response: response.Bytes()},
				beaconConfig: &cfg,
				ethClock:     clock,
			}
			envelopes, pid, err := request(client)
			require.ErrorIs(t, err, ErrInvalidResponse)
			require.Equal(t, "malicious-peer", pid)
			require.Len(t, envelopes, 1)
			require.Equal(t, valid.Message.BeaconBlockRoot, envelopes[0].Message.BeaconBlockRoot)
		})
	}
}

func TestExecutionPayloadEnvelopeRequestsMarkTruncatedResponse(t *testing.T) {
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	gloasDigest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)

	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&cfg)}
	var full bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&full, envelope, gloasDigest[:]...))
	var invalid bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&invalid, rawSSZ{0}, gloasDigest[:]...))

	corrupt := bytes.Clone(full.Bytes())
	corrupt[len(corrupt)-1] ^= 0xff

	// The chunk declares 1 byte; its frames end exactly at snappy.MaxEncodedLen(1) = 33 bytes
	// (stream header + 19-byte skippable frame), so the limit reader reports io.EOF while the
	// response still holds unread bytes.
	atCap := append(bytes.Clone(gloasDigest[:]), 1)
	atCap = append(atCap, 0xff, 0x06, 0x00, 0x00, 's', 'N', 'a', 'P', 'p', 'Y', 0xfe, 19, 0, 0)
	atCap = append(atCap, make([]byte, 19)...)
	atCap = append(atCap, 0x00)

	for _, test := range []struct {
		name       string
		response   []byte
		incomplete bool
	}{
		{"complete chunk with corrupt snappy frame", corrupt, false},
		{"cut inside chunk", full.Bytes()[:full.Len()-1], true},
		{"cut inside fork digest", full.Bytes()[:2], true},
		{"cut after fork digest", full.Bytes()[:4], true},
		{"complete chunk fails decode", invalid.Bytes(), false},
		{"compressed bytes exceed the cap", atCap, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := &BeaconRpcP2P{
				ctx:          context.Background(),
				sentinel:     &blockResponseSentinel{response: test.response},
				beaconConfig: &cfg,
				ethClock:     clock,
			}
			_, _, err := client.SendExecutionPayloadEnvelopesByRootReq(context.Background(), [][32]byte{{1}})
			require.ErrorIs(t, err, ErrInvalidResponse)
			require.Equal(t, test.incomplete, errors.Is(err, ErrIncompleteResponse))
		})
	}
}

func testExecutionPayloadEnvelopeRequestReturnsValidatedPrefixOnError(
	t *testing.T,
	request func(*BeaconRpcP2P) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error),
) {
	t.Helper()
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.MaxBuilderDepositRequestsPerPayload = 1
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	gloasDigest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	fuluDigest, err := clock.ComputeForkDigest(cfg.FuluForkEpoch)
	require.NoError(t, err)

	valid := gloasEnvelope(&cfg)
	valid.Message.BeaconBlockRoot = common.HexToHash("0x01")
	unsupported := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&cfg)}
	configInvalid := gloasEnvelope(&cfg)
	slotBeforeGloas := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(&cfg)}
	configInvalid.Message.ExecutionRequests.BuilderDeposits.Append(&solid.BuilderDepositRequest{})
	configInvalid.Message.ExecutionRequests.BuilderDeposits.Append(&solid.BuilderDepositRequest{})

	tests := []struct {
		name    string
		invalid ssz.Marshaler
		digest  [4]byte
	}{
		{name: "unsupported version", invalid: unsupported, digest: fuluDigest},
		{name: "malformed SSZ", invalid: rawSSZ{0}, digest: gloasDigest},
		{name: "config invalid", invalid: configInvalid, digest: gloasDigest},
		{name: "digest of another slot", invalid: slotBeforeGloas, digest: gloasDigest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var response bytes.Buffer
			require.NoError(t, ssz_snappy.EncodeAndWrite(&response, valid, gloasDigest[:]...))
			require.NoError(t, response.WriteByte(0))
			require.NoError(t, ssz_snappy.EncodeAndWrite(&response, tt.invalid, tt.digest[:]...))

			client := &BeaconRpcP2P{
				ctx:          context.Background(),
				sentinel:     &blockResponseSentinel{response: response.Bytes()},
				beaconConfig: &cfg,
				ethClock:     clock,
			}
			envelopes, pid, err := request(client)
			require.ErrorIs(t, err, ErrInvalidResponse)
			require.Equal(t, "malicious-peer", pid)
			require.Len(t, envelopes, 1)
			require.Equal(t, valid.Message.BeaconBlockRoot, envelopes[0].Message.BeaconBlockRoot)
		})
	}
}

func TestMaxRequestPayloadsFallback(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxRequestPayloads = 0
	cfg.MaxRequestBlocksDeneb = 17
	rpc := &BeaconRpcP2P{beaconConfig: &cfg}

	require.Equal(t, uint64(17), rpc.MaxRequestPayloads())

	_, _, err := rpc.SendExecutionPayloadEnvelopesByRootReq(context.Background(), make([][32]byte, 18))
	require.ErrorContains(t, err, "17")
}

func blockForksClient(t *testing.T) *BeaconRpcP2P {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
	cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = 0, 0, 0
	cfg.GloasForkEpoch, cfg.HezeForkEpoch = 1, 5
	cfg.BlobSchedule = []clparams.BlobParameters{{Epoch: 6, MaxBlobsPerBlock: 15}}
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{1}, &cfg)
	return &BeaconRpcP2P{ctx: t.Context(), beaconConfig: &cfg, ethClock: clock}
}

func TestBeaconBlocksRejectWrongSlotDigest(t *testing.T) {
	client := blockForksClient(t)
	cfg := client.beaconConfig
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.HezeVersion)
	block.Block.Slot = 6 * cfg.SlotsPerEpoch
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	stale, err := client.ethClock.ComputeForkDigest(5)
	require.NoError(t, err)
	current, err := client.ethClock.ComputeForkDigest(6)
	require.NoError(t, err)
	require.NotEqual(t, current, stale)
	response := encodeChunk(t, stale, block)

	for _, method := range []string{"range", "directed range", "root"} {
		t.Run(method, func(t *testing.T) {
			sentinel := &blockResponseSentinel{response: response}
			client.sentinel = sentinel
			var blocks []*cltypes.SignedBeaconBlock
			var err error
			peer := "directed-peer"
			switch method {
			case "range":
				blocks, peer, err = client.SendBeaconBlocksByRangeReq(t.Context(), block.Block.Slot, 1)
			case "directed range":
				blocks, err = client.SendBeaconBlocksByRangeReqToPeer(t.Context(), peer, block.Block.Slot, 1)
			case "root":
				blocks, peer, err = client.SendBeaconBlocksByRootReq(t.Context(), [][32]byte{root})
			}
			require.ErrorIs(t, err, ErrInvalidResponse)
			require.ErrorContains(t, err, "fork digest")
			require.Nil(t, blocks)
			require.Equal(t, peer, sentinel.bannedPeer)
			require.Empty(t, sentinel.rewardedPeers)
		})
	}
}

func TestBeaconBlocksByRootChecksRequestedBlocks(t *testing.T) {
	client := blockForksClient(t)
	cfg := client.beaconConfig
	chunkFor := func(version clparams.StateVersion) ([32]byte, []byte) {
		epoch := cfg.GetForkEpochByVersion(version)
		block := cltypes.NewSignedBeaconBlock(cfg, version)
		block.Block.Slot = epoch * cfg.SlotsPerEpoch
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		digest, err := client.ethClock.ComputeForkDigest(epoch)
		require.NoError(t, err)
		return root, encodeChunk(t, digest, block)
	}
	fuluRoot, fulu := chunkFor(clparams.FuluVersion)
	_, unrequested := chunkFor(clparams.GloasVersion)
	hezeRoot, heze := chunkFor(clparams.HezeVersion)
	roots := [][32]byte{fuluRoot, hezeRoot, {1}}
	for _, tc := range []struct {
		name  string
		ask   [][32]byte
		reply [][]byte
		valid bool
	}{
		{"partial unordered", roots, [][]byte{heze, fulu}, true},
		{"requested twice", [][32]byte{hezeRoot, hezeRoot}, [][]byte{heze, heze}, true},
		{"unrequested", roots, [][]byte{fulu, unrequested}, false},
		{"repeated", roots, [][]byte{heze, heze}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sentinel := &blockResponseSentinel{response: bytes.Join(tc.reply, []byte{0})}
			client.sentinel = sentinel
			blocks, peer, err := client.SendBeaconBlocksByRootReq(t.Context(), tc.ask)
			if tc.valid {
				require.NoError(t, err)
				require.Len(t, blocks, 2)
				require.Equal(t, clparams.HezeVersion, blocks[0].Version())
				second, err := blocks[1].Block.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, tc.ask[0], second)
				require.Empty(t, sentinel.bannedPeer)
				require.Empty(t, sentinel.softBannedPeer)
				require.Equal(t, []string{peer}, sentinel.rewardedPeers)
				return
			}
			require.ErrorIs(t, err, ErrInvalidResponse)
			require.Nil(t, blocks)
			require.Equal(t, peer, sentinel.softBannedPeer)
			require.Empty(t, sentinel.rewardedPeers)
		})
	}
}

func TestSendBeaconBlocksByRangeReqRejectsForkSchemaSlotMismatch(t *testing.T) {
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)

	gloasDigest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)

	slot := (cfg.FuluForkEpoch + 1) * cfg.SlotsPerEpoch
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	block.Block.Slot = slot

	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, block, gloasDigest[:]...))

	sentinel := &blockResponseSentinel{response: response.Bytes()}
	client := &BeaconRpcP2P{
		ctx:          context.Background(),
		sentinel:     sentinel,
		beaconConfig: &cfg,
		ethClock:     clock,
	}

	blocks, pid, err := client.SendBeaconBlocksByRangeReq(context.Background(), slot, 1)
	require.ErrorIs(t, err, errBlockForkSchemaSlotMismatch)
	require.Nil(t, blocks)
	require.Equal(t, "malicious-peer", pid)
	require.Equal(t, "malicious-peer", sentinel.bannedPeer)
	require.Equal(t, []uint64{communication.MaxWireResponseBytes(int(clparams.MaxPayloadSize), 1)}, sentinel.maxResponseBytes)
}

func TestBeaconBlocksByRangeResponseSlots(t *testing.T) {
	client, _ := testClient(t, clparams.FuluVersion)
	start := client.beaconConfig.FuluForkEpoch*client.beaconConfig.SlotsPerEpoch + 1
	const count = 3
	for _, tc := range []struct {
		name    string
		start   uint64
		slots   []uint64
		wantErr string
	}{
		{name: "before start", start: start, slots: []uint64{start - 1}, wantErr: "outside requested range"},
		{name: "at exclusive end", start: start, slots: []uint64{start, start + count}, wantErr: "outside requested range"},
		{name: "duplicate slot", start: start, slots: []uint64{start, start + 1, start + 1}, wantErr: "slots not strictly increasing"},
		{name: "descending slots", start: start, slots: []uint64{start, start + 2, start + 1}, wantErr: "slots not strictly increasing"},
		{name: "skipped slot", start: start, slots: []uint64{start, start + count - 1}},
		{name: "last representable slot", start: math.MaxUint64 - 2, slots: []uint64{math.MaxUint64}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var response bytes.Buffer
			for i, slot := range tc.slots {
				if i > 0 {
					require.NoError(t, response.WriteByte(0))
				}
				block := cltypes.NewSignedBeaconBlock(client.beaconConfig, clparams.FuluVersion)
				block.Block.Slot = slot
				digest, err := client.ethClock.ComputeForkDigest(slot / client.beaconConfig.SlotsPerEpoch)
				require.NoError(t, err)
				require.NoError(t, ssz_snappy.EncodeAndWrite(&response, block, digest[:]...))
			}
			sentinel := &blockResponseSentinel{response: response.Bytes()}
			client.sentinel = sentinel
			blocks, peer, err := client.SendBeaconBlocksByRangeReq(t.Context(), tc.start, count)
			require.Equal(t, "malicious-peer", peer)
			if tc.wantErr == "" {
				require.NoError(t, err)
				require.Len(t, blocks, len(tc.slots))
				require.Equal(t, []string{peer}, sentinel.rewardedPeers)
				return
			}
			require.ErrorIs(t, err, ErrInvalidResponse)
			require.ErrorContains(t, err, tc.wantErr)
			require.Nil(t, blocks)
			require.Equal(t, peer, sentinel.softBannedPeer)
			require.Empty(t, sentinel.bannedPeer)
			require.Empty(t, sentinel.rewardedPeers)
		})
	}
}

func TestSendBeaconBlocksByRangeReqRejectsDanglingResponseCodeWithoutPartialResult(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	fuluDigest, err := clock.ComputeForkDigest(cfg.FuluForkEpoch)
	require.NoError(t, err)

	slot := cfg.FuluForkEpoch * cfg.SlotsPerEpoch
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.FuluVersion)
	block.Block.Slot = slot
	var response bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&response, block, fuluDigest[:]...))
	require.NoError(t, response.WriteByte(0))

	client := &BeaconRpcP2P{
		ctx:          context.Background(),
		sentinel:     &blockResponseSentinel{response: response.Bytes()},
		beaconConfig: &cfg,
		ethClock:     clock,
	}
	blocks, pid, err := client.SendBeaconBlocksByRangeReq(context.Background(), slot, 1)
	require.Error(t, err)
	require.Nil(t, blocks)
	require.Equal(t, "malicious-peer", pid)
}

func TestSendBeaconBlocksByRangeReqToPeerUsesThatPeer(t *testing.T) {
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	fuluDigest, err := clock.ComputeForkDigest(cfg.FuluForkEpoch)
	require.NoError(t, err)
	gloasDigest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	slot := (cfg.FuluForkEpoch + 1) * cfg.SlotsPerEpoch
	fuluBlock := cltypes.NewSignedBeaconBlock(&cfg, clparams.FuluVersion)
	fuluBlock.Block.Slot = slot
	var encoded bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&encoded, fuluBlock, fuluDigest[:]...))
	fuluChunk := encoded.Bytes()
	gloasBlock := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	gloasBlock.Block.Slot = slot
	newClient := func(response []byte) (*BeaconRpcP2P, *blockResponseSentinel) {
		sentinel := &blockResponseSentinel{response: response}
		return &BeaconRpcP2P{ctx: t.Context(), sentinel: sentinel, beaconConfig: &cfg, ethClock: clock}, sentinel
	}

	t.Run("asks the given peer for the range", func(t *testing.T) {
		client, sentinel := newClient(fuluChunk)

		blocks, err := client.SendBeaconBlocksByRangeReqToPeer(t.Context(), "directed-peer", slot, 5)

		require.NoError(t, err)
		require.Len(t, blocks, 1)
		require.Equal(t, slot, blocks[0].Block.Slot)
		require.Equal(t, []string{"directed-peer"}, sentinel.askedPeers)
		require.Equal(t, []string{blocksByRangeTopic}, sentinel.topics)
		require.Equal(t, []uint64{communication.MaxWireResponseBytes(int(clparams.MaxPayloadSize), 5)}, sentinel.maxResponseBytes)
		require.Len(t, sentinel.requestData, 1)
		wireRequest := &cltypes.BeaconBlocksByRangeRequest{}
		require.NoError(t, ssz_snappy.DecodeAndReadNoForkDigest(bytes.NewReader(sentinel.requestData[0]), wireRequest, clparams.FuluVersion))
		require.Equal(t, &cltypes.BeaconBlocksByRangeRequest{StartSlot: slot, Count: 5, Step: 1}, wireRequest)
	})

	t.Run("rejects a block whose fork schema disagrees with its slot", func(t *testing.T) {
		var response bytes.Buffer
		require.NoError(t, ssz_snappy.EncodeAndWrite(&response, gloasBlock, gloasDigest[:]...))
		client, sentinel := newClient(response.Bytes())

		blocks, err := client.SendBeaconBlocksByRangeReqToPeer(t.Context(), "directed-peer", slot, 1)

		require.ErrorIs(t, err, errBlockForkSchemaSlotMismatch)
		require.Nil(t, blocks)
		require.Equal(t, "directed-peer", sentinel.bannedPeer)
	})

	t.Run("uses the peer-count grace for an out-of-range block", func(t *testing.T) {
		client, sentinel := newClient(fuluChunk)

		blocks, err := client.SendBeaconBlocksByRangeReqToPeer(t.Context(), "directed-peer", slot+1, 1)

		require.ErrorIs(t, err, ErrInvalidResponse)
		require.Nil(t, blocks)
		require.Equal(t, "directed-peer", sentinel.softBannedPeer)
		require.Empty(t, sentinel.bannedPeer)
		require.Empty(t, sentinel.rewardedPeers)
	})

	t.Run("rejects more chunks than requested", func(t *testing.T) {
		twoChunks := bytes.Join([][]byte{fuluChunk, fuluChunk}, []byte{0})
		client, sentinel := newClient(twoChunks)

		blocks, err := client.SendBeaconBlocksByRangeReqToPeer(t.Context(), "directed-peer", slot, 1)

		require.ErrorIs(t, err, ErrInvalidResponse)
		require.ErrorContains(t, err, "more chunks than requested")
		require.Nil(t, blocks)
		require.Equal(t, "directed-peer", sentinel.softBannedPeer)
		require.Equal(t, "directed-peer", sentinel.bannedPeer)
	})
}

func TestSendBeaconBlocksByRangeReqDecodesChunksAcrossForkBoundary(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = cfg.FuluForkEpoch + 1
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	boundarySlot := cfg.GloasForkEpoch * cfg.SlotsPerEpoch

	var response bytes.Buffer
	for i, version := range []clparams.StateVersion{clparams.FuluVersion, clparams.GloasVersion} {
		block := cltypes.NewSignedBeaconBlock(&cfg, version)
		block.Block.Slot = boundarySlot - 1 + uint64(i)
		digest, err := clock.ComputeForkDigest(block.Block.Slot / cfg.SlotsPerEpoch)
		require.NoError(t, err)
		if i > 0 {
			require.NoError(t, response.WriteByte(0))
		}
		require.NoError(t, ssz_snappy.EncodeAndWrite(&response, block, digest[:]...))
	}

	sentinel := &blockResponseSentinel{response: response.Bytes()}
	client := &BeaconRpcP2P{ctx: t.Context(), sentinel: sentinel, beaconConfig: &cfg, ethClock: clock}
	blocks, _, err := client.SendBeaconBlocksByRangeReq(t.Context(), boundarySlot-1, 2)
	require.NoError(t, err)
	require.Len(t, blocks, 2)
	require.Equal(t, clparams.FuluVersion, blocks[0].Version())
	require.Equal(t, boundarySlot-1, blocks[0].Block.Slot)
	require.Equal(t, clparams.GloasVersion, blocks[1].Version())
	require.Equal(t, boundarySlot, blocks[1].Block.Slot)
	require.Empty(t, sentinel.bannedPeer)
}

// TestNewBeaconRpcP2PStopsPeerGoroutinesWhenContextEnds pins that a client's peer refresh loop
// stops once its ctx is cancelled: four clients, none left. A genesis of now keeps the clock at
// Phase0, so the loop's first run returns before it asks the sentinel for anything.
func TestNewBeaconRpcP2PStopsPeerGoroutinesWhenContextEnds(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	cfg := clparams.MainnetBeaconConfig
	clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix()), common.Hash{}, &cfg)
	ctx, cancel := context.WithCancel(context.Background())
	for range 4 {
		NewBeaconRpcP2P(ctx, &emptyColumnResponseSentinel{}, &cfg, clock)
	}
	cancel()
}

func TestMaxRequestPayloadsFitsABufferedResponse(t *testing.T) {
	r := &BeaconRpcP2P{beaconConfig: &clparams.BeaconChainConfig{MaxRequestPayloads: 128}}
	require.EqualValues(t, httpreqresp.MaxResponseChunks, r.MaxRequestPayloads())
	r = &BeaconRpcP2P{beaconConfig: &clparams.BeaconChainConfig{MaxRequestPayloads: 8}}
	require.EqualValues(t, 8, r.MaxRequestPayloads())
}

// A peer is rewarded for a data answer only once the answer decodes to at least one item: raw bytes
// can be junk.
func TestDecodedDataAnswerRewardsThePeer(t *testing.T) {
	cfg := mainnetConfigGloasBeforeHeze()
	cfg.InitializeForkSchedule()
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, &cfg)
	fuluDigest, err := clock.ComputeForkDigest(cfg.FuluForkEpoch)
	require.NoError(t, err)
	slot := (cfg.FuluForkEpoch + 1) * cfg.SlotsPerEpoch
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.FuluVersion)
	block.Block.Slot = slot
	var valid bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&valid, block, fuluDigest[:]...))
	var notABlock bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&notABlock, cltypes.NewEth1Data(), fuluDigest[:]...))

	for _, tc := range []struct {
		name     string
		response []byte
		rewarded []string
	}{
		{"decoded block", valid.Bytes(), []string{"peer"}},
		{"truncated fork digest", []byte{0x00, 0x01}, nil},
		{"framed chunk that is not a block", notABlock.Bytes(), nil},
		{"empty answer", nil, nil},
	} {
		sentinel := &blockResponseSentinel{response: tc.response}
		client := &BeaconRpcP2P{ctx: t.Context(), sentinel: sentinel, beaconConfig: &cfg, ethClock: clock}
		_, _ = client.SendBeaconBlocksByRangeReqToPeer(t.Context(), "peer", slot, 1)
		require.Equal(t, tc.rewarded, sentinel.rewardedPeers, tc.name)
	}

	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	earlier := cltypes.NewSignedBeaconBlock(&cfg, clparams.FuluVersion)
	earlier.Block.Slot = slot - 1
	earlierRoot, err := earlier.Block.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, valid.WriteByte(0))
	require.NoError(t, ssz_snappy.EncodeAndWrite(&valid, earlier, fuluDigest[:]...))
	blockSentinel := &blockResponseSentinel{response: valid.Bytes()}
	blockClient := &BeaconRpcP2P{ctx: t.Context(), sentinel: blockSentinel, beaconConfig: &cfg, ethClock: clock}
	blocks, blockPeer, err := blockClient.SendBeaconBlocksByRootReq(t.Context(), [][32]byte{blockRoot, earlierRoot})
	require.NoError(t, err)
	require.Len(t, blocks, 2)
	require.Equal(t, slot, blocks[0].Block.Slot)
	require.Equal(t, earlier.Block.Slot, blocks[1].Block.Slot)
	require.Equal(t, []string{blockPeer}, blockSentinel.rewardedPeers)

	denebDigest, err := clock.ComputeForkDigest(cfg.DenebForkEpoch)
	require.NoError(t, err)
	sidecar := &cltypes.BlobSidecar{
		SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}},
		CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
	}
	var blobResponse bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&blobResponse, sidecar, denebDigest[:]...))
	blobSentinel := &blockResponseSentinel{response: blobResponse.Bytes()}
	blobClient := &BeaconRpcP2P{ctx: t.Context(), sentinel: blobSentinel, beaconConfig: &cfg, ethClock: clock}
	blobRequest := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](1, 40)
	blobRequest.Append(&cltypes.BlobIdentifier{})
	blobs, blobPid, err := blobClient.SendBlobsSidecarByIdentifierReq(t.Context(), blobRequest)
	require.NoError(t, err)
	require.Len(t, blobs, 1)
	require.Equal(t, []string{blobPid}, blobSentinel.rewardedPeers)

	gloasDigest, err := clock.ComputeForkDigest(cfg.GloasForkEpoch)
	require.NoError(t, err)
	envelope := gloasEnvelope(&cfg)
	envelope.Message.BeaconBlockRoot = common.Hash{1}
	var envelopeResponse bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&envelopeResponse, envelope, gloasDigest[:]...))
	sentinel := &blockResponseSentinel{response: envelopeResponse.Bytes()}
	client := &BeaconRpcP2P{ctx: t.Context(), sentinel: sentinel, beaconConfig: &cfg, ethClock: clock}
	envelopes, pid, err := client.SendExecutionPayloadEnvelopesByRootReq(t.Context(), [][32]byte{envelope.Message.BeaconBlockRoot})
	require.NoError(t, err)
	require.Len(t, envelopes, 1)
	require.Equal(t, []string{pid}, sentinel.rewardedPeers)
}

func mainnetConfigGloasBeforeHeze() clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = cfg.FarFutureEpoch/cfg.SlotsPerEpoch - 1
	return cfg
}

func gloasEnvelope(cfg *clparams.BeaconChainConfig) *cltypes.SignedExecutionPayloadEnvelope {
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
	envelope.Message.Payload.SlotNumber = cfg.GloasForkEpoch * cfg.SlotsPerEpoch
	return envelope
}
