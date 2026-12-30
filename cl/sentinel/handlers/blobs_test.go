// Copyright 2024 The Erigon Authors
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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"testing"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/snappypool"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/node/ethconfig"
)

func TestBlobsByRangeRequestCost(t *testing.T) {
	for _, tc := range []struct {
		count uint64
		cost  int
	}{
		{0, 0},
		{1, 8},
		{2, 17},
		{8, 71},
		{9, 71},
		{math.MaxUint64 - 100, 71},
		{1 << 60, 71},
		{1 << 63, 71},
	} {
		t.Run(fmt.Sprint(tc.count), func(t *testing.T) {
			_, db := setupStore(t)
			cfg := clparams.MainnetBeaconConfig
			cfg.BlobSchedule = []clparams.BlobParameters{{Epoch: 0, MaxBlobsPerBlock: 9}}
			c := &ConsensusHandlers{ctx: t.Context(), indiciesDB: db, beaconConfig: &cfg, ethClock: getEthClock(t), rateLimiter: newPeerRateLimiter()}
			proto := communication.BlobSidecarByRangeProtocolV1
			stream := newHandlerTestStream(t, proto, &cltypes.BlobsByRangeRequest{StartSlot: 100, Count: tc.count})
			bucket := admitHandlerTestRequest(t, c, stream)

			require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByRangeHandlerDeneb))
			require.Empty(t, stream.response.Bytes())
			require.Equal(t, bucket.maxTokens-1-float64(tc.cost), bucket.tokens)
		})
	}
}

func TestBlobsByIdentifiersRequestCost(t *testing.T) {
	for _, tc := range []struct{ count, cost int }{{0, 0}, {1, 0}, {3, 2}, {72, 71}, {73, 71}} {
		t.Run(fmt.Sprint(tc.count), func(t *testing.T) {
			_, db := setupStore(t)
			cfg := clparams.MainnetBeaconConfig
			c := &ConsensusHandlers{
				ctx: t.Context(), indiciesDB: db, beaconConfig: &cfg,
				ethClock: getEthClock(t), rateLimiter: newPeerRateLimiter(),
			}
			req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](tc.count, 40)
			for i := range tc.count {
				req.Append(&cltypes.BlobIdentifier{BlockRoot: common.Hash{0xff}, Index: uint64(i)})
			}
			stream := newHandlerTestStream(t, communication.BlobSidecarByRootProtocolV1, req)
			bucket := admitHandlerTestRequest(t, c, stream)
			require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByIdsHandlerDeneb))
			require.Empty(t, stream.response.Bytes())
			require.Equal(t, bucket.maxTokens-1-float64(tc.cost), bucket.tokens)
		})
	}
}

func TestBlobsByRangeRejectsOverflow(t *testing.T) {
	_, db := setupStore(t)
	cfg := clparams.MainnetBeaconConfig
	c := &ConsensusHandlers{ctx: t.Context(), indiciesDB: db, beaconConfig: &cfg, rateLimiter: newPeerRateLimiter()}
	stream := newHandlerTestStream(t, communication.BlobSidecarByRangeProtocolV1,
		&cltypes.BlobsByRangeRequest{StartSlot: math.MaxUint64 - 1, Count: 2})
	require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByRangeHandlerDeneb))
	code, err := stream.response.ReadByte()
	require.NoError(t, err)
	require.Equal(t, byte(InvalidRequestPrefix), code)
}

func TestBlobsByIdentifiersSkipsDuplicatesAndUnavailable(t *testing.T) {
	for _, first := range []string{"duplicate", "unknown", "post Fulu"} {
		t.Run(first, func(t *testing.T) {
			_, db := setupStore(t)
			store := tests.NewMockBlockReader()
			cfg := clparams.MainnetBeaconConfig
			tx, err := db.BeginRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			block := populateDatabaseWithBlocks(t, store, tx, 100, 0)[0]
			fuluBlock := populateDatabaseWithBlocks(t, store, tx, cfg.FuluForkEpoch*cfg.SlotsPerEpoch, 0)[0]
			require.NoError(t, tx.Commit())
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			fuluRoot, err := fuluBlock.Block.HashSSZ()
			require.NoError(t, err)
			blobDB := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			storage := blob_storage.NewBlobStore(blobDB, afero.NewMemMapFs())
			sidecars := getTestBlobSidecars(block.SignedBeaconBlockHeader())
			require.NoError(t, storage.WriteBlobSidecars(t.Context(), root, sidecars))
			require.NoError(t, storage.WriteBlobSidecars(t.Context(), fuluRoot, getTestBlobSidecars(fuluBlock.SignedBeaconBlockHeader())))
			c := &ConsensusHandlers{
				ctx: t.Context(), indiciesDB: db, beaconConfig: &cfg,
				blobsStorage: storage, ethClock: getEthClock(t), rateLimiter: newPeerRateLimiter(),
			}
			req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](3, 40)
			switch first {
			case "duplicate":
				req.Append(&cltypes.BlobIdentifier{BlockRoot: root, Index: 0})
			case "unknown":
				req.Append(&cltypes.BlobIdentifier{BlockRoot: common.Hash{0xff}, Index: 0})
			case "post Fulu":
				req.Append(&cltypes.BlobIdentifier{BlockRoot: fuluRoot, Index: 0})
			}
			req.Append(&cltypes.BlobIdentifier{BlockRoot: root, Index: 0})
			req.Append(&cltypes.BlobIdentifier{BlockRoot: root, Index: 1})
			stream := newHandlerTestStream(t, communication.BlobSidecarByRootProtocolV1, req)
			require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByIdsHandlerDeneb))
			var indices []uint64
			for stream.response.Len() > 0 {
				code, err := stream.response.ReadByte()
				require.NoError(t, err)
				require.Equal(t, byte(SuccessfulResponsePrefix), code)
				sidecar := new(cltypes.BlobSidecar)
				require.NoError(t, decodeAndRead(&stream.response, sidecar, c.ethClock))
				indices = append(indices, sidecar.Index)
			}
			require.Equal(t, []uint64{0, 1}, indices)
		})
	}
}

func TestBlobsByIdentifiersRequestLimit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	for _, tc := range []struct {
		name  string
		epoch uint64
		limit int
	}{
		{"before Deneb", cfg.DenebForkEpoch - 1, int(cfg.MaxRequestBlobSidecars)},
		{"Deneb", cfg.ElectraForkEpoch - 1, int(cfg.MaxRequestBlobSidecars)},
		{"Electra", cfg.ElectraForkEpoch, int(cfg.MaxRequestBlobSidecarsElectra)},
		{"Fulu", cfg.FuluForkEpoch, int(cfg.MaxRequestBlobSidecarsElectra)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, count := range []int{tc.limit, tc.limit + 1} {
				t.Run(fmt.Sprint(count), func(t *testing.T) {
					_, db := setupStore(t)
					clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
					clock.EXPECT().GetCurrentEpoch().Return(tc.epoch).AnyTimes()
					c := &ConsensusHandlers{
						ctx: t.Context(), indiciesDB: db, beaconConfig: &cfg,
						ethClock: clock, rateLimiter: newPeerRateLimiter(),
					}
					req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](count, 40)
					for range count {
						req.Append(&cltypes.BlobIdentifier{BlockRoot: common.Hash{0xff}})
					}
					stream := newHandlerTestStream(t, communication.BlobSidecarByRootProtocolV1, req)
					require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByIdsHandlerDeneb))
					if count > tc.limit {
						code, err := stream.response.ReadByte()
						require.NoError(t, err)
						require.Equal(t, byte(InvalidRequestPrefix), code)
						return
					}
					require.Zero(t, stream.response.Len())
				})
			}
		})
	}
}

func TestBlobsByIdentifiersRejectsOversizedPrefix(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	identifierSize := uint64(new(cltypes.BlobIdentifier).EncodingSizeSSZ())
	for _, tc := range []struct {
		name  string
		epoch uint64
		size  uint64
	}{
		{"Deneb", cfg.DenebForkEpoch, cfg.MaxRequestBlobSidecars*identifierSize + 1},
		{"Electra", cfg.ElectraForkEpoch, cfg.MaxRequestBlobSidecarsElectra*identifierSize + 1},
		{"above global limit", cfg.ElectraForkEpoch, clparams.MaxPayloadSize + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
			clock.EXPECT().GetCurrentEpoch().Return(tc.epoch)
			c := &ConsensusHandlers{beaconConfig: &cfg, ethClock: clock}
			stream := &envelopeHandlerStream{request: bytes.NewReader(binary.AppendUvarint(nil, tc.size))}
			require.NoError(t, c.blobsSidecarsByIdsHandlerDeneb(stream))
			code, err := stream.response.ReadByte()
			require.NoError(t, err)
			require.Equal(t, byte(InvalidRequestPrefix), code)
		})
	}
}

func getTestBlobSidecars(blockHeader *cltypes.SignedBeaconBlockHeader) []*cltypes.BlobSidecar {
	return testBlobSidecars(blockHeader, 4)
}

func testBlobSidecars(blockHeader *cltypes.SignedBeaconBlockHeader, count int) []*cltypes.BlobSidecar {
	out := []*cltypes.BlobSidecar{}
	for i := range count {
		out = append(out, cltypes.NewBlobSidecar(
			uint64(i),
			&cltypes.Blob{byte(i)},
			common.Bytes48{byte(i)},
			common.Bytes48{byte(i)},
			blockHeader,
			solid.NewHashVector(cltypes.CommitmentBranchSize),
		))
	}
	return out
}

func TestBlobsByRangeHandler(t *testing.T) {
	ctx := context.Background()

	host, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host.Close() })

	host1, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host1.Close() })

	err = host.Connect(ctx, peer.AddrInfo{
		ID:    host1.ID(),
		Addrs: host1.Addrs(),
	})
	require.NoError(t, err)

	blobDb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

	_, indiciesDB := setupStore(t)
	store := tests.NewMockBlockReader()

	tx, err := indiciesDB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	startSlot := uint64(100)
	count := uint64(10)

	expBlocks := populateDatabaseWithBlocks(t, store, tx, startSlot, count)
	h := expBlocks[0].SignedBeaconBlockHeader()
	sidecars := getTestBlobSidecars(h)
	_, beaconCfg := clparams.GetConfigsByNetwork(1)
	blobStorage := blob_storage.NewBlobStore(blobDb, afero.NewMemMapFs())
	r, _ := h.Header.HashSSZ()
	require.NoError(t, blobStorage.WriteBlobSidecars(ctx, r, sidecars))

	require.NoError(t, tx.Commit())

	ethClock := getEthClock(t)
	c := NewConsensusHandlers(
		ctx,
		store,
		indiciesDB,
		host,
		&clparams.NetworkConfig{},
		nil,
		beaconCfg,
		ethClock,
		nil, &mock_services.ForkChoiceStorageMock{}, blobStorage, nil, nil, nil, true, nil,
	)
	c.Start()
	req := &cltypes.BlobsByRangeRequest{
		StartSlot: h.Header.Slot,
		Count:     1,
	}

	var reqBuf bytes.Buffer
	if err := ssz_snappy.EncodeAndWrite(&reqBuf, req); err != nil {
		return
	}

	reqData := bytes.Clone(reqBuf.Bytes())
	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.BlobSidecarByRangeProtocolV1))
	require.NoError(t, err)

	_, err = stream.Write(reqData)
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())

	firstByte := make([]byte, 1)
	_, err = stream.Read(firstByte)
	require.NoError(t, err)
	require.Equal(t, firstByte[0], byte(0))

	sr := snappypool.Reader(stream)
	defer snappypool.PutReader(sr)
	for i := range sidecars {
		forkDigest := make([]byte, 4)
		_, err := stream.Read(forkDigest)
		if err != nil && err != io.EOF { //nolint:errorlint // intentional bare sentinel check
			require.NoError(t, err)
		}

		encodedLn, err := ssz_snappy.ReadUvarint(stream)
		require.NoError(t, err)

		raw := make([]byte, encodedLn)
		sr.Reset(stream)
		bytesRead := 0
		for bytesRead < int(encodedLn) {
			n, err := sr.Read(raw[bytesRead:])
			if err != nil {
				require.NoError(t, err)
			}
			bytesRead += n
		}
		// Fork digests
		respForkDigest := binary.BigEndian.Uint32(forkDigest)
		if respForkDigest == 0 {
			require.NoError(t, errors.New("null fork digest"))
		}
		version, err := ethClock.StateVersionByForkDigest(utils.Uint32ToBytes4(respForkDigest))
		if err != nil {
			require.NoError(t, err)
		}

		sidecar := &cltypes.BlobSidecar{}
		if err = sidecar.DecodeSSZ(raw, int(version)); err != nil {
			require.NoError(t, err)
			return
		}
		require.Equal(t, sidecars[i], sidecar)
		if _, err := stream.Read(make([]byte, 1)); err != nil && err != io.EOF { //nolint:errorlint // intentional bare sentinel check
			require.NoError(t, err)
		}
	}

	_, err = stream.Read(make([]byte, 1))
	if err != io.EOF { //nolint:errorlint // intentional bare sentinel check
		t.Fatal("Stream is not empty")
	}

	indiciesDB.Close()
	tx.Rollback()
}

func TestBlobsByIdentifiersHandler(t *testing.T) {
	ctx := context.Background()

	host, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host.Close() })

	host1, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { host1.Close() })

	err = host.Connect(ctx, peer.AddrInfo{
		ID:    host1.ID(),
		Addrs: host1.Addrs(),
	})
	require.NoError(t, err)

	blobDb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	_, indiciesDB := setupStore(t)
	store := tests.NewMockBlockReader()

	tx, err := indiciesDB.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	startSlot := uint64(100)
	count := uint64(10)

	ethClock := getEthClock(t)
	expBlocks := populateDatabaseWithBlocks(t, store, tx, startSlot, count)
	h := expBlocks[0].SignedBeaconBlockHeader()
	sidecars := getTestBlobSidecars(h)
	_, beaconCfg := clparams.GetConfigsByNetwork(1)
	blobStorage := blob_storage.NewBlobStore(blobDb, afero.NewMemMapFs())
	r, _ := h.Header.HashSSZ()
	require.NoError(t, blobStorage.WriteBlobSidecars(ctx, r, sidecars))

	require.NoError(t, tx.Commit())

	c := NewConsensusHandlers(
		ctx,
		store,
		indiciesDB,
		host,
		&clparams.NetworkConfig{},
		nil,
		beaconCfg,
		ethClock,
		nil, &mock_services.ForkChoiceStorageMock{}, blobStorage, nil, nil, nil, true, nil,
	)
	c.Start()
	req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](40269, 40)
	req.Append(&cltypes.BlobIdentifier{BlockRoot: r, Index: 0})
	req.Append(&cltypes.BlobIdentifier{BlockRoot: r, Index: 1})
	req.Append(&cltypes.BlobIdentifier{BlockRoot: r, Index: 2})
	req.Append(&cltypes.BlobIdentifier{BlockRoot: r, Index: 3})

	var reqBuf bytes.Buffer
	if err := ssz_snappy.EncodeAndWrite(&reqBuf, req); err != nil {
		return
	}

	reqData := bytes.Clone(reqBuf.Bytes())
	stream, err := host1.NewStream(ctx, host.ID(), protocol.ID(communication.BlobSidecarByRootProtocolV1))
	require.NoError(t, err)

	_, err = stream.Write(reqData)
	require.NoError(t, err)
	require.NoError(t, stream.CloseWrite())

	firstByte := make([]byte, 1)
	_, err = stream.Read(firstByte)
	require.NoError(t, err)
	require.Equal(t, firstByte[0], byte(0))

	sr := snappypool.Reader(stream)
	defer snappypool.PutReader(sr)
	for i := range sidecars {
		forkDigest := make([]byte, 4)
		_, err := stream.Read(forkDigest)
		if err != nil && err != io.EOF { //nolint:errorlint // intentional bare sentinel check
			require.NoError(t, err)
		}

		encodedLn, err := ssz_snappy.ReadUvarint(stream)
		require.NoError(t, err)

		raw := make([]byte, encodedLn)
		sr.Reset(stream)
		bytesRead := 0
		for bytesRead < int(encodedLn) {
			n, err := sr.Read(raw[bytesRead:])
			if err != nil {
				require.NoError(t, err)
			}
			bytesRead += n
		}
		// Fork digests
		respForkDigest := binary.BigEndian.Uint32(forkDigest)
		if respForkDigest == 0 {
			require.NoError(t, errors.New("null fork digest"))
		}
		version, err := ethClock.StateVersionByForkDigest(utils.Uint32ToBytes4(respForkDigest))
		if err != nil {
			require.NoError(t, err)
		}

		sidecar := &cltypes.BlobSidecar{}
		if err = sidecar.DecodeSSZ(raw, int(version)); err != nil {
			require.NoError(t, err)
			return
		}
		require.Equal(t, sidecars[i], sidecar)
		if _, err := stream.Read(make([]byte, 1)); err != nil && err != io.EOF { //nolint:errorlint // intentional bare sentinel check
			require.NoError(t, err)
		}
	}

	_, err = stream.Read(make([]byte, 1))
	if err != io.EOF { //nolint:errorlint // intentional bare sentinel check
		t.Fatal("Stream is not empty")
	}

	indiciesDB.Close()
	tx.Rollback()
}

func freezeBlobs(t *testing.T, db kv.RoDB, store blob_storage.BlobStorage, from uint64, blobsAt map[uint64]uint64) *freezeblocks.CaplinSnapshots {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	count := func(_ kv.Tx, slot uint64) (uint64, bool, error) {
		blobs, ok := blobsAt[slot]
		return blobs, !ok, nil
	}
	require.NoError(t, freezeblocks.DumpBlobSidecarsRange(t.Context(), db, store, from, from+snaptype.CaplinMergeLimit, 1, dirs, 1, count, log.LvlDebug, log.New()))

	snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.OpenFolder())
	return snapshots
}

func readBlobSlotsAndIndices(t *testing.T, c *ConsensusHandlers, stream *envelopeHandlerStream) [][2]uint64 {
	t.Helper()
	served := [][2]uint64{}
	for stream.response.Len() > 0 {
		code, err := stream.response.ReadByte()
		require.NoError(t, err)
		require.Equal(t, byte(SuccessfulResponsePrefix), code)
		sidecar := new(cltypes.BlobSidecar)
		require.NoError(t, decodeAndRead(&stream.response, sidecar, c.ethClock))
		served = append(served, [2]uint64{sidecar.SignedBlockHeader.Header.Slot, sidecar.Index})
	}
	return served
}

func newBlobHandlers(t *testing.T, db kv.RoDB, storage blob_storage.BlobStorage, segments freezeblocks.BlobSegmentReader) *ConsensusHandlers {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	return &ConsensusHandlers{
		ctx: t.Context(), indiciesDB: db, beaconConfig: &cfg,
		blobsStorage: storage, blobSegments: segments, ethClock: getEthClock(t), rateLimiter: newPeerRateLimiter(),
	}
}

func TestBlobHandlersServeFrozenBlobs(t *testing.T) {
	_, db := setupStore(t)
	store := tests.NewMockBlockReader()
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	blocks := populateDatabaseWithBlocks(t, store, tx, 100, 2)
	fork := blocks[0].SignedBeaconBlockHeader()
	fork.Header.ProposerIndex++
	require.NoError(t, beacon_indicies.WriteBeaconBlockHeaderAndIndicies(tx, fork, false))
	require.NoError(t, tx.Commit())
	forkRoot, err := fork.Header.HashSSZ()
	require.NoError(t, err)

	storage := blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	roots := make([]common.Hash, len(blocks))
	for i, block := range blocks {
		roots[i], err = block.Block.HashSSZ()
		require.NoError(t, err)
		require.NoError(t, storage.WriteBlobSidecars(t.Context(), roots[i], getTestBlobSidecars(block.SignedBeaconBlockHeader())))
	}
	segments := freezeBlobs(t, db, storage, 0, map[uint64]uint64{100: 4, 101: 4})
	require.NoError(t, storage.RemoveBlobSidecars(t.Context(), 100, roots[0]))
	require.NoError(t, storage.RemoveBlobSidecars(t.Context(), 101, roots[1]))

	c := newBlobHandlers(t, db, storage, segments)

	t.Run("by range", func(t *testing.T) {
		stream := newHandlerTestStream(t, communication.BlobSidecarByRangeProtocolV1, &cltypes.BlobsByRangeRequest{StartSlot: 100, Count: 3})
		require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByRangeHandlerDeneb))
		require.Equal(t, [][2]uint64{
			{100, 0},
			{100, 1},
			{100, 2},
			{100, 3},
			{101, 0},
			{101, 1},
			{101, 2},
			{101, 3},
			{102, 0},
			{102, 1},
			{102, 2},
			{102, 3},
		}, readBlobSlotsAndIndices(t, c, stream))
	})
	t.Run("by identifiers", func(t *testing.T) {
		req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](6, 40)
		req.Append(&cltypes.BlobIdentifier{BlockRoot: roots[0], Index: 3})
		req.Append(&cltypes.BlobIdentifier{BlockRoot: roots[1], Index: 0})
		req.Append(&cltypes.BlobIdentifier{BlockRoot: roots[0], Index: 4})
		req.Append(&cltypes.BlobIdentifier{BlockRoot: roots[2], Index: 2})
		req.Append(&cltypes.BlobIdentifier{BlockRoot: roots[0], Index: 1})
		req.Append(&cltypes.BlobIdentifier{BlockRoot: forkRoot, Index: 0})
		stream := newHandlerTestStream(t, communication.BlobSidecarByRootProtocolV1, req)
		require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByIdsHandlerDeneb))
		require.Equal(t, [][2]uint64{{100, 3}, {101, 0}, {102, 2}, {100, 1}}, readBlobSlotsAndIndices(t, c, stream))
	})
}

func TestBlobHandlersServeHotBlobsBelowTheFirstSegment(t *testing.T) {
	_, db := setupStore(t)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	blocks := populateDatabaseWithBlocks(t, tests.NewMockBlockReader(), tx, 100, 1)
	require.NoError(t, tx.Commit())

	storage := blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	roots := make([]common.Hash, len(blocks))
	for i, block := range blocks {
		roots[i], err = block.Block.HashSSZ()
		require.NoError(t, err)
		require.NoError(t, storage.WriteBlobSidecars(t.Context(), roots[i], getTestBlobSidecars(block.SignedBeaconBlockHeader())))
	}
	segments := freezeBlobs(t, db, storage, snaptype.CaplinMergeLimit, nil)
	require.Greater(t, segments.FrozenBlobs(), blocks[1].Block.Slot)
	c := newBlobHandlers(t, db, storage, segments)

	stream := newHandlerTestStream(t, communication.BlobSidecarByRangeProtocolV1, &cltypes.BlobsByRangeRequest{StartSlot: 100, Count: 2})
	require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByRangeHandlerDeneb))
	require.Len(t, readBlobSlotsAndIndices(t, c, stream), 8)

	req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](1, 40)
	req.Append(&cltypes.BlobIdentifier{BlockRoot: roots[1], Index: 2})
	stream = newHandlerTestStream(t, communication.BlobSidecarByRootProtocolV1, req)
	require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByIdsHandlerDeneb))
	require.Equal(t, [][2]uint64{{101, 2}}, readBlobSlotsAndIndices(t, c, stream))
}

// missingWordBlobSegments fails the reads of slots like a segment that does not have their words.
type missingWordBlobSegments struct {
	freezeblocks.BlobSegmentReader
	slots []uint64
}

func (s missingWordBlobSegments) ReadBlobSidecars(slot uint64) ([]*cltypes.BlobSidecar, error) {
	if slices.Contains(s.slots, slot) {
		return nil, fmt.Errorf("%w: slot %d", snapshotsync.ErrMissingWord, slot)
	}
	return s.BlobSegmentReader.ReadBlobSidecars(slot)
}

func TestBlobHandlersContinueAfterAMissingSegmentWord(t *testing.T) {
	_, db := setupStore(t)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	blocks := populateDatabaseWithBlocks(t, tests.NewMockBlockReader(), tx, 100, 2)
	require.NoError(t, tx.Commit())

	storage := blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](3, 40)
	for _, block := range blocks {
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		req.Append(&cltypes.BlobIdentifier{BlockRoot: root, Index: 0})
		if block.Block.Slot == 100 {
			require.NoError(t, storage.WriteBlobSidecars(t.Context(), root, getTestBlobSidecars(block.SignedBeaconBlockHeader())))
		}
	}
	// The blob store has only slot 100, and the segment has only slot 102.
	held := &countingBlobSegments{headers: map[uint64]*cltypes.SignedBeaconBlockHeader{102: blocks[2].SignedBeaconBlockHeader()}}
	c := newBlobHandlers(t, db, storage, missingWordBlobSegments{BlobSegmentReader: held, slots: []uint64{100, 101}})

	stream := newHandlerTestStream(t, communication.BlobSidecarByRangeProtocolV1, &cltypes.BlobsByRangeRequest{StartSlot: 100, Count: 3})
	require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByRangeHandlerDeneb))
	require.Equal(t, [][2]uint64{{100, 0}, {100, 1}, {100, 2}, {100, 3}, {102, 0}, {102, 1}, {102, 2}, {102, 3}}, readBlobSlotsAndIndices(t, c, stream))

	stream = newHandlerTestStream(t, communication.BlobSidecarByRootProtocolV1, req)
	require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByIdsHandlerDeneb))
	require.Equal(t, [][2]uint64{{100, 0}, {102, 0}}, readBlobSlotsAndIndices(t, c, stream))
}

type countingBlobSegments struct {
	headers map[uint64]*cltypes.SignedBeaconBlockHeader
	reads   int
}

func (s *countingBlobSegments) ReadBlobSidecars(slot uint64) ([]*cltypes.BlobSidecar, error) {
	s.reads++
	header, ok := s.headers[slot]
	if !ok {
		return nil, nil
	}
	return getTestBlobSidecars(header), nil
}

func TestBlobsByRangeStopsBeforeABlockThatDoesNotFit(t *testing.T) {
	const blobsPerBlock = 5
	fullBlocks := maxBlobsThroughputPerRequest / blobsPerBlock
	for _, source := range []string{"blob store", "blob segment"} {
		t.Run(source, func(t *testing.T) {
			_, db := setupStore(t)
			tx, err := db.BeginRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			blocks := populateDatabaseWithBlocks(t, tests.NewMockBlockReader(), tx, 100, uint64(fullBlocks+1))
			require.NoError(t, tx.Commit())

			storage := blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
			roots := make([]common.Hash, len(blocks))
			blobsAt := map[uint64]uint64{}
			served := [][2]uint64{}
			for i, block := range blocks {
				roots[i], err = block.Block.HashSSZ()
				require.NoError(t, err)
				blobs := blobsPerBlock
				if i > fullBlocks {
					blobs = maxBlobsThroughputPerRequest % blobsPerBlock
				}
				blobsAt[block.Block.Slot] = uint64(blobs)
				require.NoError(t, storage.WriteBlobSidecars(t.Context(), roots[i], testBlobSidecars(block.SignedBeaconBlockHeader(), blobs)))
				for index := range blobs {
					if i < fullBlocks {
						served = append(served, [2]uint64{block.Block.Slot, uint64(index)})
					}
				}
			}

			var segments freezeblocks.BlobSegmentReader
			if source == "blob segment" {
				segments = freezeBlobs(t, db, storage, 0, blobsAt)
				for i, block := range blocks {
					require.NoError(t, storage.RemoveBlobSidecars(t.Context(), block.Block.Slot, roots[i]))
				}
			}
			c := newBlobHandlers(t, db, storage, segments)

			stream := newHandlerTestStream(t, communication.BlobSidecarByRangeProtocolV1, &cltypes.BlobsByRangeRequest{StartSlot: 100, Count: 32})
			require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByRangeHandlerDeneb))
			require.Equal(t, served, readBlobSlotsAndIndices(t, c, stream))
		})
	}
}

func TestBlobsByIdentifiersReadCapCountsDecodedEntries(t *testing.T) {
	for _, tc := range []struct {
		name          string
		otherEntries  bool
		reads         int
		servesTheLast bool
	}{
		{"slots with no segment entry", false, maxBlobsThroughputPerRequest + 1, true},
		{"entries of other blocks", true, maxBlobsThroughputPerRequest, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, db := setupStore(t)
			tx, err := db.BeginRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			blocks := populateDatabaseWithBlocks(t, tests.NewMockBlockReader(), tx, 100, maxBlobsThroughputPerRequest)
			require.NoError(t, tx.Commit())

			segments := &countingBlobSegments{headers: map[uint64]*cltypes.SignedBeaconBlockHeader{}}
			req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](len(blocks), 40)
			served := [][2]uint64{}
			for i, block := range blocks {
				root, err := block.Block.HashSSZ()
				require.NoError(t, err)
				req.Append(&cltypes.BlobIdentifier{BlockRoot: root})
				header := block.SignedBeaconBlockHeader()
				switch {
				case i == maxBlobsThroughputPerRequest:
					segments.headers[block.Block.Slot] = header
					if tc.servesTheLast {
						served = append(served, [2]uint64{block.Block.Slot, 0})
					}
				case tc.otherEntries:
					header.Header.ProposerIndex++
					segments.headers[block.Block.Slot] = header
				}
			}
			c := newBlobHandlers(t, db, blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs()), segments)

			stream := newHandlerTestStream(t, communication.BlobSidecarByRootProtocolV1, req)
			require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByIdsHandlerDeneb))
			require.Equal(t, served, readBlobSlotsAndIndices(t, c, stream))
			require.Equal(t, tc.reads, segments.reads)
		})
	}
}

func TestBlobsByIdentifiersRootsAtEmptySlotsDoNotUseTheReadCap(t *testing.T) {
	_, db := setupStore(t)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	block := populateDatabaseWithBlocks(t, tests.NewMockBlockReader(), tx, 100, 0)[0]

	req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](2*maxBlobsThroughputPerRequest, 40)
	for i := range maxBlobsThroughputPerRequest {
		orphan := block.SignedBeaconBlockHeader()
		orphan.Header.Slot = uint64(200 + i)
		require.NoError(t, beacon_indicies.WriteBeaconBlockHeaderAndIndicies(tx, orphan, false))
		root, err := orphan.Header.HashSSZ()
		require.NoError(t, err)
		req.Append(&cltypes.BlobIdentifier{BlockRoot: root})
	}
	require.NoError(t, tx.Commit())
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	req.Append(&cltypes.BlobIdentifier{BlockRoot: root})

	segments := &countingBlobSegments{headers: map[uint64]*cltypes.SignedBeaconBlockHeader{100: block.SignedBeaconBlockHeader()}}
	c := newBlobHandlers(t, db, blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs()), segments)

	stream := newHandlerTestStream(t, communication.BlobSidecarByRootProtocolV1, req)
	require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByIdsHandlerDeneb))
	require.Equal(t, [][2]uint64{{100, 0}}, readBlobSlotsAndIndices(t, c, stream))
	require.Equal(t, maxBlobsThroughputPerRequest+1, segments.reads)
}

func TestBlobsByIdentifiersBoundsFrozenBlockReads(t *testing.T) {
	_, db := setupStore(t)
	store := tests.NewMockBlockReader()
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	blocks := populateDatabaseWithBlocks(t, store, tx, 100, maxBlobsThroughputPerRequest)
	require.NoError(t, tx.Commit())

	segments := &countingBlobSegments{headers: map[uint64]*cltypes.SignedBeaconBlockHeader{}}
	req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](2*maxBlobsThroughputPerRequest, 40)
	for i, block := range blocks {
		segments.headers[block.Block.Slot] = block.SignedBeaconBlockHeader()
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		switch i {
		case maxBlobsThroughputPerRequest - 1:
			req.Append(&cltypes.BlobIdentifier{BlockRoot: root, Index: 0})
			req.Append(&cltypes.BlobIdentifier{BlockRoot: root, Index: 1})
		case maxBlobsThroughputPerRequest:
			req.Append(&cltypes.BlobIdentifier{BlockRoot: root, Index: 0})
		default:
			req.Append(&cltypes.BlobIdentifier{BlockRoot: root, Index: 4})
		}
	}
	c := newBlobHandlers(t, db, blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs()), segments)

	stream := newHandlerTestStream(t, communication.BlobSidecarByRootProtocolV1, req)
	require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByIdsHandlerDeneb))
	lastRead := uint64(100 + maxBlobsThroughputPerRequest - 1)
	require.Equal(t, [][2]uint64{{lastRead, 0}, {lastRead, 1}}, readBlobSlotsAndIndices(t, c, stream))
	require.Equal(t, maxBlobsThroughputPerRequest, segments.reads)
}

func TestBlobsByIdentifiersBoundsReadsForMismatchedRoots(t *testing.T) {
	for _, tc := range []struct {
		name          string
		canonicalRows bool
		reads         int
	}{
		{"the canonical row rules the root out", true, 0},
		{"no canonical row", false, maxBlobsThroughputPerRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, db := setupStore(t)
			store := tests.NewMockBlockReader()
			tx, err := db.BeginRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			blocks := populateDatabaseWithBlocks(t, store, tx, 100, 14)
			segments := &countingBlobSegments{headers: map[uint64]*cltypes.SignedBeaconBlockHeader{}}
			forkRoots := make([]common.Hash, 14)
			for i := range forkRoots {
				segments.headers[blocks[i].Block.Slot] = blocks[i].SignedBeaconBlockHeader()
				fork := blocks[i].SignedBeaconBlockHeader()
				fork.Header.ProposerIndex++
				require.NoError(t, beacon_indicies.WriteBeaconBlockHeaderAndIndicies(tx, fork, false))
				forkRoots[i], err = fork.Header.HashSSZ()
				require.NoError(t, err)
			}
			if !tc.canonicalRows {
				require.NoError(t, beacon_indicies.TruncateCanonicalChain(tx, 100))
			}
			require.NoError(t, tx.Commit())

			req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](2*maxBlobsThroughputPerRequest, 40)
			for index := range clparams.MainnetBeaconConfig.MaxBlobsPerBlock {
				for _, root := range forkRoots {
					req.Append(&cltypes.BlobIdentifier{BlockRoot: root, Index: index})
				}
			}
			c := newBlobHandlers(t, db, blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs()), segments)

			stream := newHandlerTestStream(t, communication.BlobSidecarByRootProtocolV1, req)
			require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByIdsHandlerDeneb))
			require.Empty(t, readBlobSlotsAndIndices(t, c, stream))
			require.Equal(t, tc.reads, segments.reads)
		})
	}
}

func TestBlobsByIdentifiersImpossibleIndexReadsNoSegment(t *testing.T) {
	_, db := setupStore(t)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	blocks := populateDatabaseWithBlocks(t, tests.NewMockBlockReader(), tx, 100, maxBlobsThroughputPerRequest)
	require.NoError(t, tx.Commit())

	segments := &countingBlobSegments{headers: map[uint64]*cltypes.SignedBeaconBlockHeader{}}
	req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](2*maxBlobsThroughputPerRequest, 40)
	for _, block := range blocks {
		segments.headers[block.Block.Slot] = block.SignedBeaconBlockHeader()
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		req.Append(&cltypes.BlobIdentifier{BlockRoot: root, Index: clparams.MainnetBeaconConfig.MaxBlobsPerBlock})
	}
	c := newBlobHandlers(t, db, blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs()), segments)

	stream := newHandlerTestStream(t, communication.BlobSidecarByRootProtocolV1, req)
	require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByIdsHandlerDeneb))
	require.Empty(t, readBlobSlotsAndIndices(t, c, stream))
	require.Zero(t, segments.reads)
}

func TestBlobsByIdentifiersServesAFullRequestOfFrozenSidecars(t *testing.T) {
	_, db := setupStore(t)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	blocks := populateDatabaseWithBlocks(t, tests.NewMockBlockReader(), tx, 100, maxBlobsThroughputPerRequest)
	require.NoError(t, tx.Commit())

	segments := &countingBlobSegments{headers: map[uint64]*cltypes.SignedBeaconBlockHeader{}}
	req := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](maxBlobsThroughputPerRequest, 40)
	served := [][2]uint64{}
	for _, block := range blocks[:maxBlobsThroughputPerRequest] {
		segments.headers[block.Block.Slot] = block.SignedBeaconBlockHeader()
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		req.Append(&cltypes.BlobIdentifier{BlockRoot: root, Index: 0})
		served = append(served, [2]uint64{block.Block.Slot, 0})
	}
	c := newBlobHandlers(t, db, blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs()), segments)

	stream := newHandlerTestStream(t, communication.BlobSidecarByRootProtocolV1, req)
	require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByIdsHandlerDeneb))
	require.Equal(t, served, readBlobSlotsAndIndices(t, c, stream))
	require.Equal(t, maxBlobsThroughputPerRequest, segments.reads)
}

func TestBlobsByRangeStopsReadingAtTheResponseLimit(t *testing.T) {
	_, db := setupStore(t)
	store := tests.NewMockBlockReader()
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	blocks := populateDatabaseWithBlocks(t, store, tx, 100, 32)
	require.NoError(t, tx.Commit())

	segments := &countingBlobSegments{headers: map[uint64]*cltypes.SignedBeaconBlockHeader{}}
	for _, block := range blocks {
		segments.headers[block.Block.Slot] = block.SignedBeaconBlockHeader()
	}
	c := newBlobHandlers(t, db, nil, segments)

	stream := newHandlerTestStream(t, communication.BlobSidecarByRangeProtocolV1, &cltypes.BlobsByRangeRequest{StartSlot: 100, Count: 32})
	require.NoError(t, runHandler(t, c, stream, c.blobsSidecarsByRangeHandlerDeneb))
	require.Len(t, readBlobSlotsAndIndices(t, c, stream), maxBlobsThroughputPerRequest)
	require.Equal(t, maxBlobsThroughputPerRequest/len(getTestBlobSidecars(blocks[0].SignedBeaconBlockHeader())), segments.reads)
}
