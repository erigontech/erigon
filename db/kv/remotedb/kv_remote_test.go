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

package remotedb

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

type txReplyStream struct {
	remoteproto.KV_TxClient
	replies []*remoteproto.Pair
}

func (s *txReplyStream) Recv() (*remoteproto.Pair, error) {
	if len(s.replies) == 0 {
		return nil, io.EOF
	}
	reply := s.replies[0]
	s.replies = s.replies[1:]
	return reply, nil
}

func (*txReplyStream) Send(*remoteproto.Cursor) error { return nil }
func (*txReplyStream) CloseSend() error               { return nil }

func TestHistoryFilesGenerationMetadata(t *testing.T) {
	for _, tc := range []struct {
		name       string
		generation *uint64
	}{
		{"legacy_server", nil},
		{"zero_generation", new(uint64(0))},
		{"identified_view", new(uint64(42))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := remoteproto.NewMockKVClient(gomock.NewController(t))
			client.EXPECT().Tx(gomock.Any()).Return(&txReplyStream{replies: []*remoteproto.Pair{
				{TxId: 7, ViewId: 5, HistoryFilesGeneration: tc.generation},
			}}, nil)
			db, err := NewRemote(gointerfaces.Version{}, log.New(), client).Open()
			require.NoError(t, err)
			t.Cleanup(db.Close)
			tx, err := db.BeginTemporalRo(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			require.Equal(t, uint64(5), tx.ViewID())
			files, ok := tx.Debug().(interface{ HistoryFilesGeneration() uint64 })
			require.Equal(t, tc.generation != nil, ok)
			if ok {
				require.Equal(t, *tc.generation, files.HistoryFilesGeneration())
			}
		})
	}
}

func TestCursorReplyUpdatesTransactionView(t *testing.T) {
	for _, tc := range []struct {
		name              string
		initialGeneration *uint64
		replyViewID       uint64
		replyGeneration   *uint64
		wantViewID        uint64
	}{
		{"identified_view", new(uint64(42)), 6, new(uint64(43)), 6},
		{"view_id_only", nil, 6, nil, 6},
		{"legacy_server", nil, 0, nil, 5},
		{"generation_removed", new(uint64(42)), 6, nil, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := remoteproto.NewMockKVClient(gomock.NewController(t))
			client.EXPECT().Tx(gomock.Any()).Return(&txReplyStream{replies: []*remoteproto.Pair{
				{TxId: 7, ViewId: 5, HistoryFilesGeneration: tc.initialGeneration},
				{CursorId: 1, ViewId: tc.replyViewID, HistoryFilesGeneration: tc.replyGeneration},
			}}, nil)
			db, err := NewRemote(gointerfaces.Version{}, log.New(), client).Open()
			require.NoError(t, err)
			t.Cleanup(db.Close)
			tx, err := db.BeginTemporalRo(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			cursor, err := tx.Cursor(kv.MaxTxNum)
			require.NoError(t, err)
			defer cursor.Close()
			require.Equal(t, tc.wantViewID, tx.ViewID())
			files, ok := tx.Debug().(interface{ HistoryFilesGeneration() uint64 })
			require.Equal(t, tc.replyGeneration != nil, ok)
			if ok {
				require.Equal(t, *tc.replyGeneration, files.HistoryFilesGeneration())
			}
		})
	}
}

func TestMaxPrunableStepsBacklog(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := remoteproto.NewMockKVClient(ctrl)
	client.EXPECT().MaxPrunableStepsBacklog(gomock.Any(), gomock.Any(), gomock.Any()).Return(&remoteproto.MaxPrunableStepsBacklogReply{Steps: 123}, nil)
	db := &DB{remoteKV: client}
	require.Equal(t, uint64(123), db.MaxPrunableStepsBacklog())
}

func TestHistoryStartFromPreservesFloor(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := remoteproto.NewMockKVClient(ctrl)
	client.EXPECT().HistoryStartFrom(t.Context(), &remoteproto.HistoryStartFromReq{
		TxId: 7, Domain: uint32(kv.StorageDomain),
	}).Return(&remoteproto.HistoryStartFromReply{StartFrom: 123}, nil)
	tx := &tx{ctx: t.Context(), db: &DB{remoteKV: client}, id: 7}

	start, err := tx.HistoryStartFrom(kv.StorageDomain)
	require.NoError(t, err)
	require.Equal(t, uint64(123), start)
}

func TestHistoryStartFromPropagatesTransportError(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := remoteproto.NewMockKVClient(ctrl)
	wantErr := status.Error(codes.Unavailable, "history unavailable")
	client.EXPECT().HistoryStartFrom(gomock.Any(), gomock.Any()).Return(nil, wantErr)
	tx := &tx{ctx: t.Context(), db: &DB{remoteKV: client}, id: 7}

	start, err := tx.HistoryStartFrom(kv.StorageDomain)
	require.ErrorIs(t, err, wantErr)
	require.Zero(t, start)
}

func TestGetLatestForwardsMaxStep(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := remoteproto.NewMockKVClient(ctrl)
	var request *remoteproto.GetLatestReq
	client.EXPECT().GetLatest(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, req *remoteproto.GetLatestReq, _ ...grpc.CallOption) (*remoteproto.GetLatestReply, error) {
		request = req
		return &remoteproto.GetLatestReply{}, nil
	})
	tx := &tx{ctx: t.Context(), db: &DB{remoteKV: client}, id: 7}
	_, _, err := tx.GetLatest(kv.AccountsDomain, []byte("key"), kv.GetLatestOptions{}.WithMaxStep(3))
	require.NoError(t, err)
	require.NotNil(t, request.MaxStep)
	require.Equal(t, uint64(3), request.GetMaxStep())
}

func TestGetLatestForwardsBranchCache(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := remoteproto.NewMockKVClient(ctrl)
	var request *remoteproto.GetLatestReq
	client.EXPECT().GetLatest(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, req *remoteproto.GetLatestReq, _ ...grpc.CallOption) (*remoteproto.GetLatestReply, error) {
		request = req
		return &remoteproto.GetLatestReply{}, nil
	})
	tx := &tx{ctx: t.Context(), db: &DB{remoteKV: client}, id: 7}
	_, _, err := tx.GetLatest(kv.CommitmentDomain, []byte("key"), kv.GetLatestOptions{}.WithBranchCache())
	require.NoError(t, err)
	require.True(t, request.GetBranchCache())
}

var testIndexQuery = kv.IndexQuery{
	Clauses: [][]kv.IndexKey{
		{{Idx: kv.LogTopicIdx, Key: []byte("topic")}},
		{{Idx: kv.LogAddrIdx, Key: []byte("a1")}, {Idx: kv.LogAddrIdx, Key: []byte("a2")}},
	},
	FromTs: 2, ToTs: 10, Asc: order.Asc,
}

func TestIndexJoinUsesServerSideJoin(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := remoteproto.NewMockKVClient(ctrl)
	pages := map[string]*remoteproto.IndexRangeReply{
		"":   {Timestamps: []uint64{3, 5}, NextPageToken: "p2"},
		"p2": {Timestamps: []uint64{8}, NextPageToken: "p3"},
		"p3": {Timestamps: []uint64{9}},
	}
	client.EXPECT().IndexJoin(gomock.Any(), gomock.Any()).Times(3).DoAndReturn(func(_ context.Context, req *remoteproto.IndexJoinReq, _ ...grpc.CallOption) (*remoteproto.IndexRangeReply, error) {
		require.Equal(t, uint64(7), req.TxId)
		require.Equal(t, int64(2), req.FromTs)
		require.Equal(t, int64(10), req.ToTs)
		require.True(t, req.OrderAscend)
		require.Equal(t, []*remoteproto.IndexJoinClause{
			{Keys: []*remoteproto.IndexJoinKey{{Table: kv.LogTopicIdx.String(), K: []byte("topic")}}},
			{Keys: []*remoteproto.IndexJoinKey{{Table: kv.LogAddrIdx.String(), K: []byte("a1")}, {Table: kv.LogAddrIdx.String(), K: []byte("a2")}}},
		}, req.Clauses)
		return pages[req.PageToken], nil
	})
	tx := &tx{ctx: t.Context(), db: &DB{remoteKV: client}, id: 7}

	it, err := tx.IndexJoin(testIndexQuery)
	require.NoError(t, err)
	txNums, err := stream.ToArrayU64(it)
	require.NoError(t, err)
	require.Equal(t, []uint64{3, 5, 8, 9}, txNums)
}

func TestIndexJoinPropagatesServerError(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := remoteproto.NewMockKVClient(ctrl)
	wantErr := status.Error(codes.Unavailable, "join unavailable")
	client.EXPECT().IndexJoin(gomock.Any(), gomock.Any()).Return(nil, wantErr)
	tx := &tx{ctx: t.Context(), db: &DB{remoteKV: client}, id: 7}

	_, err := tx.IndexJoin(testIndexQuery)
	require.ErrorIs(t, err, wantErr)
}

func TestIndexJoinFallsBackToClientSideJoin(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := remoteproto.NewMockKVClient(ctrl)
	client.EXPECT().IndexJoin(gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unimplemented, "method IndexJoin not implemented"))
	ranges := map[string][]uint64{
		kv.LogTopicIdx.String() + "/topic": {3, 5, 8, 9},
		kv.LogAddrIdx.String() + "/a1":     {1, 5},
		kv.LogAddrIdx.String() + "/a2":     {8, 10},
	}
	client.EXPECT().IndexRange(gomock.Any(), gomock.Any()).Times(3).DoAndReturn(func(_ context.Context, req *remoteproto.IndexRangeReq, _ ...grpc.CallOption) (*remoteproto.IndexRangeReply, error) {
		require.Equal(t, uint64(7), req.TxId)
		require.Equal(t, int64(2), req.FromTs)
		require.Equal(t, int64(10), req.ToTs)
		require.True(t, req.OrderAscend)
		require.LessOrEqual(t, req.Limit, int64(0))
		return &remoteproto.IndexRangeReply{Timestamps: ranges[req.Table+"/"+string(req.K)]}, nil
	})
	tx := &tx{ctx: t.Context(), db: &DB{remoteKV: client}, id: 7}

	it, err := tx.IndexJoin(testIndexQuery)
	require.NoError(t, err)
	txNums, err := stream.ToArrayU64(it)
	require.NoError(t, err)
	require.Equal(t, []uint64{5, 8}, txNums)
}

func TestBeginRoNonBlockingAtReadTxLimit(t *testing.T) {
	db, err := NewRemote(gointerfaces.Version{}, log.New(), remoteproto.NewMockKVClient(gomock.NewController(t))).Open()
	require.NoError(t, err)
	t.Cleanup(db.Close)
	db.roTxsLimiter = semaphore.NewWeighted(1)
	require.True(t, db.roTxsLimiter.TryAcquire(1))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	_, err = db.BeginRo(kv.WithNonBlockingAcquire(ctx)) //nolint:gocritic // the limiter refuses the tx.
	require.ErrorIs(t, err, kv.ErrReadTxLimitExceeded)
}

// A served request waits for a slot, unlike a caller that holds one already.
func TestBeginRoRequestWaitsAtReadTxLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := &DB{roTxsLimiter: semaphore.NewWeighted(1)}
		require.True(t, db.roTxsLimiter.TryAcquire(1))
		ctx, cancel := context.WithTimeout(kv.WithRequestAcquire(t.Context()), time.Minute)
		defer cancel()

		_, err := db.BeginRo(kv.WithNonBlockingAcquire(ctx)) //nolint:gocritic // the limiter refuses the tx.
		require.ErrorIs(t, err, kv.ErrReadTxLimitExceeded)

		start := time.Now()
		_, err = db.BeginRo(ctx) //nolint:gocritic // no slot is free, so there is no tx.
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, time.Minute, time.Since(start))
	})
}

func TestRollbackTwiceReleasesOneSlot(t *testing.T) {
	db := &DB{roTxsLimiter: semaphore.NewWeighted(2)}
	require.True(t, db.roTxsLimiter.TryAcquire(2))
	tx := &tx{db: db, streamCancelFn: func() {}}
	tx.Rollback()
	tx.Rollback()
	require.True(t, db.roTxsLimiter.TryAcquire(1))
	require.False(t, db.roTxsLimiter.TryAcquire(1))
}
