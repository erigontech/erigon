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

package p2p

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/testlog"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/p2p/protocols/eth"
	"github.com/erigontech/erigon/p2p/sentry/libsentry"
)

func TestFetcherFetchHeaders(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	requestId := uint64(1234)
	mockInboundMessages := []*sentryproto.InboundMessage{
		{
			// should get filtered because it is from a different peer id
			PeerId: PeerIdFromUint64(2).H512(),
		},
		{
			// should get filtered because it is from a different request id
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   newMockBlockHeadersPacket66Bytes(t, requestId*2, 2),
		},
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   newMockBlockHeadersPacket66Bytes(t, requestId, 2),
		},
	}
	mockRequestResponse := requestResponseMock{
		requestId:                   requestId,
		mockResponseInboundMessages: mockInboundMessages,
		wantRequestPeerId:           peerId,
		wantRequestOriginNumber:     1,
		wantRequestAmount:           2,
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId))
	test.mockSentryStreams(mockRequestResponse)
	test.run(func(ctx context.Context, t *testing.T) {
		headers, err := test.fetcher.FetchHeaders(ctx, 1, 3, peerId)
		headersData := headers.Data
		require.NoError(t, err)
		require.Len(t, headersData, 2)
		require.Equal(t, uint64(1), headersData[0].Number.Uint64())
		require.Equal(t, uint64(2), headersData[1].Number.Uint64())
	})
}

func TestFetcherFetchHeadersWithChunking(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	mockHeaders := newMockBlockHeaders(1999)
	requestId1 := uint64(1234)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			// 1024 headers in first response
			Data: blockHeadersPacket66Bytes(t, requestId1, mockHeaders[:1024]),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginNumber:     1,
		wantRequestAmount:           1024,
	}
	requestId2 := uint64(1235)
	mockInboundMessages2 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			// remaining 975 headers in second response
			Data: blockHeadersPacket66Bytes(t, requestId2, mockHeaders[1024:]),
		},
	}
	mockRequestResponse2 := requestResponseMock{
		requestId:                   requestId2,
		mockResponseInboundMessages: mockInboundMessages2,
		wantRequestPeerId:           peerId,
		wantRequestOriginNumber:     1025,
		wantRequestAmount:           975,
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1, requestId2))
	test.mockSentryStreams(mockRequestResponse1, mockRequestResponse2)
	test.run(func(ctx context.Context, t *testing.T) {
		headers, err := test.fetcher.FetchHeaders(ctx, 1, 2000, peerId)
		headersData := headers.Data
		require.NoError(t, err)
		require.Len(t, headersData, 1999)
		require.Equal(t, uint64(1), headersData[0].Number.Uint64())
		require.Equal(t, uint64(1999), headersData[len(headersData)-1].Number.Uint64())
	})
}

func TestFetcherFetchHeadersResponseTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peerId := PeerIdFromUint64(1)
		requestId1 := uint64(1234)
		mockInboundMessages1 := []*sentryproto.InboundMessage{
			{
				Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
				PeerId: peerId.H512(),
				// requestId2 takes too long and causes response timeout
				Data: nil,
			},
		}
		mockRequestResponse1 := requestResponseMock{
			requestId:                   requestId1,
			mockResponseInboundMessages: mockInboundMessages1,
			wantRequestPeerId:           peerId,
			wantRequestOriginNumber:     1,
			wantRequestAmount:           10,
			// cause response timeout
			responseDelay: 600 * time.Millisecond,
		}
		requestId2 := uint64(1235)
		mockInboundMessages2 := []*sentryproto.InboundMessage{
			{
				Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
				PeerId: peerId.H512(),
				// requestId2 takes too long and causes response timeout
				Data: nil,
			},
		}
		mockRequestResponse2 := requestResponseMock{
			requestId:                   requestId2,
			mockResponseInboundMessages: mockInboundMessages2,
			wantRequestPeerId:           peerId,
			wantRequestOriginNumber:     1,
			wantRequestAmount:           10,
			// cause response timeout
			responseDelay: 600 * time.Millisecond,
		}

		test := newFetcherTest(t, newMockRequestGenerator(requestId1, requestId2))
		test.mockSentryStreams(mockRequestResponse1, mockRequestResponse2)
		test.run(func(ctx context.Context, t *testing.T) {
			headers, err := test.fetcher.FetchHeaders(ctx, 1, 11, peerId)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Nil(t, headers.Data)
		})
	})
}

func TestFetcherFetchHeadersResponseTimeoutRetrySuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peerId := PeerIdFromUint64(1)
		mockHeaders := newMockBlockHeaders(1999)
		requestId1 := uint64(1234)
		mockInboundMessages1 := []*sentryproto.InboundMessage{
			{
				Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
				PeerId: peerId.H512(),
				// 1024 headers in first response
				Data: blockHeadersPacket66Bytes(t, requestId1, mockHeaders[:1024]),
			},
		}
		mockRequestResponse1 := requestResponseMock{
			requestId:                   requestId1,
			mockResponseInboundMessages: mockInboundMessages1,
			wantRequestPeerId:           peerId,
			wantRequestOriginNumber:     1,
			wantRequestAmount:           1024,
		}
		requestId2 := uint64(1235)
		mockInboundMessages2 := []*sentryproto.InboundMessage{
			{
				Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
				PeerId: peerId.H512(),
				// requestId2 takes too long and causes response timeout
				Data: nil,
			},
		}
		mockRequestResponse2 := requestResponseMock{
			requestId:                   requestId2,
			mockResponseInboundMessages: mockInboundMessages2,
			wantRequestPeerId:           peerId,
			wantRequestOriginNumber:     1025,
			wantRequestAmount:           975,
			// cause response timeout
			responseDelay: 600 * time.Millisecond,
		}
		requestId3 := uint64(1236)
		mockInboundMessages3 := []*sentryproto.InboundMessage{
			{
				Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
				PeerId: peerId.H512(),
				// remaining 975 headers in third response
				Data: blockHeadersPacket66Bytes(t, requestId3, mockHeaders[1024:]),
			},
		}
		mockRequestResponse3 := requestResponseMock{
			requestId:                   requestId3,
			mockResponseInboundMessages: mockInboundMessages3,
			wantRequestPeerId:           peerId,
			wantRequestOriginNumber:     1025,
			wantRequestAmount:           975,
		}

		test := newFetcherTest(t, newMockRequestGenerator(requestId1, requestId2, requestId3))
		test.mockSentryStreams(mockRequestResponse1, mockRequestResponse2, mockRequestResponse3)
		test.run(func(ctx context.Context, t *testing.T) {
			headers, err := test.fetcher.FetchHeaders(ctx, 1, 2000, peerId)
			headersData := headers.Data
			require.NoError(t, err)
			require.Len(t, headersData, 1999)
			require.Equal(t, uint64(1), headersData[0].Number.Uint64())
			require.Equal(t, uint64(1999), headersData[len(headersData)-1].Number.Uint64())
		})
	})
}

func TestFetcherErrInvalidFetchHeadersRange(t *testing.T) {
	t.Parallel()

	test := newFetcherTest(t, newMockRequestGenerator(1))
	test.mockSentryStreams()
	test.run(func(ctx context.Context, t *testing.T) {
		headers, err := test.fetcher.FetchHeaders(ctx, 3, 1, PeerIdFromUint64(1))
		var errInvalidFetchHeadersRange *ErrInvalidFetchHeadersRange
		require.ErrorAs(t, err, &errInvalidFetchHeadersRange)
		require.Equal(t, uint64(3), errInvalidFetchHeadersRange.start)
		require.Equal(t, uint64(1), errInvalidFetchHeadersRange.end)
		require.Nil(t, headers.Data)
	})
}

func TestFetcherFetchHeadersErrIncompleteResponse(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	requestId1 := uint64(1234)
	requestId2 := uint64(1235)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   newMockBlockHeadersPacket66Bytes(t, requestId1, 2),
		},
	}
	mockInboundMessages2 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   newMockBlockHeadersPacket66Bytes(t, requestId2, 0),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginNumber:     1,
		wantRequestAmount:           3,
	}
	mockRequestResponse2 := requestResponseMock{
		requestId:                   requestId2,
		mockResponseInboundMessages: mockInboundMessages2,
		wantRequestPeerId:           peerId,
		wantRequestOriginNumber:     3,
		wantRequestAmount:           1,
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1, requestId2))
	test.mockSentryStreams(mockRequestResponse1, mockRequestResponse2)
	test.run(func(ctx context.Context, t *testing.T) {
		var errIncompleteHeaders *ErrIncompleteHeaders
		headers, err := test.fetcher.FetchHeaders(ctx, 1, 4, peerId)
		require.ErrorAs(t, err, &errIncompleteHeaders)
		require.Equal(t, uint64(3), errIncompleteHeaders.LowestMissingBlockNum())
		require.Nil(t, headers.Data)
	})
}

func TestFetcherFetchHeadersBackwards(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	mockHeaders := newMockBlockHeaders(3)
	mockHash := mockHeaders[len(mockHeaders)-1].Hash()
	requestId1 := uint64(1234)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   blockHeadersPacket66Bytes(t, requestId1, []*types.Header{mockHeaders[2], mockHeaders[1], mockHeaders[0]}),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginHash:       mockHash,
		wantRequestAmount:           3,
		wantReverse:                 true,
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1))
	test.mockSentryStreams(mockRequestResponse1)
	test.run(func(ctx context.Context, t *testing.T) {
		response, err := test.fetcher.FetchHeadersBackwards(ctx, mockHash, 3, peerId)
		require.NoError(t, err)
		require.Len(t, response.Data, 3)
		require.Equal(t, mockHash, response.Data[2].Hash())
		require.Equal(t, uint64(3), response.Data[2].Number.Uint64())
		require.Equal(t, response.Data[1].Hash(), response.Data[2].ParentHash)
		require.Equal(t, uint64(2), response.Data[1].Number.Uint64())
		require.Equal(t, response.Data[0].Hash(), response.Data[1].ParentHash)
		require.Equal(t, uint64(1), response.Data[0].Number.Uint64())
	})
}

func TestFetcherFetchHeadersBackwardsErrMissingHeaderHash(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	mockHeaders := newMockBlockHeaders(3)
	mockHash := mockHeaders[len(mockHeaders)-1].Hash()
	requestId1 := uint64(1234)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   blockHeadersPacket66Bytes(t, requestId1, []*types.Header{}),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginHash:       mockHash,
		wantRequestAmount:           3,
		wantReverse:                 true,
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1))
	test.mockSentryStreams(mockRequestResponse1)
	test.run(func(ctx context.Context, t *testing.T) {
		response, err := test.fetcher.FetchHeadersBackwards(ctx, mockHash, 3, peerId)
		require.ErrorIs(t, err, &ErrMissingHeaderHash{})
		require.Nil(t, response.Data, response)
	})
}

func TestFetcherFetchHeadersBackwardsErrTooManyHeaders(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	mockHeaders := newMockBlockHeaders(3)
	mockHash := mockHeaders[len(mockHeaders)-1].Hash()
	requestId1 := uint64(1234)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   blockHeadersPacket66Bytes(t, requestId1, []*types.Header{mockHeaders[2], mockHeaders[1], mockHeaders[0]}),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginHash:       mockHash,
		wantRequestAmount:           2,
		wantReverse:                 true,
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1))
	test.mockSentryStreams(mockRequestResponse1)
	test.run(func(ctx context.Context, t *testing.T) {
		response, err := test.fetcher.FetchHeadersBackwards(ctx, mockHash, 2, peerId)
		require.ErrorIs(t, err, &ErrTooManyHeaders{})
		require.Nil(t, response.Data, response)
	})
}

func TestFetcherFetchHeadersBackwardsErrUnexpectedHeaderHash(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	mockHeaders := newMockBlockHeaders(3)
	mockHash := mockHeaders[len(mockHeaders)-1].Hash()
	requestId1 := uint64(1234)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   blockHeadersPacket66Bytes(t, requestId1, []*types.Header{mockHeaders[0]}),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginHash:       mockHash,
		wantRequestAmount:           1,
		wantReverse:                 true,
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1))
	test.mockSentryStreams(mockRequestResponse1)
	test.run(func(ctx context.Context, t *testing.T) {
		response, err := test.fetcher.FetchHeadersBackwards(ctx, mockHash, 1, peerId)
		require.ErrorIs(t, err, &ErrUnexpectedHeaderHash{})
		require.Nil(t, response.Data, response)
	})
}

func TestFetcherFetchHeadersBackwardsErrNonSequentialHeaderNumbers(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	mockHeaders := newMockBlockHeaders(3)
	mockHash := mockHeaders[len(mockHeaders)-1].Hash()
	requestId1 := uint64(1234)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   blockHeadersPacket66Bytes(t, requestId1, []*types.Header{mockHeaders[2], mockHeaders[0], mockHeaders[1]}),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginHash:       mockHash,
		wantRequestAmount:           3,
		wantReverse:                 true,
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1))
	test.mockSentryStreams(mockRequestResponse1)
	test.run(func(ctx context.Context, t *testing.T) {
		response, err := test.fetcher.FetchHeadersBackwards(ctx, mockHash, 3, peerId)
		require.ErrorIs(t, err, &ErrNonSequentialHeaderNumbers{})
		require.Nil(t, response.Data, response)
	})
}

func TestFetcherFetchHeadersBackwardsErrNonSequentialHeaderHashes(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	mockHeaders := newMockBlockHeaders(3)
	mockHash := mockHeaders[len(mockHeaders)-1].Hash()
	// change the hash so it doesn't match with the parent hash of its child
	mockHeaders[1].TxHash = common.HexToHash("0x00123")
	requestId1 := uint64(1234)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   blockHeadersPacket66Bytes(t, requestId1, []*types.Header{mockHeaders[2], mockHeaders[1], mockHeaders[0]}),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginHash:       mockHash,
		wantRequestAmount:           3,
		wantReverse:                 true,
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1))
	test.mockSentryStreams(mockRequestResponse1)
	test.run(func(ctx context.Context, t *testing.T) {
		response, err := test.fetcher.FetchHeadersBackwards(ctx, mockHash, 3, peerId)
		require.ErrorIs(t, err, &ErrNonSequentialHeaderHashes{})
		require.Nil(t, response.Data, response)
	})
}

func TestFetcherFetchBodies(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	// setup 2 request to test "paging"-style fetch logic
	requestId1 := uint64(1234)
	requestId2 := uint64(1235)
	body1 := &types.Body{
		Transactions: types.Transactions{
			types.NewEIP1559Transaction(
				*uint256.NewInt(1),
				1,
				common.BigToAddress(big.NewInt(123)),
				uint256.NewInt(55),
				0,
				uint256.NewInt(777),
				uint256.NewInt(888),
				nil,
			),
		},
	}
	body2 := &types.Body{
		Transactions: types.Transactions{
			types.NewEIP1559Transaction(
				*uint256.NewInt(1),
				2,
				common.BigToAddress(big.NewInt(321)),
				uint256.NewInt(21),
				0,
				uint256.NewInt(876),
				uint256.NewInt(765),
				nil,
			),
		},
	}
	mockHeaders := []*types.Header{
		newMockHeaderForBody(1, body1),
		newMockHeaderForBody(2, body2),
	}
	mockHashes := []common.Hash{
		mockHeaders[0].Hash(),
		mockHeaders[1].Hash(),
	}
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_BODIES_66,
			PeerId: peerId.H512(),
			Data:   newMockBlockBodiesPacketBytes(t, requestId1, body1),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestHashes:           mockHashes,
	}
	mockInboundMessages2 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_BODIES_66,
			PeerId: peerId.H512(),
			Data:   newMockBlockBodiesPacketBytes(t, requestId2, body2),
		},
	}
	mockRequestResponse2 := requestResponseMock{
		requestId:                   requestId2,
		mockResponseInboundMessages: mockInboundMessages2,
		wantRequestPeerId:           peerId,
		// 2nd time only request the remaining hash since the first one has been received
		// in first batch
		wantRequestHashes: mockHashes[1:],
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1, requestId2))
	test.mockSentryStreams(mockRequestResponse1, mockRequestResponse2)
	test.run(func(ctx context.Context, t *testing.T) {
		bodies, err := test.fetcher.FetchBodies(ctx, mockHeaders, peerId)
		require.NoError(t, err)
		require.Len(t, bodies.Data, 2)
		for i, body := range bodies.Data {
			require.NotNil(t, body)
			require.NoError(t, body.MatchesHeader(mockHeaders[i]))
		}
	})
}

func TestFetcherFetchBodiesPreservesEmptyBlobHashesForValidation(t *testing.T) {
	t.Parallel()
	peerID := PeerIdFromUint64(1)
	const requestID = uint64(1234)
	to := common.Address{1}
	body := &types.Body{
		Transactions: []types.Transaction{&types.BlobTx{
			DynamicFeeTransaction: types.DynamicFeeTransaction{CommonTx: types.CommonTx{To: &to}},
		}},
		Withdrawals: []*types.Withdrawal{},
	}
	header := newMockHeaderForBody(1, body)
	test := newFetcherTest(t, newMockRequestGenerator(requestID))
	test.mockSentryStreams(requestResponseMock{
		requestId: requestID,
		mockResponseInboundMessages: []*sentryproto.InboundMessage{{
			Id: sentryproto.MessageId_BLOCK_BODIES_66, PeerId: peerID.H512(),
			Data: newMockBlockBodiesPacketBytes(t, requestID, body),
		}},
		wantRequestPeerId: peerID,
		wantRequestHashes: []common.Hash{header.Hash()},
	})
	test.run(func(ctx context.Context, t *testing.T) {
		result, err := test.fetcher.FetchBodies(ctx, []*types.Header{header}, peerID)
		require.NoError(t, err)
		require.Len(t, result.Data, 1)
		require.NoError(t, result.Data[0].MatchesHeader(header))
		require.Len(t, result.Data[0].Transactions, 1)
		_, err = result.Data[0].Transactions[0].AsMessage(*types.LatestSignerForChainID(nil), nil, &chain.Rules{IsCancun: true})
		require.ErrorIs(t, err, types.ErrBlobTxnEmptyBlobs)
		require.ErrorContains(t, err, "a blob stx must contain at least one blob")
	})
}

func TestFetcherFetchBodiesPreservesInvalidFrameNonceKeysForValidation(t *testing.T) {
	t.Parallel()
	peerID := PeerIdFromUint64(1)
	const requestID = uint64(1234)
	keys := func(vals ...uint64) []uint256.Int {
		out := make([]uint256.Int, len(vals))
		for i, v := range vals {
			out[i].SetUint64(v)
		}
		return out
	}
	tooMany := make([]uint64, types.FrameMaxNonceKeys+1)
	for i := range tooMany {
		tooMany[i] = uint64(i + 1)
	}
	cases := []struct {
		nonceKeys []uint256.Int
		nonce     uint64
		wantErr   string
	}{
		{keys(2, 1), 0, "nonce keys not strictly increasing"},
		{keys(1, 1), 0, "nonce keys not strictly increasing"},
		{keys(tooMany...), 0, "invalid nonce key count"},
		{nil, math.MaxUint64, "nonce has max value"},
	}
	txns := make([]types.Transaction, len(cases))
	for i, tc := range cases {
		txns[i] = &types.FrameTransaction{NonceKeys: tc.nonceKeys, Nonce: tc.nonce, Frames: []types.Frame{{}}}
	}
	body := &types.Body{Transactions: txns, Withdrawals: []*types.Withdrawal{}}
	header := newMockHeaderForBody(1, body)
	test := newFetcherTest(t, newMockRequestGenerator(requestID))
	test.mockSentryStreams(requestResponseMock{
		requestId: requestID,
		mockResponseInboundMessages: []*sentryproto.InboundMessage{{
			Id: sentryproto.MessageId_BLOCK_BODIES_66, PeerId: peerID.H512(),
			Data: newMockBlockBodiesPacketBytes(t, requestID, body),
		}},
		wantRequestPeerId: peerID,
		wantRequestHashes: []common.Hash{header.Hash()},
	})
	test.run(func(ctx context.Context, t *testing.T) {
		result, err := test.fetcher.FetchBodies(ctx, []*types.Header{header}, peerID)
		require.NoError(t, err)
		require.Len(t, result.Data, 1)
		require.NoError(t, result.Data[0].MatchesHeader(header))
		require.Len(t, result.Data[0].Transactions, len(cases))
		for i, tc := range cases {
			_, err = result.Data[0].Transactions[i].AsMessage(*types.LatestSignerForChainID(nil), nil, &chain.Rules{IsBogota: true})
			require.ErrorContains(t, err, tc.wantErr)
		}
	})
}

func TestFetcherFetchBodiesRejectsExcessBeforeDecoding(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	requestId := uint64(1234)
	header := newMockHeaderForBody(1, &types.Body{})
	bodyBytes, err := rlp.EncodeToBytes(&types.Body{})
	require.NoError(t, err)
	mockInboundMessages := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_BODIES_66,
			PeerId: peerId.H512(),
			Data: newMockRawBlockBodiesPacketBytes(
				t, requestId,
				bodyBytes,
				rlp.RawValue{0x80},
			),
		},
	}
	mockRequestResponse := requestResponseMock{
		requestId:                   requestId,
		mockResponseInboundMessages: mockInboundMessages,
		wantRequestPeerId:           peerId,
		wantRequestHashes:           []common.Hash{header.Hash()},
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId))
	test.mockSentryStreams(mockRequestResponse)
	test.run(func(ctx context.Context, t *testing.T) {
		var errTooManyBodies *ErrTooManyBodies
		bodies, err := test.fetcher.FetchBodies(ctx, []*types.Header{header}, peerId)
		require.ErrorAs(t, err, &errTooManyBodies)
		require.EqualError(t, err, "too many bodies in fetch bodies response: requested=1, received>=2")
		require.Equal(t, 1, errTooManyBodies.requested)
		require.Equal(t, 2, errTooManyBodies.received)
		require.Nil(t, bodies.Data)
	})
}

func TestDecodeBlockBodiesResponseEmptyAfterExcess(t *testing.T) {
	encodedBodies, err := rlp.EncodeToBytes(&types.Body{})
	require.NoError(t, err)
	encodedBodies = append(encodedBodies, encodedBodies...)
	headers := []*types.Header{newMockHeaderForBody(1, &types.Body{})}

	// Pool entries may be dropped, so exercise several excess/empty pairs.
	for range 32 {
		_, err := decodeBlockBodiesResponse(encodedBodies, headers)
		require.ErrorIs(t, err, &ErrTooManyBodies{})

		bodies, err := decodeBlockBodiesResponse(nil, headers)
		require.NoError(t, err)
		require.Empty(t, bodies)
	}
}

func TestDecodeBlockBodiesResponseMatchesHeader(t *testing.T) {
	tests := []struct {
		name string
		body *types.Body
	}{
		{
			name: "uncles",
			body: &types.Body{Uncles: []*types.Header{newMockBlockHeaders(1)[0]}},
		},
		{
			name: "withdrawals",
			body: &types.Body{Withdrawals: []*types.Withdrawal{
				{Index: 1, Validator: 2, Address: common.Address{3}, Amount: 4},
			}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			header := newMockHeaderForBody(1, test.body)
			encoded, err := rlp.EncodeToBytes(test.body)
			require.NoError(t, err)

			bodies, err := decodeBlockBodiesResponse(encoded, []*types.Header{header})
			require.NoError(t, err)
			require.Len(t, bodies, 1)
			require.NoError(t, bodies[0].MatchesHeader(header))
		})
	}
}

func TestDecodeBlockBodiesResponseStopsAtFirstMismatch(t *testing.T) {
	headers := newMockBlockHeaders(2)
	mismatching, err := rlp.EncodeToBytes(&types.Body{Withdrawals: []*types.Withdrawal{}})
	require.NoError(t, err)
	// One invalid empty transaction, followed by an empty uncle list.
	malformed := rlp.RawValue{0xc3, 0xc1, 0x80, 0xc0}

	decoded, err := decodeBlockBodiesResponse(append(mismatching, malformed...), headers)
	require.ErrorIs(t, err, ErrBodyDoesNotMatchHeader)
	require.Nil(t, decoded)
}

func TestDecodeBlockBodiesResponseRejectsMalformedTransactionBeforeMismatch(t *testing.T) {
	// One invalid empty transaction, followed by an empty uncle list.
	body := rlp.RawValue{0xc3, 0xc1, 0x80, 0xc0}
	header := newMockHeaderForBody(1, &types.Body{})

	decoded, err := decodeBlockBodiesResponse(body, []*types.Header{header})
	require.ErrorContains(t, err, "short input: 0")
	require.NotErrorIs(t, err, ErrBodyDoesNotMatchHeader)
	require.Nil(t, decoded)
}

func TestDecodeBlockBodiesResponseRejectsWithdrawalPresenceMismatch(t *testing.T) {
	for _, test := range []struct {
		name     string
		expected []*types.Withdrawal
		actual   []*types.Withdrawal
	}{
		{name: "unexpected", actual: []*types.Withdrawal{}},
		{name: "missing", expected: []*types.Withdrawal{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			header := newMockHeaderForBody(1, &types.Body{Withdrawals: test.expected})
			encoded, err := rlp.EncodeToBytes(&types.Body{Withdrawals: test.actual})
			require.NoError(t, err)

			decoded, err := decodeBlockBodiesResponse(encoded, []*types.Header{header})
			require.ErrorIs(t, err, ErrBodyDoesNotMatchHeader)
			require.False(t, rlp.IsInvalidRLPError(err))
			require.Nil(t, decoded)
		})
	}
}

func TestFetcherFetchBodiesDoesNotDecodeUnrelatedResponse(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	requestId := uint64(1234)
	header := newMockHeaderForBody(1, &types.Body{})
	mockInboundMessages := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_BODIES_66,
			PeerId: peerId.H512(),
			Data: newMockRawBlockBodiesPacketBytes(
				t, requestId+1,
				rlp.RawValue{0x80},
			),
		},
		{
			Id:     sentryproto.MessageId_BLOCK_BODIES_66,
			PeerId: peerId.H512(),
			Data:   newMockBlockBodiesPacketBytes(t, requestId, &types.Body{}),
		},
	}
	mockRequestResponse := requestResponseMock{
		requestId:                   requestId,
		mockResponseInboundMessages: mockInboundMessages,
		wantRequestPeerId:           peerId,
		wantRequestHashes:           []common.Hash{header.Hash()},
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId))
	test.mockSentryStreams(mockRequestResponse)
	test.run(func(ctx context.Context, t *testing.T) {
		bodies, err := test.fetcher.FetchBodies(ctx, []*types.Header{header}, peerId)
		require.NoError(t, err)
		require.Len(t, bodies.Data, 1)
	})
}

func TestFetcherFetchBodiesRejectsInvalidMatchingResponse(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	requestId := uint64(1234)
	header := &types.Header{Number: *uint256.NewInt(1)}
	mockInboundMessages := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_BODIES_66,
			PeerId: peerId.H512(),
			Data: newMockRawBlockBodiesPacketBytes(
				t, requestId,
				rlp.RawValue{0x80},
			),
		},
	}
	mockRequestResponse := requestResponseMock{
		requestId:                   requestId,
		mockResponseInboundMessages: mockInboundMessages,
		wantRequestPeerId:           peerId,
		wantRequestHashes:           []common.Hash{header.Hash()},
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId))
	test.mockSentryStreams(mockRequestResponse)
	test.run(func(ctx context.Context, t *testing.T) {
		bodies, err := test.fetcher.FetchBodies(ctx, []*types.Header{header}, peerId)
		require.True(t, rlp.IsInvalidRLPError(err), err)
		require.Nil(t, bodies.Data)
	})
}

func TestFetcherFetchBodiesResponseTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peerId := PeerIdFromUint64(1)
		requestId1 := uint64(1234)
		requestId2 := uint64(1235)
		mockHeaders := []*types.Header{{Number: *uint256.NewInt(1)}}
		mockHashes := []common.Hash{mockHeaders[0].Hash()}
		mockInboundMessages := []*sentryproto.InboundMessage{
			{
				Id:     sentryproto.MessageId_BLOCK_BODIES_66,
				PeerId: peerId.H512(),
				Data:   nil, // response timeout
			},
		}
		mockRequestResponse1 := requestResponseMock{
			requestId:                   requestId1,
			responseDelay:               600 * time.Millisecond,
			mockResponseInboundMessages: mockInboundMessages,
			wantRequestPeerId:           peerId,
			wantRequestHashes:           mockHashes,
		}
		mockRequestResponse2 := requestResponseMock{
			requestId:                   requestId2,
			responseDelay:               600 * time.Millisecond,
			mockResponseInboundMessages: mockInboundMessages,
			wantRequestPeerId:           peerId,
			wantRequestHashes:           mockHashes,
		}

		test := newFetcherTest(t, newMockRequestGenerator(requestId1, requestId2))
		test.mockSentryStreams(mockRequestResponse1, mockRequestResponse2)
		test.run(func(ctx context.Context, t *testing.T) {
			bodies, err := test.fetcher.FetchBodies(ctx, mockHeaders, peerId)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Nil(t, bodies.Data)
		})
	})
}

func TestFetcherFetchBodiesResponseTimeoutRetrySuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peerId := PeerIdFromUint64(1)
		requestId1 := uint64(1234)
		requestId2 := uint64(1235)
		body := &types.Body{
			Transactions: types.Transactions{
				types.NewEIP1559Transaction(
					*uint256.NewInt(1),
					1,
					common.BigToAddress(big.NewInt(123)),
					uint256.NewInt(55),
					0,
					uint256.NewInt(777),
					uint256.NewInt(888),
					nil,
				),
			},
		}
		mockHeaders := []*types.Header{newMockHeaderForBody(1, body)}
		mockHashes := []common.Hash{mockHeaders[0].Hash()}
		mockInboundMessages1 := []*sentryproto.InboundMessage{
			{
				Id:     sentryproto.MessageId_BLOCK_BODIES_66,
				PeerId: peerId.H512(),
				Data:   nil, // response timeout
			},
		}
		mockRequestResponse1 := requestResponseMock{
			requestId:                   requestId1,
			responseDelay:               600 * time.Millisecond,
			mockResponseInboundMessages: mockInboundMessages1,
			wantRequestPeerId:           peerId,
			wantRequestHashes:           mockHashes,
		}
		mockInboundMessages2 := []*sentryproto.InboundMessage{
			{
				Id:     sentryproto.MessageId_BLOCK_BODIES_66,
				PeerId: peerId.H512(),
				Data:   newMockBlockBodiesPacketBytes(t, requestId2, body),
			},
		}
		mockRequestResponse2 := requestResponseMock{
			requestId:                   requestId2,
			mockResponseInboundMessages: mockInboundMessages2,
			wantRequestPeerId:           peerId,
			wantRequestHashes:           mockHashes,
		}

		test := newFetcherTest(t, newMockRequestGenerator(requestId1, requestId2))
		test.mockSentryStreams(mockRequestResponse1, mockRequestResponse2)
		test.run(func(ctx context.Context, t *testing.T) {
			bodies, err := test.fetcher.FetchBodies(ctx, mockHeaders, peerId)
			require.NoError(t, err)
			require.Len(t, bodies.Data, 1)
		})
	})
}

func TestFetcherFetchBodiesErrMissingBodies(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	requestId := uint64(1234)
	mockHeaders := []*types.Header{{Number: *uint256.NewInt(1)}}
	mockHashes := []common.Hash{mockHeaders[0].Hash()}
	mockInboundMessages := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_BODIES_66,
			PeerId: peerId.H512(),
			Data:   newMockBlockBodiesPacketBytes(t, requestId),
		},
	}
	mockRequestResponse := requestResponseMock{
		requestId:                   requestId,
		mockResponseInboundMessages: mockInboundMessages,
		wantRequestPeerId:           peerId,
		wantRequestHashes:           mockHashes,
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId))
	test.mockSentryStreams(mockRequestResponse)
	test.run(func(ctx context.Context, t *testing.T) {
		var errMissingBlocks *ErrMissingBodies
		bodies, err := test.fetcher.FetchBodies(ctx, mockHeaders, peerId)
		require.ErrorAs(t, err, &errMissingBlocks)
		lowest, exists := errMissingBlocks.LowestMissingBlockNum()
		require.Equal(t, uint64(1), lowest)
		require.True(t, exists)
		require.Nil(t, bodies.Data)
	})
}

func TestFetcherFetchBlockByHash(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	mockHeader := newMockBlockHeaders(1)[0]
	mockHash := mockHeader.Hash()
	requestId1 := uint64(1234)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   blockHeadersPacket66Bytes(t, requestId1, []*types.Header{mockHeader}),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginHash:       mockHash,
		wantRequestAmount:           1,
		wantReverse:                 true,
	}
	requestId2 := uint64(1235)
	mockInboundMessages2 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_BODIES_66,
			PeerId: peerId.H512(),
			Data:   newMockBlockBodiesPacketBytes(t, requestId2, &types.Body{}),
		},
	}
	mockRequestResponse2 := requestResponseMock{
		requestId:                   requestId2,
		mockResponseInboundMessages: mockInboundMessages2,
		wantRequestPeerId:           peerId,
		wantRequestHashes:           []common.Hash{mockHash},
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1, requestId2))
	test.mockSentryStreams(mockRequestResponse1, mockRequestResponse2)
	test.run(func(ctx context.Context, t *testing.T) {
		response, err := test.fetcher.FetchBlocksBackwardsByHash(ctx, mockHash, 1, peerId)
		require.NoError(t, err)
		require.Len(t, response.Data, 1)
		require.Equal(t, mockHash, response.Data[0].Header().Hash())
	})
}

func TestFetcherFetchBlockByHashErrMissingHeaderHash(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	mockHeader := newMockBlockHeaders(1)[0]
	mockHash := mockHeader.Hash()
	requestId1 := uint64(1234)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   blockHeadersPacket66Bytes(t, requestId1, []*types.Header{}),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginHash:       mockHash,
		wantRequestAmount:           1,
		wantReverse:                 true,
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1))
	test.mockSentryStreams(mockRequestResponse1)
	test.run(func(ctx context.Context, t *testing.T) {
		response, err := test.fetcher.FetchBlocksBackwardsByHash(ctx, mockHash, 1, peerId)
		require.ErrorIs(t, err, &ErrMissingHeaderHash{})
		require.Nil(t, response.Data, response)
	})
}

func TestFetcherFetchBlockByHashErrTooManyHeaders(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	mockHeaders := newMockBlockHeaders(3)
	mockHeader := mockHeaders[0]
	mockHash := mockHeader.Hash()
	requestId1 := uint64(1234)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   blockHeadersPacket66Bytes(t, requestId1, mockHeaders),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginHash:       mockHash,
		wantRequestAmount:           1,
		wantReverse:                 true,
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1))
	test.mockSentryStreams(mockRequestResponse1)
	test.run(func(ctx context.Context, t *testing.T) {
		response, err := test.fetcher.FetchBlocksBackwardsByHash(ctx, mockHash, 1, peerId)
		require.ErrorIs(t, err, &ErrTooManyHeaders{})
		require.Nil(t, response.Data, response)
	})
}

func TestFetcherFetchBlockByHashErrUnexpectedHeaderHash(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	mockHeaders := newMockBlockHeaders(2)
	mockHeader := mockHeaders[0]
	mockHash := mockHeader.Hash()
	incorrectHeaderResponse := mockHeaders[1]
	requestId1 := uint64(1234)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   blockHeadersPacket66Bytes(t, requestId1, []*types.Header{incorrectHeaderResponse}),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginHash:       mockHash,
		wantRequestAmount:           1,
		wantReverse:                 true,
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1))
	test.mockSentryStreams(mockRequestResponse1)
	test.run(func(ctx context.Context, t *testing.T) {
		response, err := test.fetcher.FetchBlocksBackwardsByHash(ctx, mockHash, 1, peerId)
		require.ErrorIs(t, err, &ErrUnexpectedHeaderHash{})
		require.Nil(t, response.Data, response)
	})
}

func TestFetcherFetchBlockByHashErrTooManyBodies(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	mockHeader := newMockBlockHeaders(1)[0]
	mockHash := mockHeader.Hash()
	requestId1 := uint64(1234)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   blockHeadersPacket66Bytes(t, requestId1, []*types.Header{mockHeader}),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginHash:       mockHash,
		wantRequestAmount:           1,
		wantReverse:                 true,
	}
	requestId2 := uint64(1235)
	mockInboundMessages2 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_BODIES_66,
			PeerId: peerId.H512(),
			Data:   newMockBlockBodiesPacketBytes(t, requestId2, &types.Body{}, &types.Body{}),
		},
	}
	mockRequestResponse2 := requestResponseMock{
		requestId:                   requestId2,
		mockResponseInboundMessages: mockInboundMessages2,
		wantRequestPeerId:           peerId,
		wantRequestHashes:           []common.Hash{mockHash},
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1, requestId2))
	test.mockSentryStreams(mockRequestResponse1, mockRequestResponse2)
	test.run(func(ctx context.Context, t *testing.T) {
		response, err := test.fetcher.FetchBlocksBackwardsByHash(ctx, mockHash, 1, peerId)
		require.ErrorIs(t, err, &ErrTooManyBodies{})
		require.Nil(t, response.Data)
	})
}

func TestFetcherFetchBlockByHashErrMissingBodies(t *testing.T) {
	t.Parallel()

	peerId := PeerIdFromUint64(1)
	mockHeader := newMockBlockHeaders(1)[0]
	mockHash := mockHeader.Hash()
	requestId1 := uint64(1234)
	mockInboundMessages1 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_HEADERS_66,
			PeerId: peerId.H512(),
			Data:   blockHeadersPacket66Bytes(t, requestId1, []*types.Header{mockHeader}),
		},
	}
	mockRequestResponse1 := requestResponseMock{
		requestId:                   requestId1,
		mockResponseInboundMessages: mockInboundMessages1,
		wantRequestPeerId:           peerId,
		wantRequestOriginHash:       mockHash,
		wantRequestAmount:           1,
		wantReverse:                 true,
	}
	requestId2 := uint64(1235)
	mockInboundMessages2 := []*sentryproto.InboundMessage{
		{
			Id:     sentryproto.MessageId_BLOCK_BODIES_66,
			PeerId: peerId.H512(),
			Data:   newMockBlockBodiesPacketBytes(t, requestId2),
		},
	}
	mockRequestResponse2 := requestResponseMock{
		requestId:                   requestId2,
		mockResponseInboundMessages: mockInboundMessages2,
		wantRequestPeerId:           peerId,
		wantRequestHashes:           []common.Hash{mockHash},
	}

	test := newFetcherTest(t, newMockRequestGenerator(requestId1, requestId2))
	test.mockSentryStreams(mockRequestResponse1, mockRequestResponse2)
	test.run(func(ctx context.Context, t *testing.T) {
		response, err := test.fetcher.FetchBlocksBackwardsByHash(ctx, mockHash, 1, peerId)
		require.ErrorIs(t, err, &ErrMissingBodies{})
		require.Nil(t, response.Data)
	})
}

func newFetcherTest(t *testing.T, requestIdGenerator RequestIdGenerator) *fetcherTest {
	ctx, cancel := context.WithCancel(context.Background())
	logger := testlog.Logger(t, log.LvlCrit)
	ctrl := gomock.NewController(t)
	sentryClient := direct.NewMockSentryClient(ctrl)
	statusDataFactory := libsentry.StatusDataFactory(func(ctx context.Context) (*sentryproto.StatusData, error) {
		return &sentryproto.StatusData{}, nil
	})
	peerPenalizer := NewPeerPenalizer(sentryClient)
	messageListener := NewMessageListener(logger, sentryClient, statusDataFactory, peerPenalizer)
	messageSender := NewMessageSender(sentryClient)
	fetcherOpts := []FetcherOption{
		WithResponseTimeout(200 * time.Millisecond),
		WithRetryBackOff(time.Second),
		WithMaxRetries(1),
		WithRequestIdGenerator(requestIdGenerator),
	}
	fetcher := NewFetcher(logger, messageListener, messageSender, fetcherOpts...)
	return &fetcherTest{
		ctx:                  ctx,
		ctxCancel:            cancel,
		t:                    t,
		fetcher:              fetcher,
		logger:               logger,
		sentryClient:         sentryClient,
		messageListener:      messageListener,
		requestResponseMocks: map[uint64]requestResponseMock{},
	}
}

type fetcherTest struct {
	ctx                  context.Context
	ctxCancel            context.CancelFunc
	t                    *testing.T
	fetcher              *FetcherBase
	logger               log.Logger
	sentryClient         *direct.MockSentryClient
	messageListener      *MessageListener
	requestResponseMocks map[uint64]requestResponseMock
	peerEventsSubsMu     sync.Mutex
	peerEventsSubs       []chan *delayedMessage[*sentryproto.PeerEvent]
}

func (ft *fetcherTest) run(f func(ctx context.Context, t *testing.T)) {
	var done atomic.Bool
	go func() {
		defer done.Store(true)
		err := ft.messageListener.Run(ft.ctx)
		require.ErrorIs(ft.t, err, context.Canceled)
	}()
	// Deferred so the shutdown also runs when f fails fatally.
	defer func() {
		ft.ctxCancel()
		require.Eventually(ft.t, done.Load, time.Second, 5*time.Millisecond)
	}()

	f(ft.ctx, ft.t)
}

func (ft *fetcherTest) mockSentryStreams(mocks ...requestResponseMock) {
	// default mocks
	ft.sentryClient.
		EXPECT().
		HandShake(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, nil).
		AnyTimes()
	ft.sentryClient.
		EXPECT().
		SetStatus(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, nil).
		AnyTimes()
	ft.sentryClient.
		EXPECT().
		MarkDisconnected().
		AnyTimes()

	ft.mockSentryInboundMessagesStream(mocks...)
	ft.mockSentryPeerEventsStream()
}

func (ft *fetcherTest) mockSentryInboundMessagesStream(mocks ...requestResponseMock) {
	var numInboundMessages int
	for i := range mocks {
		mock := &mocks[i]
		numInboundMessages += len(mock.mockResponseInboundMessages)
		ft.requestResponseMocks[mock.requestId] = *mock
	}

	inboundMessageStreamChan := make(chan *delayedMessage[*sentryproto.InboundMessage], numInboundMessages)
	mockSentryInboundMessagesStream := &mockSentryMessagesStream[*sentryproto.InboundMessage]{
		ctx:    ft.ctx,
		stream: inboundMessageStreamChan,
	}

	ft.sentryClient.
		EXPECT().
		Messages(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(mockSentryInboundMessagesStream, nil).
		AnyTimes()
	ft.sentryClient.
		EXPECT().
		SendMessageById(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, req *sentryproto.SendMessageByIdRequest, _ ...grpc.CallOption) (*sentryproto.SentPeers, error) {
			var mock requestResponseMock
			var err error
			switch req.Data.Id {
			case sentryproto.MessageId_GET_BLOCK_HEADERS_66:
				mock, err = ft.mockSendMessageByIdForHeaders(req)
			case sentryproto.MessageId_GET_BLOCK_BODIES_66:
				mock, err = ft.mockSendMessageByIdForBodies(req)
			default:
				return nil, fmt.Errorf("unexpected message id request sent %d", req.Data.Id)
			}
			if err != nil {
				return nil, err
			}

			delete(ft.requestResponseMocks, mock.requestId)
			for _, inboundMessage := range mock.mockResponseInboundMessages {
				inboundMessageStreamChan <- &delayedMessage[*sentryproto.InboundMessage]{
					message:       inboundMessage,
					responseDelay: mock.responseDelay,
				}
			}

			return &sentryproto.SentPeers{
				Peers: []*typesproto.H512{req.PeerId},
			}, nil
		}).
		AnyTimes()
}

func (ft *fetcherTest) mockSendMessageByIdForHeaders(req *sentryproto.SendMessageByIdRequest) (requestResponseMock, error) {
	if sentryproto.MessageId_GET_BLOCK_HEADERS_66 != req.Data.Id {
		return requestResponseMock{}, fmt.Errorf("MessageId_GET_BLOCK_HEADERS_66 != req.Data.Id - %v", req.Data.Id)
	}

	var pkt eth.GetBlockHeadersPacket66
	if err := rlp.DecodeBytes(req.Data.Data, &pkt); err != nil {
		return requestResponseMock{}, err
	}

	mock, ok := ft.requestResponseMocks[pkt.RequestId]
	if !ok {
		return requestResponseMock{}, fmt.Errorf("unexpected request id %d", pkt.RequestId)
	}

	reqPeerId := PeerIdFromH512(req.PeerId)
	if !mock.wantRequestPeerId.Equal(reqPeerId) {
		return requestResponseMock{}, fmt.Errorf("wantRequestPeerId != reqPeerId - %v vs %v", mock.wantRequestPeerId, reqPeerId)
	}

	if mock.wantRequestOriginNumber != pkt.Origin.Number {
		return requestResponseMock{}, fmt.Errorf("wantRequestOriginNumber != pkt.Origin.Number - %v vs %v", mock.wantRequestOriginNumber, pkt.Origin.Number)
	}

	if mock.wantRequestOriginHash != pkt.Origin.Hash {
		return requestResponseMock{}, fmt.Errorf("wantRequestOriginHash != pkt.Origin.Hash - %v vs %v", mock.wantRequestOriginHash, pkt.Origin.Hash)
	}

	if mock.wantRequestAmount != pkt.Amount {
		return requestResponseMock{}, fmt.Errorf("wantRequestAmount != pkt.Amount - %v vs %v", mock.wantRequestAmount, pkt.Amount)
	}

	if mock.wantReverse != pkt.Reverse {
		return requestResponseMock{}, fmt.Errorf("wantReverse != pkt.Reverse - %v vs %v", mock.wantReverse, pkt.Reverse)
	}

	return mock, nil
}

func (ft *fetcherTest) mockSendMessageByIdForBodies(req *sentryproto.SendMessageByIdRequest) (requestResponseMock, error) {
	if sentryproto.MessageId_GET_BLOCK_BODIES_66 != req.Data.Id {
		return requestResponseMock{}, fmt.Errorf("MessageId_GET_BLOCK_BODIES_66 != req.Data.Id - %v", req.Data.Id)
	}

	var pkt eth.GetBlockBodiesPacket66
	if err := rlp.DecodeBytes(req.Data.Data, &pkt); err != nil {
		return requestResponseMock{}, err
	}

	mock, ok := ft.requestResponseMocks[pkt.RequestId]
	if !ok {
		return requestResponseMock{}, fmt.Errorf("unexpected request id %d", pkt.RequestId)
	}

	reqPeerId := PeerIdFromH512(req.PeerId)
	if !mock.wantRequestPeerId.Equal(reqPeerId) {
		return requestResponseMock{}, fmt.Errorf("wantRequestPeerId != reqPeerId - %v vs %v", mock.wantRequestPeerId, reqPeerId)
	}

	if len(mock.wantRequestHashes) != len(pkt.GetBlockBodiesPacket) {
		return requestResponseMock{}, fmt.Errorf("len(wantRequestHashes) != len(pkt.GetBlockBodiesPacket) - %v vs %v", len(mock.wantRequestHashes), len(pkt.GetBlockBodiesPacket))
	}

	for i, packet := range pkt.GetBlockBodiesPacket {
		if mock.wantRequestHashes[i].String() != packet.String() {
			return requestResponseMock{}, fmt.Errorf("wantRequestHash != packet - %s vs %s", mock.wantRequestHashes[i], packet)
		}
	}

	return mock, nil
}

func (ft *fetcherTest) mockSentryPeerEventsStream() {
	ft.sentryClient.
		EXPECT().
		PeerEvents(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(
			func(
				ctx context.Context,
				request *sentryproto.PeerEventsRequest,
				option ...grpc.CallOption,
			) (grpc.ServerStreamingClient[sentryproto.PeerEvent], error) {
				ft.peerEventsSubsMu.Lock()
				defer ft.peerEventsSubsMu.Unlock()
				peerEvents := make(chan *delayedMessage[*sentryproto.PeerEvent])
				ft.peerEventsSubs = append(ft.peerEventsSubs, peerEvents)
				return &mockSentryMessagesStream[*sentryproto.PeerEvent]{
					ctx:    ft.ctx,
					stream: peerEvents,
				}, nil
			},
		).
		AnyTimes()
}

func (ft *fetcherTest) simulateDefaultPeerEvents() {
	ft.simulatePeerEvents([]*sentryproto.PeerEvent{
		{
			EventId: sentryproto.PeerEvent_Connect,
			PeerId:  PeerIdFromUint64(1).H512(),
		},
		{
			EventId: sentryproto.PeerEvent_Connect,
			PeerId:  PeerIdFromUint64(2).H512(),
		},
	})
}

func (ft *fetcherTest) simulatePeerEvents(peerEvents []*sentryproto.PeerEvent) {
	ft.peerEventsSubsMu.Lock()
	defer ft.peerEventsSubsMu.Unlock()
	for _, peerEvent := range peerEvents {
		for _, peerEventsSub := range ft.peerEventsSubs {
			ft.logger.Debug("simulating peer event", "peerId", PeerIdFromH512(peerEvent.PeerId), "eventId", peerEvent.EventId)
			peerEventsSub <- &delayedMessage[*sentryproto.PeerEvent]{
				message: peerEvent,
			}
			ft.logger.Debug("simulated peer event", "peerId", PeerIdFromH512(peerEvent.PeerId), "eventId", peerEvent.EventId)
		}
	}
}

func (ft *fetcherTest) peerEventsSubsCount() int {
	ft.peerEventsSubsMu.Lock()
	defer ft.peerEventsSubsMu.Unlock()
	return len(ft.peerEventsSubs)
}

type requestResponseMock struct {
	requestId                   uint64
	responseDelay               time.Duration
	mockResponseInboundMessages []*sentryproto.InboundMessage

	// Common
	wantRequestPeerId *PeerId

	// FetchHeaders only
	wantRequestOriginNumber uint64
	wantRequestOriginHash   common.Hash
	wantRequestAmount       uint64
	wantReverse             bool

	// FetchBodies only
	wantRequestHashes []common.Hash
}

func newMockRequestGenerator(requestIds ...uint64) RequestIdGenerator {
	var idx int
	idxPtr := &idx
	return func() uint64 {
		if *idxPtr >= len(requestIds) {
			panic("mock request generator does not have any request ids left")
		}

		res := requestIds[*idxPtr]
		*idxPtr++
		return res
	}
}
