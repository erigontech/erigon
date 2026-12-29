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

package rpc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/golang/snappy"
	"go.uber.org/zap/buffer"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/sentinel/httpreqresp"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/snappypool"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

const reqRespFallbackTimeout = 30 * time.Second

// Prefer v2 but accept v1 for peers that haven't upgraded yet.
var blocksByRangeTopic = communication.BeaconBlocksByRangeProtocolV2 + "," + communication.BeaconBlocksByRangeProtocolV1

// maxChunkBytes is MAX_PAYLOAD_SIZE, the bound of every response chunk.
const maxChunkBytes = int(clparams.MaxPayloadSize)

var (
	ErrInvalidResponse             = errors.New("invalid peer response")
	ErrIncompleteResponse          = errors.New("response ended before the expected data")
	errTooManyChunks               = errors.New("response contains more chunks than requested")
	errChunkTooLarge               = errors.New("response chunk is larger than the requested item")
	errBlockForkSchemaSlotMismatch = errors.New("block schema fork disagrees with the fork implied by its slot")
)

// blobSidecarRawBytes is the fixed SSZ size of a BlobSidecar (the blob dominates; fork-independent).
func blobSidecarRawBytes() int { return (&cltypes.BlobSidecar{}).EncodingSizeSSZ() }

// columnSidecarRawBytes is the chunk limit of a DataColumnSidecar: MaxBlobsPerBlockUpperBound cells with their
// commitments and proofs, plus slack for the header and inclusion proof, capped at MAX_PAYLOAD_SIZE like every chunk.
func (b *BeaconRpcP2P) columnSidecarRawBytes() int {
	const perBlob, slack = cltypes.BytesPerCell + 96, 512
	maxBlobs := b.beaconConfig.MaxBlobsPerBlockUpperBound()
	if maxBlobs > uint64(maxChunkBytes-slack)/perBlob {
		return maxChunkBytes
	}
	return int(maxBlobs)*perBlob + slack
}

// BeaconRpcP2P represents a beacon chain RPC client.
type BeaconRpcP2P struct {
	// ctx is the context for the RPC client.
	ctx context.Context
	// sentinel is a client for sending and receiving messages to and from a beacon chain node.
	sentinel sentinelproto.SentinelClient
	// beaconConfig is the configuration for the beacon chain.
	beaconConfig *clparams.BeaconChainConfig
	// ethClock handles all time-related operations.
	ethClock eth_clock.EthereumClock

	columnDataPeers *columnDataPeers
}

// NewBeaconRpcP2P creates a new BeaconRpcP2P struct and returns a pointer to it.
// It takes a context, a sentinelproto.Sent
func NewBeaconRpcP2P(ctx context.Context, sentinel sentinelproto.SentinelClient, beaconConfig *clparams.BeaconChainConfig, ethClock eth_clock.EthereumClock) *BeaconRpcP2P {
	rpc := &BeaconRpcP2P{
		ctx:          ctx,
		sentinel:     sentinel,
		beaconConfig: beaconConfig,
		ethClock:     ethClock,
	}
	rpc.columnDataPeers = newColumnPeers(
		ctx,
		sentinel,
		beaconConfig,
		ethClock,
	)
	return rpc
}

// Stop drains the BeaconRpcP2P's owned goroutines (currently the
// columnDataPeers refresh loop). Idempotent.
func (b *BeaconRpcP2P) Stop() {
	if b.columnDataPeers != nil {
		b.columnDataPeers.Stop()
	}
}

// MaxRequestPayloads is at most what one buffered response holds, so a spec-valid response always fits.
func (b *BeaconRpcP2P) MaxRequestPayloads() uint64 {
	return min(b.beaconConfig.MaxRequestPayloadsLimit(), httpreqresp.MaxResponseChunks)
}

type blockRequest struct {
	start, count uint64
	roots        map[[32]byte]int
}

func (b *BeaconRpcP2P) sendBlocksRequest(ctx context.Context, topic string, reqData []byte, req blockRequest) ([]*cltypes.SignedBeaconBlock, string, error) {
	responses, pid, err := b.sendRequest(ctx, topic, reqData, maxChunkBytes, req.count)
	b.banOversizedResponse(ctx, pid, err)
	if err != nil {
		return nil, pid, err
	}
	blocks, err := b.decodeBlocks(ctx, responses, pid, req)
	return blocks, pid, err
}

func (b *BeaconRpcP2P) decodeBlocks(ctx context.Context, responses []responseData, pid string, req blockRequest) ([]*cltypes.SignedBeaconBlock, error) {
	responsePacket := make([]*cltypes.SignedBeaconBlock, len(responses))
	for i, data := range responses {
		responseChunk := cltypes.NewSignedBeaconBlock(b.beaconConfig, data.version)
		if err := responseChunk.DecodeSSZStrict(data.raw, int(data.version)); err != nil {
			b.BanPeerForInvalidData(ctx, pid)
			return nil, err
		}
		slot := responseChunk.Block.Slot
		if !b.beaconConfig.ForkSchemaMatchesSlot(slot, responseChunk.Version()) {
			b.BanPeerForInvalidData(ctx, pid)
			return nil, fmt.Errorf("%w: slot %d, decoded version %s", errBlockForkSchemaSlotMismatch, slot, responseChunk.Version())
		}
		if err := b.checkForkDigest(ctx, pid, data.forkDigest, slot); err != nil {
			return nil, err
		}
		// By-root requests can list roots in any slot order.
		if req.roots != nil {
			root, err := responseChunk.Block.HashSSZ()
			if err != nil {
				return nil, err
			}
			if req.roots[root] == 0 {
				b.banPeer(ctx, pid)
				return nil, fmt.Errorf("%w: unexpected block root %x", ErrInvalidResponse, root)
			}
			req.roots[root]--
		} else {
			// Compare offsets because start + count can overflow uint64.
			if slot < req.start || slot-req.start >= req.count {
				// Some peers fill empty slots with later blocks. Let Sentinel keep
				// them connected when few peers are available.
				b.banPeer(ctx, pid)
				return nil, fmt.Errorf("%w: block slot %d outside requested range (start %d, count %d)", ErrInvalidResponse, slot, req.start, req.count)
			}
			if i > 0 && slot <= responsePacket[i-1].Block.Slot {
				b.banPeer(ctx, pid)
				return nil, fmt.Errorf("%w: block slots not strictly increasing (%d then %d)", ErrInvalidResponse, responsePacket[i-1].Block.Slot, slot)
			}
		}
		responsePacket[i] = responseChunk
	}
	b.rewardPeer(ctx, pid, len(responsePacket))
	return responsePacket, nil
}

func (b *BeaconRpcP2P) checkForkDigest(ctx context.Context, pid string, digest common.Bytes4, slot uint64) error {
	expected, err := b.ethClock.ComputeForkDigest(slot / b.beaconConfig.SlotsPerEpoch)
	if err != nil {
		return err
	}
	if digest != expected {
		b.BanPeerForInvalidData(ctx, pid)
		return fmt.Errorf("%w: fork digest %x disagrees with slot %d fork digest %x", ErrInvalidResponse, digest, slot, expected)
	}
	return nil
}

func (b *BeaconRpcP2P) sendBlobsSidecar(ctx context.Context, topic string, reqData []byte, maxChunks uint64) ([]*cltypes.BlobSidecar, string, error) {
	responses, pid, err := b.sendRequest(ctx, topic, reqData, blobSidecarRawBytes(), maxChunks)
	b.banOversizedResponse(ctx, pid, err)
	if err != nil {
		return nil, pid, err
	}

	responsePacket := make([]*cltypes.BlobSidecar, len(responses))
	for i, data := range responses {
		responseChunk := &cltypes.BlobSidecar{}
		if err := responseChunk.DecodeSSZ(data.raw, int(data.version)); err != nil {
			b.BanPeerForInvalidData(ctx, pid)
			return nil, pid, err
		}
		responsePacket[i] = responseChunk
	}
	b.rewardPeer(ctx, pid, len(responsePacket))
	return responsePacket, pid, nil
}

func (b *BeaconRpcP2P) SendColumnSidecarsByRootIdentifierReq(
	ctx context.Context,
	req *solid.ListSSZ[*cltypes.DataColumnsByRootIdentifier],
) ([]*cltypes.DataColumnSidecar, string, error) {
	response, pid, _, err := b.SendColumnSidecarsByRootIdentifierReqWithSnapshot(ctx, req)
	return response, pid, err
}

func (b *BeaconRpcP2P) SendColumnSidecarsByRootIdentifierReqWithSnapshot(
	ctx context.Context,
	req *solid.ListSSZ[*cltypes.DataColumnsByRootIdentifier],
) ([]*cltypes.DataColumnSidecar, string, *solid.ListSSZ[*cltypes.DataColumnsByRootIdentifier], error) {
	filteredReq, pid, err := b.columnDataPeers.pickPeerRoundRobin(req)
	if err != nil {
		return nil, pid, nil, err
	}

	var buffer buffer.Buffer
	if err := ssz_snappy.EncodeAndWrite(&buffer, filteredReq); err != nil {
		return nil, "", filteredReq, err
	}
	requestedColumnCount := uint64(0)
	filteredReq.Range(func(_ int, id *cltypes.DataColumnsByRootIdentifier, _ int) bool {
		requestedColumnCount += uint64(id.Columns.Length())
		return true
	})

	data := buffer.Bytes()
	responsePacket, pid, err := b.sendRequestWithPeer(ctx, communication.DataColumnSidecarsByRootProtocolV1, data, pid, b.columnSidecarRawBytes(), requestedColumnCount)
	b.banOversizedResponse(ctx, pid, err)
	if err != nil {
		return nil, pid, filteredReq, err
	}
	if len(responsePacket) == 0 {
		b.columnDataPeers.coolDown(pid)
	}

	ColumnSidecars := make([]*cltypes.DataColumnSidecar, len(responsePacket))
	for i, data := range responsePacket {
		columnSidecar := &cltypes.DataColumnSidecar{}
		if err := columnSidecar.DecodeSSZ(data.raw, int(data.version)); err != nil {
			b.BanPeerForInvalidData(ctx, pid)
			return nil, pid, filteredReq, err
		}
		var slot uint64
		if data.version >= clparams.GloasVersion {
			slot = columnSidecar.Slot
		} else {
			if columnSidecar.SignedBlockHeader == nil || columnSidecar.SignedBlockHeader.Header == nil {
				b.BanPeerForInvalidData(ctx, pid)
				return nil, pid, filteredReq, errors.New("column sidecar is missing its signed block header")
			}
			slot = columnSidecar.SignedBlockHeader.Header.Slot
		}
		if err := b.checkForkDigest(ctx, pid, data.forkDigest, slot); err != nil {
			return nil, pid, filteredReq, err
		}
		ColumnSidecars[i] = columnSidecar
	}
	b.rewardPeer(ctx, pid, len(ColumnSidecars))
	return ColumnSidecars, pid, filteredReq, nil
}

// SendExecutionPayloadEnvelopesByRangeReq retrieves execution payload envelopes by slot range.
// [New in Gloas:EIP7732]
func (b *BeaconRpcP2P) SendExecutionPayloadEnvelopesByRangeReq(ctx context.Context, start, count uint64) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
	maxRequestPayloads := b.MaxRequestPayloads()
	if maxRequestPayloads == 0 {
		return nil, "", errors.New("MAX_REQUEST_PAYLOADS is zero")
	}
	if count > math.MaxUint64-start {
		return nil, "", fmt.Errorf("execution payload envelopes by range start %d plus count %d overflows", start, count)
	}
	// A compliant peer sends up to min(count, MAX_REQUEST_PAYLOADS) envelopes. When one response holds fewer, a longer
	// span could bring a valid response over the response cap, and the peer would be banned.
	if b.beaconConfig.MaxRequestPayloadsLimit() > maxRequestPayloads {
		count = min(count, maxRequestPayloads)
	}
	var buf buffer.Buffer
	if err := ssz_snappy.EncodeAndWrite(&buf, &cltypes.ExecutionPayloadEnvelopesByRangeRequest{
		StartSlot: start,
		Count:     count,
	}); err != nil {
		return nil, "", err
	}

	responseLimit := min(count, maxRequestPayloads)
	responsePacket, pid, responseErr := b.sendRequest(ctx, communication.ExecutionPayloadEnvelopesByRangeProtocolV1, buf.Bytes(), maxChunkBytes, responseLimit)
	// A span above the limit can hold more envelopes than the limit, so an honest peer may send them.
	if count <= responseLimit || !errors.Is(responseErr, errTooManyChunks) {
		b.banOversizedResponse(ctx, pid, responseErr)
	}
	envelopes, err := b.decodeExecutionPayloadEnvelopes(ctx, "by range", pid, responsePacket, responseErr)
	return envelopes, pid, err
}

// SendExecutionPayloadEnvelopesByRootReq retrieves execution payload envelopes by block root.
// [New in Gloas:EIP7732]
func (b *BeaconRpcP2P) SendExecutionPayloadEnvelopesByRootReq(ctx context.Context, roots [][32]byte) ([]*cltypes.SignedExecutionPayloadEnvelope, string, error) {
	maxRequestPayloads := b.MaxRequestPayloads()
	if maxRequestPayloads == 0 {
		return nil, "", errors.New("MAX_REQUEST_PAYLOADS is zero")
	}
	if len(roots) > int(maxRequestPayloads) {
		return nil, "", fmt.Errorf("execution payload envelopes by root count %d exceeds MAX_REQUEST_PAYLOADS %d", len(roots), maxRequestPayloads)
	}
	var req solid.HashListSSZ = solid.NewHashList(int(maxRequestPayloads))
	for _, root := range roots {
		req.Append(root)
	}
	var buf buffer.Buffer
	if err := ssz_snappy.EncodeAndWrite(&buf, req); err != nil {
		return nil, "", err
	}

	responsePacket, pid, responseErr := b.sendRequest(ctx, communication.ExecutionPayloadEnvelopesByRootProtocolV1, buf.Bytes(), maxChunkBytes, uint64(len(roots)))
	b.banOversizedResponse(ctx, pid, responseErr)
	envelopes, err := b.decodeExecutionPayloadEnvelopes(ctx, "by root", pid, responsePacket, responseErr)
	return envelopes, pid, err
}

func (b *BeaconRpcP2P) decodeExecutionPayloadEnvelopes(ctx context.Context, requestKind, pid string, responsePacket []responseData, responseErr error) ([]*cltypes.SignedExecutionPayloadEnvelope, error) {
	if responseErr != nil && len(responsePacket) == 0 {
		return nil, responseErr
	}

	envelopes := make([]*cltypes.SignedExecutionPayloadEnvelope, 0, len(responsePacket))
	for _, data := range responsePacket {
		if err := cltypes.ValidateExecutionPayloadEnvelopeVersion(data.version); err != nil {
			return envelopes, fmt.Errorf("%w: %w", ErrInvalidResponse, err)
		}
		envelope := &cltypes.SignedExecutionPayloadEnvelope{
			Message: cltypes.NewExecutionPayloadEnvelopeWithVersion(b.beaconConfig, data.version),
		}
		if err := envelope.DecodeSSZStrict(data.raw, int(data.version)); err != nil {
			return envelopes, fmt.Errorf("%w: execution payload envelope %s decode: %w", ErrInvalidResponse, requestKind, err)
		}
		if err := envelope.ValidateForConfig(b.beaconConfig); err != nil {
			return envelopes, fmt.Errorf("%w: execution payload envelope %s validation: %w", ErrInvalidResponse, requestKind, err)
		}
		slot := envelope.Message.Payload.SlotNumber
		expectedForkDigest, err := b.ethClock.ComputeForkDigest(slot / b.beaconConfig.SlotsPerEpoch)
		if err != nil {
			return envelopes, err
		}
		if data.forkDigest != expectedForkDigest {
			return envelopes, fmt.Errorf("%w: execution payload envelope %s fork digest %x disagrees with slot %d fork digest %x", ErrInvalidResponse, requestKind, data.forkDigest, slot, expectedForkDigest)
		}
		envelopes = append(envelopes, envelope)
	}
	if responseErr == nil {
		b.rewardPeer(ctx, pid, len(envelopes))
	}
	return envelopes, responseErr
}

// SendBeaconBlocksByRangeReq retrieves blocks range from beacon chain.
func (b *BeaconRpcP2P) SendBlobsSidecarByIdentifierReq(ctx context.Context, req *solid.ListSSZ[*cltypes.BlobIdentifier]) ([]*cltypes.BlobSidecar, string, error) {
	var buffer buffer.Buffer
	if err := ssz_snappy.EncodeAndWrite(&buffer, req); err != nil {
		return nil, "", err
	}

	data := buffer.Bytes()
	blobs, pid, err := b.sendBlobsSidecar(ctx, communication.BlobSidecarByRootProtocolV1, data, uint64(req.Len()))
	if err != nil {
		if strings.Contains(err.Error(), "invalid request") {
			b.BanPeer(pid)
		}
		return nil, pid, err
	}
	return blobs, pid, nil
}

// SendBeaconBlocksByRangeReq retrieves blocks range from beacon chain.
func (b *BeaconRpcP2P) SendBlobsSidecarByRangerReq(ctx context.Context, start, count uint64) ([]*cltypes.BlobSidecar, string, error) {
	var buffer buffer.Buffer
	if err := ssz_snappy.EncodeAndWrite(&buffer, &cltypes.BlobsByRangeRequest{
		StartSlot: start,
		Count:     count,
	}); err != nil {
		return nil, "", err
	}

	data := buffer.Bytes()
	return b.sendBlobsSidecar(ctx, communication.BlobSidecarByRangeProtocolV1, data, count*b.beaconConfig.MaxBlobsPerBlockUpperBound())
}

// SendBeaconBlocksByRangeReq requests blocks for count slots beginning at start.
// Slots must be in range and strictly increasing, with gaps for empty slots.
// A violation invalidates the whole reply.
func (b *BeaconRpcP2P) SendBeaconBlocksByRangeReq(ctx context.Context, start, count uint64) ([]*cltypes.SignedBeaconBlock, string, error) {
	data, err := encodeBlocksByRangeRequest(start, count)
	if err != nil {
		return nil, "", err
	}
	return b.sendBlocksRequest(ctx, blocksByRangeTopic, data, blockRequest{start: start, count: count})
}

// SendBeaconBlocksByRangeReqToPeer requests blocks in the given slot range from the specified peer.
func (b *BeaconRpcP2P) SendBeaconBlocksByRangeReqToPeer(ctx context.Context, pid string, start, count uint64) ([]*cltypes.SignedBeaconBlock, error) {
	data, err := encodeBlocksByRangeRequest(start, count)
	if err != nil {
		return nil, err
	}
	responses, _, err := b.sendRequestWithPeer(ctx, blocksByRangeTopic, data, pid, maxChunkBytes, count)
	b.banOversizedResponse(ctx, pid, err)
	if err != nil {
		return nil, err
	}
	return b.decodeBlocks(ctx, responses, pid, blockRequest{start: start, count: count})
}

func encodeBlocksByRangeRequest(start, count uint64) ([]byte, error) {
	req := &cltypes.BeaconBlocksByRangeRequest{
		StartSlot: start,
		Count:     count,
		Step:      1, // deprecated, and must be set to 1.
	}
	var buffer buffer.Buffer
	if err := ssz_snappy.EncodeAndWrite(&buffer, req); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

// SendBeaconBlocksByRootReq retrieves blocks by root from beacon chain.
func (b *BeaconRpcP2P) SendBeaconBlocksByRootReq(ctx context.Context, roots [][32]byte) ([]*cltypes.SignedBeaconBlock, string, error) {
	req := solid.NewHashList(len(roots))
	requested := make(map[[32]byte]int, len(roots))
	for _, root := range roots {
		req.Append(root)
		requested[root]++
	}
	var buffer buffer.Buffer
	if err := ssz_snappy.EncodeAndWrite(&buffer, req); err != nil {
		return nil, "", err
	}
	data := buffer.Bytes()
	// Prefer v2 but accept v1 for peers that haven't upgraded yet.
	blocksByRootTopic := communication.BeaconBlocksByRootProtocolV2 + "," + communication.BeaconBlocksByRootProtocolV1
	return b.sendBlocksRequest(ctx, blocksByRootTopic, data, blockRequest{count: uint64(len(roots)), roots: requested})
}

// Peers retrieves peer count.
func (b *BeaconRpcP2P) Peers() (uint64, error) {
	amount, err := b.sentinel.GetPeers(b.ctx, &sentinelproto.EmptyMessage{})
	if err != nil {
		return 0, err
	}
	return amount.Active, nil
}

func (b *BeaconRpcP2P) SetStatus(finalizedRoot common.Hash, finalizedEpoch uint64, headRoot common.Hash, headSlot uint64) error {
	_, err := b.sentinel.SetStatus(b.ctx, &sentinelproto.Status{
		FinalizedRoot:  gointerfaces.ConvertHashToH256(finalizedRoot),
		FinalizedEpoch: finalizedEpoch,
		HeadRoot:       gointerfaces.ConvertHashToH256(headRoot),
		HeadSlot:       headSlot,
	})
	return err
}

func (b *BeaconRpcP2P) BanPeer(pid string) {
	b.banPeer(b.ctx, pid)
}

func (b *BeaconRpcP2P) banPeer(ctx context.Context, pid string) {
	if _, err := b.sentinel.BanPeer(ctx, &sentinelproto.Peer{Pid: pid}); err != nil {
		log.Debug("failed to ban peer", "pid", pid, "err", err)
	}
}

// banOversizedResponse bans a peer that answered with more chunks than requested or a chunk larger than the item. The
// parser's own ban is skipped when few peers are connected.
func (b *BeaconRpcP2P) banOversizedResponse(ctx context.Context, pid string, err error) {
	if errors.Is(err, errTooManyChunks) || errors.Is(err, errChunkTooLarge) {
		b.BanPeerForInvalidData(ctx, pid)
	}
}

// rewardPeer reports that pid answered a data request with items that decoded. A peer that stays
// useless is evicted, and only the decoder can tell valid data from junk.
func (b *BeaconRpcP2P) rewardPeer(ctx context.Context, pid string, items int) {
	if items == 0 {
		return
	}
	ctx, cancel := boundReqRespContext(ctx)
	defer cancel()
	if _, err := b.sentinel.RewardPeer(ctx, &sentinelproto.Peer{Pid: pid}); err != nil {
		log.Debug("failed to reward peer", "pid", pid, "err", err)
	}
}

func (b *BeaconRpcP2P) BanPeerForInvalidData(ctx context.Context, pid string) {
	ctx, cancel := boundReqRespContext(ctx)
	defer cancel()
	if _, err := b.sentinel.BanPeerForInvalidData(ctx, &sentinelproto.Peer{Pid: pid}); err != nil {
		log.Debug("failed to ban peer for invalid data", "pid", pid, "err", err)
	}
}

// responseData stores decoded response metadata and raw container bytes.
type responseData struct {
	version    clparams.StateVersion
	forkDigest common.Bytes4
	raw        []byte
}

// eofTracker records whether the wrapped reader ran out of input. The snappy reader reports a frame cut
// short as snappy.ErrCorrupt, so the read error alone cannot tell a cut stream from a corrupt one.
type eofTracker struct {
	io.Reader
	hitEOF bool
}

func (t *eofTracker) Read(p []byte) (int, error) {
	n, err := t.Reader.Read(p)
	if err == io.EOF {
		t.hitEOF = true
	}
	return n, err
}

func invalidResponseReadError(msg string, err error, truncated bool) error {
	if truncated {
		return fmt.Errorf("%w: %w: %s: %w", ErrInvalidResponse, ErrIncompleteResponse, msg, err)
	}
	return fmt.Errorf("%w: %s: %w", ErrInvalidResponse, msg, err)
}

// parseResponseData parses the response data from a sentinel message and returns the parsed response data.
// itemBytes is the largest SSZ size of one requested item. A chunk can declare a length many times its
// compressed size, so a longer chunk is rejected before it is decompressed.
func (b *BeaconRpcP2P) parseResponseData(ctx context.Context, message *sentinelproto.ResponseData, itemBytes int, maxChunks uint64) ([]responseData, string, error) {
	if message.Error {
		rd := snappypool.Reader(bytes.NewReader(message.Data))
		errBytes, _ := io.ReadAll(rd)
		snappypool.PutReader(rd)
		errMsg := string(errBytes)
		log.Trace("received range req error", "err", errMsg, "raw", string(message.Data))
		return nil, message.Peer.Pid, fmt.Errorf("peer error response: %s", errMsg)
	}

	responsePacket := []responseData{}
	r := bytes.NewReader(message.Data)
	sr := snappypool.Reader(r)
	defer snappypool.PutReader(sr)
	tracker := &eofTracker{Reader: r}
	expectChunk := false
	for {
		forkDigest := make([]byte, 4)
		if _, err := io.ReadFull(r, forkDigest); err != nil {
			if err == io.EOF && !expectChunk {
				break
			}
			return responsePacket, message.Peer.Pid, invalidResponseReadError("incomplete response fork digest", err, true)
		}
		if uint64(len(responsePacket)) >= maxChunks {
			b.banPeer(ctx, message.Peer.Pid)
			return responsePacket, message.Peer.Pid, fmt.Errorf("%w: %w: limit %d", ErrInvalidResponse, errTooManyChunks, maxChunks)
		}
		// Read varint for length of message.
		encodedLn, err := ssz_snappy.ReadUvarint(r)
		if err != nil {
			return responsePacket, message.Peer.Pid, invalidResponseReadError("unable to read varint from message prefix", err, errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF))
		}
		if encodedLn > min(uint64(itemBytes), clparams.MaxPayloadSize) {
			b.banPeer(ctx, message.Peer.Pid)
			return responsePacket, message.Peer.Pid, fmt.Errorf("%w: %w: %d bytes, limit %d", ErrInvalidResponse, errChunkTooLarge, encodedLn, itemBytes)
		}

		// Read bytes using snappy into a new raw buffer of side encodedLn.
		raw := make([]byte, encodedLn)
		sr.Reset(io.LimitReader(tracker, int64(snappy.MaxEncodedLen(int(encodedLn)))))
		bytesRead := 0
		for bytesRead < int(encodedLn) {
			n, err := sr.Read(raw[bytesRead:])
			if err != nil {
				return responsePacket, message.Peer.Pid, invalidResponseReadError("read error", err, tracker.hitEOF)
			}
			bytesRead += n
		}
		// Fork digests
		respForkDigest := binary.BigEndian.Uint32(forkDigest)
		if respForkDigest == 0 {
			return responsePacket, message.Peer.Pid, fmt.Errorf("%w: null fork digest", ErrInvalidResponse)
		}

		responseForkDigest := utils.Uint32ToBytes4(respForkDigest)
		version, err := b.ethClock.StateVersionByForkDigest(responseForkDigest)
		if err != nil {
			return responsePacket, message.Peer.Pid, fmt.Errorf("%w: unknown fork digest %x: %w", ErrInvalidResponse, respForkDigest, err)
		}
		responsePacket = append(responsePacket, responseData{
			version:    version,
			forkDigest: responseForkDigest,
			raw:        raw,
		})

		// read next result byte
		code, err := r.ReadByte()
		if errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			log.Debug("failed to read byte", "err", err)
			return responsePacket, message.Peer.Pid, err
		}
		if responseCode := httpreqresp.ResponseCode(code); !responseCode.Success() {
			return responsePacket, message.Peer.Pid, &httpreqresp.PeerResponseError{Code: responseCode}
		}
		expectChunk = true
	}
	return responsePacket, message.Peer.Pid, nil
}

// sendRequest sends a request to the sentinel and helps with decoding the response.
func (b *BeaconRpcP2P) sendRequest(
	ctx context.Context,
	topic string,
	reqPayload []byte,
	itemBytes int,
	maxChunks uint64,
) ([]responseData, string, error) {
	requestCtx, cancel := boundReqRespContext(ctx)
	defer cancel()

	message, err := b.sentinel.SendRequest(requestCtx, &sentinelproto.RequestData{
		Data:             reqPayload,
		Topic:            topic,
		MaxResponseBytes: communication.MaxWireResponseBytes(itemBytes, maxChunks),
	})
	if err != nil {
		return nil, "", err
	}
	return b.parseResponseData(requestCtx, message, itemBytes, maxChunks)
}

func (b *BeaconRpcP2P) sendRequestWithPeer(
	ctx context.Context,
	topic string,
	reqPayload []byte,
	peerId string,
	itemBytes int,
	maxChunks uint64,
) ([]responseData, string, error) {
	requestCtx, cancel := boundReqRespContext(ctx)
	defer cancel()

	message, err := b.sentinel.SendPeerRequest(requestCtx, &sentinelproto.RequestDataWithPeer{
		Pid:              peerId,
		Data:             reqPayload,
		Topic:            topic,
		MaxResponseBytes: communication.MaxWireResponseBytes(itemBytes, maxChunks),
	})
	if err != nil {
		return nil, "", err
	}
	return b.parseResponseData(requestCtx, message, itemBytes, maxChunks)
}

func boundReqRespContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, reqRespFallbackTimeout)
}
