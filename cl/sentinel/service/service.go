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

package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/sentinel"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/httpreqresp"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
)

const gracePeerCount = 32

// maxConcurrentRequests is the consensus spec's MAX_CONCURRENT_REQUESTS. Responders may penalise more open streams
// with one peer for one request type, so the cap counts all versions of a request together.
const maxConcurrentRequests = 2

// ErrPeerBusy reports that a request was not sent because the peer already has maxConcurrentRequests open streams
// for the request type. It is not the peer's fault.
var ErrPeerBusy = errors.New("peer already has the maximum number of concurrent requests for this request type")

type peerStream struct {
	pid         peer.ID
	requestType string
}

var _ sentinelproto.SentinelServer = (*SentinelServer)(nil)

type SentinelServer struct {
	sentinelproto.UnimplementedSentinelServer

	ctx                context.Context
	sentinel           *sentinel.Sentinel
	peerRequestBackend peerRequestBackend

	openStreamsMu sync.Mutex
	openStreams   map[peerStream]int

	logger log.Logger
}

func (s *SentinelServer) claimStream(key peerStream) bool {
	s.openStreamsMu.Lock()
	defer s.openStreamsMu.Unlock()
	if s.openStreams[key] >= maxConcurrentRequests {
		return false
	}
	if s.openStreams == nil {
		s.openStreams = make(map[peerStream]int)
	}
	s.openStreams[key]++
	return true
}

func (s *SentinelServer) releaseStream(key peerStream) {
	s.openStreamsMu.Lock()
	defer s.openStreamsMu.Unlock()
	if s.openStreams[key]--; s.openStreams[key] <= 0 {
		delete(s.openStreams, key)
	}
}

var maxBulkResponse = int64(httpreqresp.MaxResponseBodySize(communication.BeaconBlocksByRangeProtocolV2, math.MaxUint64))

// These bound the reservations of running requests, not the response memory, which callers hold after the release.
var (
	bulkResponseBudget  = semaphore.NewWeighted(2 * maxBulkResponse)
	smallResponseBudget = semaphore.NewWeighted(maxBulkResponse)
)

// responseBudget keeps small requests apart from bulk ones, because one queued bulk waiter blocks every later Acquire.
func responseBudget(weight int64) *semaphore.Weighted {
	if weight >= maxBulkResponse/2 {
		return bulkResponseBudget
	}
	return smallResponseBudget
}

// responseBodyWeight is the largest response cap among the topic's comma-separated alternatives, as the peer picks one.
func responseBodyWeight(topic string, maxBytes uint64) int64 {
	var weight uint64
	for alt := range strings.SplitSeq(topic, ",") {
		weight = max(weight, httpreqresp.MaxResponseBodySize(strings.TrimSpace(alt), maxBytes))
	}
	return int64(weight)
}

type peerRequestBackend interface {
	GetPeersCount() (active int, connected int, disconnected int)
	MarkPeerUseful(pid peer.ID)
	ConsumeDuplicateLoss(pid peer.ID) bool
	BanPeer(pid peer.ID)
	DropPeer(pid peer.ID)
	Config() *sentinel.SentinelConfig
	ReqRespHandler() http.Handler
}

type (
	HTTPError         = httpreqresp.HTTPError
	PeerResponseError = httpreqresp.PeerResponseError
	ResponseCode      = httpreqresp.ResponseCode
)

func NewSentinelServer(ctx context.Context, sentinel *sentinel.Sentinel, logger log.Logger) *SentinelServer {
	return &SentinelServer{
		sentinel:           sentinel,
		peerRequestBackend: sentinel,
		ctx:                ctx,
		logger:             logger,
	}
}

// dropPeer disconnects pid and forgets it, so the same failing peer is not
// picked again for the next request.
func (s *SentinelServer) dropPeer(pid peer.ID) {
	s.peerRequestBackend.DropPeer(pid)
}

func (s *SentinelServer) BanPeer(ctx context.Context, p *sentinelproto.Peer) (*sentinelproto.EmptyMessage, error) {
	active, _, _ := s.sentinel.GetPeersCount()
	if active < gracePeerCount {
		s.logger.Debug("[Sentinel] Skipping peer ban", "peer", p.GetPid(), "active", active)
		return &sentinelproto.EmptyMessage{}, nil
	}
	return s.BanPeerForInvalidData(ctx, p)
}

// BanPeerForInvalidData bypasses the grace threshold: a peer serving invalid data
// must be banned even when few peers are connected.
func (s *SentinelServer) BanPeerForInvalidData(_ context.Context, p *sentinelproto.Peer) (*sentinelproto.EmptyMessage, error) {
	var pid peer.ID
	if err := pid.UnmarshalText([]byte(p.GetPid())); err != nil {
		return nil, err
	}
	s.banPeerForInvalidData(pid)
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *SentinelServer) banPeerForInvalidData(pid peer.ID) {
	s.logger.Debug("[Sentinel] Banning peer", "peer", pid)
	s.peerRequestBackend.BanPeer(pid)
}

// RewardPeer records that the peer answered one of our data requests with data that decoded.
func (s *SentinelServer) RewardPeer(_ context.Context, p *sentinelproto.Peer) (*sentinelproto.EmptyMessage, error) {
	var pid peer.ID
	if err := pid.UnmarshalText([]byte(p.GetPid())); err != nil {
		return nil, err
	}
	s.peerRequestBackend.MarkPeerUseful(pid)
	return &sentinelproto.EmptyMessage{}, nil
}

// dropOnFailure reports whether a request that failed with err drops pid: only at the peer limit,
// unless the failure is excused by a duplicate loss. It is asked when the request fails, as the
// duplicate can close while it runs, and uses up the loss only when the peer would otherwise be
// dropped. A cut stream can neither exceed the response cap nor send an error code, so an over-cap
// response and a peer-sent error code are never excused.
func (s *SentinelServer) dropOnFailure(pid peer.ID, err error) bool {
	activePeers, _, _ := s.peerRequestBackend.GetPeersCount()
	if activePeers < int(s.peerRequestBackend.Config().MaxPeerCount) {
		return false
	}
	var peerErr *PeerResponseError
	return errors.Is(err, httpreqresp.ErrResponseTooLarge) || errors.As(err, &peerErr) ||
		!s.peerRequestBackend.ConsumeDuplicateLoss(pid)
}

func (s *SentinelServer) dropFailedPeer(pid peer.ID, err error) {
	if s.dropOnFailure(pid, err) {
		s.dropPeer(pid)
	}
}

// dropFailedRead handles a response body that could not be read. A response over a cap that bounds every valid
// response to the request is invalid data, so the peer is banned whatever the peer count.
func (s *SentinelServer) dropFailedRead(pid peer.ID, err error, capBoundsValidResponses bool) {
	if capBoundsValidResponses && errors.Is(err, httpreqresp.ErrResponseTooLarge) {
		s.banPeerForInvalidData(pid)
		return
	}
	s.dropFailedPeer(pid, err)
}

// capBoundsValidResponses reports whether the response cap bounds all valid responses of the negotiated protocol,
// as the reqresp handler sizes the cap by it. A multi-chunk request without a budget, or with a budget above the
// local ceiling, gets a smaller cap, and an unknown protocol gets the single-object cap.
func capBoundsValidResponses(negotiatedTopic string, maxResponseBytes uint64) bool {
	for _, p := range communication.AllProtocols {
		if p.ID == negotiatedTopic {
			return !p.MultiChunk ||
				(maxResponseBytes > 0 && httpreqresp.MaxResponseBodySize(negotiatedTopic, maxResponseBytes) == maxResponseBytes)
		}
	}
	return false
}

// capBoundsValidErrorResponses reports whether the response cap bounds all valid responses and also fits every valid
// error message, which can be longer than a small caller budget.
func capBoundsValidErrorResponses(negotiatedTopic string, maxResponseBytes uint64) bool {
	return capBoundsValidResponses(negotiatedTopic, maxResponseBytes) &&
		httpreqresp.MaxResponseBodySize(negotiatedTopic, maxResponseBytes) >= httpreqresp.MaxErrorResponseBytes
}

func (s *SentinelServer) requestPeer(ctx context.Context, pid peer.ID, req *sentinelproto.RequestData) (*sentinelproto.ResponseData, error) {
	protocolID, _, _ := strings.Cut(req.Topic, ",")
	requestType := strings.TrimSpace(protocolID)
	if rest, ok := strings.CutPrefix(requestType, communication.ProtocolPrefix+"/"); ok {
		requestType, _, _ = strings.Cut(rest, "/")
	}
	weight := responseBodyWeight(req.Topic, req.MaxResponseBytes)
	budget := responseBudget(weight)
	waitStart := time.Now()
	err := budget.Acquire(ctx, weight)
	if waited := time.Since(waitStart); waited > time.Second {
		log.Debug("[Sentinel] waited for response budget", "topic", requestType, "bytes", weight, "waited", waited, "err", err)
	}
	if err != nil {
		return nil, err
	}
	defer budget.Release(weight)
	stream := peerStream{pid: pid, requestType: requestType}
	if !s.claimStream(stream) {
		return nil, ErrPeerBusy
	}
	defer s.releaseStream(stream)

	// prepare the http request
	httpReq, err := http.NewRequestWithContext(ctx, "GET", "http://service.internal/", bytes.NewBuffer(req.Data))
	if err != nil {
		return nil, err
	}

	// set the peer and topic we are requesting
	httpReq.Header.Set("REQRESP-PEER-ID", pid.String())
	httpReq.Header.Set("REQRESP-TOPIC", req.Topic)
	if req.MaxResponseBytes > 0 {
		httpReq.Header.Set(httpreqresp.MaxResponseBytesHeader, strconv.FormatUint(req.MaxResponseBytes, 10))
	}
	requestStart := time.Now()
	resp, err := httpreqresp.Do(s.peerRequestBackend.ReqRespHandler(), httpReq)
	if err != nil {
		if ctx.Err() != nil {
			log.Debug("[Sentinel] request ended by context before the response", "topic", requestType, "peer", pid, "took", time.Since(requestStart))
		}
		// we remove, but dont ban the peer if we fail. this is because its probably not their fault, but maybe it is.
		return nil, err
	}
	stopBodyClose := closeBodyOnCancel(ctx, resp.Body)
	defer stopBodyClose()
	defer resp.Body.Close()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// some standard http error code parsing
	if resp.StatusCode < 200 || resp.StatusCode > 399 {
		errBody, _ := io.ReadAll(resp.Body)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		errorMessage := &HTTPError{
			StatusCode: resp.StatusCode,
			Body:       string(errBody),
		}
		//if strings.Contains(errorMessage.Error(), "Read Code: EOF") {
		// don't ban the peer.
		//	return nil, errorMessage
		//}
		s.dropFailedPeer(pid, errorMessage)
		return nil, errorMessage
	}
	// we should never get an invalid response to this. our responder should always set it on non-error response
	code, err := strconv.Atoi(resp.Header.Get("REQRESP-RESPONSE-CODE"))
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		// TODO: think about how to properly handle this. should we? (or should we just assume no response is success?)
		return nil, err
	}
	// known error codes, just remove the peer
	responseCode := ResponseCode(code)
	if !responseCode.Success() {
		errorMessage, err := responseCode.ErrorMessage(resp)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			s.dropFailedRead(pid, err, capBoundsValidErrorResponses(resp.Header.Get("REQRESP-TOPIC"), req.MaxResponseBytes))
			return nil, err
		}
		peerErr := &PeerResponseError{
			Code:    responseCode,
			Message: errorMessage,
		}
		if responseCode != httpreqresp.ResponseCodeResourceUnavailable {
			s.dropFailedPeer(pid, peerErr)
		}
		return nil, peerErr
	}

	// read the body from the response
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		if ctx.Err() != nil {
			log.Debug("[Sentinel] request ended by context while reading the response", "topic", requestType, "peer", pid,
				"bytes", len(data), "took", time.Since(requestStart))
			return nil, ctx.Err()
		}
		// An over-cap flood surfaces here as ErrResponseTooLarge rather than a non-2xx status.
		if errors.Is(err, httpreqresp.ErrResponseTooLarge) {
			s.dropFailedRead(pid, err, capBoundsValidResponses(resp.Header.Get("REQRESP-TOPIC"), req.MaxResponseBytes))
		}
		return nil, err
	}
	ans := &sentinelproto.ResponseData{
		Data:  data,
		Error: !responseCode.Success(),
		Peer: &sentinelproto.Peer{
			Pid: pid.String(),
		},
	}
	return ans, nil
}

func closeBodyOnCancel(ctx context.Context, body io.Closer) func() bool {
	return context.AfterFunc(ctx, func() { _ = body.Close() })
}

func (s *SentinelServer) SendRequest(ctx context.Context, req *sentinelproto.RequestData) (*sentinelproto.ResponseData, error) {
	// Try finding the data to our peers
	// this is using return statements instead of continue, since it saves a few lines
	// but me writing this comment has put them back.. oh no!!! anyways, returning true means we stop.
	peer, done, err := s.sentinel.Peers().Request()
	if err != nil {
		return nil, err
	}
	defer done()
	pid := peer.Id()

	resp, err := s.requestPeer(ctx, pid, req)
	if err != nil {
		if strings.Contains(err.Error(), "protocols not supported") {
			s.dropPeer(pid)
			s.sentinel.Peers().SetBanStatus(pid, true)
		}
		s.logger.Trace("[sentinel] peer gave us bad data", "peer", pid, "err", err, "topic", req.Topic)
		return nil, err
	}
	return resp, nil
}

func (s *SentinelServer) SendPeerRequest(ctx context.Context, reqWithPeer *sentinelproto.RequestDataWithPeer) (*sentinelproto.ResponseData, error) {
	pid, err := peer.Decode(reqWithPeer.Pid)
	if err != nil {
		return nil, err
	}
	req := &sentinelproto.RequestData{
		Data:             reqWithPeer.Data,
		Topic:            reqWithPeer.Topic,
		MaxResponseBytes: reqWithPeer.MaxResponseBytes,
	}
	resp, err := s.requestPeer(ctx, pid, req)
	if err != nil {
		if strings.Contains(err.Error(), "protocols not supported") {
			s.dropPeer(pid)
			s.sentinel.Peers().SetBanStatus(pid, true)
		}
		s.logger.Trace("[sentinel] peer gave us bad data", "peer", pid, "err", err, "topic", req.Topic)
		return nil, err
	}
	return resp, nil
}

func (s *SentinelServer) Identity(ctx context.Context, in *sentinelproto.EmptyMessage) (*sentinelproto.IdentityResponse, error) {
	// call s.sentinel.Identity()
	pid, enr, p2pAddresses, discoveryAddresses, metadata := s.sentinel.Identity()
	return &sentinelproto.IdentityResponse{
		Pid:                pid,
		Enr:                enr,
		P2PAddresses:       p2pAddresses,
		DiscoveryAddresses: discoveryAddresses,
		Metadata: &sentinelproto.Metadata{
			Seq:      metadata.SeqNumber,
			Attnets:  fmt.Sprintf("%x", metadata.Attnets),
			Syncnets: fmt.Sprintf("%x", *metadata.Syncnets),
		},
	}, nil
}

func (s *SentinelServer) SetStatus(_ context.Context, req *sentinelproto.Status) (*sentinelproto.EmptyMessage, error) {
	// Send the request and get the data if we get an answer.
	s.sentinel.SetStatus(&cltypes.Status{
		ForkDigest:     utils.Uint32ToBytes4(req.ForkDigest),
		FinalizedRoot:  gointerfaces.ConvertH256ToHash(req.FinalizedRoot),
		HeadRoot:       gointerfaces.ConvertH256ToHash(req.HeadRoot),
		FinalizedEpoch: req.FinalizedEpoch,
		HeadSlot:       req.HeadSlot,
	})
	return &sentinelproto.EmptyMessage{}, nil
}

func (s *SentinelServer) GetPeers(_ context.Context, _ *sentinelproto.EmptyMessage) (*sentinelproto.PeerCount, error) {
	count, connected, disconnected := s.sentinel.GetPeersCount()
	// Send the request and get the data if we get an answer.
	return &sentinelproto.PeerCount{
		Active:       uint64(count),
		Connected:    uint64(connected),
		Disconnected: uint64(disconnected),
	}, nil
}

func (s *SentinelServer) PeersInfo(ctx context.Context, r *sentinelproto.PeersInfoRequest) (*sentinelproto.PeersInfoResponse, error) {
	peersInfos := s.sentinel.GetPeersInfos()
	if r.Direction == nil && r.State == nil {
		return peersInfos, nil
	}
	filtered := &sentinelproto.PeersInfoResponse{
		Peers: make([]*sentinelproto.Peer, 0, len(peersInfos.Peers)),
	}
	for _, peer := range peersInfos.Peers {
		if r.Direction != nil && peer.Direction != *r.Direction {
			continue
		}
		if r.State != nil && peer.State != *r.State {
			continue
		}
		filtered.Peers = append(filtered.Peers, peer)
	}
	return filtered, nil
}
