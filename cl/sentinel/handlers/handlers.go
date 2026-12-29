// Copyright 2022 The Erigon Authors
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
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/protocol"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	peerdasstate "github.com/erigontech/erigon/cl/das/state"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/envelope_history"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/sentinel/handshake"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/p2p/enode"
)

type ConsensusHandlers struct {
	handlers     map[protocol.ID]network.StreamHandler
	hs           *handshake.HandShaker
	beaconConfig *clparams.BeaconChainConfig
	ethClock     eth_clock.EthereumClock
	ctx          context.Context
	beaconDB     freezeblocks.BeaconSnapshotReader

	indiciesDB         kv.RoDB
	rateLimiter        *peerRateLimiter
	forkChoiceReader   forkchoice.ForkChoiceStorageReader
	host               host.Host
	me                 *enode.LocalNode
	netCfg             *clparams.NetworkConfig
	blobsStorage       blob_storage.BlobStorage
	blobSegments       freezeblocks.BlobSegmentReader
	dataColumnStorage  blob_storage.DataColumnStorage
	peerdasStateReader peerdasstate.PeerDasStateReader
	enableBlocks       bool
	envelopeRebuilder  EnvelopeRebuilder
	now                func() time.Time
}

type EnvelopeRebuilder interface {
	Prepare(context.Context, kv.Tx, uint64, common.Hash) (*envelope_history.PreparedRebuild, error)
	PrepareFromBlocks(kv.Tx, uint64, common.Hash, *cltypes.SignedBeaconBlock, uint64, *cltypes.SignedBeaconBlock) (*envelope_history.PreparedRebuild, error)
	TryRebuild(context.Context, *envelope_history.PreparedRebuild) (*cltypes.SignedExecutionPayloadEnvelope, error)
}

const (
	SuccessfulResponsePrefix  = 0x00
	InvalidRequestPrefix      = 0x01
	ServerErrorPrefix         = 0x02
	ResourceUnavailablePrefix = 0x03
	StreamDeadline            = 5 * time.Second
	chunkWriteDeadline        = 10 * time.Second
	responseBudget            = 30 * time.Second
	responseHardStop          = responseBudget + chunkWriteDeadline
)

func NewConsensusHandlers(
	ctx context.Context,
	db freezeblocks.BeaconSnapshotReader,
	indiciesDB kv.RoDB,
	host host.Host,
	netCfg *clparams.NetworkConfig,
	me *enode.LocalNode,
	beaconConfig *clparams.BeaconChainConfig,
	ethClock eth_clock.EthereumClock,
	hs *handshake.HandShaker,
	forkChoiceReader forkchoice.ForkChoiceStorageReader,
	blobsStorage blob_storage.BlobStorage,
	blobSegments freezeblocks.BlobSegmentReader,
	dataColumnStorage blob_storage.DataColumnStorage,
	peerDasStateReader peerdasstate.PeerDasStateReader,
	enabledBlocks bool,
	rebuilder EnvelopeRebuilder,
) *ConsensusHandlers {
	c := &ConsensusHandlers{
		host:               host,
		hs:                 hs,
		beaconDB:           db,
		indiciesDB:         indiciesDB,
		ethClock:           ethClock,
		beaconConfig:       beaconConfig,
		ctx:                ctx,
		rateLimiter:        newPeerRateLimiter(),
		enableBlocks:       enabledBlocks,
		forkChoiceReader:   forkChoiceReader,
		me:                 me,
		netCfg:             netCfg,
		blobsStorage:       blobsStorage,
		blobSegments:       blobSegments,
		dataColumnStorage:  dataColumnStorage,
		peerdasStateReader: peerDasStateReader,
		envelopeRebuilder:  rebuilder,
		now:                time.Now,
	}

	hm := map[string]func(s network.Stream) error{
		communication.PingProtocolV1:                        c.pingHandler,
		communication.GoodbyeProtocolV1:                     c.goodbyeHandler,
		communication.StatusProtocolV1:                      c.statusHandler,
		communication.StatusProtocolV2:                      c.statusV2Handler,
		communication.MetadataProtocolV1:                    c.metadataV1Handler,
		communication.MetadataProtocolV2:                    c.metadataV2Handler,
		communication.MetadataProtocolV3:                    c.metadataV3Handler,
		communication.LightClientOptimisticUpdateProtocolV1: c.optimisticLightClientUpdateHandler,
		communication.LightClientFinalityUpdateProtocolV1:   c.finalityLightClientUpdateHandler,
		communication.LightClientBootstrapProtocolV1:        c.lightClientBootstrapHandler,
		communication.LightClientUpdatesByRangeProtocolV1:   c.lightClientUpdatesByRangeHandler,
	}

	if c.enableBlocks {
		hm[communication.BeaconBlocksByRangeProtocolV2] = c.beaconBlocksByRangeHandler
		hm[communication.BeaconBlocksByRootProtocolV2] = c.beaconBlocksByRootHandler
		// blobs
		hm[communication.BlobSidecarByRangeProtocolV1] = c.blobsSidecarsByRangeHandlerDeneb
		hm[communication.BlobSidecarByRootProtocolV1] = c.blobsSidecarsByIdsHandlerDeneb
		// data column sidecars
		hm[communication.DataColumnSidecarsByRangeProtocolV1] = c.dataColumnSidecarsByRangeHandler
		hm[communication.DataColumnSidecarsByRootProtocolV1] = c.dataColumnSidecarsByRootHandler
		// execution payload envelopes
		hm[communication.ExecutionPayloadEnvelopesByRangeProtocolV1] = c.executionPayloadEnvelopesByRangeHandler
		hm[communication.ExecutionPayloadEnvelopesByRootProtocolV1] = c.executionPayloadEnvelopesByRootHandler
		// blocks by head (consensus-specs PR #5181, Fulu)
		hm[communication.BeaconBlocksByHeadProtocolV1] = c.beaconBlocksByHeadHandler
	}

	c.handlers = map[protocol.ID]network.StreamHandler{}
	for k, v := range hm {
		c.handlers[protocol.ID(k)] = c.wrapStreamHandler(k, v)
	}
	return c
}

func (c *ConsensusHandlers) Start() {
	c.rateLimiter.startCleanup(c.ctx)
	for id, handler := range c.handlers {
		c.host.SetStreamHandler(id, handler)
	}
}

// selfAnswered names the protocols served from the sentinel's own state —
// its config, its handshake status and the shared PeerDAS state — with no
// read of a Caplin runtime's stores.
var selfAnswered = map[protocol.ID]struct{}{
	protocol.ID(communication.PingProtocolV1):     {},
	protocol.ID(communication.GoodbyeProtocolV1):  {},
	protocol.ID(communication.StatusProtocolV1):   {},
	protocol.ID(communication.StatusProtocolV2):   {},
	protocol.ID(communication.MetadataProtocolV1): {},
	protocol.ID(communication.MetadataProtocolV2): {},
	protocol.ID(communication.MetadataProtocolV3): {},
}

// Stop retires the handlers that read the runtime's stores, which a restart
// closes under them. They are replaced rather than removed: the host keeps
// its peers across a restart, and a peer that sees a protocol disappear
// penalises the node for not supporting it.
func (c *ConsensusHandlers) Stop() {
	for id := range c.handlers {
		if _, ok := selfAnswered[id]; ok {
			continue
		}
		c.host.SetStreamHandler(id, resourceUnavailable)
	}
}

func resourceUnavailable(s network.Stream) {
	_ = ssz_snappy.EncodeAndWrite(s, &emptyString{}, ResourceUnavailablePrefix)
	_ = s.Close()
}

func (c *ConsensusHandlers) wrapStreamHandler(name string, fn func(s network.Stream) error) func(s network.Stream) {
	return func(s network.Stream) {
		defer func() {
			if r := recover(); r != nil {
				log.Error("[pubsubhandler] panic in stream handler", "err", r, "name", name)
				_ = s.Reset()
				_ = s.Close()
			}
		}()

		// SetDeadline covers both directions, including the admission error responses below.
		if err := s.SetDeadline(time.Now().Add(StreamDeadline)); err != nil {
			log.Trace("failed to set stream deadline", "err", err)
			_ = s.Reset()
			_ = s.Close()
			return
		}

		peerID := s.Conn().RemotePeer().String()

		if !c.rateLimiter.acquireConcurrency(peerID, name) {
			log.Debug("[pubsubhandler] too many concurrent requests", "protocol", name, "peer", peerID)
			_ = ssz_snappy.EncodeAndWrite(s, &emptyString{}, InvalidRequestPrefix)
			_ = s.Close() // graceful close so the peer reads the error response
			return
		}
		accepted := &acceptedStream{Stream: s, accepted: time.Now()}
		s = accepted

		l := log.Ctx{
			"name": name,
		}
		rawVer, err := c.host.Peerstore().Get(s.Conn().RemotePeer(), "AgentVersion")
		if err == nil {
			if str, ok := rawVer.(string); ok {
				l["agent"] = str
			}
		}

		err = func() error {
			defer c.rateLimiter.releaseConcurrency(peerID, name)
			if _, _, err := c.consumeRateLimit(s, 1); err != nil {
				return err
			}
			defer accepted.finish()
			return fn(s)
		}()
		if err != nil {
			if (errors.Is(err, ssz_snappy.ErrPayloadExceedsLimit) || errors.Is(err, ssz_snappy.ErrTrailingData)) &&
				ssz_snappy.EncodeAndWrite(s, &emptyString{}, InvalidRequestPrefix) == nil {
				_ = s.Close()
				return
			}
			log.Trace("[pubsubhandler] stream handler returned error", "protocol", name, "peer", s.Conn().RemotePeer().String(), "err", err)
			_ = s.Reset()
			_ = s.Close()
			return
		}
		if err := s.Close(); err != nil {
			l["err"] = err
			if !(strings.Contains(name, "goodbye") &&
				(strings.Contains(err.Error(), "session shut down") ||
					strings.Contains(err.Error(), "stream reset"))) {
				log.Trace("[pubsubhandler] close stream", l) //nolint:loggercheck // a single log.Ctx is expanded into pairs
			}
		}
	}
}

// replyInvalidRequestOnDecodeErr answers a request that failed to decode with InvalidRequest. Any other error, such as a
// reset stream, is returned so that the stream is reset.
func replyInvalidRequestOnDecodeErr(s network.Stream, err error) error {
	if errors.Is(err, ssz_snappy.ErrDecode) {
		return ssz_snappy.EncodeAndWrite(s, &emptyString{}, InvalidRequestPrefix)
	}
	return err
}

type acceptedStream struct {
	network.Stream
	accepted time.Time
	running  *semaphore.Weighted
}

func (s *acceptedStream) finish() {
	if s.running != nil {
		s.running.Release(1)
	}
}

func (s *acceptedStream) Stat() network.Stats {
	stat := s.Stream.Stat()
	stat.Opened = s.accepted
	return stat
}

func (c *ConsensusHandlers) consumeRateLimit(s network.Stream, cost int) (limit int, waited time.Duration, err error) {
	peerID := s.Conn().RemotePeer().String()
	protocol := string(s.Protocol())
	waited, paid := c.rateLimiter.waitForTokens(c.ctx, peerID, protocol, cost, s.Stat().Opened.Add(maxRateLimitWait))
	if waited > 0 {
		if err := s.SetDeadline(time.Now().Add(StreamDeadline)); err != nil {
			return 0, waited, err
		}
	}
	if !paid {
		log.Debug("[pubsubhandler] rate limit exceeded", "protocol", protocol, "peer", peerID, "cost", cost)
		return 1, waited, nil
	}
	return cost + 1, waited, nil
}

func (c *ConsensusHandlers) startDBRequest(s network.Stream, cost int) (limit int, waited time.Duration, err error) {
	accepted, ok := s.(*acceptedStream)
	if !ok {
		return 0, 0, fmt.Errorf("cannot limit the DB requests of a %T", s)
	}
	limit, waited, err = c.consumeRateLimit(s, cost)
	if err != nil {
		return limit, waited, err
	}
	running, slotWait, err := c.rateLimiter.startRequest(c.ctx, s.Conn().RemotePeer().String(), string(s.Protocol()))
	if err != nil {
		return 0, waited, err
	}
	accepted.running = running
	if slotWait > 0 {
		err = s.SetDeadline(time.Now().Add(StreamDeadline))
	}
	return limit, waited + slotWait, err
}

func (c *ConsensusHandlers) responseBudgetSpent(start time.Time, served int) bool {
	return served > 0 && c.now().Sub(start) >= responseBudget
}

func (c *ConsensusHandlers) renewChunkWriteDeadline(s network.Stream, start time.Time) error {
	deadline := c.now().Add(chunkWriteDeadline)
	if hardStop := start.Add(responseHardStop); deadline.After(hardStop) {
		deadline = hardStop
	}
	return s.SetWriteDeadline(deadline)
}

func (c *ConsensusHandlers) writeChunkHeader(s network.Stream, start time.Time, forkDigest common.Bytes4) error {
	if err := c.renewChunkWriteDeadline(s, start); err != nil {
		return err
	}
	if _, err := s.Write([]byte{SuccessfulResponsePrefix}); err != nil {
		return err
	}
	_, err := s.Write(forkDigest[:])
	return err
}
