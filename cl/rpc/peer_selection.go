package rpc

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/ssz"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
	"github.com/erigontech/erigon/p2p/enode"
)

var ErrNoGoodPeer = errors.New("no good peer found")

// columnPeerCooldown is how long the peer selection skips a peer after it answered a column
// request with no sidecars.
const columnPeerCooldown = 2 * time.Second

var (
	peersCandidateRefreshInterval = time.Second * 15
	allCustodyIndices             = func() map[uint64]bool {
		indices := make(map[uint64]bool)
		for i := range uint64(128) {
			indices[i] = true
		}
		return indices
	}()
)

type columnDataPeers struct {
	sentinel      sentinelproto.SentinelClient
	beaconConfig  *clparams.BeaconChainConfig
	ethClock      eth_clock.EthereumClock
	peerMetaCache *lru.CacheWithTTL[peerDataKey, *peerData]

	peersMutex   sync.RWMutex
	peersQueue   []peerData
	peersIndex   int
	coolingUntil map[string]time.Time
}

func newColumnPeers(
	ctx context.Context,
	sentinel sentinelproto.SentinelClient,
	beaconConfig *clparams.BeaconChainConfig,
	ethClock eth_clock.EthereumClock,
) *columnDataPeers {
	s := &columnDataPeers{
		sentinel:      sentinel,
		beaconConfig:  beaconConfig,
		ethClock:      ethClock,
		peerMetaCache: lru.NewWithTTL[peerDataKey, *peerData]("colum-peer-cache", 512, 5*time.Minute),
		peersQueue:    []peerData{},
		peersIndex:    0,
	}

	// The refresh loop lives as long as the owning client's ctx.
	go s.refreshPeers(ctx)
	return s
}

type peerDataKey struct {
	pid string
}

type peerData struct {
	pid  string
	mask map[uint64]bool
}

func (c *columnDataPeers) refreshPeers(ctx context.Context) {
	run := func() {
		currentVersion := c.ethClock.StateVersionByEpoch(c.ethClock.GetCurrentEpoch())
		if currentVersion < clparams.FuluVersion {
			return
		}
		begin := time.Now()
		state := "connected"
		peers, err := c.sentinel.PeersInfo(ctx, &sentinelproto.PeersInfoRequest{
			State: &state,
		})
		if err != nil {
			log.Warn("[peerSelector] failed to get peers info", "err", err)
			return
		}
		var newPeers []peerData
		for _, peer := range peers.Peers {
			pid := peer.Pid
			peerKey := peerDataKey{pid: pid}
			if data, ok := c.peerMetaCache.Get(peerKey); ok {
				newPeers = append(newPeers, *data)
				continue
			}

			// request metadata
			metadata := &cltypes.Metadata{}
			// Prefer v3 but accept v2 for peers that haven't upgraded yet.
			metadataTopic := communication.MetadataProtocolV3 + "," + communication.MetadataProtocolV2
			if err := c.simpleReuqest(ctx, pid, metadataTopic, metadata, []byte{}, maxMetadataSize); err != nil {
				log.Debug("[peerSelector] failed to request peer metadata", "peer", pid, "err", err)
				continue
			}
			if metadata.CustodyGroupCount == nil {
				log.Debug("[peerSelector] empty cgc", "peer", pid)
				continue
			}
			var custodyIndices map[cltypes.CustodyIndex]bool
			if peer.EnodeId == "" {
				// if no enode id, use all custody indices
				custodyIndices = allCustodyIndices
			} else {
				// get custody indices
				enodeId := enode.HexID(peer.EnodeId)
				custodyIndices, err = peerdasutils.GetCustodyColumns(enodeId, *metadata.CustodyGroupCount)
				if err != nil {
					log.Debug("[peerSelector] failed to get custody indices", "peer", pid, "err", err)
					continue
				}
			}

			data := &peerData{pid: pid, mask: custodyIndices}
			c.peerMetaCache.Add(peerKey, data)
			newPeers = append(newPeers, *data)
			log.Trace("[peerSelector] added peer", "peer", pid, "custodies", len(custodyIndices))
		}
		c.peersMutex.Lock()
		c.peersQueue = newPeers
		c.peersIndex = 0
		for pid, until := range c.coolingUntil {
			if !time.Now().Before(until) {
				delete(c.coolingUntil, pid)
			}
		}
		c.peersMutex.Unlock()
		//custodies := []uint64{}
		//for _, peer := range newPeers {
		//	custodies = append(custodies, uint64(len(peer.mask)))
		//}
		//log.Debug("[peerSelector] updated peers", "totalPeers", len(peers.Peers), "peerCount", len(newPeers), "custodies", custodies, "elapsedTime", time.Since(begin))
		log.Debug("[peerSelector] updated peers", "totalPeers", len(peers.Peers), "peerCount", len(newPeers), "elapsedTime", time.Since(begin))
	}

	// begin
	ticker := time.NewTicker(peersCandidateRefreshInterval)
	defer ticker.Stop()
	run()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			run()
		}
	}
}

// maxMetadataSize is the SSZ size of the largest MetaData version.
var maxMetadataSize = uint64((&cltypes.Metadata{Syncnets: new([1]byte), CustodyGroupCount: new(uint64)}).EncodingSizeSSZ())

func (c *columnDataPeers) simpleReuqest(ctx context.Context, pid string, topic string, respContainer ssz.EncodableSSZ, payload []byte, maxSize uint64) error {
	resp, err := c.sentinel.SendPeerRequest(ctx, &sentinelproto.RequestDataWithPeer{
		Pid:   pid,
		Data:  payload,
		Topic: topic,
	})
	if err != nil {
		return err
	}
	rawData := resp.GetData()
	if err := ssz_snappy.DecodeAndReadNoForkDigestMax(bytes.NewReader(rawData), respContainer, clparams.FuluVersion, maxSize); err != nil {
		return err
	}
	return nil
}

func (c *columnDataPeers) pickPeerRoundRobin(
	req *solid.ListSSZ[*cltypes.DataColumnsByRootIdentifier],
) (*solid.ListSSZ[*cltypes.DataColumnsByRootIdentifier], string, error) {
	c.peersMutex.Lock()
	defer c.peersMutex.Unlock()

	now := time.Now()
	for range len(c.peersQueue) {
		c.peersIndex = (c.peersIndex + 1) % len(c.peersQueue)
		peer := c.peersQueue[c.peersIndex]
		if now.Before(c.coolingUntil[peer.pid]) {
			continue
		}
		// matching
		newReq := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](req.Len())
		req.Range(func(_ int, item *cltypes.DataColumnsByRootIdentifier, length int) bool {
			/*if item.Slot < peer.earliestAvailableSlot { // earlist available slot is not reliable now
				//log.Debug("skipping peer", "peer", peer.pid, "slot", item.Slot, "earliestAvailableSlot", peer.earliestAvailableSlot)
				return true
			}*/
			if len(peer.mask) == int(c.beaconConfig.NumberOfColumns) {
				// full mask, no need to filter
				newReq.Append(item)
			} else {
				identifier := cltypes.NewDataColumnsByRootIdentifier()
				item.Columns.Range(func(_ int, column uint64, _ int) bool {
					if peer.mask[column] {
						identifier.Columns.Append(column)
					}
					return true
				})
				if identifier.Columns.Length() > 0 {
					identifier.BlockRoot = item.BlockRoot
					newReq.Append(identifier)
				}
			}
			return true
		})
		if newReq.Len() == 0 {
			// no matching columns
			continue
		}
		return newReq, peer.pid, nil
	}

	log.Trace("no good peer found", "peerCount", len(c.peersQueue))
	return nil, "", ErrNoGoodPeer
}

func (c *columnDataPeers) coolDown(pid string) {
	c.peersMutex.Lock()
	defer c.peersMutex.Unlock()
	if c.coolingUntil == nil {
		c.coolingUntil = make(map[string]time.Time)
	}
	c.coolingUntil[pid] = time.Now().Add(columnPeerCooldown)
}
