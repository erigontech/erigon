package peerdasstate

import (
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

// PeerDasState stores the state parameters for peer das. Keep it simple.
type PeerDasState struct {
	beaconConfig  *clparams.BeaconChainConfig
	networkConfig *clparams.NetworkConfig
	localNode     atomic.Pointer[enode.LocalNode]

	// cgc related
	cgcMutex      sync.RWMutex
	realCgc       uint64 // real custody group count
	advertisedCgc uint64 // advertised custody group count

	// earliestAvailableSlot is the floor of stored columns; GetEarliestAvailableSlot also
	// applies custodyRaiseSlot.
	earliestAvailableSlot atomic.Uint64
	// prunedFloor is the floor set by pruning only. It gates local reads, unlike the
	// advertised earliestAvailableSlot, which is also initialized at startup.
	prunedFloor atomic.Uint64
	// custodyRaiseSlot is the first slot custodied with the current custody columns; older
	// slots lack the columns of the groups that the last raise added.
	custodyRaiseSlot atomic.Uint64

	// cache
	custodyColumnsCache atomic.Pointer[map[cltypes.CustodyIndex]bool] // map[cltypes.CustodyIndex]bool
}

func NewPeerDasState(beaconConfig *clparams.BeaconChainConfig, networkConfig *clparams.NetworkConfig) *PeerDasState {
	return &PeerDasState{
		beaconConfig:        beaconConfig,
		networkConfig:       networkConfig,
		realCgc:             beaconConfig.CustodyRequirement,
		advertisedCgc:       beaconConfig.CustodyRequirement,
		custodyColumnsCache: atomic.Pointer[map[cltypes.CustodyIndex]bool]{},
	}
}

func (s *PeerDasState) GetEarliestAvailableSlot() uint64 {
	return max(s.earliestAvailableSlot.Load(), s.custodyRaiseSlot.Load())
}

func (s *PeerDasState) SetEarliestAvailableSlot(slot uint64) {
	s.earliestAvailableSlot.Store(slot)
}

func (s *PeerDasState) GetLocalReadFloor() uint64 {
	return max(s.prunedFloor.Load(), s.custodyRaiseSlot.Load())
}

func (s *PeerDasState) SetLocalReadFloor(slot uint64) {
	s.prunedFloor.Store(slot)
}

// AdvancePruneFloor stops offering expired slots before a bucket disappears.
// The single pruning worker reconciles both values after the exact scan.
func (s *PeerDasState) AdvancePruneFloor(slot uint64) {
	s.prunedFloor.Store(max(slot, s.prunedFloor.Load()))
	s.earliestAvailableSlot.Store(max(slot, s.earliestAvailableSlot.Load()))
}

func (s *PeerDasState) GetRealCgc() uint64 {
	s.cgcMutex.RLock()
	defer s.cgcMutex.RUnlock()
	return s.realCgc
}

// SetCustodyGroupCount sets the real count and raises the advertised one. A raise that adds
// custody columns moves the custody raise slot up to raiseSlot(), read after the new custody
// columns are installed.
func (s *PeerDasState) SetCustodyGroupCount(cgc uint64, raiseSlot func() uint64) bool {
	s.cgcMutex.Lock()
	defer s.cgcMutex.Unlock()
	s.realCgc = cgc
	custodied := s.custodiedGroupCountLocked()
	if !s.raiseAdvertisedCgcLocked(cgc) {
		return false
	}
	if s.custodiedGroupCountLocked() > custodied {
		// The clock behind raiseSlot can step back.
		s.custodyRaiseSlot.Store(max(raiseSlot(), s.custodyRaiseSlot.Load()))
	}
	return true
}

func (s *PeerDasState) GetCustodyRaiseSlot() uint64 {
	return s.custodyRaiseSlot.Load()
}

func (s *PeerDasState) SetCustodyRaiseSlot(slot uint64) {
	s.cgcMutex.Lock()
	defer s.cgcMutex.Unlock()
	s.custodyRaiseSlot.Store(max(slot, s.custodyRaiseSlot.Load()))
}

func (s *PeerDasState) RaiseAdvertisedCgc(cgc uint64) bool {
	s.cgcMutex.Lock()
	defer s.cgcMutex.Unlock()
	return s.raiseAdvertisedCgcLocked(cgc)
}

func (s *PeerDasState) raiseAdvertisedCgcLocked(cgc uint64) bool {
	// A decrease is deliberately not advertised: fulu/validator.md requires a node to
	// keep advertising the previous (highest) count and to keep serving it.
	if cgc > s.advertisedCgc {
		if node := s.localNode.Load(); node != nil {
			node.Set(enr.WithEntry(s.networkConfig.CgcKey, EncodeCgc(cgc)))
		}
		s.advertisedCgc = cgc
		s.custodyColumnsCache.Store(nil) // clear the cache
		log.Debug("SetCustodyGroupCount", "cgc", cgc)
		return true
	}
	return false
}

func (s *PeerDasState) GetAdvertisedCgc() uint64 {
	s.cgcMutex.RLock()
	defer s.cgcMutex.RUnlock()
	return s.advertisedCgc
}

func (s *PeerDasState) GetMyCustodyColumns() (map[cltypes.CustodyIndex]bool, error) {
	custodyColumns := s.custodyColumnsCache.Load()
	if custodyColumns != nil {
		return *custodyColumns, nil
	}
	node := s.localNode.Load()
	if node == nil {
		// Return empty map if node ID is not set
		log.Warn("node ID is not set, return empty map")
		return make(map[cltypes.CustodyIndex]bool), nil
	}
	s.cgcMutex.RLock()
	defer s.cgcMutex.RUnlock()
	updatedCustodyColumns, err := peerdasutils.GetCustodyColumns(node.ID(), s.custodiedGroupCountLocked())
	if err != nil {
		return nil, err
	}
	s.custodyColumnsCache.Store(&updatedCustodyColumns)
	return updatedCustodyColumns, nil
}

func (s *PeerDasState) custodiedGroupCountLocked() uint64 {
	return max(s.beaconConfig.SamplesPerSlot, s.advertisedCgc)
}

func (s *PeerDasState) SetLocalNodeID(localNode *enode.LocalNode) {
	s.localNode.Store(localNode)
	s.custodyColumnsCache.Store(nil) // clear the cache
}

func (s *PeerDasState) IsSupernode() bool {
	// https://github.com/ethereum/consensus-specs/blob/master/specs/fulu/p2p-interface.md#supernodes
	custodyColumns, err := s.GetMyCustodyColumns()
	if err != nil {
		log.Warn("failed to get my custody columns", "err", err)
		return false
	}
	return len(custodyColumns) >= int(s.beaconConfig.NumberOfColumns)
}
