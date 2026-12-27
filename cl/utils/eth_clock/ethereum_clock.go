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

package eth_clock

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

const MaximumClockDisparity = 500 * time.Millisecond

//go:generate mockgen -typed=true -source=./ethereum_clock.go -destination=./ethereum_clock_mock.go -package=eth_clock . EthereumClock
type EthereumClock interface {
	Now() time.Time
	GetSlotTime(slot uint64) time.Time
	GetCurrentSlot() uint64
	GetEpochAtSlot(slot uint64) uint64
	IsSlotCurrentSlotWithMaximumClockDisparity(slot uint64) bool
	GetSlotByTime(time time.Time) uint64
	GetCurrentEpoch() uint64
	CurrentForkDigest() (common.Bytes4, error) // ComputeForkDigest
	NextForkDigest() (common.Bytes4, error)    // ComputeForkDigest
	NextForkEpochIncludeBPO() uint64
	ForkId() ([]byte, error)                                               // ComputeForkId
	LastFork() (common.Bytes4, error)                                      // GetLastFork
	StateVersionByForkDigest(common.Bytes4) (clparams.StateVersion, error) // ForkDigestVersion
	StateVersionByEpoch(uint64) clparams.StateVersion
	// ComputeForkDigestForVersion(currentVersion common.Bytes4) (digest common.Bytes4, err error)
	ComputeForkDigest(epoch uint64) (digest common.Bytes4, err error) // new in fulu

	GenesisValidatorsRoot() common.Hash
	GenesisTime() uint64
}

type forkNode struct {
	epoch        uint64
	stateVersion clparams.StateVersion
	version      [4]byte
}

func forkList(schedule map[common.Bytes4]clparams.VersionScheduleEntry) (f []forkNode) {
	for version, entry := range schedule {
		f = append(f, forkNode{epoch: entry.Epoch, version: version, stateVersion: entry.StateVersion})
	}
	slices.SortFunc(f, func(a, b forkNode) int {
		if a.epoch == b.epoch {
			return cmp.Compare(a.stateVersion, b.stateVersion)
		}
		return cmp.Compare(a.epoch, b.epoch)
	})
	return
}

type ethereumClockImpl struct {
	genesisTime           uint64
	genesisValidatorsRoot common.Hash
	beaconCfg             *clparams.BeaconChainConfig
	forkDigestToVersion   map[common.Bytes4]clparams.StateVersion
	now                   func() time.Time
}

func NewEthereumClock(genesisTime uint64, genesisValidatorsRoot common.Hash, beaconCfg *clparams.BeaconChainConfig) EthereumClock {
	return NewEthereumClockWithNow(genesisTime, genesisValidatorsRoot, beaconCfg, time.Now)
}

func NewEthereumClockWithNow(genesisTime uint64, genesisValidatorsRoot common.Hash, beaconCfg *clparams.BeaconChainConfig, now func() time.Time) EthereumClock {
	impl := &ethereumClockImpl{
		genesisTime:           genesisTime,
		beaconCfg:             beaconCfg,
		genesisValidatorsRoot: genesisValidatorsRoot,
		forkDigestToVersion:   make(map[common.Bytes4]clparams.StateVersion),
		now:                   now,
	}

	for _, fork := range forkList(beaconCfg.ForkVersionSchedule) {
		if fork.epoch == math.MaxUint64 || fork.stateVersion > clparams.HighestStateVersion {
			continue
		}
		digest, err := impl.computeForkDigestForVersion(fork.version)
		if err != nil {
			panic(err)
		}
		if fork.stateVersion >= clparams.FuluVersion {
			// For Fulu+, the fork digest is XOR'd with blob parameters hash
			impl.xorDigestWithBlobParams(&digest, fork.epoch)
		}
		impl.forkDigestToVersion[digest] = fork.stateVersion
	}
	// Also register fork digests for blob schedule change points (Fulu+)
	for _, blobEntry := range beaconCfg.BlobSchedule {
		if blobEntry.Epoch == math.MaxUint64 {
			continue
		}
		stateVersion := beaconCfg.GetCurrentStateVersion(blobEntry.Epoch)
		if stateVersion < clparams.FuluVersion || stateVersion > clparams.HighestStateVersion {
			continue
		}
		forkVersion := utils.Uint32ToBytes4(beaconCfg.GetForkVersionByVersion(stateVersion))
		digest, err := impl.computeForkDigestForVersion(forkVersion)
		if err != nil {
			panic(err)
		}
		impl.xorDigestWithBlobParams(&digest, blobEntry.Epoch)
		impl.forkDigestToVersion[digest] = stateVersion
	}
	return impl
}

func (t *ethereumClockImpl) Now() time.Time {
	return t.now()
}

func (t *ethereumClockImpl) GetSlotTime(slot uint64) time.Time {
	slotTime := t.genesisTime + t.beaconCfg.SecondsPerSlot*slot
	return time.Unix(int64(slotTime), 0)
}

func (t *ethereumClockImpl) GetCurrentSlot() uint64 {
	return t.slotAt(t.now())
}

func (t *ethereumClockImpl) slotAt(now time.Time) uint64 {
	seconds := uint64(now.Unix())
	if seconds < t.genesisTime {
		return 0
	}
	return (seconds - t.genesisTime) / t.beaconCfg.SecondsPerSlot
}

func (t *ethereumClockImpl) GetEpochAtSlot(slot uint64) uint64 {
	return slot / t.beaconCfg.SlotsPerEpoch
}

// IsSlotCurrentSlotWithMaximumClockDisparity implements the spec's is_current_slot: the current time
// is within the slot, widened by MaximumClockDisparity on both ends.
func (t *ethereumClockImpl) IsSlotCurrentSlotWithMaximumClockDisparity(slot uint64) bool {
	// The disparity is shorter than a slot, so only neighbours of the current slot can qualify.
	// Checking that first also keeps the time arithmetic below from overflowing.
	now := t.now()
	currentSlot := t.slotAt(now)
	if slot > currentSlot+1 || slot+1 < currentSlot {
		return false
	}
	return !now.Add(MaximumClockDisparity).Before(t.GetSlotTime(slot)) &&
		!t.GetSlotTime(slot+1).Add(MaximumClockDisparity).Before(now)
}

func (t *ethereumClockImpl) GetSlotByTime(time time.Time) uint64 {
	return (uint64(time.Unix()) - t.genesisTime) / t.beaconCfg.SecondsPerSlot
}

func (t *ethereumClockImpl) GetCurrentEpoch() uint64 {
	return t.GetCurrentSlot() / t.beaconCfg.SlotsPerEpoch
}

func (t *ethereumClockImpl) CurrentForkDigest() (common.Bytes4, error) {
	currentEpoch := t.GetCurrentEpoch()
	return t.ComputeForkDigest(currentEpoch)
}

func (t *ethereumClockImpl) NextForkDigest() (common.Bytes4, error) {
	nextForkEpoch := t.NextForkEpochIncludeBPO()
	if nextForkEpoch == t.beaconCfg.FarFutureEpoch {
		return [4]byte{}, nil
	}
	return t.ComputeForkDigest(nextForkEpoch)
}

func (t *ethereumClockImpl) ForkId() ([]byte, error) {
	// All three fields come from one clock read, so an epoch boundary cannot split them.
	currentEpoch := t.GetCurrentEpoch()
	digest, err := t.ComputeForkDigest(currentEpoch)
	if err != nil {
		return nil, err
	}

	// Fulu p2p spec: next_fork_version changes only at regular forks, not BPO forks,
	// so it is the version in effect at next_fork_epoch (current if none is scheduled).
	nextForkEpoch := t.nextForkEpochIncludeBPO(currentEpoch)
	versionEpoch := currentEpoch
	if nextForkEpoch != t.beaconCfg.FarFutureEpoch {
		versionEpoch = nextForkEpoch
	}
	nextForkVersion := utils.Uint32ToBytes4(t.beaconCfg.GetForkVersionByVersion(t.beaconCfg.GetCurrentStateVersion(versionEpoch)))

	enrForkId := make([]byte, 16)
	copy(enrForkId, digest[:])                                  // current fork digest
	copy(enrForkId[4:], nextForkVersion[:])                     // next fork version
	binary.LittleEndian.PutUint64(enrForkId[8:], nextForkEpoch) // next fork epoch
	return enrForkId, nil
}

func (t *ethereumClockImpl) NextForkEpochIncludeBPO() uint64 {
	return t.nextForkEpochIncludeBPO(t.GetCurrentEpoch())
}

func (t *ethereumClockImpl) nextForkEpochIncludeBPO(currentEpoch uint64) uint64 {
	// collect all fork epochs
	forkEpochs := make([]uint64, 0, len(t.beaconCfg.ForkVersionSchedule)+len(t.beaconCfg.BlobSchedule))
	for _, fork := range forkList(t.beaconCfg.ForkVersionSchedule) {
		forkEpochs = append(forkEpochs, fork.epoch)
	}
	// collect all BPO epochs
	for _, blobSchedule := range t.beaconCfg.BlobSchedule {
		forkEpochs = append(forkEpochs, blobSchedule.Epoch)
	}
	slices.Sort(forkEpochs)
	// find the next fork epoch
	nextForkEpoch := t.beaconCfg.FarFutureEpoch
	for _, forkEpoch := range forkEpochs {
		if forkEpoch > currentEpoch {
			nextForkEpoch = forkEpoch
			break
		}
	}
	if nextForkEpoch == math.MaxUint64 {
		nextForkEpoch = t.beaconCfg.FarFutureEpoch
	}
	return nextForkEpoch
}

func (t *ethereumClockImpl) LastFork() (common.Bytes4, error) {
	currentEpoch := t.GetCurrentEpoch()
	// Retrieve current fork version.
	currentFork := utils.Uint32ToBytes4(uint32(t.beaconCfg.GenesisForkVersion))
	for _, fork := range forkList(t.beaconCfg.ForkVersionSchedule) {
		if currentEpoch >= fork.epoch {
			currentFork = fork.version
			continue
		}
		break
	}
	return currentFork, nil
}

func (t *ethereumClockImpl) StateVersionByEpoch(epoch uint64) clparams.StateVersion {
	return t.beaconCfg.GetCurrentStateVersion(epoch)
}

func (t *ethereumClockImpl) StateVersionByForkDigest(digest common.Bytes4) (clparams.StateVersion, error) {
	stateVersion, ok := t.forkDigestToVersion[digest]
	if ok {
		return stateVersion, nil
	}

	return 0, fmt.Errorf("unknown fork digest: %x", digest)
}

func (t *ethereumClockImpl) computeForkDigestForVersion(currentVersion common.Bytes4) (digest common.Bytes4, err error) {
	dataRoot := computeForkDataRoot(currentVersion, t.genesisValidatorsRoot)
	// copy first four bytes to output
	copy(digest[:], dataRoot[:4])
	return
}

// xorDigestWithBlobParams XORs a fork digest with the hash of blob parameters at the given epoch.
// This is required for Fulu+ forks where the fork digest includes blob scheduling info.
func (t *ethereumClockImpl) xorDigestWithBlobParams(digest *common.Bytes4, epoch uint64) {
	blobParams := t.beaconCfg.GetBlobParameters(epoch)
	blobParamsBytes := make([]byte, 16)
	binary.LittleEndian.PutUint64(blobParamsBytes[:8], blobParams.Epoch)
	binary.LittleEndian.PutUint64(blobParamsBytes[8:], blobParams.MaxBlobsPerBlock)
	blobParamsHash := crypto.Sha256(blobParamsBytes)
	for i := range 4 {
		digest[i] ^= blobParamsHash[i]
	}
}

func (t *ethereumClockImpl) ComputeForkDigest(epoch uint64) (digest common.Bytes4, err error) {
	// Get fork version for epoch
	stateVersion := t.beaconCfg.GetCurrentStateVersion(epoch)
	version := t.beaconCfg.GetForkVersionByVersion(stateVersion)
	forkVersion := utils.Uint32ToBytes4(version)

	// Compute base digest from fork version and genesis validators root
	baseDigest := computeForkDataRoot(forkVersion, t.genesisValidatorsRoot)

	digest = common.Bytes4{}
	copy(digest[:], baseDigest[:4])

	if stateVersion >= clparams.FuluVersion {
		// For Fulu and later, XOR base digest with hash of blob parameters
		t.xorDigestWithBlobParams(&digest, epoch)
	}

	return digest, nil
}

func (t *ethereumClockImpl) GenesisValidatorsRoot() common.Hash {
	return t.genesisValidatorsRoot
}

func (t *ethereumClockImpl) GenesisTime() uint64 {
	return t.genesisTime
}

func computeForkDataRoot(version [4]byte, genesisValidatorsRoot common.Hash) common.Hash {
	var currentVersion32 common.Hash
	copy(currentVersion32[:], version[:])
	return crypto.Sha256(currentVersion32[:], genesisValidatorsRoot[:])
}

// AttestationGossipWindowEnded reports whether the [IGNORE] slot window that beacon_attestation_{subnet_id} and
// beacon_aggregate_and_proof apply to slot has ended, MAXIMUM_GOSSIP_CLOCK_DISPARITY included. Before Deneb the window
// covers the slot and the ATTESTATION_PROPAGATION_SLOT_RANGE slots after it. From Deneb (EIP-7045) it lasts until the
// end of the epoch after the slot's own. The rule follows the fork of the current epoch, because the spec defines it
// relative to the current time, now.
func AttestationGossipWindowEnded(beaconCfg *clparams.BeaconChainConfig, netCfg *clparams.NetworkConfig, clock EthereumClock, now time.Time, slot uint64) bool {
	currentSlot := uint64(0)
	if now.After(clock.GetSlotTime(0)) {
		currentSlot = clock.GetSlotByTime(now)
	}
	// A slot that has not started yet has not ended either. This also keeps the slot arithmetic below from overflowing.
	if slot > currentSlot {
		return false
	}
	endSlot := slot + netCfg.AttestationPropagationSlotRange + 1
	if beaconCfg.GetCurrentStateVersion(currentSlot / beaconCfg.SlotsPerEpoch).AfterOrEqual(clparams.DenebVersion) {
		endSlot = (slot/beaconCfg.SlotsPerEpoch + 2) * beaconCfg.SlotsPerEpoch
	}
	return now.Add(-time.Duration(netCfg.MaximumGossipClockDisparity)).After(clock.GetSlotTime(endSlot))
}
