package caches

import (
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/common"
)

const (
	MaxActiveValidatorsCacheSize          = 8
	MaxLookaheadActiveValidatorsCacheSize = 4
)

type activeValidatorsCacheKey struct {
	epoch uint64
	root  common.Hash
}

type ActiveValidatorsCache struct {
	cache *lru.Cache[activeValidatorsCacheKey, []uint32]
}

var (
	ActiveValidatorsCacheGlobal          = NewActiveValidatorsCache("active_validators", MaxActiveValidatorsCacheSize)
	LookaheadActiveValidatorsCacheGlobal = NewActiveValidatorsCache("lookahead_active_validators", MaxLookaheadActiveValidatorsCacheSize)
)

func NewActiveValidatorsCache(name string, size int) *ActiveValidatorsCache {
	cache, err := lru.New[activeValidatorsCacheKey, []uint32](name, size)
	if err != nil {
		panic(err)
	}
	return &ActiveValidatorsCache{
		cache: cache,
	}
}

func (c *ActiveValidatorsCache) Get(epoch uint64, root common.Hash) ([]uint32, bool) {
	return c.cache.Get(activeValidatorsCacheKey{epoch: epoch, root: root})
}

func (c *ActiveValidatorsCache) Put(epoch uint64, root common.Hash, activeValidators []uint32) {
	c.cache.Add(activeValidatorsCacheKey{epoch: epoch, root: root}, activeValidators)
}

func GetActiveValidatorsIndicies(
	cfg *clparams.BeaconChainConfig,
	epoch uint64,
	rootsAtSlot func(slot uint64) (blockRoot, stateRoot common.Hash, ok bool),
) ([]uint32, bool) {
	if cfg.MaxSeedLookahead == 0 {
		return nil, false
	}
	blockRoot, stateRoot, ok := decisionRoots(cfg, epoch, rootsAtSlot)
	if !ok {
		return nil, false
	}
	if indicies, hit := ActiveValidatorsCacheGlobal.Get(epoch, blockRoot); hit && len(indicies) > 0 {
		return indicies, true
	}
	if stateRoot == (common.Hash{}) {
		return nil, false
	}
	if indicies, hit := LookaheadActiveValidatorsCacheGlobal.Get(epoch, stateRoot); hit && len(indicies) > 0 {
		return indicies, true
	}
	return nil, false
}
