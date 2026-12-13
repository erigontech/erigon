package caches

import (
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
	"github.com/erigontech/erigon/common"
)

const (
	MaxShuffledIndiciesCacheSize          = 8
	MaxLookaheadShuffledIndiciesCacheSize = 4
)

type shuffledIndiciesCacheKey struct {
	epoch uint64
	root  common.Hash
}

type ShuffledIndiciesCache struct {
	cache *lru.Cache[shuffledIndiciesCacheKey, []uint32]
}

var (
	ShuffledIndiciesCacheGlobal          = NewShuffledIndiciesCache("shuffled_indicies", MaxShuffledIndiciesCacheSize)
	LookaheadShuffledIndiciesCacheGlobal = NewShuffledIndiciesCache("lookahead_shuffled_indicies", MaxLookaheadShuffledIndiciesCacheSize)
)

func NewShuffledIndiciesCache(name string, size int) *ShuffledIndiciesCache {
	cache, err := lru.New[shuffledIndiciesCacheKey, []uint32](name, size)
	if err != nil {
		panic(err)
	}
	return &ShuffledIndiciesCache{
		cache: cache,
	}
}

func (c *ShuffledIndiciesCache) Get(epoch uint64, root common.Hash) ([]uint32, bool) {
	return c.cache.Get(shuffledIndiciesCacheKey{epoch: epoch, root: root})
}

func (c *ShuffledIndiciesCache) Put(epoch uint64, root common.Hash, shuffledSet []uint32) {
	c.cache.Add(shuffledIndiciesCacheKey{epoch: epoch, root: root}, shuffledSet)
}

func decisionRoots(
	cfg *clparams.BeaconChainConfig,
	epoch uint64,
	rootsAtSlot func(slot uint64) (blockRoot, stateRoot common.Hash, ok bool),
) (common.Hash, common.Hash, bool) {
	if epoch < 2 {
		return common.Hash{}, common.Hash{}, false
	}
	blockRoot, stateRoot, ok := rootsAtSlot((epoch-1)*cfg.SlotsPerEpoch - 1)
	if !ok || blockRoot == (common.Hash{}) {
		return common.Hash{}, common.Hash{}, false
	}
	return blockRoot, stateRoot, true
}

func GetShuffledIndicies(
	cfg *clparams.BeaconChainConfig,
	epoch uint64,
	rootsAtSlot func(slot uint64) (blockRoot, stateRoot common.Hash, ok bool),
) ([]uint32, bool) {
	if cfg.MinSeedLookahead == 0 || cfg.MaxSeedLookahead == 0 {
		return nil, false
	}
	blockRoot, stateRoot, ok := decisionRoots(cfg, epoch, rootsAtSlot)
	if !ok {
		return nil, false
	}
	if shuffled, hit := ShuffledIndiciesCacheGlobal.Get(epoch, blockRoot); hit {
		return shuffled, true
	}
	if stateRoot != (common.Hash{}) {
		return LookaheadShuffledIndiciesCacheGlobal.Get(epoch, stateRoot)
	}
	return nil, false
}
