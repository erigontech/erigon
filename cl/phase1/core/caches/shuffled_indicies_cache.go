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

type decisionRootCache interface {
	Get(epoch uint64, root common.Hash) ([]uint32, bool)
}

// CrossesIzarUpgrade reports whether the decision roots of epoch come before the Izar upgrade while epoch
// comes after it. The upgrade changes the registry, so a value cached under those roots does not hold.
func CrossesIzarUpgrade(cfg *clparams.BeaconChainConfig, epoch uint64) bool {
	return epoch >= cfg.IzarForkEpoch && epoch-cfg.IzarForkEpoch <= 1
}

func getByDecisionRoots(
	cfg *clparams.BeaconChainConfig,
	epoch uint64,
	main, lookahead decisionRootCache,
	rootsAtSlot func(slot uint64) (blockRoot, stateRoot common.Hash, ok bool),
	gate, acceptEmpty bool,
) ([]uint32, common.Hash, bool) {
	if !gate || epoch < 2 || CrossesIzarUpgrade(cfg, epoch) {
		return nil, common.Hash{}, false
	}
	blockRoot, stateRoot, ok := rootsAtSlot((epoch-1)*cfg.SlotsPerEpoch - 1)
	if !ok || blockRoot == (common.Hash{}) {
		return nil, common.Hash{}, false
	}
	if cached, hit := main.Get(epoch, blockRoot); hit && (acceptEmpty || len(cached) > 0) {
		return cached, stateRoot, true
	}
	if stateRoot == (common.Hash{}) {
		return nil, stateRoot, false
	}
	if cached, hit := lookahead.Get(epoch, stateRoot); hit && (acceptEmpty || len(cached) > 0) {
		return cached, stateRoot, true
	}
	return nil, stateRoot, false
}

func GetShuffledIndicies(
	cfg *clparams.BeaconChainConfig,
	epoch uint64,
	rootsAtSlot func(slot uint64) (blockRoot, stateRoot common.Hash, ok bool),
) ([]uint32, common.Hash, bool) {
	return getByDecisionRoots(
		cfg,
		epoch,
		ShuffledIndiciesCacheGlobal,
		LookaheadShuffledIndiciesCacheGlobal,
		rootsAtSlot,
		cfg.MinSeedLookahead != 0 && cfg.MaxSeedLookahead != 0,
		true,
	)
}
