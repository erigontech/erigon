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

package aura

import (
	"errors"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type GasLimitOverride struct {
	cache *lru.Cache[common.Hash, *uint256.Int]
}

func NewGasLimitOverride() *GasLimitOverride {
	// The number of recent block hashes for which the gas limit override is memoized.
	const GasLimitOverrideCacheCapacity = 10

	cache, err := lru.New[common.Hash, *uint256.Int](GasLimitOverrideCacheCapacity)
	if err != nil {
		panic("error creating prefetching cache for blocks")
	}
	return &GasLimitOverride{cache: cache}
}

func (pb *GasLimitOverride) Pop(hash common.Hash) *uint256.Int {
	if val, ok := pb.cache.Get(hash); ok && val != nil {
		pb.cache.Remove(hash)
		return val
	}
	return nil
}

func (pb *GasLimitOverride) Add(hash common.Hash, b *uint256.Int) {
	if b == nil {
		return
	}
	pb.cache.ContainsOrAdd(hash, b)
}

func (c *AuRa) HasGasLimitContract() bool {
	return len(c.cfg.BlockGasLimitContractTransitions) != 0
}

func (c *AuRa) GetBlockGasLimitFromContract(_ *chain.Config, syscall rules.SystemCall) (uint64, error) {
	// var blockLimitContract
	addr, ok := c.cfg.BlockGasLimitContractTransitions[0]
	if !ok {
		return 0, nil
	}
	gasLimit, err := callBlockGasLimitAbi(addr, syscall)
	if err != nil {
		return 0, err
	}
	return gasLimit.Uint64(), nil
}

func (c *AuRa) verifyGasLimitOverride(config *chain.Config, chain rules.ChainHeaderReader, header *types.Header, state *state.TransactionState, syscallCustom rules.SysCallCustom) error {
	// IsPoSHeader check is necessary as merge.go calls Initialize on AuRa indiscriminately
	gasLimitOverride := c.HasGasLimitContract() && !misc.IsPoSHeader(header)
	if gasLimitOverride {
		syscallPrevHeader := func(addr accounts.Address, data []byte) ([]byte, error) {
			return syscallCustom(addr, data, state, chain.GetHeaderByHash(header.ParentHash), true)
		}
		blockGasLimit, err := c.GetBlockGasLimitFromContract(config, syscallPrevHeader)
		if err != nil {
			// A contract that fails sets no limit, the same as one that returns nothing.
			log.Warn("[aura] block gas limit contract call failed, gas limit not overridden", "block", header.Number.Uint64(), "err", err)
			return nil
		}

		if blockGasLimit > 0 {
			if header.GasLimit != blockGasLimit {
				return errors.New("block gas limit doesn't match BlockGasLimitContract with AuRa")
			}
		}
	}
	return nil
}
