// Copyright 2015 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package vm

import (
	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	"slices"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// Contract holds the code and account context for a single EVM execution.
type Contract struct {
	caller   accounts.Address
	addr     accounts.Address
	analysis bitvec // Locally cached result of JUMPDEST analysis

	Code     []byte
	CodeHash accounts.CodeHash

	value uint256.Int

	// selfBalance memoizes SELFBALANCE until nested execution may change the
	// account's balance. STATICCALL is exempt only outside frame transactions,
	// where it cannot approve payment. SELFDESTRUCT halts the call.
	selfBalance       uint256.Int
	selfBalanceCached bool

	// jumpsWithoutAnalysis counts the jumps validJumpdest checked without an analysis.
	jumpsWithoutAnalysis uint8
}

var jdMissCount, jdMissBytes, jdMissNanos atomic.Uint64
var jdAllCount, jdAllAllocBytes, jdZeroInitCount, jdZeroHashedCount, jdZeroAllocBytes atomic.Uint64

// TakeJumpdestAllocStats returns and resets the count and bitmap bytes of all JUMPDEST analyses, and of those that found no JUMPDEST.
func TakeJumpdestAllocStats() (all, allBytes, zeroInit, zeroHashed, zeroBytes uint64) {
	return jdAllCount.Swap(0), jdAllAllocBytes.Swap(0), jdZeroInitCount.Swap(0), jdZeroHashedCount.Swap(0), jdZeroAllocBytes.Swap(0)
}

// TakeJumpdestMissStats returns and resets the count, code bytes and time of the JUMPDEST analyses of hashed code that missed jumpDestCache.
func TakeJumpdestMissStats() (count, bytes uint64, d time.Duration) {
	return jdMissCount.Swap(0), jdMissBytes.Swap(0), time.Duration(jdMissNanos.Swap(0))
}

// around 64MB cache in the worst case.
var jumpDestCache = newJumpDestCache()

func newJumpDestCache() *cache.GenericCache[bitvec] {
	return cache.NewGenericCache[bitvec](64*datasize.MB, func(v bitvec) int { return len(v) * 8 }, cache.ModeEvictLRU)
}

// NewContract returns a contract execution context with no code set.
func NewContract(caller accounts.Address, addr accounts.Address, value uint256.Int) *Contract {
	return &Contract{
		caller: caller,
		addr:   addr,
		value:  value,
	}
}

func (c *Contract) validJumpdest(dest *uint256.Int) bool {
	udest, overflow := dest.Uint64WithOverflow()
	// PC cannot go beyond len(code) and certainly can't be bigger than 64bits.
	// Don't bother checking for JUMPDEST in that case.
	if overflow || udest >= uint64(len(c.Code)) {
		return false
	}
	if c.analysis == nil {
		// Code without a hash (CREATE initcode) has no cached analysis to reuse. A frame
		// with many jumps is cheaper with one analysis than with a check per jump.
		if c.CodeHash.IsZero() && c.jumpsWithoutAnalysis < maxJumpsWithoutAnalysis && noPushBefore(c.Code, udest) {
			c.jumpsWithoutAnalysis++
			return OpCode(c.Code[udest]) == JUMPDEST
		}
		c.analysis = c.jumpdestAnalysis()
	}
	return c.analysis.isJumpdest(udest)
}

const maxJumpsWithoutAnalysis = 8

// noPushBefore reports that none of the 32 bytes before pos is a PUSH1..PUSH32 opcode,
// so pos cannot be push data whichever of those bytes are opcodes.
func noPushBefore(code []byte, pos uint64) bool {
	for _, b := range code[max(pos, 32)-32 : pos] {
		if OpCode(b).IsPushWithImmediateArgs() {
			return false
		}
	}
	return true
}

// analysedJumpdest is validJumpdest without the lazy analysis, small enough to
// inline. It reports false while the analysis is missing.
func (c *Contract) analysedJumpdest(dest *uint256.Int) bool {
	return c.analysis != nil && dest.IsUint64() && dest.Uint64() < uint64(len(c.Code)) && c.analysis.isJumpdest(dest.Uint64())
}

// jumpdestAnalysis returns the cached JUMPDEST analysis of the code or computes it.
func (c *Contract) jumpdestAnalysis() bitvec {
	var codeHash common.Hash
	isCodeHashZero := c.CodeHash.IsZero()
	if !isCodeHashZero {
		codeHash = c.CodeHash.Value()
	}

	if !isCodeHashZero {
		if analysis, ok := jumpDestCache.Get(codeHash[:]); ok {
			return analysis
		}
	}

	t0 := time.Now()
	analysis := codeBitmap(c.Code)
	jdAllCount.Add(1)
	jdAllAllocBytes.Add(uint64(len(analysis) * 8))
	if !slices.ContainsFunc(analysis, func(w uint64) bool { return w != 0 }) {
		if isCodeHashZero {
			jdZeroInitCount.Add(1)
		} else {
			jdZeroHashedCount.Add(1)
		}
		jdZeroAllocBytes.Add(uint64(len(analysis) * 8))
	}
	if !isCodeHashZero {
		jdMissCount.Add(1)
		jdMissBytes.Add(uint64(len(c.Code)))
		jdMissNanos.Add(uint64(time.Since(t0)))
	}

	if !isCodeHashZero {
		// content-addressed by codeHash and never unwound, so txNum is irrelevant
		jumpDestCache.Put(codeHash[:], analysis, 0)
	}

	return analysis
}

// GetOp returns the n'th element in the contract's byte array
func (c *Contract) GetOp(n uint64) OpCode {
	if n < uint64(len(c.Code)) {
		return OpCode(c.Code[n])
	}

	return STOP
}

// Caller returns the address exposed by the CALLER opcode. DELEGATECALL preserves
// the parent call's caller, including across nested delegate calls.
func (c *Contract) Caller() accounts.Address {
	return c.caller
}

// Address returns the account address used for this execution's storage and balance.
func (c *Contract) Address() accounts.Address {
	return c.addr
}

// Value returns the value exposed by the CALLVALUE opcode.
func (c *Contract) Value() uint256.Int {
	return c.value
}
