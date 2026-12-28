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
	"encoding/binary"
	"math/bits"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common/crypto"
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
	analysisFrameLocal   bool // the bitmap has no verified code hash
	analysisLookedUp     bool // this frame took the bitmap from the shared cache or put it there
	isInitCode           bool
	// notSelfLoop is one more than the pc of a JUMP whose loop selfLoopGasLeft cannot skip.
	notSelfLoop uint32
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

// leadingJumpdests returns how many JUMPDEST bytes start code, at most limit. Bytes that
// follow a JUMPDEST are opcodes, so the count needs no analysis. The scan reads no byte
// past the limit, so a frame that has gas for a few JUMPDESTs does not scan the whole code.
func leadingJumpdests(code []byte, limit uint64) uint64 {
	const jumpdests = 0x5b5b5b5b5b5b5b5b
	code = code[:min(limit, uint64(len(code)))]
	if len(code) == 0 || code[0] != byte(JUMPDEST) {
		return 0
	}
	n := 0
	for ; n+8 <= len(code); n += 8 {
		if x := binary.LittleEndian.Uint64(code[n:]) ^ jumpdests; x != 0 {
			return uint64(n + bits.TrailingZeros64(x)/8)
		}
	}
	for n < len(code) && code[n] == byte(JUMPDEST) {
		n++
	}
	return uint64(n)
}

// jumpdestAnalysis returns the cached JUMPDEST analysis of the code or computes it.
func (c *Contract) jumpdestAnalysis() bitvec {
	if c.CodeHash.IsZero() {
		c.analysisFrameLocal = true
		return codeBitmap(c.Code)
	}
	codeHash := c.CodeHash.Value()
	analysis, seen := jumpDestCache.Get(codeHash[:])
	if len(analysis) > 0 {
		c.analysisLookedUp = true
		return analysis
	}

	analysis = codeBitmap(c.Code)
	// A speculative state read can pair bytecode with a hash from a different version,
	// so a bitmap is shared only after its code hashes to the key. That Keccak costs more
	// than the analysis, so a hash seen for the first time only leaves an empty marker.
	// CREATE2 hashes the initcode itself.
	c.analysisFrameLocal = !c.isInitCode && (!seen || crypto.Keccak256Hash(c.Code) != codeHash)
	switch {
	case !c.analysisFrameLocal:
		c.analysisLookedUp = true
		jumpDestCache.Put(codeHash[:], analysis, 0)
	case !seen:
		jumpDestCache.PutIfAbsent(codeHash[:], bitvec{}, 0)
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
