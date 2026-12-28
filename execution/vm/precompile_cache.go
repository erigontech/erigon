// Copyright 2026 The Erigon Authors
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
	"bytes"
	"encoding/binary"
	"hash/maphash"
	"sync/atomic"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	libkzg "github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/dbg"
)

const (
	maxCachedPrecompileInput = 64 * 1024
	// Below this gas the insert is a large part of the call, so a result waits for its second miss.
	admitOnFirstMissGas = 1000
)

var (
	precompileCacheEnabled = dbg.EnvBool("PRECOMPILE_CACHE", true)

	precompileSeed, precompileCheckSeed = maphash.MakeSeed(), maphash.MakeSeed()
	precompileMissed                    = new([4096]atomic.Uint64) // the key of the last cheap miss per slot
	// Direct-mapped tables: a new result replaces the one in its slot. Splitting by output size keeps
	// full tables near 8 MB.
	precompileSmall = make(precompileTable, 1<<15)
	precompileLarge = make(precompileTable, 1<<10)
)

const maxSmallPrecompileOutput = 128

// precompileResult identifies its input by a second hash with an independent per-process seed: the
// 128 bits of key and check cannot be targeted from outside, and the input is not kept, so entries stay small.
// A result is never changed after it is stored, so a reader sees one whole entry.
type precompileResult struct {
	key, check uint64
	domain     [21]byte
	output     []byte
}

type precompileTable []atomic.Pointer[precompileResult]

func (t precompileTable) get(key, check uint64, domain *[21]byte) ([]byte, bool) {
	r := t[key&uint64(len(t)-1)].Load()
	if r == nil || r.key != key || r.check != check || r.domain != *domain {
		return nil, false
	}
	return r.output, true
}

func lookupPrecompileResult(key, check uint64, domain *[21]byte) ([]byte, bool) {
	if output, ok := precompileSmall.get(key, check, domain); ok {
		return output, true
	}
	return precompileLarge.get(key, check, domain)
}

func storePrecompileResult(r *precompileResult) {
	t := precompileSmall
	if len(r.output) > maxSmallPrecompileOutput {
		t = precompileLarge
	}
	t[r.key&uint64(len(t)-1)].Store(r)
}

type cachedPrecompile struct {
	PrecompiledContract
	normalize  func(input []byte) ([]byte, bool)
	domain     [21]byte
	domainHash uint64
}

type cachedStatefulPrecompile struct {
	*cachedPrecompile
	StatefulPrecompiledContract
}

func cachePrecompile(p PrecompiledContract, tier forkTier, address common.Address) PrecompiledContract {
	normalize := precompileCacheKey(p)
	if !precompileCacheEnabled || normalize == nil {
		return p
	}
	var domain [21]byte
	domain[0] = byte(tier)
	copy(domain[1:], address[:])
	cached := newCachedPrecompile(p, normalize, domain)
	if stateful, ok := p.(StatefulPrecompiledContract); ok {
		return &cachedStatefulPrecompile{cachedPrecompile: cached, StatefulPrecompiledContract: stateful}
	}
	return cached
}

func newCachedPrecompile(p PrecompiledContract, normalize func([]byte) ([]byte, bool), domain [21]byte) *cachedPrecompile {
	return &cachedPrecompile{PrecompiledContract: p, normalize: normalize, domain: domain, domainHash: maphash.Bytes(precompileSeed, domain[:])}
}

func (c *cachedPrecompile) Run(input []byte) ([]byte, error) {
	return c.runCached(nil, input, false)
}

func (c *cachedPrecompile) RunAppend(dst, input []byte) ([]byte, error) {
	return c.runCached(dst, input, true)
}

// runCached appends the output to dst. Without appendOutput, dst is nil and a precompile that cannot append
// returns its own output, as it does without the cache.
func (c *cachedPrecompile) runCached(dst, input []byte, appendOutput bool) ([]byte, error) {
	in, ok := c.normalize(input)
	if !ok || len(in) > maxCachedPrecompileInput {
		return c.run(dst, input, appendOutput)
	}
	gas := c.RequiredGas(input)
	// Below its key length a call costs less than the insert a miss pays.
	if gas < uint64(len(in)) {
		return c.run(dst, input, appendOutput)
	}
	key, check := maphash.Bytes(precompileSeed, in)^c.domainHash, maphash.Bytes(precompileCheckSeed, in)
	if output, ok := lookupPrecompileResult(key, check, &c.domain); ok {
		return append(dst, output...), nil
	}
	out, err := c.run(dst, input, appendOutput)
	if err != nil {
		return out, err
	}
	if output := out[len(dst):]; len(output) <= 1024 && (len(output) != 0 || !c.rejectsCheaply(in)) && admit(key, gas) {
		storePrecompileResult(&precompileResult{key: key, check: check, domain: c.domain, output: bytes.Clone(output)})
	}
	return out, nil
}

func (c *cachedPrecompile) run(dst, input []byte, appendOutput bool) ([]byte, error) {
	if appender, ok := c.PrecompiledContract.(outputAppender); ok {
		return appender.RunAppend(dst, input)
	}
	out, err := c.PrecompiledContract.Run(input)
	if err != nil || !appendOutput {
		return out, err
	}
	return append(dst, out...), nil
}

func (c *cachedPrecompile) rejectsCheaply(input []byte) bool {
	switch c.PrecompiledContract.(type) {
	case *ecrecover, *ecrecoverAccountCode:
		return !validEcrecoverInput(common.RightPadBytes(input, ecRecoverInputLength))
	default:
		return false
	}
}

func admit(key, gas uint64) bool {
	if gas >= admitOnFirstMissGas {
		return true
	}
	slot := &precompileMissed[key&(uint64(len(precompileMissed))-1)]
	if slot.Load() == key {
		return true
	}
	slot.Store(key)
	return false
}

// precompileCacheKey returns how a cached precompile narrows its input to the bytes that decide the
// result (inputs that narrow alike must run to the same output, and false rejects a length Run fails
// on), or nil for a precompile that is not cached.
func precompileCacheKey(p PrecompiledContract) func([]byte) ([]byte, bool) {
	switch p.(type) {
	case *ecrecover, *ecrecoverAccountCode:
		return zeroPaddedKey(ecRecoverInputLength)
	case *bigModExp:
		return modExpKey
	case *bn254AddIstanbul, *bn254AddByzantium:
		return bn254AddKey
	case *bn254ScalarMulIstanbul, *bn254ScalarMulByzantium:
		return zeroPaddedKey(96)
	case *bn254PairingIstanbul, *bn254PairingByzantium:
		return func(input []byte) ([]byte, bool) { return input, len(input)%192 == 0 }
	case *blake2F:
		return lengthKey(blake2FInputLength)
	case *bls12381G1Add:
		return lengthKey(256)
	case *bls12381G2Add:
		return lengthKey(512)
	case *bls12381G1MultiExp:
		return lengthMultipleKey(160)
	case *bls12381G2MultiExp:
		return lengthMultipleKey(288)
	case *bls12381Pairing:
		return lengthMultipleKey(384)
	case *bls12381MapFpToG1:
		return lengthKey(64)
	case *bls12381MapFp2ToG2:
		return lengthKey(128)
	case *p256Verify:
		return lengthKey(160)
	case *pointEvaluation:
		return lengthKey(libkzg.PrecompileInputLength)
	default:
		return nil
	}
}

func lengthKey(n int) func([]byte) ([]byte, bool) {
	return func(input []byte) ([]byte, bool) { return input, len(input) == n }
}

func lengthMultipleKey(n int) func([]byte) ([]byte, bool) {
	return func(input []byte) ([]byte, bool) { return input, len(input) != 0 && len(input)%n == 0 }
}

// zeroPaddedKey drops what a precompile that reads a fixed prefix and zero-extends a shorter input
// never sees: bytes past the prefix and trailing zeros inside it.
func zeroPaddedKey(prefix int) func([]byte) ([]byte, bool) {
	return func(input []byte) ([]byte, bool) {
		input = input[:min(len(input), prefix)]
		end := len(input)
		for end >= 8 && binary.LittleEndian.Uint64(input[end-8:end]) == 0 {
			end -= 8
		}
		for end > 0 && input[end-1] == 0 {
			end--
		}
		return input[:end], true
	}
}

// bn254AddKey keeps an addition with a point at infinity out of the cache: it answers faster than a lookup.
// The key drops trailing zeros, so the second point is at infinity when the key ends within the first.
func bn254AddKey(input []byte) ([]byte, bool) {
	in, _ := zeroPaddedKey(128)(input)
	return in, len(in) > 64 && [64]byte(in[:64]) != [64]byte{}
}

const modExpHeaderLength = 96

// modExpKey drops everything past the operands the header declares.
func modExpKey(input []byte) ([]byte, bool) {
	baseLen := new(uint256.Int).SetBytes(getData(input, 0, 32))
	expLen := new(uint256.Int).SetBytes(getData(input, 32, 32))
	modLen := new(uint256.Int).SetBytes(getData(input, 64, 32))
	// A zero modulus answers from the header faster than a lookup.
	if modLen.IsZero() || !baseLen.IsUint64() || !expLen.IsUint64() || !modLen.IsUint64() {
		return nil, false
	}
	if len(input) <= modExpHeaderLength {
		return input, true
	}
	end := new(uint256.Int).AddUint64(baseLen, modExpHeaderLength)
	end.Add(end, expLen)
	end.Add(end, modLen)
	if !end.IsUint64() || end.Uint64() >= uint64(len(input)) {
		return input, true
	}
	return input[:end.Uint64()], true
}
