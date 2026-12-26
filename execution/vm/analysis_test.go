// Copyright 2017 The go-ethereum Authors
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
	"bytes"
	"math/rand/v2"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestJumpDestAnalysis(t *testing.T) {
	t.Parallel()
	const J, P1, P2, P32 = byte(JUMPDEST), byte(PUSH1), byte(PUSH2), byte(PUSH32)
	tests := []struct {
		code  []byte
		exp   uint64
		which int
	}{
		{[]byte{J, J, J}, 0b111, 0},
		{[]byte{P1, J, J}, 0b100, 0},
		{[]byte{P2, J, J, J}, 0b1000, 0},
		{[]byte{P1, P1, J, P1, J}, 0b00100, 0},
		{[]byte{P1, P1, P1, J}, 0b0000, 0},
		{append([]byte{P32}, append(make([]byte, 31), J, J)...), 0b1 << 33, 0},
		{append(make([]byte, 62), P2, J, J, J), 0b10, 1},
		{append(make([]byte, 64), J), 0b1, 1},
		{append(bytes.Repeat([]byte{J}, 61), P2, J, J), 1<<61 - 1, 0},
		{append(append(bytes.Repeat([]byte{J}, 20), P32), bytes.Repeat([]byte{J}, 44)...), 0xffe0_0000_000f_ffff, 0},
	}
	for _, test := range tests {
		ret := codeBitmap(test.code)
		if ret[test.which] != test.exp {
			t.Fatalf("code %x: expected %x, got %x", test.code, test.exp, ret[test.which])
		}
	}
}

func TestValidJumpdest(t *testing.T) {
	t.Parallel()
	contract := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	contract.Code = []byte{byte(PUSH1), byte(JUMPDEST), byte(JUMPDEST), byte(ADD)}
	for dest, want := range []bool{false, false, true, false, false} {
		if got := contract.validJumpdest(uint256.NewInt(uint64(dest))); got != want {
			t.Errorf("dest %d: expected %v, got %v", dest, want, got)
		}
	}
	overflow := new(uint256.Int).Lsh(uint256.NewInt(1), 64)
	if contract.validJumpdest(overflow.AddUint64(overflow, 2)) {
		t.Error("dest 2^64+2: expected false")
	}
}

func TestValidJumpdestWithoutPushBeforeSkipsAnalysis(t *testing.T) {
	t.Parallel()
	code := make([]byte, 4096)
	code[len(code)-1] = byte(JUMPDEST)
	contract := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	contract.Code = code
	if !contract.validJumpdest(uint256.NewInt(uint64(len(code) - 1))) {
		t.Fatal("last byte: expected a JUMPDEST")
	}
	if contract.validJumpdest(uint256.NewInt(uint64(len(code) - 2))) {
		t.Fatal("STOP byte: expected no JUMPDEST")
	}
	if contract.analysis != nil {
		t.Fatal("analysed code with no PUSH in the 32 bytes before the destinations")
	}
}

func TestValidJumpdestKeepsAnalysisForALoopingFrame(t *testing.T) {
	t.Parallel()
	contract := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
	contract.Code = []byte{byte(JUMPDEST), byte(PUSH0), byte(JUMP)}
	for jump := 1; jump <= 100; jump++ {
		if !contract.validJumpdest(uint256.NewInt(0)) {
			t.Fatal("dest 0: expected a JUMPDEST")
		}
		if analysed := contract.analysis != nil; analysed != (jump > maxJumpsWithoutAnalysis) {
			t.Fatalf("jump %d: analysed %v", jump, analysed)
		}
	}
}

func TestValidJumpdestMatchesBitmap(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2))
	ops := []byte{byte(JUMPDEST), byte(JUMPDEST), 0, byte(PUSH1), byte(PUSH2), byte(PUSH32), byte(PUSH32) - 1, byte(PUSH1) - 1, byte(PUSH32) + 1}
	codes := [][]byte{append(append([]byte{byte(PUSH32)}, make([]byte, 31)...), byte(JUMPDEST))}
	for range 200 {
		code := make([]byte, 1+rng.IntN(300))
		zeroOneIn := 1 + rng.IntN(64)
		for i := range code {
			code[i] = ops[rng.IntN(len(ops))]
			if rng.IntN(zeroOneIn) != 0 {
				code[i] = 0
			}
		}
		codes = append(codes, code)
	}
	for _, code := range codes {
		bits := codeBitmapGeneric(code)
		// One frame with a jump to every dest crosses the switch to the full analysis.
		frame := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
		frame.Code = code
		for _, dest := range rng.Perm(len(code)) {
			if got, want := frame.validJumpdest(uint256.NewInt(uint64(dest))), bits.isJumpdest(uint64(dest)); got != want {
				t.Fatalf("one frame, code %x dest %d: got %v, want %v", code, dest, got, want)
			}
		}
		for dest := range code {
			contract := NewContract(accounts.ZeroAddress, accounts.ZeroAddress, uint256.Int{})
			contract.Code = code
			if got, want := contract.validJumpdest(uint256.NewInt(uint64(dest))), bits.isJumpdest(uint64(dest)); got != want {
				t.Fatalf("code %x dest %d: got %v, want %v", code, dest, got, want)
			}
		}
	}
}

func TestJumpdestCacheRequiresMatchingCodeHash(t *testing.T) {
	code := accounts.NewCode([]byte{byte(PUSH1), 42, byte(POP), byte(STOP)})
	key := code.Hash.Value()
	jumpDestCache.Delete(key[:])
	t.Cleanup(func() { jumpDestCache.Delete(key[:]) })

	contract := Contract{Code: []byte{byte(JUMPDEST)}, CodeHash: code.Hash}
	if !contract.jumpdestAnalysis().isJumpdest(0) {
		t.Fatal("local analysis missed the jump destination")
	}
	contract.jumpdestAnalysis()
	if bits, _ := jumpDestCache.Get(key[:]); len(bits) > 0 {
		t.Fatal("cached analysis under a mismatched code hash")
	}

	contract.Code = code.Bytes
	contract.jumpdestAnalysis()
	if bits, _ := jumpDestCache.Get(key[:]); len(bits) == 0 {
		t.Fatal("missing cached analysis for the matching code hash")
	}
}

func TestJumpdestCacheVerifiesCodeHashOnSecondMiss(t *testing.T) {
	code := accounts.NewCode([]byte{byte(PUSH1), 42, byte(JUMPDEST), byte(STOP)})
	key := code.Hash.Value()
	jumpDestCache.Delete(key[:])
	t.Cleanup(func() { jumpDestCache.Delete(key[:]) })

	first := Contract{Code: code.Bytes, CodeHash: code.Hash}
	require.True(t, first.jumpdestAnalysis().isJumpdest(2))
	require.True(t, first.analysisFrameLocal, "the first miss keeps its bitmap in the frame without hashing the code")
	cached, _ := jumpDestCache.Get(key[:])
	require.Empty(t, cached)

	second := Contract{Code: code.Bytes, CodeHash: code.Hash}
	require.True(t, second.jumpdestAnalysis().isJumpdest(2))
	require.False(t, second.analysisFrameLocal)
	cached, _ = jumpDestCache.Get(key[:])
	require.Equal(t, codeBitmap(code.Bytes), cached)
}

type codeChangeOnRead struct {
	state.NoopReader
	current, next accounts.Code
	versions      *state.VersionMap
}

func (r *codeChangeOnRead) ReadAccountData(accounts.Address) (*accounts.Account, error) {
	return &accounts.Account{CodeHash: r.current.Hash}, nil
}

func (r *codeChangeOnRead) ReadAccountCode(addr accounts.Address) ([]byte, error) {
	r.current = r.next
	r.versions.WriteCode(addr, state.Version{TxIndex: 0}, r.current, true)
	return r.current.Bytes, nil
}

func TestJumpdestCacheAfterSpeculativeCodeRead(t *testing.T) {
	original := accounts.NewCode([]byte{byte(STOP), byte(JUMPDEST)})
	const nextDest = 64 // First position in the second bitmap word.
	nextBytes := make([]byte, nextDest+1)
	nextBytes[nextDest] = byte(JUMPDEST)
	next := accounts.NewCode(nextBytes)
	addr := accounts.InternAddress([20]byte{1})

	for _, tc := range []struct {
		name string
		seen bool // a marker from an earlier miss makes this miss check the code against its hash
		warm bool
	}{
		{name: "cold"},
		{name: "seen", seen: true},
		{name: "warm", warm: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := original.Hash.Value()
			jumpDestCache.Delete(key[:])
			t.Cleanup(func() { jumpDestCache.Delete(key[:]) })
			if tc.seen {
				jumpDestCache.Put(key[:], bitvec{}, 0)
			}
			if tc.warm {
				jumpDestCache.Put(key[:], codeBitmap(original.Bytes), 0)
			}

			versions := state.NewVersionMap(nil)
			reader := &codeChangeOnRead{current: original, next: next, versions: versions}
			tx := state.NewWithVersionMap(reader, versions).WithTxContext(1, 1)
			t.Cleanup(tx.Close)
			code, err := tx.ResolveCode(addr, false)
			require.NoError(t, err)
			require.Equal(t, original.Hash, code.Hash)
			require.Equal(t, next.Bytes, code.Bytes)

			// A cache hit reuses the shorter bitmap for the original hash.
			// Only a miss builds a bitmap that includes the new jump destination.
			speculative := Contract{Code: code.Bytes, CodeHash: code.Hash}
			require.Equal(t, !tc.warm, speculative.validJumpdest(uint256.NewInt(nextDest)))
			validity := versions.ValidateReadSet(1, *tx.Reads(), func(read, write state.Version) state.VersionValidity {
				if read == write {
					return state.VersionValid
				}
				return state.VersionInvalid
			}, false, "")
			require.Equal(t, state.VersionInvalid, validity)

			fresh := Contract{Code: original.Bytes, CodeHash: original.Hash}
			require.True(t, fresh.validJumpdest(uint256.NewInt(1)), "the original jump destination must survive the discarded read")
		})
	}
}

func TestJumpdestBitmapBounds(t *testing.T) {
	t.Parallel()
	bits := bitvec{1 << 63}
	if !bits.isJumpdest(63) {
		t.Fatal("last set bit should be a jump destination")
	}
	if bits.isJumpdest(64) {
		t.Fatal("position past the bitmap should be invalid")
	}
}

func TestLeadingJumpdestsStopsAtTheLimit(t *testing.T) {
	t.Parallel()
	code := append(bytes.Repeat([]byte{byte(JUMPDEST)}, 20), byte(STOP))
	for _, c := range []struct{ pc, limit, want uint64 }{
		{0, 0, 0}, {0, 5, 5}, {0, 20, 20}, {0, 100, 20}, {3, ^uint64(0), 17}, {20, 10, 0}, {21, 10, 0}, {19, 1, 1},
	} {
		require.Equal(t, c.want, leadingJumpdests(code[c.pc:], c.limit), "pc %d limit %d", c.pc, c.limit)
	}
}
