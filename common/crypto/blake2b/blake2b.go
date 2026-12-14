// Copyright 2016 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package blake2b implements the BLAKE2b compression function F with a caller-chosen
// number of rounds, as the BLAKE2F precompile (EIP-152) needs. For hashing use
// golang.org/x/crypto/blake2b.
package blake2b

var (
	useAVX2 bool
	useAVX  bool
	useSSE4 bool
)

var iv = [8]uint64{
	0x6a09e667f3bcc908, 0xbb67ae8584caa73b, 0x3c6ef372fe94f82b, 0xa54ff53a5f1d36f1,
	0x510e527fade682d1, 0x9b05688c2b3e6c1f, 0x1f83d9abfb41bd6b, 0x5be0cd19137e2179,
}

// sigmaRounds is the length of the BLAKE2b message-schedule cycle: round i
// permutes with precomputed[i%sigmaRounds]. The assembly unrolls a whole cycle
// and loops over it, so a chunk boundary is only correct on a multiple of it.
const sigmaRounds = 10

// maxAsmRounds bounds the work a single assembly call does. Assembly is not
// preemptible, so an unbounded rounds argument holds every P in stop-the-world
// for the length of the call.
const maxAsmRounds = 4090

const _ uint = -(maxAsmRounds % sigmaRounds) // compile-time check: multiple of sigmaRounds

// F is a compression function for BLAKE2b. It takes as an argument the state
// vector `h`, message block vector `m`, offset counter `t`, final block indicator
// flag `f`, and number of rounds `rounds`. The state vector provided as the first
// parameter is modified by the function.
func F(h *[8]uint64, m [16]uint64, c [2]uint64, final bool, rounds uint32) {
	var flag uint64
	if final {
		flag = 0xFFFFFFFFFFFFFFFF
	}
	if rounds <= maxAsmRounds {
		f(h, &m, c[0], c[1], flag, uint64(rounds))
		return
	}
	fLong(h, &m, c[0], c[1], flag, uint64(rounds))
}
