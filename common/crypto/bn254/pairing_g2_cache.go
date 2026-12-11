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

package bn254

import (
	"sync"
	"sync/atomic"

	"github.com/consensys/gnark-crypto/ecc/bn254"
)

// G2Lines are the Miller loop lines of a G2 point, as bn254.PrecomputeLines returns them.
type G2Lines = [2][len(bn254.LoopCounter)]bn254.LineEvaluationAff

type g2Entry struct {
	point bn254.G2Affine
	lines atomic.Pointer[G2Lines]
}

const g2CacheSize = 256

var g2Cache = struct {
	sync.Mutex
	m map[[128]byte]*g2Entry
}{m: make(map[[128]byte]*g2Entry, g2CacheSize)}

// UnmarshalPairingG2 is UnmarshalCurvePointG2 for the pairing precompile, with a cache of valid points: SNARK
// verifiers send the same verifying-key points in every call. From the second call with a point it also returns
// its lines, computed once; the caller must copy them before bn254.MillerLoopFixedQ, which overwrites them.
func UnmarshalPairingG2(input []byte) (bn254.G2Affine, *G2Lines, error) {
	if len(input) != 128 {
		var p bn254.G2Affine
		err := UnmarshalCurvePointG2(input, &p)
		return p, nil, err
	}
	key := [128]byte(input)
	g2Cache.Lock()
	e := g2Cache.m[key]
	g2Cache.Unlock()
	if e != nil {
		lines := e.lines.Load()
		if lines == nil {
			l := bn254.PrecomputeLines(e.point)
			if lines = &l; !e.lines.CompareAndSwap(nil, lines) {
				lines = e.lines.Load()
			}
		}
		return e.point, lines, nil
	}
	var p bn254.G2Affine
	if err := UnmarshalCurvePointG2(input, &p); err != nil || p.IsInfinity() {
		return p, nil, err
	}
	g2Cache.Lock()
	if len(g2Cache.m) >= g2CacheSize {
		clear(g2Cache.m)
	}
	g2Cache.m[key] = &g2Entry{point: p}
	g2Cache.Unlock()
	return p, nil, nil
}
