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

package bls12381

import (
	"encoding/binary"
	"math/big"
	"math/bits"

	"github.com/consensys/gnark-crypto/ecc/bls12-381/fp"
)

// The safegcd inversion of D. J. Bernstein and B.-Y. Yang (https://eprint.iacr.org/2019/266)
// in the variable-time form of libsecp256k1's modinv64_var, as ported by evmone's modinv_scaled:
// batches of 62 divsteps run on the low bits, then their transition matrix updates the full values.
// See https://github.com/bitcoin-core/secp256k1/blob/master/doc/safegcd_implementation.md.

const (
	invBatch = 62
	invMask  = 1<<invBatch - 1
	invLimbs = 7 // 62-bit signed limbs, enough for values in (-2p, p)
)

// invLimbsT is a signed integer in 62-bit limbs, the least significant first.
// All limbs but the top one in use are in [0, 2^62).
type invLimbsT [invLimbs]int64

var (
	modLimbs     invLimbsT
	rSquareLimbs invLimbsT // R^2 mod p: scaling by it turns the inverse of xR into x^-1 R
	modWords     fp.Element
	modInv64     uint64 // p^-1 mod 2^64
)

func init() {
	p := fp.Modulus()
	modWords = wordsOf(p)
	modLimbs = toLimbs(&modWords)
	r2 := new(big.Int).Lsh(big.NewInt(1), 2*64*fp.Limbs)
	r2w := wordsOf(r2.Mod(r2, p))
	rSquareLimbs = toLimbs(&r2w)
	modInv64 = modWords[0]
	for range 5 { // Newton iteration from 3 correct bits: 6, 12, 24, 48, 96
		modInv64 *= 2 - modWords[0]*modInv64
	}
}

func wordsOf(x *big.Int) (w fp.Element) {
	var b [8 * fp.Limbs]byte
	x.FillBytes(b[:])
	for i := range w {
		w[i] = binary.BigEndian.Uint64(b[8*(fp.Limbs-1-i):])
	}
	return w
}

func toLimbs(w *fp.Element) (a invLimbsT) {
	for i := range a {
		bit := i * invBatch
		word, shift := bit/64, uint(bit%64)
		v := w[word] >> shift
		if shift > 64-invBatch && word+1 < fp.Limbs {
			v |= w[word+1] << (64 - shift)
		}
		a[i] = int64(v & invMask)
	}
	return a
}

// fromLimbs returns the value of a modulo 2^(64*fp.Limbs).
func fromLimbs(a *invLimbsT) (w fp.Element) {
	for i := range a {
		bit := i * invBatch
		word, shift := bit/64, uint(bit%64)
		w[word] |= uint64(a[i]) << shift
		if word+1 < fp.Limbs && shift > 0 {
			w[word+1] |= uint64(a[i]) >> (64 - shift)
		}
	}
	return w
}

type int128 struct{ hi, lo uint64 }

func smul(a, b int64) int128 {
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	hi -= uint64(a>>63)&uint64(b) + uint64(b>>63)&uint64(a)
	return int128{hi, lo}
}

// smulPos is smul for b >= 0.
func smulPos(a, b int64) int128 {
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	hi -= uint64(a>>63) & uint64(b)
	return int128{hi, lo}
}

func (x int128) add(y int128) int128 {
	lo, c := bits.Add64(x.lo, y.lo, 0)
	return int128{x.hi + y.hi + c, lo}
}

// shr shifts x right by invBatch bits, keeping the sign.
func (x int128) shr() int128 {
	return int128{uint64(int64(x.hi) >> invBatch), x.lo>>invBatch | x.hi<<(64-invBatch)}
}

func (x int128) low() int64 { return int64(x.lo & invMask) }

// divsteps runs invBatch divsteps from delta and the low bits of f and g, f odd.
// It returns the transition matrix [u v; q r] scaled by 2^62 and the new delta.
func divsteps(delta int, f, g uint64) (u, v, q, r int64, _ int) {
	u, r = 1, 1
	left := invBatch
	for {
		// While g is even, a divstep is (delta, f, g) -> (1 + delta, f, g/2).
		zeros := bits.TrailingZeros64(g|^uint64(0)<<(left&63)) & 63
		g >>= zeros
		u <<= zeros
		v <<= zeros
		delta += zeros
		left -= zeros
		if left == 0 {
			return u, v, q, r, delta
		}
		// For odd g: swap (delta, f, g) -> (-delta, g, -f) if delta > 0, then eliminate.
		negG := -g
		if delta > 0 {
			delta = -delta
			negG = f
			f = g
			g = -negG
			u, q = q, -u
			v, r = r, -v
		}
		// The next min(1-delta, left) divsteps are eliminations. The first k <= 6 of them add
		// m*f to g for m = -g*f^-1 mod 2^k: an odd f is its own inverse mod 2^3, and one Newton
		// step gives f^-1 = f*(2-f*f) mod 2^6.
		k := min(1-delta, left, 6)
		m := negG * f * (2 - f*f) & (1<<(k&63) - 1)
		g += m * f
		q += int64(m) * u
		r += int64(m) * v
	}
}

// updateFG sets [f, g] = [u v; q r]*[f, g] / 2^62 on the first size limbs.
func updateFG(f, g *invLimbsT, size int, u, v, q, r int64) {
	if size == 1 {
		f[0], g[0] = int64(smul(u, f[0]).add(smul(v, g[0])).shr().lo), int64(smul(q, f[0]).add(smul(r, g[0])).shr().lo)
		return
	}
	cf := smulPos(u, f[0]).add(smulPos(v, g[0])).shr()
	cg := smulPos(q, f[0]).add(smulPos(r, g[0])).shr()
	for i := 1; i < size-1; i++ {
		cf = cf.add(smulPos(u, f[i])).add(smulPos(v, g[i]))
		cg = cg.add(smulPos(q, f[i])).add(smulPos(r, g[i]))
		f[i-1], g[i-1] = cf.low(), cg.low()
		cf, cg = cf.shr(), cg.shr()
	}
	top := size - 1
	cf = cf.add(smul(u, f[top])).add(smul(v, g[top]))
	cg = cg.add(smul(q, f[top])).add(smul(r, g[top]))
	f[top-1], g[top-1] = cf.low(), cg.low()
	f[top], g[top] = int64(cf.shr().lo), int64(cg.shr().lo)
}

// updateVR sets [vn, rn] = ([u v; q r]*[vn, rn] + p*[mv, mr]) / 2^62, with mv and mr making the
// division exact. Inputs and results are in (-2p, p).
func updateVR(vn, rn *invLimbsT, u, v, q, r int64) {
	vnSign, rnSign := vn[invLimbs-1]>>63, rn[invLimbs-1]>>63
	mv := u&vnSign + v&rnSign
	mr := q&vnSign + r&rnSign
	cv := smulPos(u, vn[0]).add(smulPos(v, rn[0]))
	cr := smulPos(q, vn[0]).add(smulPos(r, rn[0]))
	mv -= int64((modInv64*cv.lo + uint64(mv)) & invMask)
	mr -= int64((modInv64*cr.lo + uint64(mr)) & invMask)
	cv = cv.add(smulPos(mv, modLimbs[0])).shr()
	cr = cr.add(smulPos(mr, modLimbs[0])).shr()
	for i := 1; i < invLimbs-1; i++ {
		cv = cv.add(smulPos(u, vn[i])).add(smulPos(v, rn[i])).add(smulPos(mv, modLimbs[i]))
		cr = cr.add(smulPos(q, vn[i])).add(smulPos(r, rn[i])).add(smulPos(mr, modLimbs[i]))
		vn[i-1], rn[i-1] = cv.low(), cr.low()
		cv, cr = cv.shr(), cr.shr()
	}
	const top = invLimbs - 1
	cv = cv.add(smul(u, vn[top])).add(smul(v, rn[top])).add(smulPos(mv, modLimbs[top]))
	cr = cr.add(smul(q, vn[top])).add(smul(r, rn[top])).add(smulPos(mr, modLimbs[top]))
	vn[top-1], rn[top-1] = cv.low(), cr.low()
	vn[top], rn[top] = int64(cv.shr().lo), int64(cr.shr().lo)
}

// inverse sets z = 1/x in Montgomery form, or 0 for x = 0. It runs in variable time.
func inverse(z, x *fp.Element) {
	if x.IsZero() {
		*z = fp.Element{}
		return
	}
	// Inverting xR and scaling by R^2 gives x^-1 R. vn*x = R^2*f and rn*x = R^2*g mod p.
	delta := 1
	f, g := modLimbs, toLimbs(x)
	var vn invLimbsT
	rn := rSquareLimbs
	size := invLimbs
	for {
		u, v, q, r, d := divsteps(delta, uint64(f[0]), uint64(g[0]))
		delta = d
		updateFG(&f, &g, size, u, v, q, r)
		updateVR(&vn, &rn, u, v, q, r)
		var gAny int64
		for _, l := range g[:size] {
			gAny |= l
		}
		if gAny == 0 {
			break
		}
		// Drop the top limbs of f and g when both only extend the sign of the limbs below.
		ft, gt := f[size-1], g[size-1]
		if size >= 2 && (ft == 0 || ft == -1) && (gt == 0 || gt == -1) {
			f[size-2] += ft << invBatch
			g[size-2] += gt << invBatch
			size--
		}
	}

	// Now f = +-1, as gcd(x, p) = 1, and vn = +-x^-1 R in (-2p, p).
	w := fromLimbs(&vn)
	for range 2 {
		if int64(w[fp.Limbs-1]) < 0 {
			w = addWords(w, modWords)
		}
	}
	if f[size-1] < 0 {
		w.Neg(&w)
	}
	*z = w
}

func addWords(a, b fp.Element) (s fp.Element) {
	var c uint64
	for i := range s {
		s[i], c = bits.Add64(a[i], b[i], c)
	}
	return s
}
