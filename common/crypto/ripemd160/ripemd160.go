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

// Package ripemd160 computes RIPEMD-160 without allocations. The block function is the one of
// golang.org/x/crypto/ripemd160, unrolled: constant word indices and rotations, and each step
// renames the working variables instead of moving them.
package ripemd160

import (
	"encoding/binary"
	"math/bits"
)

const Size = 20

// Sum returns the RIPEMD-160 digest of data.
func Sum(data []byte) (out [Size]byte) {
	s := [5]uint32{0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0}
	n := len(data)
	for ; len(data) >= 64; data = data[64:] {
		block(&s, data)
	}
	var tail [128]byte
	k := copy(tail[:], data)
	tail[k] = 0x80
	end := 64
	if k >= 56 {
		end = 128
	}
	binary.LittleEndian.PutUint64(tail[end-8:], uint64(n)<<3)
	block(&s, tail[:])
	if end == 128 {
		block(&s, tail[64:])
	}
	for i, v := range s {
		binary.LittleEndian.PutUint32(out[4*i:], v)
	}
	return out
}

// block hashes the first 64 bytes of p into s.
func block(s *[5]uint32, p []byte) {
	_ = p[63]
	var x [16]uint32
	for i := range x {
		x[i] = binary.LittleEndian.Uint32(p[4*i:])
	}

	a, b, c, d, e := s[0], s[1], s[2], s[3], s[4]
	aa, bb, cc, dd, ee := a, b, c, d, e

	a = bits.RotateLeft32(a+(b^c^d)+x[0], 11) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+(bb^(cc|^dd))+x[5]+0x50a28be6, 8) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+(a^b^c)+x[1], 14) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+(aa^(bb|^cc))+x[14]+0x50a28be6, 9) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+(e^a^b)+x[2], 15) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+(ee^(aa|^bb))+x[7]+0x50a28be6, 9) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+(d^e^a)+x[3], 12) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+(dd^(ee|^aa))+x[0]+0x50a28be6, 11) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+(c^d^e)+x[4], 5) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+(cc^(dd|^ee))+x[9]+0x50a28be6, 13) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+(b^c^d)+x[5], 8) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+(bb^(cc|^dd))+x[2]+0x50a28be6, 15) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+(a^b^c)+x[6], 7) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+(aa^(bb|^cc))+x[11]+0x50a28be6, 15) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+(e^a^b)+x[7], 9) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+(ee^(aa|^bb))+x[4]+0x50a28be6, 5) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+(d^e^a)+x[8], 11) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+(dd^(ee|^aa))+x[13]+0x50a28be6, 7) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+(c^d^e)+x[9], 13) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+(cc^(dd|^ee))+x[6]+0x50a28be6, 7) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+(b^c^d)+x[10], 14) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+(bb^(cc|^dd))+x[15]+0x50a28be6, 8) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+(a^b^c)+x[11], 15) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+(aa^(bb|^cc))+x[8]+0x50a28be6, 11) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+(e^a^b)+x[12], 6) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+(ee^(aa|^bb))+x[1]+0x50a28be6, 14) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+(d^e^a)+x[13], 7) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+(dd^(ee|^aa))+x[10]+0x50a28be6, 14) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+(c^d^e)+x[14], 9) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+(cc^(dd|^ee))+x[3]+0x50a28be6, 12) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+(b^c^d)+x[15], 8) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+(bb^(cc|^dd))+x[12]+0x50a28be6, 6) + ee
	cc = bits.RotateLeft32(cc, 10)

	e = bits.RotateLeft32(e+(a&b|^a&c)+x[7]+0x5a827999, 7) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+(aa&cc|bb&^cc)+x[6]+0x5c4dd124, 9) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+(e&a|^e&b)+x[4]+0x5a827999, 6) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+(ee&bb|aa&^bb)+x[11]+0x5c4dd124, 13) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+(d&e|^d&a)+x[13]+0x5a827999, 8) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+(dd&aa|ee&^aa)+x[3]+0x5c4dd124, 15) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+(c&d|^c&e)+x[1]+0x5a827999, 13) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+(cc&ee|dd&^ee)+x[7]+0x5c4dd124, 7) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+(b&c|^b&d)+x[10]+0x5a827999, 11) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+(bb&dd|cc&^dd)+x[0]+0x5c4dd124, 12) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+(a&b|^a&c)+x[6]+0x5a827999, 9) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+(aa&cc|bb&^cc)+x[13]+0x5c4dd124, 8) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+(e&a|^e&b)+x[15]+0x5a827999, 7) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+(ee&bb|aa&^bb)+x[5]+0x5c4dd124, 9) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+(d&e|^d&a)+x[3]+0x5a827999, 15) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+(dd&aa|ee&^aa)+x[10]+0x5c4dd124, 11) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+(c&d|^c&e)+x[12]+0x5a827999, 7) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+(cc&ee|dd&^ee)+x[14]+0x5c4dd124, 7) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+(b&c|^b&d)+x[0]+0x5a827999, 12) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+(bb&dd|cc&^dd)+x[15]+0x5c4dd124, 7) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+(a&b|^a&c)+x[9]+0x5a827999, 15) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+(aa&cc|bb&^cc)+x[8]+0x5c4dd124, 12) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+(e&a|^e&b)+x[5]+0x5a827999, 9) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+(ee&bb|aa&^bb)+x[12]+0x5c4dd124, 7) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+(d&e|^d&a)+x[2]+0x5a827999, 11) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+(dd&aa|ee&^aa)+x[4]+0x5c4dd124, 6) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+(c&d|^c&e)+x[14]+0x5a827999, 7) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+(cc&ee|dd&^ee)+x[9]+0x5c4dd124, 15) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+(b&c|^b&d)+x[11]+0x5a827999, 13) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+(bb&dd|cc&^dd)+x[1]+0x5c4dd124, 13) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+(a&b|^a&c)+x[8]+0x5a827999, 12) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+(aa&cc|bb&^cc)+x[2]+0x5c4dd124, 11) + dd
	bb = bits.RotateLeft32(bb, 10)

	d = bits.RotateLeft32(d+((e|^a)^b)+x[3]+0x6ed9eba1, 11) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+((ee|^aa)^bb)+x[15]+0x6d703ef3, 9) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+((d|^e)^a)+x[10]+0x6ed9eba1, 13) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+((dd|^ee)^aa)+x[5]+0x6d703ef3, 7) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+((c|^d)^e)+x[14]+0x6ed9eba1, 6) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+((cc|^dd)^ee)+x[1]+0x6d703ef3, 15) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+((b|^c)^d)+x[4]+0x6ed9eba1, 7) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+((bb|^cc)^dd)+x[3]+0x6d703ef3, 11) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+((a|^b)^c)+x[9]+0x6ed9eba1, 14) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+((aa|^bb)^cc)+x[7]+0x6d703ef3, 8) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+((e|^a)^b)+x[15]+0x6ed9eba1, 9) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+((ee|^aa)^bb)+x[14]+0x6d703ef3, 6) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+((d|^e)^a)+x[8]+0x6ed9eba1, 13) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+((dd|^ee)^aa)+x[6]+0x6d703ef3, 6) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+((c|^d)^e)+x[1]+0x6ed9eba1, 15) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+((cc|^dd)^ee)+x[9]+0x6d703ef3, 14) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+((b|^c)^d)+x[2]+0x6ed9eba1, 14) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+((bb|^cc)^dd)+x[11]+0x6d703ef3, 12) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+((a|^b)^c)+x[7]+0x6ed9eba1, 8) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+((aa|^bb)^cc)+x[8]+0x6d703ef3, 13) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+((e|^a)^b)+x[0]+0x6ed9eba1, 13) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+((ee|^aa)^bb)+x[12]+0x6d703ef3, 5) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+((d|^e)^a)+x[6]+0x6ed9eba1, 6) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+((dd|^ee)^aa)+x[2]+0x6d703ef3, 14) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+((c|^d)^e)+x[13]+0x6ed9eba1, 5) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+((cc|^dd)^ee)+x[10]+0x6d703ef3, 13) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+((b|^c)^d)+x[11]+0x6ed9eba1, 12) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+((bb|^cc)^dd)+x[0]+0x6d703ef3, 13) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+((a|^b)^c)+x[5]+0x6ed9eba1, 7) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+((aa|^bb)^cc)+x[4]+0x6d703ef3, 7) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+((e|^a)^b)+x[12]+0x6ed9eba1, 5) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+((ee|^aa)^bb)+x[13]+0x6d703ef3, 5) + cc
	aa = bits.RotateLeft32(aa, 10)

	c = bits.RotateLeft32(c+(d&a|e&^a)+x[1]+0x8f1bbcdc, 11) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+(dd&ee|^dd&aa)+x[8]+0x7a6d76e9, 15) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+(c&e|d&^e)+x[9]+0x8f1bbcdc, 12) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+(cc&dd|^cc&ee)+x[6]+0x7a6d76e9, 5) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+(b&d|c&^d)+x[11]+0x8f1bbcdc, 14) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+(bb&cc|^bb&dd)+x[4]+0x7a6d76e9, 8) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+(a&c|b&^c)+x[10]+0x8f1bbcdc, 15) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+(aa&bb|^aa&cc)+x[1]+0x7a6d76e9, 11) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+(e&b|a&^b)+x[0]+0x8f1bbcdc, 14) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+(ee&aa|^ee&bb)+x[3]+0x7a6d76e9, 14) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+(d&a|e&^a)+x[8]+0x8f1bbcdc, 15) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+(dd&ee|^dd&aa)+x[11]+0x7a6d76e9, 14) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+(c&e|d&^e)+x[12]+0x8f1bbcdc, 9) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+(cc&dd|^cc&ee)+x[15]+0x7a6d76e9, 6) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+(b&d|c&^d)+x[4]+0x8f1bbcdc, 8) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+(bb&cc|^bb&dd)+x[0]+0x7a6d76e9, 14) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+(a&c|b&^c)+x[13]+0x8f1bbcdc, 9) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+(aa&bb|^aa&cc)+x[5]+0x7a6d76e9, 6) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+(e&b|a&^b)+x[3]+0x8f1bbcdc, 14) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+(ee&aa|^ee&bb)+x[12]+0x7a6d76e9, 9) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+(d&a|e&^a)+x[7]+0x8f1bbcdc, 5) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+(dd&ee|^dd&aa)+x[2]+0x7a6d76e9, 12) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+(c&e|d&^e)+x[15]+0x8f1bbcdc, 6) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+(cc&dd|^cc&ee)+x[13]+0x7a6d76e9, 9) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+(b&d|c&^d)+x[14]+0x8f1bbcdc, 8) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+(bb&cc|^bb&dd)+x[9]+0x7a6d76e9, 12) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+(a&c|b&^c)+x[5]+0x8f1bbcdc, 6) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+(aa&bb|^aa&cc)+x[7]+0x7a6d76e9, 5) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+(e&b|a&^b)+x[6]+0x8f1bbcdc, 5) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+(ee&aa|^ee&bb)+x[10]+0x7a6d76e9, 15) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+(d&a|e&^a)+x[2]+0x8f1bbcdc, 12) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+(dd&ee|^dd&aa)+x[14]+0x7a6d76e9, 8) + bb
	ee = bits.RotateLeft32(ee, 10)

	b = bits.RotateLeft32(b+(c^(d|^e))+x[4]+0xa953fd4e, 9) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+(cc^dd^ee)+x[12], 8) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+(b^(c|^d))+x[0]+0xa953fd4e, 15) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+(bb^cc^dd)+x[15], 5) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+(a^(b|^c))+x[5]+0xa953fd4e, 5) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+(aa^bb^cc)+x[10], 12) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+(e^(a|^b))+x[9]+0xa953fd4e, 11) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+(ee^aa^bb)+x[4], 9) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+(d^(e|^a))+x[7]+0xa953fd4e, 6) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+(dd^ee^aa)+x[1], 12) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+(c^(d|^e))+x[12]+0xa953fd4e, 8) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+(cc^dd^ee)+x[5], 5) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+(b^(c|^d))+x[2]+0xa953fd4e, 13) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+(bb^cc^dd)+x[8], 14) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+(a^(b|^c))+x[10]+0xa953fd4e, 12) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+(aa^bb^cc)+x[7], 6) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+(e^(a|^b))+x[14]+0xa953fd4e, 5) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+(ee^aa^bb)+x[6], 8) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+(d^(e|^a))+x[1]+0xa953fd4e, 12) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+(dd^ee^aa)+x[2], 13) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+(c^(d|^e))+x[3]+0xa953fd4e, 13) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+(cc^dd^ee)+x[13], 6) + aa
	dd = bits.RotateLeft32(dd, 10)
	a = bits.RotateLeft32(a+(b^(c|^d))+x[8]+0xa953fd4e, 14) + e
	c = bits.RotateLeft32(c, 10)
	aa = bits.RotateLeft32(aa+(bb^cc^dd)+x[14], 5) + ee
	cc = bits.RotateLeft32(cc, 10)
	e = bits.RotateLeft32(e+(a^(b|^c))+x[11]+0xa953fd4e, 11) + d
	b = bits.RotateLeft32(b, 10)
	ee = bits.RotateLeft32(ee+(aa^bb^cc)+x[0], 15) + dd
	bb = bits.RotateLeft32(bb, 10)
	d = bits.RotateLeft32(d+(e^(a|^b))+x[6]+0xa953fd4e, 8) + c
	a = bits.RotateLeft32(a, 10)
	dd = bits.RotateLeft32(dd+(ee^aa^bb)+x[3], 13) + cc
	aa = bits.RotateLeft32(aa, 10)
	c = bits.RotateLeft32(c+(d^(e|^a))+x[15]+0xa953fd4e, 5) + b
	e = bits.RotateLeft32(e, 10)
	cc = bits.RotateLeft32(cc+(dd^ee^aa)+x[9], 11) + bb
	ee = bits.RotateLeft32(ee, 10)
	b = bits.RotateLeft32(b+(c^(d|^e))+x[13]+0xa953fd4e, 6) + a
	d = bits.RotateLeft32(d, 10)
	bb = bits.RotateLeft32(bb+(cc^dd^ee)+x[11], 11) + aa
	dd = bits.RotateLeft32(dd, 10)

	dd += c + s[1]
	s[1] = s[2] + d + ee
	s[2] = s[3] + e + aa
	s[3] = s[4] + a + bb
	s[4] = s[0] + b + cc
	s[0] = dd
}
