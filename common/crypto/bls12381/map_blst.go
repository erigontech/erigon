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

//go:build cgo && (amd64 || arm64)

package bls12381

/*
#include <stdint.h>

// The blst types for 64-bit limbs, declared here because the blst Go module
// does not export its header path. The functions are linked from that module.
typedef struct { uint64_t l[6]; } blst_fp;
typedef struct { blst_fp fp[2]; } blst_fp2;
typedef struct { blst_fp2 x, y, z; } blst_p2;

void blst_fp_from_bendian(blst_fp *ret, const uint8_t a[48]);
void blst_map_to_g2(blst_p2 *out, const blst_fp2 *u, const blst_fp2 *v);
void blst_p2_serialize(uint8_t out[192], const blst_p2 *in);
*/
import "C"

import (
	"unsafe"

	bls12381 "github.com/consensys/gnark-crypto/ecc/bls12-381"
	_ "github.com/supranational/blst/bindings/go"
)

// MapToG2 is bls12381.MapToG2 computed by blst, which is faster at this map.
func MapToG2(u bls12381.E2) (p bls12381.G2Affine) {
	a0, a1 := u.A0.Bytes(), u.A1.Bytes()
	var in C.blst_fp2
	C.blst_fp_from_bendian(&in.fp[0], (*C.uint8_t)(unsafe.Pointer(&a0[0])))
	C.blst_fp_from_bendian(&in.fp[1], (*C.uint8_t)(unsafe.Pointer(&a1[0])))
	var out C.blst_p2
	C.blst_map_to_g2(&out, &in, nil)
	var b [192]byte
	C.blst_p2_serialize((*C.uint8_t)(unsafe.Pointer(&b[0])), &out)
	const infinityFlag = 0x40
	if b[0]&infinityFlag != 0 {
		return p
	}
	p.X.A1.SetBytes(b[0:48])
	p.X.A0.SetBytes(b[48:96])
	p.Y.A1.SetBytes(b[96:144])
	p.Y.A0.SetBytes(b[144:192])
	return p
}
