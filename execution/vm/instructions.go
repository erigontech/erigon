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
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func opAdd(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	y.Add(x, y)
	return pc, nil, nil
}

func stAdd(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", ADD, &x, &y)
}

func opSub(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	y.Sub(x, y)
	return pc, nil, nil
}

func stSub(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", SUB, &x, &y)
}

func opMul(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	y.Mul(x, y)
	return pc, nil, nil
}

func stMul(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", MUL, &x, &y)
}

func opDiv(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	y.Div(x, y)
	return pc, nil, nil
}

func stDiv(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", DIV, &x, &y)
}

func opSdiv(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	y.SDiv(x, y)
	return pc, nil, nil
}

func stSdiv(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", SDIV, &x, &y)
}

func opMod(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	y.Mod(x, y)
	return pc, nil, nil
}

func stMod(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", MOD, &x, &y)
}

func opSmod(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	y.SMod(x, y)
	return pc, nil, nil
}

func stSmod(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", SMOD, &x, &y)
}

func opExp(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	base, exponent := scope.Stack.pop1Peek1()
	switch {
	case exponent.IsZero():
		// x ^ 0 == 1
		exponent.SetOne()
	case base.IsZero():
		// 0 ^ y, if y != 0, == 0
		exponent.Clear()
	case exponent.LtUint64(2): // exponent == 1
		// x ^ 1 == x
		exponent.Set(base)
	case base.LtUint64(2): // base == 1
		// 1 ^ y == 1
		exponent.SetOne()
	case base.LtUint64(3): // base == 2
		if exponent.LtUint64(256) {
			n := uint(exponent.Uint64())
			exponent.SetOne()
			exponent.Lsh(exponent, n)
		} else {
			exponent.Clear()
		}
	case base[0]&base[1]&base[2]&base[3] == math.MaxUint64:
		if exponent[0]&1 == 0 {
			exponent.SetOne()
		} else {
			exponent.SetAllOne()
		}
	case base[0]&1 != 0 && !exponent.IsUint64():
		expOdd(exponent, base, exponent)
	case base.IsUint64() && exponent.LtUint64(64) && uint64(base.BitLen())*exponent.Uint64() <= 64:
		result, factor, power := uint64(1), base.Uint64(), exponent.Uint64()
		for power != 0 {
			if power&1 != 0 {
				result *= factor
			}
			factor *= factor
			power >>= 1
		}
		exponent.SetUint64(result)
	case base[0]&1 == 0 && expEven(exponent, base, exponent):
	default:
		exponent.Exp(base, exponent)
	}
	return pc, nil, nil
}

// expEven sets z = b**e mod 2**256 for even b = 2**k * m with odd m, and e >= 2, when the result is zero
// (k*e >= 256) or a shift (m = 1), and reports whether it did.
func expEven(z, b, e *uint256.Int) bool {
	if !e.LtUint64(256) {
		z.Clear()
		return true
	}
	i := 0
	for b[i] == 0 {
		i++
	}
	k := uint64(i*64 + bits.TrailingZeros64(b[i]))
	switch n := k * e.Uint64(); {
	case n >= 256:
		z.Clear()
	case b.BitLen() == int(k)+1:
		z.SetOne().Lsh(z, uint(n))
	default:
		return false
	}
	return true
}

// expOdd sets z = b**e mod 2**256 for odd b. Then p = b**(2**62) = 1 + u with u = 0 mod 2**64,
// so p**h = 1 + h*u + C(h,2)*u**2 + C(h,3)*u**3 replaces the remaining squarings.
func expOdd(z, b, e *uint256.Int) {
	res, p := uint256.Int{1}, *b
	for i := range 62 {
		if e[0]>>i&1 != 0 {
			res.Mul(&res, &p)
		}
		p.Mul(&p, &p)
	}
	var h, u, h1, h2, c2, poly uint256.Int
	h.Rsh(e, 62)
	u.SubUint64(&p, 1)
	h1.SubUint64(&h, 1)
	h2.SubUint64(&h, 2)
	c2.Mul(&h, &h1)
	poly.Mul(&c2, &h2)
	c3 := poly.Rsh(&poly, 1)[0] * 0xaaaaaaaaaaaaaaab // C(h,3) mod 2**64; 0xaa..ab = 3**-1 mod 2**64
	c2.Rsh(&c2, 1)
	poly = uint256.Int{c3}
	poly.Mul(&poly, &u).Add(&poly, &c2)
	poly.Mul(&poly, &u).Add(&poly, &h)
	poly.Mul(&poly, &u).AddUint64(&poly, 1)
	z.Mul(&res, &poly)
}

func opSignExtend(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	back, x := scope.Stack.pop1Peek1()
	// uint256.ExtendSign in place: run's case holds the whole body, with no call and no copy of x onto itself.
	if back.LtUint64(31) {
		word, shift := back[0]>>3, (back[0]&7)<<3
		w := x[word&3]
		sext := uint64(int64(int8(w>>shift))) << shift
		x[word&3] = sext | w&^(math.MaxUint64<<shift)
		fill := uint64(int64(sext) >> 63)
		switch word {
		case 0:
			x[1], x[2], x[3] = fill, fill, fill
		case 1:
			x[2], x[3] = fill, fill
		case 2:
			x[3] = fill
		}
	}
	return pc, nil, nil
}

func opNot(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x := scope.Stack.peek()
	x.Not(x)
	return pc, nil, nil
}

func stNot(_ uint64, scope *CallContext) string {
	x := scope.Stack.peek()
	return fmt.Sprintf("%s %d", NOT.String(), x)
}

func opLt(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	if x.Lt(y) {
		y.SetOne()
	} else {
		y.Clear()
	}
	return pc, nil, nil
}

func stLt(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", LT, &x, &y)
}

func opGt(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	if x.Gt(y) {
		y.SetOne()
	} else {
		y.Clear()
	}
	return pc, nil, nil
}

func stGt(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", GT, &x, &y)
}

func opSlt(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	if x.Slt(y) {
		y.SetOne()
	} else {
		y.Clear()
	}
	return pc, nil, nil
}

func stSlt(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", SLT, &x, &y)
}

func opSgt(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	if x.Sgt(y) {
		y.SetOne()
	} else {
		y.Clear()
	}
	return pc, nil, nil
}

func stSgt(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", SGT, &x, &y)
}

func opEq(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	if x.Eq(y) {
		y.SetOne()
	} else {
		y.Clear()
	}
	return pc, nil, nil
}

func stEq(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", EQ, &x, &y)
}

func opIszero(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x := scope.Stack.peek()
	if x.IsZero() {
		x.SetOne()
	} else {
		x.Clear()
	}
	return pc, nil, nil
}

func stIsZero(_ uint64, scope *CallContext) string {
	x := scope.Stack.data[scope.Stack.top-1]
	return fmt.Sprintf("%s %d", ISZERO, &x)
}

func opAnd(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	y.And(x, y)
	return pc, nil, nil
}

func stAnd(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", AND, &x, &y)
}

func opOr(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	y.Or(x, y)
	return pc, nil, nil
}

func stOr(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", OR, &x, &y)
}

func opXor(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y := scope.Stack.pop1Peek1()
	y.Xor(x, y)
	return pc, nil, nil
}

func stXor(_ uint64, scope *CallContext) string {
	x, y := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", XOR, &x, &y)
}

func opByte(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	th, val := scope.Stack.pop1Peek1()
	val.Byte(th)
	return pc, nil, nil
}

func opAddmod(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y, z := scope.Stack.pop2Peek1()
	z.AddMod(x, y, z)
	return pc, nil, nil
}

func stAddmod(_ uint64, scope *CallContext) string {
	x, y, z := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2], scope.Stack.data[scope.Stack.top-3]
	return fmt.Sprintf("%s %d %d %d", ADDMOD, &x, &y, &z)
}

func opMulmod(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x, y, z := scope.Stack.pop2Peek1()
	if z[3] == 0 {
		z.MulMod(x, y, z)
		return pc, nil, nil
	}
	if *z != scope.mulmodModulus {
		// mulDiv takes the high half of a product modulo 2^256-1: MulMod reduces it with one fold,
		// and the reciprocal cache keeps the modulus the contract divides by.
		if z[0]&z[1]&z[2]&z[3] == math.MaxUint64 {
			z.MulMod(x, y, z)
			return pc, nil, nil
		}
		if x.IsZero() || y.IsZero() {
			z.Clear()
			return pc, nil, nil
		}
		scope.mulmodModulus, scope.mulmodReciprocal = *z, uint256.Reciprocal(z)
	}
	z.MulModWithReciprocal(x, y, z, &scope.mulmodReciprocal)
	return pc, nil, nil
}

func stMulmod(_ uint64, scope *CallContext) string {
	x, y, z := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2], scope.Stack.data[scope.Stack.top-3]
	return fmt.Sprintf("%s %d %d %d", MULMOD, &x, &y, &z)
}

// opSHL implements Shift Left
// The SHL instruction (shift left) pops 2 values from the stack, first arg1 and then arg2,
// and pushes on the stack arg2 shifted to the left by arg1 number of bits.
func opSHL(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	// Note, second operand is left in the stack; accumulate result into it, and no need to push it afterwards
	shift, value := scope.Stack.pop1Peek1()
	switch {
	case shift.LtUint64(64):
		// uint256.Lsh in place for a shift within a word, from the top word: run's case holds the body, with no
		// call and no copy of value onto itself.
		n := shift[0] & 63
		value[3] = value[3]<<n | value[2]>>1>>(63-n)
		value[2] = value[2]<<n | value[1]>>1>>(63-n)
		value[1] = value[1]<<n | value[0]>>1>>(63-n)
		value[0] <<= n
	case shift.LtUint64(256):
		value.Lsh(value, uint(shift.Uint64()))
	default:
		value.Clear()
	}
	return pc, nil, nil
}

// opSHR implements Logical Shift Right
// The SHR instruction (logical shift right) pops 2 values from the stack, first arg1 and then arg2,
// and pushes on the stack arg2 shifted to the right by arg1 number of bits with zero fill.
func opSHR(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	// Note, second operand is left in the stack; accumulate result into it, and no need to push it afterwards
	shift, value := scope.Stack.pop1Peek1()
	switch {
	case shift.LtUint64(64):
		// uint256.Rsh in place for a shift within a word, as in opSHL, from word 0.
		n := shift[0] & 63
		value[0] = value[0]>>n | value[1]<<1<<(63-n)
		value[1] = value[1]>>n | value[2]<<1<<(63-n)
		value[2] = value[2]>>n | value[3]<<1<<(63-n)
		value[3] >>= n
	case shift.LtUint64(256):
		value.Rsh(value, uint(shift.Uint64()))
	default:
		value.Clear()
	}
	return pc, nil, nil
}

// opSAR implements Arithmetic Shift Right
// The SAR instruction (arithmetic shift right) pops 2 values from the stack, first arg1 and then arg2,
// and pushes on the stack arg2 shifted to the right by arg1 number of bits with sign extension.
func opSAR(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	shift, value := scope.Stack.pop1Peek1()
	if shift.GtUint64(255) {
		if value.Sign() >= 0 {
			value.Clear()
		} else {
			// Max negative shift: all bits set
			value.SetAllOne()
		}
		return pc, nil, nil
	}
	n := uint(shift.Uint64())
	value.SRsh(value, n)
	return pc, nil, nil
}

func opKeccak256(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	offset, size := scope.Stack.pop1Peek1()
	keccakWord(size, scope.Memory.GetPtr(offset.Uint64(), size.Uint64()))
	return pc, nil, nil
}

// keccakWord sets z to the Keccak-256 hash of data.
func keccakWord(z *uint256.Int, data []byte) {
	hash := crypto.Keccak256Hash(data)
	z.SetBytes32(hash[:])
}

func (ctx *CallContext) addressWord(index addressWordIndex, address accounts.Address) *uint256.Int {
	if !ctx.addressWordsSet[index] {
		ctx.fillAddressWord(index, address)
	}
	return &ctx.addressWords[index]
}

func (ctx *CallContext) fillAddressWord(index addressWordIndex, address accounts.Address) {
	value := address.Value()
	ctx.addressWords[index].SetBytes(value[:])
	ctx.addressWordsSet[index] = true
}

func opAddress(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.pushRef().Set(scope.addressWord(addressWordSelf, scope.Contract.Address()))
	return pc, nil, nil
}

func opBalance(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	address := scope.peekAddress(evm)
	slot := scope.Stack.peek()
	// BAL: BALANCE is a real state access per EIP-7928 — mark as non-revertable.
	evm.TransactionState().MarkAddressAccess(address, false)
	balance, err := evm.TransactionState().GetBalance(address)
	if err != nil {
		return pc, nil, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	slot.Set(&balance)
	return pc, nil, nil
}

func opOrigin(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.pushRef().Set(scope.addressWord(addressWordOrigin, evm.Origin))
	return pc, nil, nil
}

func opCaller(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.pushRef().Set(scope.addressWord(addressWordCaller, scope.Contract.Caller()))
	return pc, nil, nil
}

func stCaller(_ uint64, scope *CallContext) string {
	caller := scope.Contract.Caller().Value()
	return fmt.Sprintf("%s (%d)", CALLER, new(uint256.Int).SetBytes(caller[:]))
}

func opCallValue(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.push(scope.Contract.value)
	return pc, nil, nil
}

func opCallDataLoad(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	x := scope.Stack.peek()
	offset, overflow := x.Uint64WithOverflow()
	if overflow {
		x.Clear()
		return pc, nil, nil
	}
	// Common case: 32 bytes are in range, so skip getData's bounds checks and
	// RightPadBytes' allocation.
	if end := offset + 32; end >= offset && end <= uint64(len(scope.input)) {
		x.SetBytes32(scope.input[offset:end])
		return pc, nil, nil
	}
	// Past the end of calldata the word is all zeros; Clear avoids the 32-byte
	// allocation RightPadBytes would make on every op.
	if offset >= uint64(len(scope.input)) {
		x.Clear()
		return pc, nil, nil
	}
	x.SetBytes(getData(scope.input, offset, 32))
	return pc, nil, nil
}

func stCallDataLoad(_ uint64, scope *CallContext) string {
	x := *scope.Stack.peek()
	var data []byte
	if offset, overflow := x.Uint64WithOverflow(); !overflow {
		data = getData(scope.input, offset, 32)
	}

	return fmt.Sprintf("%s %d (%x)", CALLDATALOAD, &x, data)
}

func opCallDataSize(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.pushRef().SetUint64(uint64(len(scope.input)))
	return pc, nil, nil
}

func stCallDataSize(_ uint64, scope *CallContext) string {
	return fmt.Sprintf("%s (%d)", CALLDATASIZE, new(uint256.Int).SetUint64(uint64(len(scope.input))))
}

func opCallDataCopy(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	memOffset, dataOffset, length := scope.Stack.pop3()
	dataOffset64, overflow := dataOffset.Uint64WithOverflow()
	if overflow {
		dataOffset64 = math.MaxUint64
	}
	// These values are checked for overflow during gas cost calculation
	memOffset64 := memOffset.Uint64()
	length64 := length.Uint64()
	scope.Memory.SetFromData(memOffset64, length64, dataOffset64, scope.input)
	return pc, nil, nil
}

func stCallDataCopy(_ uint64, scope *CallContext) string {
	var (
		memOffset  = scope.Stack.data[scope.Stack.top-1]
		dataOffset = scope.Stack.data[scope.Stack.top-2]
		length     = scope.Stack.data[scope.Stack.top-3]
	)
	dataOffset64, overflow := dataOffset.Uint64WithOverflow()
	if overflow {
		dataOffset64 = math.MaxUint64
	}
	return fmt.Sprintf("%s %d %d %d (%x)", CALLDATACOPY, memOffset.Uint64(), dataOffset64, length.Uint64(), getData(scope.input, dataOffset64, length.Uint64()))
}

func opReturnDataSize(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.pushRef().SetUint64(uint64(len(evm.returnData)))
	return pc, nil, nil
}

func opReturnDataCopy(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	memOffset, dataOffset, length := scope.Stack.pop3()

	offset64, overflow := dataOffset.Uint64WithOverflow()
	if overflow {
		return pc, nil, ErrReturnDataOutOfBounds
	}
	// dataOffset is popped, so its slot is dead — reuse it as the end accumulator
	end := dataOffset
	_, overflow = end.AddOverflow(end, length)
	if overflow {
		return pc, nil, ErrReturnDataOutOfBounds
	}

	end64, overflow := end.Uint64WithOverflow()
	if overflow || uint64(len(evm.returnData)) < end64 {
		return pc, nil, ErrReturnDataOutOfBounds
	}
	scope.Memory.Set(memOffset.Uint64(), length.Uint64(), evm.returnData[offset64:end64])
	return pc, nil, nil
}

func stReturnDataCopy(_ uint64, scope *CallContext) string {
	var (
		memOffset  = scope.Stack.data[scope.Stack.top-1]
		dataOffset = scope.Stack.data[scope.Stack.top-2]
		length     = scope.Stack.data[scope.Stack.top-3]
	)

	offset64, overflow := dataOffset.Uint64WithOverflow()
	if overflow {
		return fmt.Sprintf("%s %d %d %d (%s)", RETURNDATACOPY, memOffset.Uint64(), offset64, length.Uint64(), ErrReturnDataOutOfBounds)
	}
	// we can reuse dataOffset now (aliasing it for clarity)
	end := dataOffset
	_, overflow = end.AddOverflow(&dataOffset, &length)
	if overflow {
		return fmt.Sprintf("%s %d %d %d (%s)", RETURNDATACOPY, memOffset.Uint64(), offset64, length.Uint64(), ErrReturnDataOutOfBounds)
	}

	//end64, overflow := end.Uint64WithOverflow()
	//if overflow || uint64(len(interpreter.returnData)) < end64 {
	//	return fmt.Sprintf("%s %d %d %d (%s)", RETURNDATACOPY, memOffset.Uint64(), offset64, length.Uint64(), ErrReturnDataOutOfBounds)
	//}

	// return fmt.Sprintf("%s %d %d %d (%x)", RETURNDATACOPY, memOffset.Uint64(), offset64, length.Uint64(), interpreter.returnData[offset64:end64])
	return fmt.Sprintf("%s %d %d %d", RETURNDATACOPY, memOffset.Uint64(), offset64, length.Uint64())
}

func opExtCodeSize(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	addr := scope.peekAddress(evm)
	slot := scope.Stack.peek()
	// BAL: EXTCODESIZE is a real state access per EIP-7928.
	evm.TransactionState().MarkAddressAccess(addr, false)
	codeSize, err := evm.TransactionState().GetCodeSize(addr)
	if err != nil {
		return pc, nil, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	slot.SetUint64(uint64(codeSize))
	return pc, nil, nil
}

func opCodeSize(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.pushRef().SetUint64(uint64(len(scope.Contract.Code)))
	return pc, nil, nil
}

func opCodeCopy(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	memOffset, codeOffset, length := scope.Stack.pop3()
	uint64CodeOffset, overflow := codeOffset.Uint64WithOverflow()
	if overflow {
		uint64CodeOffset = math.MaxUint64
	}
	scope.Memory.SetFromData(memOffset.Uint64(), length.Uint64(), uint64CodeOffset, scope.Contract.Code)
	return pc, nil, nil
}

func opExtCodeCopy(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	addr := scope.peekAddress(evm)
	stack := &scope.Stack
	stack.drop() // consume addr
	memOffset, codeOffset, length := stack.pop3()
	// BAL: EXTCODECOPY is a real state access per EIP-7928.
	evm.TransactionState().MarkAddressAccess(addr, false)
	len64 := length.Uint64()

	codeOffset64, overflow := codeOffset.Uint64WithOverflow()
	if overflow {
		codeOffset64 = math.MaxUint64
	}
	if err := evm.TransactionState().ReadCodeSegmentTo(addr, codeOffset64, scope.Memory.GetPtr(memOffset.Uint64(), len64)); err != nil {
		return pc, nil, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
	}
	return pc, nil, nil
}

// opExtCodeHash returns the code hash of a specified account.
// There are several cases when the function is called, while we can relay everything
// to `TransactionState.GetCodeHash` to ensure the correctness.
//
//	(1) Caller tries to get the code hash of a normal contract account, state
//
// should return the relative code hash and set it as the result.
//
//	(2) Caller tries to get the code hash of a non-existent account, state should
//
// return common.Hash{} and zero will be set as the result.
//
//	(3) Caller tries to get the code hash for an account without contract code,
//
// state should return emptyCodeHash(0xc5d246...) as the result.
//
//	(4) Caller tries to get the code hash of a precompiled account, the result
//
// should be zero or emptyCodeHash.
//
// It is worth noting that in order to avoid unnecessary create and clean,
// all precompile accounts on mainnet have been transferred 1 wei, so the return
// here should be emptyCodeHash.
// If the precompile account is not transferred any amount on a private or
// customized chain, the return value will be zero.
//
//	(5) Caller tries to get the code hash for an account which is marked as suicided
//
// in the current transaction, the code hash of this account should be returned.
//
//	(6) Caller tries to get the code hash for an account which is marked as deleted,
//
// this account should be regarded as a non-existent account and zero should be returned.
//
//	(7) Caller tries to get the code hash of a delegated account, the result should be
//
// equal the result of calling extcodehash on the account directly.
func opExtCodeHash(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	address := scope.peekAddress(evm)
	slot := scope.Stack.peek()

	// BAL: EXTCODEHASH is a real state access per EIP-7928 — mark as
	// non-revertable.  Also ensures non-existent accounts appear in the BAL
	// when Empty() returns true and GetCodeHash is never called.
	evm.TransactionState().MarkAddressAccess(address, false)

	empty, err := evm.TransactionState().Empty(address)
	if err != nil {
		return pc, nil, err
	}
	if empty {
		slot.Clear()
	} else {
		var codeHash accounts.CodeHash
		codeHash, err = evm.TransactionState().GetCodeHash(address)
		if err != nil {
			return pc, nil, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
		codeHashValue := codeHash.Value()
		slot.SetBytes(codeHashValue[:])
	}
	return pc, nil, nil
}

func opGasprice(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.push(evm.GasPrice)
	return pc, nil, nil
}

// opBlockhash executes the BLOCKHASH opcode
func opBlockhash(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	arg := scope.Stack.peek()
	arg64, overflow := arg.Uint64WithOverflow()
	if overflow {
		arg.Clear()
		return pc, nil, nil
	}
	var upper, lower uint64
	upper = evm.Context.BlockNumber
	if upper <= params.BlockHashOldWindow {
		lower = 0
	} else {
		lower = upper - params.BlockHashOldWindow
	}
	if arg64 >= lower && arg64 < upper {
		hash, err := evm.Context.GetHash(arg64)
		if err != nil {
			evm.TransactionState().RecordStateReadError(err)
			arg.Clear()
			return pc, nil, err
		}
		arg.SetBytes(hash[:])
	} else {
		arg.Clear()
	}

	return pc, nil, nil
}

func stBlockhash(_ uint64, scope *CallContext) string {
	x := *scope.Stack.peek()
	return fmt.Sprintf("%s %d", BLOCKHASH, &x)
}

func opCoinbase(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.pushRef().Set(scope.addressWord(addressWordCoinbase, evm.Context.Coinbase))
	return pc, nil, nil
}

func opTimestamp(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.pushRef().SetUint64(evm.Context.Time)
	return pc, nil, nil
}

func opNumber(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.pushRef().SetUint64(evm.Context.BlockNumber)
	return pc, nil, nil
}

func opSlotNum(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.pushRef().SetUint64(evm.Context.SlotNumber)
	return pc, nil, nil
}

func opDifficulty(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	if evm.Context.PrevRanDao != nil {
		// EIP-4399: Supplant DIFFICULTY opcode with PREVRANDAO
		scope.Stack.pushRef().SetBytes32(evm.Context.PrevRanDao[:])
	} else {
		*scope.Stack.pushRef() = evm.Context.Difficulty
	}
	return pc, nil, nil
}

func opGasLimit(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	if evm.Context.MaxGasLimit {
		scope.Stack.pushRef().SetAllOne()
	} else {
		scope.Stack.pushRef().SetUint64(evm.Context.GasLimit)
	}
	return pc, nil, nil
}

func opPop(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.drop()
	return pc, nil, nil
}

func opMload(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	v := scope.Stack.peek()
	offset := v.Uint64()
	v.SetBytes32(scope.Memory.GetPtr(offset, 32))
	return pc, nil, nil
}

func stMload(_ uint64, scope *CallContext) string {
	v := scope.Stack.peek()
	offset := v.Uint64()
	return fmt.Sprintf("%s %d (%d)", MLOAD, offset, (&uint256.Int{}).SetBytes(scope.Memory.GetPtr(offset, 32)))
}

func opMstore(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	mStart, val := scope.Stack.pop2()
	scope.Memory.Set32(mStart.Uint64(), val)
	return pc, nil, nil
}

func stMstore(_ uint64, scope *CallContext) string {
	mStart, val := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %d %d", MSTORE, mStart.Uint64(), &val)
}

// opMcopy implements the MCOPY opcode (https://eips.ethereum.org/EIPS/eip-5656)
func opMcopy(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	// These values are checked for overflow during memory expansion calculation
	// (the memorySize function on the opcode).
	dst, src, length := scope.Stack.pop3()
	scope.Memory.Copy(dst.Uint64(), src.Uint64(), length.Uint64())
	return pc, nil, nil
}

func opMstore8(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	off, val := scope.Stack.pop2Uint64()
	scope.Memory.store[off] = byte(val)
	return pc, nil, nil
}

func opSload(pc uint64, evm *EVM, scope *CallContext) (_ uint64, _ []byte, err error) {
	loc := scope.Stack.peek()
	if !scope.slots.on {
		*loc, err = evm.TransactionState().GetState(scope.Contract.Address(), scope.peekStorageKey(evm))
		return pc, nil, err
	}
	i := scope.slots.memo
	if scope.slots.memoGen != scope.cacheGen {
		i = scope.lookupSlot(evm)
	}
	if i >= 0 {
		*loc = scope.slots.val[i]
		return pc, nil, nil
	}
	ts := evm.TransactionState()
	word, key := *loc, scope.peekStorageKey(evm)
	if *loc, err = ts.GetState(scope.Contract.Address(), key); err == nil {
		stamp, _ := ts.ReadStamp()
		scope.slots.put(stamp, word, key, *loc)
	}
	return pc, nil, err
}

func stSload(_ uint64, scope *CallContext) string {
	loc := scope.Stack.peek()
	return fmt.Sprintf("%s %x", SLOAD, loc)
}

func opSstore(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	if evm.readOnly {
		return pc, nil, ErrWriteProtection
	}
	key := scope.peekStorageKey(evm)
	scope.Stack.drop()
	val := scope.Stack.popCopy()
	return pc, nil, evm.TransactionState().SetState(scope.Contract.Address(), key, val)
}

func stSstore(_ uint64, scope *CallContext) string {
	loc, val := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %x %d", SSTORE, loc.Bytes32(), &val)
}

func opJump(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	if evm.Cancelled() {
		return pc, nil, errStopToken
	}
	pos := scope.Stack.pop()
	valid := scope.Contract.analysedJumpdest(pos)
	if !valid {
		valid = scope.Contract.validJumpdest(pos)
	}
	if !valid {
		return pc, nil, ErrInvalidJump
	}
	// pc will be increased by the interpreter loop
	return pos.Uint64() - 1, nil, nil
}

func stJump(_ uint64, scope *CallContext) string {
	pos := scope.Stack.peek()
	return fmt.Sprintf("%s %d", JUMP, pos)
}

func opJumpi(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	if evm.Cancelled() {
		return pc, nil, errStopToken
	}
	pos, cond := scope.Stack.pop2()
	if cond.IsZero() {
		return pc, nil, nil
	}
	valid := scope.Contract.analysedJumpdest(pos)
	if !valid {
		valid = scope.Contract.validJumpdest(pos)
	}
	if !valid {
		return pc, nil, ErrInvalidJump
	}
	return pos.Uint64() - 1, nil, nil // pc will be increased by the interpreter loop
}

func stJumpi(_ uint64, scope *CallContext) string {
	pos, cond := scope.Stack.data[scope.Stack.top-1], scope.Stack.data[scope.Stack.top-2]
	return fmt.Sprintf("%s %v %d", JUMPI, !cond.IsZero(), &pos)
}

func opJumpdest(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	return pc, nil, nil
}

func opPc(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.pushRef().SetUint64(pc)
	return pc, nil, nil
}

func stPc(pc uint64, scope *CallContext) string {
	return fmt.Sprintf("%s %d", PC, pc)
}

func opMsize(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.pushRef().SetUint64(uint64(scope.Memory.Len()))
	return pc, nil, nil
}

func opGas(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.pushRef().SetUint64(scope.gas)
	return pc, nil, nil
}

func stGas(pc uint64, scope *CallContext) string {
	return fmt.Sprintf("%s %d", GAS, scope.gas)
}

func opSwap1(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(1)
	return pc, nil, nil
}

func opSwap2(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(2)
	return pc, nil, nil
}

func opSwap3(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(3)
	return pc, nil, nil
}

func opSwap4(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(4)
	return pc, nil, nil
}

func opSwap5(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(5)
	return pc, nil, nil
}

func opSwap6(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(6)
	return pc, nil, nil
}

func opSwap7(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(7)
	return pc, nil, nil
}

func opSwap8(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(8)
	return pc, nil, nil
}

func opSwap9(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(9)
	return pc, nil, nil
}

func opSwap10(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(10)
	return pc, nil, nil
}

func opSwap11(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(11)
	return pc, nil, nil
}

func opSwap12(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(12)
	return pc, nil, nil
}

func opSwap13(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(13)
	return pc, nil, nil
}

func opSwap14(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(14)
	return pc, nil, nil
}

func opSwap15(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(15)
	return pc, nil, nil
}

func opSwap16(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	scope.Stack.swap(16)
	return pc, nil, nil
}

func opCreate(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	var (
		v, o, sz     = scope.Stack.pop3()
		value        = *v
		offset, size = o.Uint64(), sz.Uint64()
		input        = scope.Memory.GetPtr(offset, size)
	)
	if scope.create.overridden {
		input = scope.create.initCode
	}
	return execCreate(pc, evm, scope, value, input, nil)
}

func stCreate(_ uint64, scope *CallContext) string {
	stack := &scope.Stack
	var (
		value  = stack.data[stack.top-1]
		offset = stack.data[stack.top-2]
		size   = stack.data[stack.top-3]
		input  = scope.Memory.GetPtr(offset.Uint64(), size.Uint64())
	)

	return fmt.Sprintf("%s %d %x %d", CREATE.String(), &value, input, scope.gas)
}

func opCreate2(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	var (
		v, o, sz     = scope.Stack.pop3()
		endowment    = *v
		offset, size = o.Uint64(), sz.Uint64()
		salt         = scope.Stack.popCopy()
		input        = scope.create.initCode
	)
	if !scope.create.ready {
		input = scope.Memory.GetPtr(offset, size)
	}
	return execCreate(pc, evm, scope, endowment, input, &salt)
}

// execCreate is the shared implementation for opCreate (salt == nil) and opCreate2 (salt != nil).
func execCreate(pc uint64, evm *EVM, scope *CallContext, value uint256.Int, input []byte, salt *uint256.Int) (uint64, []byte, error) {
	codeAndHash := &codeAndHash{code: input}
	typ := CREATE
	if salt != nil {
		typ = CREATE2
	}
	var address accounts.Address
	var preparation createPreparation
	var suberr error
	switch {
	case scope.create.ready:
		address = scope.create.address
		codeAndHash.hash = scope.create.codeHash
		preparation = scope.create.preparation
		suberr = scope.create.err
		if suberr != nil && evm.config.OnInitCodeOverrideError != nil {
			evm.config.OnInitCodeOverrideError(address, suberr)
		}
		scope.create = createGasPreparation{}
		if suberr != nil && suberr != ErrDepth && suberr != ErrInsufficientBalance && suberr != ErrNonceUintOverflow { //nolint:errorlint // intentional bare sentinel check
			return pc, nil, suberr
		}
	case salt != nil:
		address = accounts.InternAddress(types.CreateAddress2(scope.Contract.Address().Value(), salt.Bytes32(), codeAndHash.Hash()))
	default:
		nonce, err := evm.intraBlockState.GetNonce(scope.Contract.Address())
		if err != nil {
			return pc, nil, fmt.Errorf("%w: %w", ErrTransactionStateFailed, err)
		}
		address = accounts.InternAddress(types.CreateAddress(scope.Contract.Address().Value(), nonce))
	}
	gas := scope.Gas()
	returnGas := gas
	var childGasUsed mdgas.MdGasUsage
	forwarded := false
	if suberr == nil {
		if evm.chainRules.IsTangerineWhistle {
			gas.Execution -= gas.Execution / 64
		}
		tracer := evm.config.Tracer
		gasTracing := tracer.HasGasChangeHook()
		var old mdgas.MdGas
		if gasTracing {
			old = scope.Gas()
		}
		scope.gas -= gas.Execution
		scope.stateGas = 0
		if gasTracing {
			gasChangeReason := tracing.GasChangeCallContractCreation
			if typ == CREATE2 {
				gasChangeReason = tracing.GasChangeCallContractCreation2
			}
			tracer.EmitGasChange(old, scope.Gas(), gasChangeReason)
		}
		returnGas = gas
		forwarded = true
		if !evm.chainRules.IsAmsterdam {
			preparation, suberr = evm.prepareCreate(scope.Contract.Address(), address, value, true, false, true)
			if suberr != nil && suberr != ErrDepth && suberr != ErrInsufficientBalance && suberr != ErrNonceUintOverflow { //nolint:errorlint // intentional bare sentinel check
				childGasUsed.Execution = returnGas.Execution
				returnGas = mdgas.MdGas{}
			}
		}
	}
	var res []byte
	var addr accounts.Address
	if suberr == nil {
		res, addr, returnGas, childGasUsed, suberr = evm.createPrepared(scope.Contract.Address(), codeAndHash, gas, value, address, typ, preparation)
		if suberr == errEnterFrame { //nolint:errorlint // sentinel from createPrepared
			scope.entering = true
			evm.frameStacks.frames[len(evm.frameStacks.frames)-1].chargeNewAccount = preparation.chargeNewAccount
			return pc, nil, errEnterFrame
		}
	} else if forwarded {
		traced := evm.callTracingEnabled()
		evm.enterFrame(traced, evm.depth, typ, scope.Contract.Address(), address, false, codeAndHash.code, gas, value, nil)
		if traced {
			evm.captureEnd(evm.depth, typ, scope.Contract.Address(), address, returnGas, childGasUsed, nil, suberr)
		}
	}
	scope.createReturned(evm, res, addr, returnGas, childGasUsed, suberr, forwarded, preparation.chargeNewAccount)
	return pc, evm.returnData, nil
}

// createReturned ends a CREATE or CREATE2 opcode after its constructor ran, in this loop or in Run.
func (ctx *CallContext) createReturned(evm *EVM, res []byte, addr accounts.Address, returnGas mdgas.MdGas, childGasUsed mdgas.MdGasUsage, suberr error, forwarded, chargeNewAccount bool) {
	ctx.Contract.selfBalanceCached = false
	if forwarded {
		ctx.restoreChildGas(returnGas, evm.config.Tracer)
		if suberr != nil && chargeNewAccount {
			ctx.refillStateGas(params.StateGasNewAccount, evm.config.Tracer, tracing.GasChangeRefundAccountCreation)
		} else if suberr == nil {
			ctx.mergeChildStateGas(childGasUsed.StateSpill, evm.config.Tracer)
		}
	}
	// Push item on the stack based on the returned error. If the ruleset is
	// homestead we must check for CodeStoreOutOfGasError (homestead only
	// rule) and treat as an error, if the ruleset is frontier we must
	// ignore this error and pretend the operation was successful.
	var result uint256.Int
	if suberr != nil {
		if !evm.ChainRules().IsHomestead && suberr == ErrCodeStoreOutOfGas { //nolint:errorlint // intentional bare sentinel check
			addrVal := addr.Value()
			result.SetBytes(addrVal[:])
		}
	} else {
		addrVal := addr.Value()
		result.SetBytes(addrVal[:])
	}
	ctx.Stack.push(result)
	if suberr == ErrExecutionReverted { //nolint:errorlint // intentional bare sentinel check
		evm.returnData = res // set REVERT data to return data buffer
		return
	}
	evm.returnData = nil // clear dirty return data buffer
}

func stCreate2(_ uint64, scope *CallContext) string {
	stack := &scope.Stack
	var (
		endowment    = stack.data[stack.top-1]
		offset, size = stack.data[stack.top-2], stack.data[stack.top-3]
		salt         = stack.data[stack.top-4]
		input        = scope.Memory.GetPtr(offset.Uint64(), size.Uint64())
	)

	return fmt.Sprintf("%s %d %d %x %d", CREATE2.String(), &endowment, &salt, input, scope.gas)
}

func opCall(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	stack := &scope.Stack
	// Pop gas. The actual gas in evm.callGasTemp.
	stack.drop() // gas operand, already consumed by the gas phase
	gas := scope.callGas(evm)
	// Pop other call parameters.
	addr, value := stack.pop2()
	inOffset, inSize := stack.pop2Uint64()
	retOffset, retSize := stack.pop2Uint64()
	toAddr := evm.intraBlockState.InternAddress(addr)
	// Get the arguments from the memory.
	args := scope.Memory.GetPtr(inOffset, inSize)

	if !value.IsZero() {
		if evm.readOnly {
			// The gas function already called Empty() on the target for
			// gas calculation, which recorded versioned reads.  Mark them
			// as internal so they are kept for conflict detection but
			// excluded from the block access list — the CALL never
			// actually executes.
			evm.intraBlockState.MarkReadsInternal(toAddr)
			return pc, nil, ErrWriteProtection
		}
		gas.Execution += params.CallStipend
	}

	scope.forwardStateGas(evm.config.Tracer)
	ret, returnGas, childGasUsage, err := evm.call(scope.Contract.Address(), toAddr, args, gas, *value, false /* bailout */, &scope.callee, true)
	if err == errEnterFrame { //nolint:errorlint // sentinel from the call functions
		scope.entering = true
		evm.setReturnArea(retOffset, retSize)
		return pc, nil, errEnterFrame
	}
	res := stack.pushRef()
	if err != nil {
		res.Clear()
	} else {
		res.SetOne()
	}
	if err == nil || err == ErrExecutionReverted { //nolint:errorlint // intentional bare sentinel check
		scope.Memory.Set(retOffset, retSize, ret)
	}

	scope.restoreChildGas(returnGas, evm.config.Tracer)
	if evm.chainRules.IsAmsterdam {
		if err == nil {
			scope.mergeChildStateGas(childGasUsage.StateSpill, evm.config.Tracer)
		} else if scope.newAccountCharged {
			scope.refillStateGas(params.StateGasNewAccount, evm.config.Tracer, tracing.GasChangeRefundAccountCreation)
		}
	}
	scope.Contract.selfBalanceCached = false
	evm.returnData = ret
	return pc, ret, nil
}

// setReturnArea records where the top frame's callee leaves its return data in the caller's memory.
func (evm *EVM) setReturnArea(retOffset, retSize uint64) {
	f := &evm.frameStacks.frames[len(evm.frameStacks.frames)-1]
	f.retOffset, f.retSize = retOffset, retSize
}

// callReturned ends a CALL, CALLCODE, DELEGATECALL or STATICCALL opcode whose callee ran in the caller's loop.
func (ctx *CallContext) callReturned(evm *EVM, typ OpCode, retOffset, retSize uint64, ret []byte, returnGas mdgas.MdGas, childGasUsage mdgas.MdGasUsage, err error) {
	res := ctx.Stack.pushRef()
	if err != nil {
		res.Clear()
	} else {
		res.SetOne()
	}
	if err == nil || err == ErrExecutionReverted { //nolint:errorlint // intentional bare sentinel check
		ctx.Memory.Set(retOffset, retSize, ret)
	}

	ctx.restoreChildGas(returnGas, evm.config.Tracer)
	if evm.chainRules.IsAmsterdam {
		if err == nil {
			ctx.mergeChildStateGas(childGasUsage.StateSpill, evm.config.Tracer)
		} else if typ == CALL && ctx.newAccountCharged {
			ctx.refillStateGas(params.StateGasNewAccount, evm.config.Tracer, tracing.GasChangeRefundAccountCreation)
		}
	}
	// APPROVE can debit the payer even inside a static call.
	if typ != STATICCALL || evm.FrameContext != nil {
		ctx.Contract.selfBalanceCached = false
	}
	evm.returnData = ret
}

func stCall(_ uint64, scope *CallContext) string {
	stack := &scope.Stack
	addr, _, inOffset, inSize := stack.data[stack.top-2], stack.data[stack.top-3], stack.data[stack.top-4], stack.data[stack.top-5]
	toAddr := common.Address(addr.Bytes20())
	// Get the arguments from the memory.
	args := scope.Memory.GetPtr(inOffset.Uint64(), inSize.Uint64())

	return fmt.Sprintf("%s %x %x", CALL.String(), toAddr, args)
}

func opCallCode(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	// Pop gas. The actual gas is in evm.callGasTemp.
	stack := &scope.Stack
	stack.drop() // gas operand, already consumed by the gas phase
	gas := scope.callGas(evm)
	// Pop other call parameters.
	addr, value := stack.pop2()
	inOffset, inSize := stack.pop2Uint64()
	retOffset, retSize := stack.pop2Uint64()
	toAddr := evm.intraBlockState.InternAddress(addr)
	// Get arguments from the memory.
	args := scope.Memory.GetPtr(inOffset, inSize)

	if !value.IsZero() {
		gas.Execution += params.CallStipend
	}

	scope.forwardStateGas(evm.config.Tracer)

	ret, returnGas, childGasUsage, err := evm.callCode(scope.Contract.Address(), toAddr, args, gas, *value, true)
	if err == errEnterFrame { //nolint:errorlint // sentinel from the call functions
		scope.entering = true
		evm.setReturnArea(retOffset, retSize)
		return pc, nil, errEnterFrame
	}
	res := stack.pushRef()
	if err != nil {
		res.Clear()
	} else {
		res.SetOne()
	}
	if err == nil || err == ErrExecutionReverted { //nolint:errorlint // intentional bare sentinel check
		scope.Memory.Set(retOffset, retSize, ret)
	}

	scope.restoreChildGas(returnGas, evm.config.Tracer)
	if evm.chainRules.IsAmsterdam && err == nil {
		scope.mergeChildStateGas(childGasUsage.StateSpill, evm.config.Tracer)
	}
	scope.Contract.selfBalanceCached = false
	evm.returnData = ret
	return pc, ret, nil
}

func opDelegateCall(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	stack := &scope.Stack
	// Pop gas. The actual gas is in evm.callGasTemp.
	stack.drop() // gas operand, already consumed by the gas phase
	gas := scope.callGas(evm)
	// Pop other call parameters.
	addr := stack.pop()
	inOffset, inSize := stack.pop2Uint64()
	retOffset, retSize := stack.pop2Uint64()
	toAddr := evm.intraBlockState.InternAddress(addr)
	// Get arguments from the memory.
	args := scope.Memory.GetPtr(inOffset, inSize)

	scope.forwardStateGas(evm.config.Tracer)

	ret, returnGas, childGasUsage, err := evm.delegateCall(scope.Contract.addr, scope.Contract.caller, toAddr, args, scope.Contract.value, gas, true)
	if err == errEnterFrame { //nolint:errorlint // sentinel from the call functions
		scope.entering = true
		evm.setReturnArea(retOffset, retSize)
		return pc, nil, errEnterFrame
	}
	res := stack.pushRef()
	if err != nil {
		res.Clear()
	} else {
		res.SetOne()
	}
	if err == nil || err == ErrExecutionReverted { //nolint:errorlint // intentional bare sentinel check
		scope.Memory.Set(retOffset, retSize, ret)
	}

	scope.restoreChildGas(returnGas, evm.config.Tracer)
	if evm.chainRules.IsAmsterdam && err == nil {
		scope.mergeChildStateGas(childGasUsage.StateSpill, evm.config.Tracer)
	}
	scope.Contract.selfBalanceCached = false
	evm.returnData = ret
	return pc, ret, nil
}

func stDelegateCall(_ uint64, scope *CallContext) string {
	stack := &scope.Stack
	addr, inOffset, inSize := stack.data[stack.top-2], stack.data[stack.top-3], stack.data[stack.top-4]
	toAddr := common.Address(addr.Bytes20())
	// Get the arguments from the memory.
	args := scope.Memory.GetPtr(inOffset.Uint64(), inSize.Uint64())

	return fmt.Sprintf("%s %x %x", DELEGATECALL.String(), toAddr, args)
}

func opStaticCall(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	// Pop gas. The actual gas is in evm.callGasTemp.
	stack := &scope.Stack
	stack.drop() // gas operand, already consumed by the gas phase
	gas := scope.callGas(evm)
	// Pop other call parameters.
	addr := stack.pop()
	inOffset, inSize := stack.pop2Uint64()
	retOffset, retSize := stack.pop2Uint64()
	toAddr := evm.intraBlockState.InternAddress(addr)
	// Get arguments from the memory.
	args := scope.Memory.GetPtr(inOffset, inSize)

	scope.forwardStateGas(evm.config.Tracer)

	ret, returnGas, childGasUsage, err := evm.staticCall(scope.Contract.Address(), toAddr, args, gas, true)
	if err == errEnterFrame { //nolint:errorlint // sentinel from the call functions
		scope.entering = true
		evm.setReturnArea(retOffset, retSize)
		return pc, nil, errEnterFrame
	}
	res := stack.pushRef()
	if err != nil {
		res.Clear()
	} else {
		res.SetOne()
	}
	if err == nil || err == ErrExecutionReverted { //nolint:errorlint // intentional bare sentinel check
		scope.Memory.Set(retOffset, retSize, ret)
	}

	scope.restoreChildGas(returnGas, evm.config.Tracer)
	if evm.chainRules.IsAmsterdam && err == nil {
		scope.mergeChildStateGas(childGasUsage.StateSpill, evm.config.Tracer)
	}
	if evm.FrameContext != nil {
		// APPROVE can debit the payer even inside a static call.
		scope.Contract.selfBalanceCached = false
	}
	evm.returnData = ret
	return pc, ret, nil
}

func stStaticCall(_ uint64, scope *CallContext) string {
	stack := &scope.Stack
	addr, inOffset, inSize := stack.data[stack.top-2], stack.data[stack.top-3], stack.data[stack.top-4]
	toAddr := common.Address(addr.Bytes20())
	// Get arguments from the memory.
	args := scope.Memory.GetPtr(inOffset.Uint64(), inSize.Uint64())

	return fmt.Sprintf("%s %x %x", STATICCALL.String(), toAddr, args)
}

func (evm *EVM) output(mem *Memory, offset, size uint64) []byte {
	if buf := evm.outputBuffer(evm.depth, size); buf != nil && size != 0 {
		*buf = append((*buf)[:0], mem.GetPtr(offset, size)...)
		return slices.Clip(*buf)
	}
	if size > maxKeptCallOutput && evm.reusesOutput(evm.depth) {
		ret := mem.store[offset : offset+size : offset+size]
		evm.callOutputs().lent, mem.store = mem.store[:0], nil
		return ret
	}
	return mem.GetCopy(offset, size)
}

// outputBuffer returns where the output of a frame at depth goes, or nil for a fresh copy.
// Tracers that see outputs may keep them, and a nested output above the cap is not kept.
// maxKeptCallOutput bounds each per-depth output buffer; an EVM keeps one per depth, up to 16.
const maxKeptCallOutput = uint64(256 * datasize.KB)

func (evm *EVM) outputBuffer(depth int, size uint64) *[]byte {
	if t := evm.config.Tracer; t.HasExitHook() || t.HasOpcodeHook() {
		return nil
	}
	if depth == 1 {
		return evm.txOutput
	}
	if depth >= len(callOutputs{}.byDepth) || size > maxKeptCallOutput {
		return nil
	}
	return &evm.callOutputs().byDepth[depth]
}

// reusesOutput reports whether the output of a nested frame at depth may live in memory the EVM
// reuses after the caller's next call. Tracers that see outputs may keep them.
func (evm *EVM) reusesOutput(depth int) bool {
	t := evm.config.Tracer
	return depth > 1 && !t.HasExitHook() && !t.HasOpcodeHook()
}

func (evm *EVM) callOutputs() *callOutputs {
	if evm.outputs == nil {
		evm.outputs = new(callOutputs)
	}
	return evm.outputs
}

func opReturn(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	offset, size := scope.Stack.pop2Uint64()
	return pc, evm.output(&scope.Memory, offset, size), errStopToken
}

func opRevert(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	offset, size := scope.Stack.pop2Uint64()
	ret := evm.output(&scope.Memory, offset, size)
	evm.returnData = ret
	return pc, ret, ErrExecutionReverted
}

func opUndefined(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	return pc, nil, &ErrInvalidOpCode{opcode: OpCode(scope.Contract.Code[pc])}
}

func opStop(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	return pc, nil, errStopToken
}

func opSetSelfDelegate(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	if !scope.hasDelegation {
		return pc, nil, ErrSelfDelegateWithoutDelegation
	}
	delegate := scope.peekAddress(evm)
	scope.Stack.drop()
	if delegate == accounts.ZeroAddress {
		return pc, nil, ErrSelfDelegateToZeroAddress
	}
	evm.TransactionState().SetPendingDelegation(scope.Address(), delegate)
	return pc, nil, errStopToken
}

func opSelfdestruct(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	if evm.readOnly {
		return pc, nil, ErrWriteProtection
	}
	beneficiaryAddr := scope.peekAddress(evm)
	scope.Stack.drop()
	self := scope.Contract.Address()
	ts := evm.TransactionState()
	balance, err := ts.GetBalance(self)
	if err != nil {
		return pc, nil, err
	}

	if err := ts.AddBalance(beneficiaryAddr, balance, tracing.BalanceIncreaseSelfdestruct); err != nil {
		return pc, nil, err
	}
	if _, err := ts.Selfdestruct(self, false); err != nil {
		return pc, nil, err
	}
	evm.TraceFrame(scope.Contract.Address(), beneficiaryAddr)
	tracer := evm.Config().Tracer
	depth := evm.callTraceDepth(evm.depth)
	tracer.EmitEnter(depth, byte(SELFDESTRUCT), scope.Contract.Address(), beneficiaryAddr, false, []byte{}, mdgas.MdGas{}, balance, nil)
	tracer.EmitExit(depth, []byte{}, mdgas.MdGasUsage{}, nil, false)
	return pc, nil, errStopToken
}

func opSelfdestruct6780(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	if evm.readOnly {
		return pc, nil, ErrWriteProtection
	}
	beneficiaryAddr := scope.peekAddress(evm)
	scope.Stack.drop()
	self := scope.Contract.Address()
	ts := evm.TransactionState()
	balance, err := ts.GetBalance(self)
	if err != nil {
		return pc, nil, err
	}
	rules := evm.ChainRules()
	clearContract := ts.ContractCreatedInTx(self)
	toOtherAccount := self != beneficiaryAddr
	// Before Amsterdam, a contract created in this transaction burns its balance
	// when it names itself as the beneficiary.
	if toOtherAccount || (clearContract && !rules.IsAmsterdam) {
		if err := ts.SubBalance(self, balance, tracing.BalanceDecreaseSelfdestruct); err != nil {
			return pc, nil, err
		}
	}
	if toOtherAccount {
		if err := ts.AddBalance(beneficiaryAddr, balance, tracing.BalanceIncreaseSelfdestruct); err != nil {
			return pc, nil, err
		}
	}
	if clearContract {
		// Amsterdam preserves any balance left in the account when the contract
		// is cleared at transaction end.
		if _, err := ts.Selfdestruct(self, rules.IsAmsterdam); err != nil {
			return pc, nil, err
		}
	}
	if rules.IsEIPEnabled(7708) && !balance.IsZero() && toOtherAccount { // EIP-7708
		ts.AddLog(misc.EthTransferLog(self.Value(), beneficiaryAddr.Value(), balance))
	}
	evm.TraceFrame(scope.Contract.Address(), beneficiaryAddr)
	tracer := evm.Config().Tracer
	depth := evm.callTraceDepth(evm.depth)
	tracer.EmitEnter(depth, byte(SELFDESTRUCT), scope.Contract.Address(), beneficiaryAddr, false, []byte{}, mdgas.MdGas{}, balance, nil)
	tracer.EmitExit(depth, []byte{}, mdgas.MdGasUsage{}, nil, false)
	return pc, nil, errStopToken
}

func decodeSingle(x byte) int {
	// EIP-8024: branchless decode. The immediate is encoded as (n + 111) % 256,
	// so decoding is (x + 145) % 256, covering depths 17–235.
	return (int(x) + 145) % 256
}

func decodePair(x byte) (int, int) {
	// EIP-8024: XOR with 143 remaps the forbidden bytes [82, 127] to an unused
	// corner of the 16×16 grid, giving a contiguous valid domain.
	k := int(x ^ 143)
	q, r := k/16, k%16
	if q < r {
		return q + 1, r + 1
	}
	return r + 1, 29 - q
}

func opDupN(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	code := scope.Contract.Code
	pc++
	x := byte(0) // see https://github.com/ethereum/EIPs/pull/11085
	if pc < uint64(len(code)) {
		x = code[pc]
	}

	// This range is excluded to preserve compatibility with existing opcodes.
	if x > 90 && x < 128 {
		operand := x
		return pc, nil, &ErrInvalidOpCode{opcode: DUPN, operand: &operand}
	}
	n := decodeSingle(x)

	// DUPN duplicates the n'th stack item, so the stack must contain at least n elements.
	if scope.Stack.len() < n {
		return pc, nil, &ErrStackUnderflow{stackLen: scope.Stack.len(), required: n}
	}

	scope.Stack.dup(n - 1)
	return pc, nil, nil
}

func opSwapN(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	code := scope.Contract.Code
	pc++
	x := byte(0) // see https://github.com/ethereum/EIPs/pull/11085
	if pc < uint64(len(code)) {
		x = code[pc]
	}

	// This range is excluded to preserve compatibility with existing opcodes.
	if x > 90 && x < 128 {
		operand := x
		return pc, nil, &ErrInvalidOpCode{opcode: SWAPN, operand: &operand}
	}
	n := decodeSingle(x)

	// SWAPN operates on the top and n+1 stack items, so the stack must contain at least n+1 elements.
	if scope.Stack.len() < n+1 {
		return pc, nil, &ErrStackUnderflow{stackLen: scope.Stack.len(), required: n + 1}
	}

	// The (n+1)‘th stack item is swapped with the top of the stack.
	scope.Stack.swap(n)
	return pc, nil, nil
}

func opExchange(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	code := scope.Contract.Code
	pc++
	x := byte(0) // see https://github.com/ethereum/EIPs/pull/11085
	if pc < uint64(len(code)) {
		x = code[pc]
	}

	// This range is excluded both to preserve compatibility with existing opcodes
	// and to keep decode_pair’s 16-aligned arithmetic mapping valid (0–81, 128–255).
	if x > 81 && x < 128 {
		operand := x
		return pc, nil, &ErrInvalidOpCode{opcode: EXCHANGE, operand: &operand}
	}
	n, m := decodePair(x)
	need := max(n, m) + 1

	// EXCHANGE operates on the (n+1)'th and (m+1)'th stack items,
	// so the stack must contain at least max(n, m)+1 elements.
	if scope.Stack.len() < need {
		return pc, nil, &ErrStackUnderflow{stackLen: scope.Stack.len(), required: need}
	}

	scope.Stack.exchange(n, m)
	return pc, nil, nil
}

// following functions are used by the instruction jump  table

// make log instruction function
func makeLog(size int) executionFunc {
	return func(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
		if evm.readOnly {
			return pc, nil, ErrWriteProtection
		}
		stack, ts := &scope.Stack, evm.TransactionState()
		mStart, mSize := stack.pop2Uint64()
		if evm.config.NoReceipts && (evm.config.Tracer == nil || evm.config.Tracer.OnLog == nil) {
			for range size {
				stack.pop()
			}
			return pc, nil, nil
		}
		mem := scope.Memory.GetPtr(mStart, mSize)
		log := ts.AllocLog(scope.Contract.Address().Value(), size, 0)
		// This is a non-consensus field, but assigned here because
		// execution/state doesn't know the current block number.
		log.BlockNumber = hexutil.Uint64(evm.Context.BlockNumber)
		for i := range size {
			log.Topics[i] = stack.pop().Bytes32()
		}
		// Append fills a new buffer without zeroing it before the copy.
		log.Data = append(log.Data, mem...)
		ts.NotifyLog(log)
		return pc, nil, nil
	}
}

// opPush1 is a specialized version of pushN
func opPush1(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	codeLen := uint64(len(scope.Contract.Code))
	pc++
	if pc < codeLen {
		scope.Stack.pushRef().SetUint64(uint64(scope.Contract.Code[pc]))
	} else {
		scope.Stack.pushRef().Clear()
	}
	return pc, nil, nil
}

func stPush1(pc uint64, scope *CallContext) string {
	var (
		codeLen = uint64(len(scope.Contract.Code))
		integer = new(uint256.Int)
	)
	pc++
	if pc < codeLen {
		return fmt.Sprintf("%s %d", PUSH1.String(), integer.SetUint64(uint64(scope.Contract.Code[pc])))
	}

	return fmt.Sprintf("%s %d", PUSH1.String(), integer.Clear())
}

// opPush2 is a specialized version of pushN
func opPush2(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
	codeLen := uint64(len(scope.Contract.Code))
	integer := scope.Stack.pushRef()
	switch {
	case pc+2 < codeLen:
		integer.SetBytes2(scope.Contract.Code[pc+1 : pc+3])
	case pc+1 < codeLen:
		integer.SetUint64(uint64(scope.Contract.Code[pc+1]) << 8)
	default:
		integer.Clear()
	}
	pc += 2
	return pc, nil, nil
}

var pushMasks = func() (m [33]uint256.Int) {
	for n := range m {
		m[n].SetBytes(bytes.Repeat([]byte{0xff}, n))
	}
	return m
}()

func setBytes32Masked(z *uint256.Int, w *[32]byte, mask *uint256.Int) {
	z[3] = binary.BigEndian.Uint64(w[0:8]) & mask[3]
	z[2] = binary.BigEndian.Uint64(w[8:16]) & mask[2]
	z[1] = binary.BigEndian.Uint64(w[16:24]) & mask[1]
	z[0] = binary.BigEndian.Uint64(w[24:32]) & mask[0]
}

// make push instruction function
func makePush(size uint64, pushByteSize int) executionFunc {
	return func(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
		code := scope.Contract.Code
		if end := pc + 1 + size; end <= uint64(len(code)) {
			if end < 32 {
				scope.Stack.pushRef().SetBytes(code[pc+1 : end])
				return pc + size, nil, nil
			}
			setBytes32Masked(scope.Stack.pushRef(), (*[32]byte)(code[end-32:end]), &pushMasks[size])
			return pc + size, nil, nil
		}
		codeLen := len(scope.Contract.Code)

		startMin := min(int(pc+1), codeLen)
		endMin := min(startMin+pushByteSize, codeLen)

		integer := scope.Stack.pushRef()
		integer.SetBytes(scope.Contract.Code[startMin:endMin])
		// Missing bytes: pushByteSize - len(pushData)
		if missing := pushByteSize - (endMin - startMin); missing > 0 {
			integer.ILsh(uint(8 * missing))
		}

		pc += size
		return pc, nil, nil
	}
}

func makePushStringer(size uint64, pushByteSize int) stringer {
	return func(pc uint64, scope *CallContext) string {
		codeLen := len(scope.Contract.Code)

		startMin := min(int(pc+1), codeLen)
		endMin := min(startMin+pushByteSize, codeLen)

		integer := new(uint256.Int)
		integer.SetBytes(common.RightPadBytes(scope.Contract.Code[startMin:endMin], pushByteSize))
		return fmt.Sprintf("%s%d %d", "PUSH", size, integer)
	}
}

// make dup instruction function
func makeDup(size int) executionFunc {
	depth := size - 1
	return func(pc uint64, evm *EVM, scope *CallContext) (uint64, []byte, error) {
		scope.Stack.dup(depth)
		return pc, nil, nil
	}
}

func makeDupStringer(n int) stringer {
	return func(pc uint64, scope *CallContext) string {
		return fmt.Sprintf("DUP%d (%d)", n, &scope.Stack.data[scope.Stack.top-n])
	}
}

func makeSwapStringer(n int) stringer {
	return func(pc uint64, scope *CallContext) string {
		return fmt.Sprintf("SWAP%d (%d %d)", n, &scope.Stack.data[scope.Stack.top-1], &scope.Stack.data[scope.Stack.top-(n+1)])
	}
}
