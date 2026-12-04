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

package protocol

import (
	"encoding/binary"
	"errors"
	"slices"

	"github.com/erigontech/erigon/execution/abi"
)

var (
	errSizeLimit  = errors.New("decoded value exceeds the size limit")
	errSizeBounds = errors.New("offset or length out of bounds")
	// A zero-size type would let the walk step without spending the limit.
	errZeroSize = errors.New("zero-size ABI type")
)

// checkSize fails if the value args.Unpack decodes from data has a canonical
// encoding longer than limit, without decoding it. It reads offsets as Unpack
// does, so a region two offsets point at counts twice; the walk takes at
// least 32 bytes of limit per step, which bounds its own cost.
func checkSize(args abi.Arguments, data []byte, limit int) error {
	elems := make([]*abi.Type, len(args))
	for i := range args {
		elems[i] = &args[i].Type
	}
	s := sizer{left: limit}
	return s.tuple(data, elems)
}

type sizer struct{ left int }

func (s *sizer) take(n int) error {
	if n > s.left {
		return errSizeLimit
	}
	s.left -= n
	return nil
}

func (s *sizer) tuple(out []byte, elems []*abi.Type) error {
	head := 0
	for _, t := range elems {
		n, err := s.field(out, head, t)
		if err != nil {
			return err
		}
		head += n
	}
	return nil
}

func (s *sizer) array(out []byte, n int, elem *abi.Type) error {
	for head, i := 0, 0; i < n; i++ {
		size, err := s.field(out, head, elem)
		if err != nil {
			return err
		}
		head += size
	}
	return nil
}

// field measures the value of type t whose head is at out[head:] and returns
// the head's size: the value itself when t is static, an offset otherwise.
func (s *sizer) field(out []byte, head int, t *abi.Type) (int, error) {
	size := headSize(t)
	switch {
	case size == 0:
		return 0, errZeroSize
	case head+size > len(out):
		return 0, errSizeBounds
	}
	if err := s.take(size); err != nil {
		return 0, err
	}
	if !isDynamic(t) {
		return size, nil
	}
	return size, s.tail(out, head, t)
}

// tail measures the dynamic value whose offset, relative to out, is at
// out[at:], as toGoType in execution/abi follows it.
func (s *sizer) tail(out []byte, at int, t *abi.Type) error {
	switch t.T {
	case abi.StringTy, abi.BytesTy, abi.SliceTy:
		off, err := abiWord(out, at)
		if err != nil {
			return err
		}
		n, err := abiWord(out, off)
		if err != nil {
			return err
		}
		begin := off + 32
		if begin+n > len(out) {
			return errSizeBounds
		}
		if err := s.take(32); err != nil {
			return err
		}
		if t.T == abi.SliceTy {
			return s.array(out[begin:], n, t.Elem)
		}
		return s.take((n + 31) / 32 * 32)
	case abi.ArrayTy:
		// toGoType reads only the low 8 bytes of a dynamic array's offset.
		off := binary.BigEndian.Uint64(out[at+24 : at+32])
		if off > uint64(len(out)) {
			return errSizeBounds
		}
		return s.array(out[off:], t.Size, t.Elem)
	}
	off, err := abiWord(out, at)
	if err != nil {
		return err
	}
	return s.tuple(out[off:], t.TupleElems)
}

// abiWord reads the 32-byte word at out[at:] as an offset or a length, refusing
// one larger than len(out).
func abiWord(out []byte, at int) (int, error) {
	if at+32 > len(out) {
		return 0, errSizeBounds
	}
	w := out[at : at+32]
	v := binary.BigEndian.Uint64(w[24:])
	if !isZero(w[:24]) || v > uint64(len(out)) {
		return 0, errSizeBounds
	}
	return int(v), nil
}

// isDynamic and headSize are execution/abi's isDynamicType and getTypeSize.
func isDynamic(t *abi.Type) bool {
	switch t.T {
	case abi.StringTy, abi.BytesTy, abi.SliceTy:
		return true
	case abi.ArrayTy:
		return isDynamic(t.Elem)
	case abi.TupleTy:
		return slices.ContainsFunc(t.TupleElems, isDynamic)
	}
	return false
}

func headSize(t *abi.Type) int {
	if isDynamic(t) {
		return 32
	}
	switch t.T {
	case abi.ArrayTy:
		return t.Size * headSize(t.Elem)
	case abi.TupleTy:
		total := 0
		for _, e := range t.TupleElems {
			total += headSize(e)
		}
		return total
	}
	return 32
}
