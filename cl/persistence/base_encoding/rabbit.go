// Copyright 2024 The Erigon Authors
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

package base_encoding

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
)

func WriteRabbits[T uint32 | uint64](in []T, w io.Writer) error {
	// Retrieve compressor first.
	compressor := getZstdWriter(w)
	defer putZstdWriter(compressor)

	var buf [8]byte
	writeNum := func(v uint64) error {
		binary.LittleEndian.PutUint64(buf[:], v)
		n, err := compressor.Write(buf[:])
		if err != nil {
			return err
		}
		if n != len(buf) {
			return io.ErrShortWrite
		}
		return nil
	}

	expectedNum := uint64(0)
	count := 0
	// write length
	if err := writeNum(uint64(len(in))); err != nil {
		return err
	}
	for _, e := range in {
		element := uint64(e)
		if expectedNum != element {
			// [1,2,5,6]
			// write contiguous sequence
			if err := writeNum(uint64(count)); err != nil {
				return err
			}
			// write non-contiguous element
			if err := writeNum(element - expectedNum); err != nil {
				return err
			}
			count = 0
		}
		count++
		expectedNum = element + 1

	}
	// write last contiguous sequence
	if err := writeNum(uint64(count)); err != nil {
		return err
	}
	return compressor.Close()
}

func ReadRabbits(out []uint64, r io.Reader) ([]uint64, error) {
	// Retrieve compressor first
	decompressor, err := GetZstdReader(r)
	if err != nil {
		return nil, err
	}
	defer PutZstdReader(decompressor)

	var buf [8]byte
	readNum := func() (uint64, error) {
		if _, err := io.ReadFull(decompressor, buf[:]); err != nil {
			return 0, err
		}
		return binary.LittleEndian.Uint64(buf[:]), nil
	}

	length, err := readNum()
	if err != nil {
		return nil, err
	}

	if length > uint64(math.MaxInt) {
		return nil, fmt.Errorf("rabbit: encoded length %d overflows int", length)
	}
	if length > maxDecodedValueSize/8 {
		return nil, fmt.Errorf("rabbit: encoded length %d exceeds the limit of %d", length, maxDecodedValueSize/8)
	}
	if uint64(cap(out)) < length {
		out = make([]uint64, 0, int(length))
	}
	out = out[:0]
	var current uint64
	active := true
	for {
		count, err := readNum()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if current+count < current {
			return nil, fmt.Errorf("rabbit: index overflow at current=%d count=%d", current, count)
		}
		if active {
			if count > length-uint64(len(out)) {
				return nil, fmt.Errorf("rabbit: run length %d exceeds remaining %d expected elements", count, length-uint64(len(out)))
			}
			for i := current; i < current+count; i++ {
				out = append(out, i)
			}
			if uint64(len(out)) == length {
				// WriteRabbits stops right after the run that completes the output,
				// so anything past this point is trailing data.
				switch _, err := readNum(); {
				case errors.Is(err, io.EOF):
					return out, nil
				case err != nil:
					return nil, err
				default:
					return nil, errors.New("rabbit: trailing data after the final contiguous run")
				}
			}
		}
		current += count
		active = !active
	}
	if uint64(len(out)) != length {
		return nil, fmt.Errorf("rabbit: decoded %d elements, header declared %d", len(out), length)
	}
	// WriteRabbits always emits a contiguous-run count last, so a stream that stops
	// while one is still expected is truncated.
	if active {
		return nil, errors.New("rabbit: stream ends without a trailing contiguous-run count")
	}
	return out, nil
}
