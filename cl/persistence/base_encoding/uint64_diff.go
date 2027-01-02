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
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/klauspost/compress/zstd"

	"github.com/erigontech/erigon/cl/cltypes/solid"
)

var zstdWriterPool = sync.Pool{
	New: func() any {
		compressor, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			panic(err)
		}
		return compressor
	},
}

// getZstdWriter returns a pooled encoder writing to w. Release with putZstdWriter.
func getZstdWriter(w io.Writer) *zstd.Encoder {
	compressor := zstdWriterPool.Get().(*zstd.Encoder)
	compressor.Reset(w)
	return compressor
}

func putZstdWriter(v *zstd.Encoder) {
	v.Reset(nil)
	zstdWriterPool.Put(v)
}

var zstdReaderPool = sync.Pool{
	New: func() any {
		decompressor, err := zstd.NewReader(nil,
			zstd.WithDecoderMaxMemory(maxDecodedValueSize),
			// By default Reset decodes a small bytes.Buffer as a whole, before the caller can bound it.
			zstd.WithDecodeBuffersBelow(0),
		)
		if err != nil {
			panic(err)
		}
		return decompressor
	},
}

// maxDecodedValueSize bounds a stored value that is decoded as a whole. State lists hold at
// most ~200 bytes per entry, so 1 GiB leaves room for millions of entries. A reader from
// GetZstdReader can stream past it, so its caller must bound what it reads.
const maxDecodedValueSize = 1 << 30

// DecompressZstd decodes a whole zstd value. It returns an error when the decoded size
// would pass maxDecodedValueSize.
func DecompressZstd(compressed []byte) ([]byte, error) {
	return decompressZstd(compressed, maxDecodedValueSize)
}

func decompressZstd(compressed []byte, limit int64) ([]byte, error) {
	decompressor, err := GetZstdReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, err
	}
	defer PutZstdReader(decompressor)
	// DecodeAll checks the total only after each frame, so it can pass the limit by a whole frame.
	decoded, err := io.ReadAll(io.LimitReader(decompressor, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(decoded)) > limit {
		return nil, zstd.ErrDecoderSizeExceeded
	}
	return decoded, nil
}

// GetZstdReader returns a pooled decoder reading r. Release with PutZstdReader, not
// Close: Close is permanent.
func GetZstdReader(r io.Reader) (*zstd.Decoder, error) {
	decompressor := zstdReaderPool.Get().(*zstd.Decoder)
	if err := decompressor.Reset(r); err != nil {
		PutZstdReader(decompressor)
		return nil, err
	}
	return decompressor, nil
}

func PutZstdReader(v *zstd.Decoder) {
	// Reset fails only on a closed decoder, which can never be revived.
	if err := v.Reset(nil); err != nil {
		return
	}
	zstdReaderPool.Put(v)
}

var repeatedPatternBufferPool = sync.Pool{
	New: func() any {
		b := make([]repeatedPatternEntry, 1028)
		return &b
	},
}

type repeatedPatternEntry struct {
	val   uint64
	count uint32
}

func ComputeCompressedSerializedUint64ListDiff(w io.Writer, oldVal, newVal []byte) error {
	if len(oldVal) > len(newVal) {
		return errors.New("old list is longer than new list")
	}

	compressor := getZstdWriter(w)
	defer putZstdWriter(compressor)

	// Get one repeated pattern buffer from the pool
	repeatedPatternPtr := repeatedPatternBufferPool.Get().(*[]repeatedPatternEntry)
	defer repeatedPatternBufferPool.Put(repeatedPatternPtr)
	repeatedPattern := *repeatedPatternPtr
	repeatedPattern = repeatedPattern[:0]

	delta := func(i int) uint64 {
		if i+8 > len(oldVal) {
			return binary.LittleEndian.Uint64(newVal[i:])
		}
		return binary.LittleEndian.Uint64(newVal[i:i+8]) - binary.LittleEndian.Uint64(oldVal[i:i+8])
	}
	// Run-length encode the deltas in a single pass
	prevVal := delta(0)
	count := uint32(1)
	const blockSize = 256
	for i := 8; i < len(newVal); i += 8 {
		if i%blockSize == 0 && prevVal == 0 && i <= len(oldVal)-blockSize && bytes.Equal(oldVal[i:i+blockSize], newVal[i:i+blockSize]) {
			count += blockSize / 8
			i += blockSize - 8
			continue
		}
		if d := delta(i); d == prevVal {
			count++
		} else {
			repeatedPattern = append(repeatedPattern, repeatedPatternEntry{prevVal, count})
			prevVal = d
			count = 1
		}
	}
	repeatedPattern = append(repeatedPattern, repeatedPatternEntry{prevVal, count})
	var temp [12]byte
	binary.BigEndian.PutUint32(temp[:4], uint32(len(repeatedPattern)))
	if n, err := w.Write(temp[:4]); err != nil {
		return err
	} else if n != 4 {
		return io.ErrShortWrite
	}

	// Write the repeated pattern
	for _, entry := range repeatedPattern {
		binary.BigEndian.PutUint32(temp[:4], entry.count)
		binary.BigEndian.PutUint64(temp[4:], entry.val)
		if _, err := compressor.Write(temp[:]); err != nil {
			return err
		}
	}
	*repeatedPatternPtr = repeatedPattern[:0]

	return compressor.Close()
}

// AppendEffectiveBalances appends each validator's 8-byte effective balance, tightly packed, to dst.
func AppendEffectiveBalances(dst []byte, validators *solid.ValidatorSet) []byte {
	dst = slices.Grow(dst, validators.Length()*8)
	for _, v := range validators.All(0, validators.Length()) {
		dst = binary.LittleEndian.AppendUint64(dst, v.EffectiveBalance())
	}
	return dst
}

func ApplyCompressedSerializedUint64ListDiff(in, out []byte, diff []byte, reverse bool) ([]byte, error) {
	out = out[:0]

	reader := bytes.NewReader(diff)

	var length uint32
	if err := binary.Read(reader, binary.BigEndian, &length); err != nil {
		return nil, err
	}
	var entry repeatedPatternEntry

	decompressor, err := GetZstdReader(reader)
	if err != nil {
		return nil, err
	}
	defer PutZstdReader(decompressor)

	temp := make([]byte, 8)
	currIndex := 0
	for i := 0; i < int(length); i++ {
		n, err := io.ReadFull(decompressor, temp[:4])
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		if n != 4 {
			return nil, io.EOF
		}
		entry.count = binary.BigEndian.Uint32(temp[:4])

		n, err = io.ReadFull(decompressor, temp)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		if n != 8 {
			return nil, io.EOF
		}
		entry.val = binary.BigEndian.Uint64(temp)
		if uint64(len(out))+uint64(entry.count)*8 > maxDecodedValueSize {
			return nil, fmt.Errorf("uint64 list diff: run of %d entries exceeds the %d byte limit", entry.count, maxDecodedValueSize)
		}
		for j := 0; j < int(entry.count); j++ {
			if currIndex+8 > len(in) {
				// Append the remaining new bytes that were not in the old slice
				out = binary.LittleEndian.AppendUint64(out, entry.val)
				currIndex += 8
				continue
			}
			if !reverse {
				out = binary.LittleEndian.AppendUint64(out, binary.LittleEndian.Uint64(in[currIndex:currIndex+8])+entry.val)
			} else {
				out = binary.LittleEndian.AppendUint64(out, binary.LittleEndian.Uint64(in[currIndex:currIndex+8])-entry.val)
			}
			currIndex += 8
		}
	}

	return out, nil
}
