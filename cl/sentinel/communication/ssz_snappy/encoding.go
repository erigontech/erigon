// Copyright 2022 The Erigon Authors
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

package ssz_snappy

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/golang/snappy"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/snappypool"
	"github.com/erigontech/erigon/common/ssz"
)

var (
	errCompressedPayloadLimit = errors.New("compressed payload exceeds maximum size")
	ErrVarintOverflow         = errors.New("varint overflows a 64-bit integer")
)

// ErrDecode marks errors caused by malformed, truncated, or invalid peer payload data
// (as opposed to underlying stream transport or context cancellation errors).
var ErrDecode = errors.New("invalid snappy/ssz payload")

// ErrPayloadExceedsLimit is returned when the length prefix of a payload is above the caller's limit.
var ErrPayloadExceedsLimit = errors.New("payload size exceeds limit")

// ErrTrailingData is returned when a payload continues past the SSZ length declared in its prefix.
var ErrTrailingData = errors.New("payload contains trailing bytes")

type compressedPayloadReader struct {
	r         io.Reader
	remaining uint64
	read      uint64
	readErr   error
}

func (r *compressedPayloadReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		return 0, errCompressedPayloadLimit
	}
	if uint64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.r.Read(p)
	r.remaining -= uint64(n)
	r.read += uint64(n)
	if err != nil && err != io.EOF { //nolint:errorlint // Only bare EOF is clean stream termination; wrapped EOF is a transport error.
		r.readErr = err
	}
	return n, err
}

func EncodeAndWrite(w io.Writer, val ssz.Marshaler, prefix ...byte) error {
	return NewEncoder(w).Encode(val, prefix...)
}

type Encoder struct {
	dst io.Writer
	buf []byte
	wr  *bufio.Writer
}

func NewEncoder(w io.Writer) *Encoder {
	return &Encoder{dst: w}
}

func (e *Encoder) Encode(val ssz.Marshaler, prefix ...byte) error {
	if size := val.EncodingSizeSSZ(); cap(e.buf) < size {
		e.buf = make([]byte, 0, size)
	}
	enc, err := val.EncodeSSZ(e.buf)
	if err != nil {
		return err
	}
	// create prefix for length of packet
	lengthBuf := make([]byte, 10)
	vin := binary.PutUvarint(lengthBuf, uint64(len(enc)))

	// Sized to hold the whole frame: with a smaller buffer bufio writes chunks
	// straight to w, and there it loops forever on a writer that keeps returning
	// (0, nil) instead of reporting a short write.
	if size := 10 + len(enc); e.wr == nil || e.wr.Size() < size {
		e.wr = bufio.NewWriterSize(e.dst, size)
	} else {
		e.wr.Reset(e.dst)
	}
	wr := e.wr
	// Write length of packet
	if _, err := wr.Write(prefix); err != nil {
		return err
	}
	if _, err := wr.Write(lengthBuf[:vin]); err != nil {
		return err
	}
	// start using streamed snappy compression
	sw := snappypool.Writer(wr)
	defer snappypool.PutWriter(sw)
	// Marshall and snap it
	if _, err := sw.Write(enc); err != nil {
		return err
	}
	// The buffered writes above only reach w on these flushes, so their errors
	// are the ones that report a failed send.
	if err := sw.Flush(); err != nil {
		return err
	}
	return wr.Flush()
}

// trailingCheck selects how a decoder treats data after the declared payload.
type trailingCheck int

const (
	allowTrailing trailingCheck = iota
	// rejectTrailingInFrames rejects surplus output of the snappy frames already read, without reading the stream again.
	rejectTrailingInFrames
	// rejectTrailingToEOF also reads the stream to its end.
	rejectTrailingToEOF
)

func DecodeAndReadNoForkDigest(r io.Reader, val ssz.EncodableSSZ, version clparams.StateVersion) error {
	return decodeAndReadNoForkDigest(r, val, version, nil, clparams.MaxPayloadSize, allowTrailing)
}

// DecodeAndReadFixedSizeNoForkDigest refuses a payload larger than val's fixed size before decoding it.
func DecodeAndReadFixedSizeNoForkDigest(r io.Reader, val ssz.EncodableSSZ, version clparams.StateVersion) error {
	return DecodeAndReadNoForkDigestMax(r, val, version, uint64(val.EncodingSizeSSZ()))
}

// DecodeAndReadNoForkDigestMax decodes a payload whose uncompressed size is at most maxSize.
// The length prefix is checked before any decompression, and ErrPayloadExceedsLimit is returned when it is too big.
// The payload must end at the declared length, otherwise ErrTrailingData is returned.
func DecodeAndReadNoForkDigestMax(r io.Reader, val ssz.EncodableSSZ, version clparams.StateVersion, maxSize uint64) error {
	return decodeAndReadNoForkDigest(r, val, version, nil, min(maxSize, clparams.MaxPayloadSize), rejectTrailingToEOF)
}

// DecodeAndReadNoForkDigestExact decodes a payload with an exact uncompressed size and no trailing data.
func DecodeAndReadNoForkDigestExact(r io.Reader, val ssz.EncodableSSZ, version clparams.StateVersion, expectedSize uint64) error {
	return decodeAndReadNoForkDigest(r, val, version, &expectedSize, clparams.MaxPayloadSize, rejectTrailingToEOF)
}

// DecodeAndReadNoForkDigestExactPayload decodes a payload with an exact uncompressed size. It rejects surplus output of
// the payload's snappy frames, but reads no further and does not wait for the end of the stream, which a responder may
// keep open after its last chunk.
func DecodeAndReadNoForkDigestExactPayload(r io.Reader, val ssz.EncodableSSZ, version clparams.StateVersion, expectedSize uint64) error {
	return decodeAndReadNoForkDigest(r, val, version, &expectedSize, clparams.MaxPayloadSize, rejectTrailingInFrames)
}

func decodeAndReadNoForkDigest(r io.Reader, val ssz.EncodableSSZ, version clparams.StateVersion, expectedSize *uint64, maxSize uint64, trailing trailingCheck) error {
	// Read varint for length of message.
	encodedLn, err := ReadUvarint(r)
	if err != nil {
		if err == io.EOF || errors.Is(err, ErrVarintOverflow) { //nolint:errorlint // Only bare EOF signals an early peer EOF; wrapped EOF is a transport error.
			return fmt.Errorf("%w: unable to read varint from message prefix: %w", ErrDecode, err)
		}
		return fmt.Errorf("unable to read varint from message prefix: %w", err)
	}
	if expectedSize != nil && encodedLn != *expectedSize {
		return fmt.Errorf("%w: unexpected payload size: got %d, want %d", ErrDecode, encodedLn, *expectedSize)
	}
	if encodedLn > maxSize {
		return fmt.Errorf("%w: %w: payload too big: got %d, max %d", ErrDecode, ErrPayloadExceedsLimit, encodedLn, maxSize)
	}

	maxCompressedSize := uint64(snappy.MaxEncodedLen(int(encodedLn)))
	compressedReader := &compressedPayloadReader{r: r, remaining: maxCompressedSize}
	sr := snappypool.Reader(compressedReader)
	defer snappypool.PutReader(sr)
	raw, err := io.ReadAll(io.LimitReader(sr, int64(encodedLn)))
	if compressedReader.readErr != nil {
		return fmt.Errorf("unable to readPacket: %w", compressedReader.readErr)
	}
	if err == nil && uint64(len(raw)) != encodedLn {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return fmt.Errorf("%w: unable to readPacket: %w", ErrDecode, err)
	}
	if trailing == rejectTrailingInFrames {
		// With no compressed bytes left, the snappy reader can only return output it has already decoded.
		compressedReader.remaining = 0
		var extra [1]byte
		if _, err := io.ReadFull(sr, extra[:]); err == nil {
			return fmt.Errorf("%w: %w", ErrDecode, ErrTrailingData)
		}
	}
	if trailing == rejectTrailingToEOF {
		compressedBytes := compressedReader.read
		var extra [1]byte
		_, err := io.ReadFull(sr, extra[:])
		// Any byte consumed past the payload frames is trailing data, even if it is not valid snappy.
		if err == nil || compressedReader.read != compressedBytes {
			return fmt.Errorf("%w: %w", ErrDecode, ErrTrailingData)
		}
		if errors.Is(err, errCompressedPayloadLimit) {
			// The payload used all max_compressed_len(n) bytes. Read one byte past
			// the bound only to tell a clean end of stream from trailing data.
			_, err = io.ReadFull(compressedReader.r, extra[:])
			if err == nil {
				return fmt.Errorf("%w: %w", ErrDecode, ErrTrailingData)
			}
			if err != io.EOF { //nolint:errorlint // Only bare EOF proves clean stream termination.
				return fmt.Errorf("unable to verify payload end: %w", err)
			}
		} else if err != io.EOF { //nolint:errorlint // Only bare EOF proves clean stream termination.
			if compressedReader.readErr == nil {
				return fmt.Errorf("%w: unable to verify payload end: %w", ErrDecode, err)
			}
			return fmt.Errorf("unable to verify payload end: %w", err)
		}
	}

	err = val.DecodeSSZ(raw, int(version))
	if err != nil {
		return fmt.Errorf("%w: unable to unmarshal message: %w", ErrDecode, err)
	}
	return nil
}

func ReadUvarint(r io.Reader) (x uint64, err error) {
	currByte := make([]byte, 1)
	for shift := uint(0); shift < 64; shift += 7 {
		_, err := r.Read(currByte)
		if err != nil {
			return 0, err
		}
		b := uint64(currByte[0])
		x |= (b & 0x7F) << shift
		if (b & 0x80) == 0 {
			// Check for overflow on the last byte
			if shift == 63 && b > 1 {
				return 0, ErrVarintOverflow
			}
			return x, nil
		}
	}

	// The number is too large to represent in a 64-bit value.
	return 0, ErrVarintOverflow
}
