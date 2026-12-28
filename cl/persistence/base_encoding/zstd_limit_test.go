package base_encoding

import (
	"bytes"
	"encoding/binary"
	"io"
	"runtime"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

// oversizedFrame is a zstd frame header declaring a content size of maxDecodedValueSize+1.
// A single-segment frame has no window size of its own: the content size is the window size.
func oversizedFrame(singleSegment bool) []byte {
	frame := []byte{0x28, 0xB5, 0x2F, 0xFD, 0xC0}
	if singleSegment {
		frame[4] |= 0x20
	} else {
		frame = append(frame, 7<<3) // 128 KiB window
	}
	return binary.LittleEndian.AppendUint64(frame, maxDecodedValueSize+1)
}

// rleFrame is a zstd frame without a content size that decodes to blocks*128 KiB of zeros.
func rleFrame(blocks int) []byte {
	const blockSize = 128 << 10
	frame := []byte{0x28, 0xB5, 0x2F, 0xFD, 0, 7 << 3} // 128 KiB window
	for i := range blocks {
		header := uint32(blockSize<<3 | 1<<1)
		if i == blocks-1 {
			header |= 1
		}
		frame = append(frame, byte(header), byte(header>>8), byte(header>>16), 0)
	}
	return frame
}

func allocatedBytes(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestDecompressZstd(t *testing.T) {
	payload := bytes.Repeat([]byte("caplin"), 1000)
	var b bytes.Buffer
	enc := getZstdWriter(&b)
	_, err := enc.Write(payload)
	require.NoError(t, err)
	require.NoError(t, enc.Close())
	putZstdWriter(enc)

	got, err := DecompressZstd(b.Bytes())
	require.NoError(t, err)
	require.Equal(t, payload, got)

	_, err = DecompressZstd(b.Bytes()[:b.Len()-3])
	require.Error(t, err)

	_, err = DecompressZstd(oversizedFrame(true))
	require.ErrorIs(t, err, zstd.ErrDecoderSizeExceeded)
}

func TestDecompressZstdLimit(t *testing.T) {
	const limit = 1 << 20
	half := rleFrame(4)

	for name, value := range map[string][]byte{
		"one frame":  rleFrame(8),
		"two frames": append(bytes.Clone(half), half...),
	} {
		t.Run(name+" at the limit", func(t *testing.T) {
			got, err := decompressZstd(value, limit)
			require.NoError(t, err)
			require.Len(t, got, limit)

			_, err = decompressZstd(value, limit-1)
			require.ErrorIs(t, err, zstd.ErrDecoderSizeExceeded)
		})
	}

	t.Run("stops inside the frame that passes the limit", func(t *testing.T) {
		value := append(bytes.Clone(half), rleFrame(2048)...)
		allocated := allocatedBytes(func() {
			_, err := decompressZstd(value, limit)
			require.ErrorIs(t, err, zstd.ErrDecoderSizeExceeded)
		})
		require.Less(t, allocated, uint64(64<<20))
	})

	t.Run("wrong declared size", func(t *testing.T) {
		_, err := decompressZstd(append(oversizedFrame(false), rleFrame(1)[6:]...), limit)
		require.ErrorIs(t, err, zstd.ErrFrameSizeMismatch)
	})
}

func TestGetZstdReaderRejectsOversizedSingleSegmentFrame(t *testing.T) {
	r, err := GetZstdReader(bytes.NewReader(oversizedFrame(true)))
	require.NoError(t, err)
	defer PutZstdReader(r)
	_, err = io.ReadAll(r)
	require.ErrorIs(t, err, zstd.ErrDecoderSizeExceeded)
}

func TestGetZstdReaderStreamsBuffers(t *testing.T) {
	allocated := allocatedBytes(func() {
		r, err := GetZstdReader(bytes.NewBuffer(rleFrame(2048)))
		require.NoError(t, err)
		defer PutZstdReader(r)
		_, err = io.ReadFull(r, make([]byte, 8))
		require.NoError(t, err)
	})
	require.Less(t, allocated, uint64(64<<20))
}

func TestReadRabbitsRejectsHugeLength(t *testing.T) {
	_, err := ReadRabbits(nil, zstdCompress(t, leScalars(maxDecodedValueSize/8+1)))
	require.ErrorContains(t, err, "exceeds")

	value := zstdCompress(t, leScalars(maxDecodedValueSize/8))
	allocated := allocatedBytes(func() {
		_, err = ReadRabbits(nil, value)
	})
	require.ErrorContains(t, err, "header declared")
	require.Less(t, allocated, uint64(64<<20))
}

func TestApplyUint64ListDiffRejectsHugeRun(t *testing.T) {
	var entry [12]byte
	binary.BigEndian.PutUint32(entry[:4], maxDecodedValueSize/8+1)
	var diff bytes.Buffer
	diff.Write([]byte{0, 0, 0, 1})
	enc := getZstdWriter(&diff)
	_, err := enc.Write(entry[:])
	require.NoError(t, err)
	require.NoError(t, enc.Close())
	putZstdWriter(enc)

	_, err = ApplyCompressedSerializedUint64ListDiff(nil, nil, diff.Bytes(), false)
	require.ErrorContains(t, err, "exceeds")
}
