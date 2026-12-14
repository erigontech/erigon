package base_encoding

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

// oversizedFrame is a zstd frame header declaring a content size of maxDecodedValueSize+1.
func oversizedFrame() []byte {
	frame := []byte{0x28, 0xB5, 0x2F, 0xFD, 0xE0}
	return binary.LittleEndian.AppendUint64(frame, maxDecodedValueSize+1)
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

	_, err = DecompressZstd(oversizedFrame())
	require.ErrorIs(t, err, zstd.ErrDecoderSizeExceeded)
}

func TestGetZstdReaderRejectsOversizedFrame(t *testing.T) {
	r, err := GetZstdReader(bytes.NewBuffer(oversizedFrame()))
	require.NoError(t, err)
	defer PutZstdReader(r)
	_, err = io.ReadAll(r)
	require.ErrorIs(t, err, zstd.ErrDecoderSizeExceeded)
}

func TestReadRabbitsRejectsHugeLength(t *testing.T) {
	_, err := ReadRabbits(nil, zstdCompress(t, leScalars(maxDecodedValueSize/8+1)))
	require.ErrorContains(t, err, "exceeds")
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
