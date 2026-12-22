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

package raw

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common/clonable"
)

// fakeField is a dynamic SSZ object whose declared size can disagree with its data.
type fakeField struct {
	data     []byte
	declared int
}

func newFakeField(data ...byte) *fakeField { return &fakeField{data: data, declared: len(data)} }

func (f *fakeField) EncodeSSZ(dst []byte) ([]byte, error) { return append(dst, f.data...), nil }
func (f *fakeField) EncodingSizeSSZ() int                 { return f.declared }
func (f *fakeField) DecodeSSZ(buf []byte, _ int) error {
	f.data, f.declared = bytes.Clone(buf), len(buf)
	return nil
}
func (f *fakeField) Static() bool             { return false }
func (f *fakeField) Clone() clonable.Clonable { return &fakeField{} }

const testValidatorLimit = 1 << 10

func newTestValidators(n int) *solid.ValidatorSet {
	set := solid.NewValidatorSet(testValidatorLimit)
	for i := range n {
		v := solid.NewValidator()
		v.SetEffectiveBalance(uint64(i + 1))
		set.Append(v)
	}
	return set
}

func encodeFake(t *testing.T, schema ...any) []byte {
	t.Helper()
	out, err := ssz2.MarshalSSZ(nil, schema...)
	require.NoError(t, err)
	return out
}

func TestMarshalSSZToMatchesMarshalSSZ(t *testing.T) {
	counter := uint64(0x0102030405060708)
	fixed := []byte{9, 8, 7}
	schema := []any{&counter, fixed, newFakeField(1, 2, 3), newFakeField(), newTestValidators(2)}
	want := encodeFake(t, schema...)

	var got bytes.Buffer
	n, err := marshalSSZTo(&got, schema...)
	require.NoError(t, err)
	require.Equal(t, want, got.Bytes())
	require.Equal(t, len(want), n)
}

func TestMarshalSSZToRejectsSizeMismatch(t *testing.T) {
	for name, field := range map[string]any{
		"declared size larger":  &fakeField{data: []byte{1, 2, 3}, declared: 4},
		"declared size smaller": &fakeField{data: []byte{1, 2, 3}, declared: 2},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			_, err := marshalSSZTo(&out, newFakeField(7), field, newFakeField(8))
			require.Error(t, err)
		})
	}
}

type errWriter struct {
	okBytes int
	err     error
}

func (w *errWriter) Write(p []byte) (int, error) {
	if len(p) > w.okBytes {
		return 0, w.err
	}
	w.okBytes -= len(p)
	return len(p), nil
}

func TestMarshalSSZToReturnsWriterError(t *testing.T) {
	sentinel := errors.New("disk full")
	schema := []any{newFakeField(1, 2, 3), newTestValidators(2)}
	for _, okBytes := range []int{0, 8, 11} {
		_, err := marshalSSZTo(&errWriter{okBytes: okBytes, err: sentinel}, schema...)
		require.ErrorIs(t, err, sentinel, "okBytes=%d", okBytes)
	}
}

type rejectingValidatorWriter struct{ bytes.Buffer }

func (*rejectingValidatorWriter) WriteValidators(*solid.ValidatorSet) error { return io.ErrClosedPipe }

func TestMarshalSSZToRejectedValidators(t *testing.T) {
	var w rejectingValidatorWriter
	n, err := marshalSSZTo(&w, newTestValidators(2))
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.Equal(t, w.Len(), n)
}

type panicEncoder struct{ fakeField }

func (*panicEncoder) EncodeSSZ([]byte) ([]byte, error) { panic("encoder boom") }

type panicWriter struct{}

func (panicWriter) Write([]byte) (int, error) { panic("writer boom") }

func TestMarshalSSZToTurnsEncoderPanicIntoError(t *testing.T) {
	field := &panicEncoder{fakeField{data: []byte{1}, declared: 1}}
	_, err := marshalSSZTo(io.Discard, newFakeField(1), field)
	require.ErrorContains(t, err, "encoder boom")
}

func TestMarshalSSZToPropagatesWriterPanic(t *testing.T) {
	require.PanicsWithValue(t, "writer boom", func() {
		_, _ = marshalSSZTo(panicWriter{}, newFakeField(1), newTestValidators(1))
	})
}

func TestMarshalSSZToRejectsUnknownSchemaKind(t *testing.T) {
	_, err := marshalSSZTo(io.Discard, uint32(1))
	require.Error(t, err)
}

func decodeFake(buf []byte, length int, schema ...any) error {
	return unmarshalSSZFrom(bytes.NewReader(buf), length, 0, schema...)
}

func TestUnmarshalSSZFromRoundTrip(t *testing.T) {
	counter := uint64(0x0102030405060708)
	fixed := []byte{9, 8, 7}
	a, b, c := newFakeField(1, 2, 3), newFakeField(), newTestValidators(2)
	buf := encodeFake(t, &counter, fixed, a, b, c)

	var gotCounter uint64
	gotFixed := make([]byte, 3)
	ga, gb, gc := newFakeField(), newFakeField(), solid.NewValidatorSet(testValidatorLimit)
	require.NoError(t, decodeFake(buf, len(buf), &gotCounter, gotFixed, ga, gb, gc))
	require.Equal(t, counter, gotCounter)
	require.Equal(t, fixed, gotFixed)
	require.Equal(t, a.data, ga.data)
	require.Empty(t, gb.data)
	wantValidators, err := c.EncodeSSZ(nil)
	require.NoError(t, err)
	gotValidators, err := gc.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, wantValidators, gotValidators)
}

func TestUnmarshalSSZFromRejectsMalformedInput(t *testing.T) {
	newSchema := func() []any {
		return []any{new(uint64), newFakeField(), newFakeField(), solid.NewValidatorSet(testValidatorLimit)}
	}
	one, two, three := uint64(1), newFakeField(1, 2), newFakeField(3)
	valid := encodeFake(t, &one, two, three, newTestValidators(1))
	fixedSize := 8 + 3*4
	setOffset := func(buf []byte, i int, v uint32) []byte {
		buf = bytes.Clone(buf)
		binary.LittleEndian.PutUint32(buf[8+4*i:], v)
		return buf
	}
	require.NoError(t, decodeFake(valid, len(valid), newSchema()...))

	cases := map[string]struct {
		buf    []byte
		length int
	}{
		"truncated body":          {valid[:len(valid)-1], len(valid)},
		"truncated fixed part":    {valid[:fixedSize-1], len(valid)},
		"length below fixed part": {valid[:fixedSize-1], fixedSize - 1},
		"gap after fixed part":    {setOffset(valid, 0, uint32(fixedSize+1)), len(valid)},
		"first offset in fixed":   {setOffset(valid, 0, uint32(fixedSize-1)), len(valid)},
		"decreasing offsets":      {setOffset(valid, 2, uint32(fixedSize)), len(valid)},
		"offset past length":      {setOffset(valid, 2, uint32(len(valid)+1)), len(valid)},
		"huge offset":             {setOffset(valid, 1, 0xffffffff), len(valid)},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			require.Error(t, decodeFake(tc.buf, tc.length, newSchema()...))
		})
	}
}

func TestUnmarshalSSZFromRejectsFixedOnlyTrailingBytes(t *testing.T) {
	buf := append(encodeFake(t, new(uint64)), 0)
	require.Error(t, decodeFake(buf, len(buf), new(uint64)))
}

func TestUnmarshalSSZFromLeavesNoTrailingInput(t *testing.T) {
	counter := uint64(1)
	buf := encodeFake(t, &counter, newFakeField(1, 2))
	r := bytes.NewReader(append(bytes.Clone(buf), 0xaa))
	require.NoError(t, unmarshalSSZFrom(r, len(buf), 0, new(uint64), newFakeField()))
	require.Equal(t, 1, r.Len())
}

type maxReadRecorder struct {
	r       io.Reader
	maxRead int
}

func (m *maxReadRecorder) Read(p []byte) (int, error) {
	m.maxRead = max(m.maxRead, len(p))
	return m.r.Read(p)
}

func TestUnmarshalSSZFromStreamsValidators(t *testing.T) {
	validators := newTestValidators(300)
	buf := encodeFake(t, newFakeField(1), validators)
	r := &maxReadRecorder{r: bytes.NewReader(buf)}
	require.NoError(t, unmarshalSSZFrom(r, len(buf), 0, newFakeField(), solid.NewValidatorSet(testValidatorLimit)))
	require.Less(t, r.maxRead, validators.EncodingSizeSSZ())
}

func TestBeaconStateStreamMatchesSSZ(t *testing.T) {
	for version := clparams.Phase0Version; version <= clparams.GloasVersion; version++ {
		t.Run(version.String(), func(t *testing.T) {
			state := newTestState(version)
			want, err := state.EncodeSSZ(nil)
			require.NoError(t, err)

			var got bytes.Buffer
			require.NoError(t, state.EncodeSSZTo(&got))
			require.Equal(t, want, got.Bytes())

			decoded := New(&clparams.MainnetBeaconConfig)
			require.NoError(t, decoded.DecodeCanonicalSSZFrom(bytes.NewReader(want), len(want), int(version)))
			again, err := decoded.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Equal(t, want, again)
			wantRoot, err := state.HashSSZ()
			require.NoError(t, err)
			gotRoot, err := decoded.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, wantRoot, gotRoot)

			require.Error(t, New(&clparams.MainnetBeaconConfig).DecodeCanonicalSSZFrom(bytes.NewReader(want[:len(want)-1]), len(want), int(version)))
		})
	}
}

func TestPhase0RootAfterAltairReuse(t *testing.T) {
	source := newTestState(clparams.Phase0Version)
	want, err := source.HashSSZ()
	require.NoError(t, err)
	encoded, err := source.EncodeSSZ(nil)
	require.NoError(t, err)

	for name, reuse := range map[string]func(*BeaconState) error{
		"CopyInto": source.CopyInto,
		"DecodeSSZ": func(dst *BeaconState) error {
			return dst.DecodeSSZ(encoded, int(clparams.Phase0Version))
		},
		"DecodeCanonicalSSZFrom": func(dst *BeaconState) error {
			return dst.DecodeCanonicalSSZFrom(bytes.NewReader(encoded), len(encoded), int(clparams.Phase0Version))
		},
	} {
		t.Run(name, func(t *testing.T) {
			dst := newTestState(clparams.AltairVersion)
			_, err := dst.HashSSZ()
			require.NoError(t, err)
			require.NoError(t, reuse(dst))
			got, err := dst.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

// spliceDynamicField encodes state, replaces the bytes of the dynamic field target and moves the later offsets.
func spliceDynamicField(t *testing.T, state *BeaconState, target any, content func(old []byte) []byte) []byte {
	t.Helper()
	enc, err := state.EncodeSSZ(nil)
	require.NoError(t, err)
	var offsetAt []int
	index, position := -1, 0
	for _, element := range state.getSchema() {
		size, err := fixedPartSize([]any{element})
		require.NoError(t, err)
		if obj, ok := element.(ssz2.SizedObjectSSZ); ok && !obj.Static() {
			if element == target {
				index = len(offsetAt)
			}
			offsetAt = append(offsetAt, position)
		}
		position += size
	}
	require.NotEqual(t, -1, index, "target is not a dynamic field of the state")
	offset := func(i int) int {
		if i == len(offsetAt) {
			return len(enc)
		}
		return int(binary.LittleEndian.Uint32(enc[offsetAt[i]:]))
	}
	start, end := offset(index), offset(index+1)
	field := content(bytes.Clone(enc[start:end]))
	out := append(append(bytes.Clone(enc[:start]), field...), enc[end:]...)
	for i := index + 1; i < len(offsetAt); i++ {
		binary.LittleEndian.PutUint32(out[offsetAt[i]:], uint32(offset(i)+len(field)-(end-start)))
	}
	return out
}

func TestDecodeCanonicalSSZFromRejectsMalformedNestedFields(t *testing.T) {
	replace := func(content ...byte) func([]byte) []byte {
		return func([]byte) []byte { return content }
	}
	bid := func(s *BeaconState) any { return s.latestExecutionPayloadBid }
	// The test bid has no commitments, so it is all fixed part; the commitments offset precedes ExecutionRequestsRoot.
	padBid := func(old []byte) []byte {
		padded := append(bytes.Clone(old), 0)
		binary.LittleEndian.PutUint32(padded[len(old)-32-4:], uint32(len(old)+1))
		return padded
	}
	attestations := func(s *BeaconState) any { return s.previousEpochAttestations }
	header := func(s *BeaconState) any { return s.latestExecutionPayloadHeader }
	cases := []struct {
		name    string
		version clparams.StateVersion
		field   func(*BeaconState) any
		content func([]byte) []byte
	}{
		{"padded Gloas bid", clparams.GloasVersion, bid, padBid},
		{"1-byte attestation list", clparams.Phase0Version, attestations, replace(4)},
		{"2-byte attestation list", clparams.Phase0Version, attestations, replace(4, 0)},
		{"3-byte attestation list", clparams.Phase0Version, attestations, replace(4, 0, 0)},
		{"33-byte header extra data", clparams.BellatrixVersion, header, func(old []byte) []byte { return append(old, make([]byte, 33)...) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			state := newTestState(tc.version)
			buf := spliceDynamicField(t, state, tc.field(state), tc.content)
			err := New(&clparams.MainnetBeaconConfig).DecodeCanonicalSSZFrom(bytes.NewReader(buf), len(buf), int(tc.version))
			require.ErrorContains(t, err, "decoded to")
		})
	}
}

func decodeCanonical(buf []byte, version clparams.StateVersion) error {
	return New(&clparams.MainnetBeaconConfig).DecodeCanonicalSSZFrom(bytes.NewReader(buf), len(buf), int(version))
}

func TestDecodeCanonicalSSZFromRejectsShiftedExtraDataOffset(t *testing.T) {
	const extraDataOffsetAt = 32 + 20 + 32 + 32 + 256 + 32 + 4*8
	for version := clparams.BellatrixVersion; version < clparams.GloasVersion; version++ {
		t.Run(version.String(), func(t *testing.T) {
			state := newTestState(version)
			state.latestExecutionPayloadHeader.Extra.SetBytes(bytes.Repeat([]byte{0xab}, 32))
			valid, err := state.EncodeSSZ(nil)
			require.NoError(t, err)
			require.NoError(t, decodeCanonical(valid, version))
			buf := spliceDynamicField(t, state, state.latestExecutionPayloadHeader, func(header []byte) []byte {
				offset := binary.LittleEndian.Uint32(header[extraDataOffsetAt:])
				binary.LittleEndian.PutUint32(header[extraDataOffsetAt:], offset-1)
				return header
			})

			require.ErrorIs(t, decodeCanonical(buf, version), errNotCanonical)
		})
	}
}

func TestDecodeCanonicalSSZFromRejectsAttestationOffsetsThatCancelOut(t *testing.T) {
	state := newTestState(clparams.Phase0Version)
	for _, bits := range [][]byte{{0x05, 0x01}, {0x07, 0x01}} {
		state.AddPreviousEpochAttestation(&solid.PendingAttestation{
			AggregationBits: solid.BitlistFromBytes(bits, 2048),
			Data:            &solid.AttestationData{},
		})
	}
	valid, err := state.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, decodeCanonical(valid, clparams.Phase0Version))
	buf := spliceDynamicField(t, state, state.previousEpochAttestations, func(list []byte) []byte {
		first, second := binary.LittleEndian.Uint32(list), binary.LittleEndian.Uint32(list[4:])
		binary.LittleEndian.PutUint32(list[first:], binary.LittleEndian.Uint32(list[first:])-1)
		binary.LittleEndian.PutUint32(list[second:], binary.LittleEndian.Uint32(list[second:])+1)
		return list
	})

	require.ErrorIs(t, decodeCanonical(buf, clparams.Phase0Version), errNotCanonical)
}

func TestDecodeCanonicalSSZFromRejectsNonBooleanSlashed(t *testing.T) {
	state := newTestState(clparams.Phase0Version)
	require.NoError(t, state.AddValidator(solid.NewValidator(), 1))
	for _, b := range []byte{0, 1, 2, 0xff} {
		t.Run(fmt.Sprint(b), func(t *testing.T) {
			buf := spliceDynamicField(t, state, state.validators, func(old []byte) []byte {
				old[88] = b
				return old
			})
			if b <= 1 {
				require.NoError(t, decodeCanonical(buf, clparams.Phase0Version))
			} else {
				require.Error(t, decodeCanonical(buf, clparams.Phase0Version))
			}
		})
	}
}

type staticFakeField struct{ fakeField }

func (*staticFakeField) Static() bool { return true }

func TestMarshalSSZToRejectsOffsettingStaticSizeMismatches(t *testing.T) {
	over := &staticFakeField{fakeField{data: []byte{1, 2, 3}, declared: 2}}
	under := &staticFakeField{fakeField{data: []byte{4}, declared: 2}}
	var out bytes.Buffer
	_, err := marshalSSZTo(&out, over, under, newFakeField(9))
	require.Error(t, err)
}

func TestDecodeCanonicalSSZFromRejectsNonCanonicalJustificationBits(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.AltairVersion} {
		t.Run(version.String(), func(t *testing.T) {
			state := newTestState(version)
			valid, err := state.EncodeSSZ(nil)
			require.NoError(t, err)
			require.NoError(t, decodeCanonical(valid, version))
			position := 0
			for _, element := range state.getSchema() {
				if element == &state.justificationBits {
					break
				}
				size, err := fixedPartSize([]any{element})
				require.NoError(t, err)
				position += size
			}
			buf := bytes.Clone(valid)
			buf[position] |= 0x10

			require.ErrorIs(t, decodeCanonical(buf, version), errNotCanonical)
		})
	}
}
