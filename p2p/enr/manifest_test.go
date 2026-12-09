package enr

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/rlp"
)

func TestGetSetManifest(t *testing.T) {
	m := Manifest{
		AuthoritativeBlocks: 123456789,
		KnownBlocks:         234567890,
		InfoHash:            [20]byte{0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30, 0x31, 0x32, 0x33, 0x34},
		DomainSteps:         77,
		MergeDepth:          64,
		MinStep:             4096,
	}

	var r Record
	r.Set(m)

	var back Manifest
	require.NoError(t, r.Load(&back))
	assert.Equal(t, m, back)
}

func TestManifestENRKey(t *testing.T) {
	assert.Equal(t, "manifest", Manifest{}.ENRKey())
}

func TestManifestNotFound(t *testing.T) {
	var r Record
	var m Manifest
	require.Error(t, r.Load(&m))
	assert.True(t, IsNotFound(r.Load(&m)))
}

// The entry is read from records a stranger signed, so a short one must
// decode rather than fail: trailing fields are absent, not corrupt.
func TestManifestToleratesATrailingGap(t *testing.T) {
	var r Record
	r.Set(Manifest{AuthoritativeBlocks: 10, KnownBlocks: 20})

	var back Manifest
	require.NoError(t, r.Load(&back))
	assert.Equal(t, uint64(10), back.AuthoritativeBlocks)
	assert.Equal(t, uint64(0), back.MinStep)
}

// A record written before attestations existed decodes with an empty hash
// rather than failing: trailing fields are optional precisely so a record a
// stranger signed can be older than this binary.
func TestManifest_AttestationHashIsOptional(t *testing.T) {
	var r Record
	r.Set(Manifest{AuthoritativeBlocks: 10, KnownBlocks: 10, InfoHash: [20]byte{1}})
	var got Manifest
	require.NoError(t, r.Load(&got))
	require.Equal(t, [20]byte{}, got.AttestationHash)
}

func TestManifest_AttestationHashRoundTrips(t *testing.T) {
	want := Manifest{
		AuthoritativeBlocks: 10, KnownBlocks: 10, InfoHash: [20]byte{1},
		AttestationHash: [20]byte{9, 8, 7},
	}
	var r Record
	r.Set(want)
	var got Manifest
	require.NoError(t, r.Load(&got))
	require.Equal(t, want, got)
}

// A record written before residency existed decodes with an empty locator,
// and one written with it round-trips.
func TestManifestResidencyHashIsOptional(t *testing.T) {
	short := Manifest{AuthoritativeBlocks: 7, KnownBlocks: 7, AttestationHash: [20]byte{3}}
	var buf bytes.Buffer
	require.NoError(t, short.EncodeRLP(&buf))
	var got Manifest
	require.NoError(t, got.DecodeRLP(rlp.NewStream(bytes.NewReader(buf.Bytes()), 0)))
	require.Equal(t, [20]byte{}, got.ResidencyHash)

	full := short
	full.ResidencyHash = [20]byte{9, 8, 7}
	buf.Reset()
	require.NoError(t, full.EncodeRLP(&buf))
	got = Manifest{}
	require.NoError(t, got.DecodeRLP(rlp.NewStream(bytes.NewReader(buf.Bytes()), 0)))
	require.Equal(t, [20]byte{9, 8, 7}, got.ResidencyHash)
}

// A node publishes residency on its own cadence, so it reaches the record
// without an attestation. The earlier optional field cannot be skipped, only
// written zero.
func TestManifestResidencyHashSurvivesAnAbsentAttestation(t *testing.T) {
	m := Manifest{AuthoritativeBlocks: 7, KnownBlocks: 7, ResidencyHash: [20]byte{9, 8, 7}}
	var buf bytes.Buffer
	require.NoError(t, m.EncodeRLP(&buf))
	var got Manifest
	require.NoError(t, got.DecodeRLP(rlp.NewStream(bytes.NewReader(buf.Bytes()), 0)))
	require.Equal(t, [20]byte{}, got.AttestationHash)
	require.Equal(t, [20]byte{9, 8, 7}, got.ResidencyHash)
}
