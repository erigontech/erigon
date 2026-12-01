package enr

import (
	"testing"

	"github.com/erigontech/erigon/execution/rlp"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

// The record is 300 bytes and the SCID entry now takes 38 of them. Dropping
// the V1 info-hash and the content-UCAN hash is what pays for that, so the
// saving is worth holding onto.
func TestManifestIsSmallerThanTheEntryItReplaces(t *testing.T) {
	manifest, err := rlp.EncodeToBytes(Manifest{
		AuthoritativeBlocks: 1 << 40, KnownBlocks: 1 << 40, InfoHash: [20]byte{1},
		DomainSteps: 1 << 20, MergeDepth: 64, MinStep: 4096,
	})
	require.NoError(t, err)

	chainToml, err := rlp.EncodeToBytes(ChainToml{
		AuthoritativeBlocks: 1 << 40, KnownBlocks: 1 << 40, InfoHash: [20]byte{1},
		DomainSteps: 1 << 20, MergeDepth: 64,
		ContentUCANHash: [20]byte{2}, V2InfoHash: [20]byte{3}, MinStep: 4096,
	})
	require.NoError(t, err)

	saved := (len(chainToml) + len("chain-toml")) - (len(manifest) + len("manifest"))
	require.GreaterOrEqual(t, saved, 38,
		"the saving has to cover the scid entry it pays for")
}
