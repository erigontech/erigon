package cltypes_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

type sszRoot struct {
	Root string `yaml:"root"`
}

func partialDataColumnSpectestDir(fork, typ string) string {
	candidates := []string{
		filepath.Join("..", "..", "test-fixtures-cache", "cl_mainnet", "tests", "mainnet", fork, "ssz_static", typ, "ssz_random", "case_0"),
		filepath.Join("..", "spectest", "tests", "mainnet", fork, "ssz_static", typ, "ssz_random", "case_0"),
	}
	for _, candidate := range candidates {
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}
	return candidates[0]
}

func testSSZRoundTrip(t *testing.T, testDir string, version clparams.StateVersion, obj interface {
	DecodeSSZ([]byte, int) error
	EncodeSSZ([]byte) ([]byte, error)
	EncodingSizeSSZ() int
	HashSSZ() ([32]byte, error)
},
) {
	t.Helper()
	fsys := os.DirFS(testDir)

	rootBytes, err := fs.ReadFile(fsys, "roots.yaml")
	require.NoError(t, err)

	var root sszRoot
	require.NoError(t, yaml.Unmarshal(rootBytes, &root))
	expectedRoot := common.HexToHash(root.Root)

	snappyEncoded, err := fs.ReadFile(fsys, "serialized.ssz_snappy")
	require.NoError(t, err)

	encoded, err := utils.DecompressSnappy(snappyEncoded, false)
	require.NoError(t, err)

	// Decode
	require.NoError(t, obj.DecodeSSZ(encoded, int(version)))

	// Check hash root
	hashRoot, err := obj.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, expectedRoot, common.Hash(hashRoot), "hash root mismatch")

	// Check encode round-trip
	reEncoded, err := obj.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, encoded, reEncoded, "re-encoded bytes mismatch")
	require.Equal(t, len(encoded), obj.EncodingSizeSSZ(), "encoding size mismatch")
}

func TestPartialDataColumnHeader_Fulu(t *testing.T) {
	testDir := partialDataColumnSpectestDir("fulu", "PartialDataColumnHeader")
	if _, err := os.Stat(testDir); os.IsNotExist(err) {
		t.Skip("spec test data not found")
	}
	obj := cltypes.NewPartialDataColumnHeader()
	testSSZRoundTrip(t, testDir, clparams.FuluVersion, obj)
}

func TestPartialDataColumnSidecar_Fulu(t *testing.T) {
	testDir := partialDataColumnSpectestDir("fulu", "PartialDataColumnSidecar")
	if _, err := os.Stat(testDir); os.IsNotExist(err) {
		t.Skip("spec test data not found")
	}
	obj := cltypes.NewPartialDataColumnSidecar(clparams.FuluVersion)
	testSSZRoundTrip(t, testDir, clparams.FuluVersion, obj)
}

func TestPartialDataColumnSidecar_Gloas(t *testing.T) {
	testDir := partialDataColumnSpectestDir("gloas", "PartialDataColumnSidecar")
	if _, err := os.Stat(testDir); os.IsNotExist(err) {
		t.Skip("spec test data not found")
	}
	obj := cltypes.NewPartialDataColumnSidecar(clparams.GloasVersion)
	testSSZRoundTrip(t, testDir, clparams.GloasVersion, obj)
}

func TestPartialDataColumnPartsMetadata_Fulu(t *testing.T) {
	testDir := partialDataColumnSpectestDir("fulu", "PartialDataColumnPartsMetadata")
	if _, err := os.Stat(testDir); os.IsNotExist(err) {
		t.Skip("spec test data not found")
	}
	obj := cltypes.NewPartialDataColumnPartsMetadata(clparams.FuluVersion)
	testSSZRoundTrip(t, testDir, clparams.FuluVersion, obj)
}

func TestPartialDataColumnPartsMetadata_Gloas(t *testing.T) {
	testDir := partialDataColumnSpectestDir("gloas", "PartialDataColumnPartsMetadata")
	if _, err := os.Stat(testDir); os.IsNotExist(err) {
		t.Skip("spec test data not found")
	}
	obj := cltypes.NewPartialDataColumnPartsMetadata(clparams.GloasVersion)
	testSSZRoundTrip(t, testDir, clparams.GloasVersion, obj)
}

func TestPartialDataColumnPartsMetadataCloneNil(t *testing.T) {
	var metadata *cltypes.PartialDataColumnPartsMetadata
	clone := metadata.Clone()
	require.NotNil(t, clone)
	require.IsType(t, &cltypes.PartialDataColumnPartsMetadata{}, clone)
}

func TestPartialDataColumnEncodingSize(t *testing.T) {
	const blobs = 21
	newSidecar := func(version clparams.StateVersion) *cltypes.PartialDataColumnSidecar {
		sidecar := cltypes.NewPartialDataColumnSidecar(version)
		sidecar.CellsPresentBitmap = solid.BitlistFromBytes([]byte{0xff, 0xff, 0x3f}, blobs)
		for range blobs {
			sidecar.PartialColumn.Append(&cltypes.Cell{})
			sidecar.KzgProofs.Append(&cltypes.KZGProof{})
		}
		return sidecar
	}
	header := cltypes.NewPartialDataColumnHeader()
	for range blobs {
		header.KzgCommitments.Append(&cltypes.KZGCommitment{})
	}
	fulu := newSidecar(clparams.FuluVersion)
	fulu.Header.Append(header)
	metadata := cltypes.NewPartialDataColumnPartsMetadata(clparams.GloasVersion)
	metadata.Available = solid.BitlistFromBytes([]byte{0, 0, 0x20}, blobs)
	metadata.Requests = solid.BitlistFromBytes([]byte{0xff, 0xff, 0x3f}, blobs)

	for _, tc := range []struct {
		name string
		obj  interface {
			EncodeSSZ([]byte) ([]byte, error)
			EncodingSizeSSZ() int
		}
		size int
	}{
		{"fulu header", header, 1348},
		{"fulu sidecar with header", fulu, 45387},
		{"gloas sidecar", newSidecar(clparams.GloasVersion), 44031},
		{"parts metadata", metadata, 14},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := tc.obj.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Len(t, encoded, tc.size)
			require.Equal(t, tc.size, tc.obj.EncodingSizeSSZ())
		})
	}
}

func TestPartialDataColumnConstructedRoundTrip(t *testing.T) {
	sidecar := cltypes.NewPartialDataColumnSidecar(clparams.FuluVersion)
	sidecar.Header.Append(cltypes.NewPartialDataColumnHeader())
	encoded, err := sidecar.EncodeSSZ(nil)
	require.NoError(t, err)
	decoded := cltypes.NewPartialDataColumnSidecar(clparams.FuluVersion)
	require.NoError(t, decoded.DecodeSSZ(encoded, int(clparams.FuluVersion)))
	require.NotNil(t, decoded.GetHeader())
	require.Zero(t, decoded.CellsPresentBitmap.Bits())

	encoded, err = cltypes.NewPartialDataColumnSidecar(clparams.GloasVersion).EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, decoded.DecodeSSZ(encoded, int(clparams.GloasVersion)))
	require.Nil(t, decoded.GetHeader(), "a header left from a Fulu message")

	encoded, err = cltypes.NewPartialDataColumnPartsMetadata(clparams.GloasVersion).EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, cltypes.NewPartialDataColumnPartsMetadata(clparams.GloasVersion).DecodeSSZ(encoded, int(clparams.GloasVersion)))
}

func TestPartialDataColumnDecodeResetsBitmapLimit(t *testing.T) {
	sent := cltypes.NewPartialDataColumnSidecar(clparams.GloasVersion)
	sent.CellsPresentBitmap = solid.BitlistFromBytes([]byte{0b100000}, 5)
	encoded, err := sent.EncodeSSZ(nil)
	require.NoError(t, err)

	received := cltypes.NewPartialDataColumnSidecar(clparams.GloasVersion)
	received.CellsPresentBitmap = solid.BitlistFromBytes([]byte{1}, 2)
	require.NoError(t, received.DecodeSSZ(encoded, int(clparams.GloasVersion)))
	require.Equal(t, 5, received.CellsPresentBitmap.Bits())

	sentMetadata := cltypes.NewPartialDataColumnPartsMetadata(clparams.GloasVersion)
	sentMetadata.Available = solid.BitlistFromBytes([]byte{0b100000}, 5)
	sentMetadata.Requests = solid.BitlistFromBytes([]byte{0b100000}, 5)
	encoded, err = sentMetadata.EncodeSSZ(nil)
	require.NoError(t, err)

	metadata := cltypes.NewPartialDataColumnPartsMetadata(clparams.GloasVersion)
	metadata.Available = solid.BitlistFromBytes([]byte{1}, 2)
	metadata.Requests = solid.BitlistFromBytes([]byte{1}, 2)
	require.NoError(t, metadata.DecodeSSZ(encoded, int(clparams.GloasVersion)))
}
