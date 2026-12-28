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

package peerdasutils

import (
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"

	goethkzg "github.com/crate-crypto/go-eth-kzg"
	ckzg "github.com/ethereum/c-kzg-4844/v2/bindings/go"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common/crypto/kzg"
)

type blobCells struct {
	blob   goethkzg.Blob
	cells  []cltypes.Cell
	proofs []cltypes.KZGProof
}

// testBlobCells is one random blob with its cells and proofs, computed once because it is slow under the race detector.
var testBlobCells = sync.OnceValues(func() (b blobCells, err error) {
	rng := rand.New(rand.NewPCG(5, 6))
	for i := range b.blob {
		b.blob[i] = byte(rng.Uint32())
	}
	for i := 0; i < len(b.blob); i += goethkzg.SerializedScalarSize {
		b.blob[i] &= 0x3f // keeps each big-endian field element below the modulus
	}
	b.cells, b.proofs, err = ComputeCellsAndKZGProofs(b.blob[:])
	return b, err
})

func randomBlobCells(t testing.TB) (blob goethkzg.Blob, cells []cltypes.Cell, proofs []cltypes.KZGProof) {
	t.Helper()
	b, err := testBlobCells()
	require.NoError(t, err)
	return b.blob, slices.Clone(b.cells), slices.Clone(b.proofs)
}

// randomCells returns the given random columns, ascending, of the cells of a random blob.
func randomCells(t testing.TB, rng *rand.Rand, given int) (indices []ColumnIndex, givenCells []cltypes.Cell) {
	t.Helper()
	_, cells, _ := randomBlobCells(t)
	for _, column := range slices.Sorted(slices.Values(rng.Perm(len(cells))[:given])) {
		indices = append(indices, ColumnIndex(column))
		givenCells = append(givenCells, cells[column])
	}
	return indices, givenCells
}

// c-kzg reports every invalid input as ErrBadArgs, which tells it apart from go-eth-kzg.
func TestRecoverCellsAndKZGProofsRejectsInvalidInput(t *testing.T) {
	require.NoError(t, ckzgReady())
	indices, given := randomCells(t, rand.New(rand.NewPCG(1, 2)), 64)
	for _, tc := range []struct {
		name    string
		indices []ColumnIndex
		cells   []cltypes.Cell
	}{
		{"unsorted", slices.Concat(indices[1:2], indices[:1], indices[2:]), given},
		{"repeated", slices.Concat(indices[:1], indices[:1], indices[2:]), given},
		{"too few cells", indices[:63], given[:63]},
		{"index out of range", slices.Concat(indices[:63], []ColumnIndex{128}), given},
		{"fewer cells than indices", indices, given[:63]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := RecoverCellsAndKZGProofs(tc.indices, tc.cells)

			require.ErrorIs(t, err, ckzg.ErrBadArgs)
		})
	}
}

func TestRecoverCellsAndKZGProofsMatchesGoEthKZG(t *testing.T) {
	require.NoError(t, ckzgReady(), "the test would compare go-eth-kzg with itself")
	rng := rand.New(rand.NewPCG(3, 4))
	for _, given := range []int{64, 100, 127} {
		t.Run(strconv.Itoa(given), func(t *testing.T) {
			indices, givenCells := randomCells(t, rng, given)
			wantCells, wantProofs, err := recoverWithGoEthKZG(indices, givenCells)
			require.NoError(t, err)

			gotCells, gotProofs, err := RecoverCellsAndKZGProofs(indices, givenCells)

			require.NoError(t, err)
			require.True(t, slices.Equal(wantCells, gotCells), "recovered cells differ from go-eth-kzg")
			require.True(t, slices.Equal(wantProofs, gotProofs), "recovered proofs differ from go-eth-kzg")
		})
	}
}

// c-kzg reads the shared setup like go-eth-kzg: its commitment matches (all Lagrange points) and it accepts go-eth-kzg's
// cell proofs (the first 64 monomial G1 points and the G2 point [τ^64]).
func TestCkzgDefaultSettingsMatchGoEthKZG(t *testing.T) {
	require.NoError(t, ckzgReady())
	blob, cells, proofs := randomBlobCells(t)
	wantCommitment, err := kzg.Ctx().BlobToKZGCommitment(&blob, 0 /* numGoRoutines */)
	require.NoError(t, err)

	commitment, err := ckzg.BlobToKZGCommitment((*ckzg.Blob)(&blob))

	require.NoError(t, err)
	require.Equal(t, wantCommitment, goethkzg.KZGCommitment(commitment))
	commitments := make([]ckzg.Bytes48, len(cells))
	indices := make([]uint64, len(cells))
	ckzgCells := make([]ckzg.Cell, len(cells))
	ckzgProofs := make([]ckzg.Bytes48, len(cells))
	for i := range cells {
		commitments[i] = ckzg.Bytes48(commitment)
		indices[i] = uint64(i)
		ckzgCells[i] = ckzg.Cell(cells[i])
		ckzgProofs[i] = ckzg.Bytes48(proofs[i])
	}
	ok, err := ckzg.VerifyCellKZGProofBatch(commitments, indices, ckzgCells, ckzgProofs)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestCkzgSettingsLoadFromParsedSetup(t *testing.T) {
	require.NoError(t, ckzgReady())
	setup := kzg.TrustedSetup()
	indices, givenCells := randomCells(t, rand.New(rand.NewPCG(7, 8)), 64)
	wantCells, wantProofs, err := recoverWithGoEthKZG(indices, givenCells)
	require.NoError(t, err)
	ckzg.FreeTrustedSetup() // the binding holds one global setup; the loaded default is replaced below
	restored := false
	t.Cleanup(func() {
		if !restored {
			require.NoError(t, loadCkzgSettings(kzg.TrustedSetup()))
		}
	})

	require.Error(t, loadCkzgSettings(&goethkzg.JSONTrustedSetup{}))
	require.NoError(t, loadCkzgSettings(setup))
	restored = true

	gotCells, gotProofs, err := recoverWithCkzg(indices, givenCells)
	require.NoError(t, err)
	require.True(t, slices.Equal(wantCells, gotCells), "recovered cells differ from go-eth-kzg")
	require.True(t, slices.Equal(wantProofs, gotProofs), "recovered proofs differ from go-eth-kzg")
}

func TestCkzgSettingsComeFromTheSetupGoEthKZGRead(t *testing.T) {
	require.NoError(t, ckzgReady())
	kzg.InitKZGCtx() // go-eth-kzg reads the setup path once, before the path changes
	indices, givenCells := randomCells(t, rand.New(rand.NewPCG(11, 12)), 64)
	wantCells, wantProofs, err := recoverWithGoEthKZG(indices, givenCells)
	require.NoError(t, err)
	kzg.SetTrustedSetupFilePath(filepath.Join(t.TempDir(), "missing.json"))
	ckzg.FreeTrustedSetup() // the binding holds one global setup, which is loaded again below
	ckzgOnce = sync.Once{}
	t.Cleanup(func() {
		kzg.SetTrustedSetupFilePath("")
		if ckzgErr != nil { // the failed load left c-kzg without settings
			ckzgOnce = sync.Once{}
			require.NoError(t, ckzgReady())
		}
	})

	require.NoError(t, ckzgReady())

	gotCells, gotProofs, err := recoverWithCkzg(indices, givenCells)
	require.NoError(t, err)
	require.True(t, slices.Equal(wantCells, gotCells), "recovered cells differ from go-eth-kzg")
	require.True(t, slices.Equal(wantProofs, gotProofs), "recovered proofs differ from go-eth-kzg")
}

func TestRecoverCellsAndKZGProofsFallsBackToGoEthKZGWhenSettingsFailToLoad(t *testing.T) {
	require.NoError(t, ckzgReady())
	indices, givenCells := randomCells(t, rand.New(rand.NewPCG(9, 10)), 64)
	wantCells, wantProofs, err := recoverWithGoEthKZG(indices, givenCells)
	require.NoError(t, err)
	extraG2Point := *kzg.TrustedSetup()
	extraG2Point.SetupG2 = append(slices.Clone(extraG2Point.SetupG2), extraG2Point.SetupG2[0])
	ckzg.FreeTrustedSetup()
	ckzgOnce = sync.Once{}
	ckzgErr = nil
	t.Cleanup(func() {
		ckzgOnce = sync.Once{}
		ckzgErr = nil
		require.NoError(t, ckzgReady())
	})

	require.Error(t, loadCkzgOnce(&extraG2Point))

	gotCells, gotProofs, err := RecoverCellsAndKZGProofs(indices, givenCells)
	require.NoError(t, err)
	require.True(t, slices.Equal(wantCells, gotCells), "recovered cells differ from go-eth-kzg")
	require.True(t, slices.Equal(wantProofs, gotProofs), "recovered proofs differ from go-eth-kzg")
	_, _, err = RecoverCellsAndKZGProofs(slices.Concat(indices[1:2], indices[:1], indices[2:]), givenCells)
	require.ErrorContains(t, err, "cell IDs are not ordered")
}
