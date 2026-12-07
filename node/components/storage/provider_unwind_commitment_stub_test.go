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

package storage

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/execution/commitment"
)

// A split straddler emit stacks the stub on the aligned peer, and both carry
// only what differs from the compute's baseline. A key the stub leaves out
// therefore resolves to the peer's value, not to the baseline the compute
// measured it against, so the stub has to restate every key the peer holds and
// it does not.
func TestWriteCommitmentStubFileV4_RestatesWhatItsAlignedPeerWouldWin(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	alignedPath := filepath.Join(dir, "v3.0-commitment.0-10.kv")
	aligned := collectBranches(t, dir, [][2][]byte{
		{{0x01}, {}},                    // peer tombstone; the baseline holds a record
		{{0x02}, []byte("peer-record")}, // peer record; the baseline holds nothing
		{{0x03}, []byte("peer-superseded")},
	})
	defer aligned.Close()
	alignedStaged, err := WriteCommitmentBoundaryFileV4(
		ctx, aligned, []byte("aligned-anchor"), alignedPath, dir,
		seg.CompressNone, &fakeAccessorBuilder{}, log.New(),
	)
	requireEmit(t, alignedStaged, err)

	stub := collectBranches(t, dir, [][2][]byte{
		{{0x03}, []byte("stub-value")},
		{{0x05}, []byte("stub-only")},
	})
	defer stub.Close()

	baseline := map[string][]byte{string([]byte{0x01}): []byte("baseline-record")}
	shadow := &CommitmentShadow{
		KVPath:      alignedPath,
		Compression: seg.CompressNone,
		Baseline:    func(key []byte) ([]byte, error) { return baseline[string(key)], nil },
	}

	stubPath := filepath.Join(dir, "v4.0-commitment.10-20.kv")
	stubStaged, err := WriteCommitmentStubFileV4(
		ctx, stub, shadow, []byte("stub-anchor"), stubPath, dir,
		seg.CompressNone, &fakeAccessorBuilder{}, log.New(),
	)
	requireEmit(t, stubStaged, err)

	got := readKV(t, stubPath)
	require.Len(t, got, 5, "3 restated-or-own branches + 1 stub-only + the anchor")

	require.Equal(t, []byte{0x01}, got[0][0])
	require.Equal(t, []byte("baseline-record"), got[0][1],
		"the peer tombstones this key, so the stub must restate the baseline record")

	require.Equal(t, []byte{0x02}, got[1][0])
	require.Empty(t, got[1][1],
		"the peer holds a record the baseline does not, so the stub must tombstone it")

	require.Equal(t, []byte{0x03}, got[2][0])
	require.Equal(t, []byte("stub-value"), got[2][1], "the stub's own value wins over the peer's")

	require.Equal(t, []byte{0x05}, got[3][0])
	require.Equal(t, []byte("stub-only"), got[3][1])

	require.True(t, commitment.IsCommitmentStateKey(got[4][0]), "the anchor stays last")
	require.Equal(t, []byte("stub-anchor"), got[4][1])
}

// The peer's own anchor is not a branch: restating it would plant the aligned
// trie state on top of the target's.
func TestWriteCommitmentStubFileV4_DoesNotRestateThePeerAnchor(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	alignedPath := filepath.Join(dir, "v3.0-commitment.0-10.kv")
	aligned := collectBranches(t, dir, [][2][]byte{{{0x01}, []byte("peer-record")}})
	defer aligned.Close()
	alignedStaged, err := WriteCommitmentBoundaryFileV4(
		ctx, aligned, []byte("aligned-anchor"), alignedPath, dir,
		seg.CompressNone, &fakeAccessorBuilder{}, log.New(),
	)
	requireEmit(t, alignedStaged, err)

	stub := collectBranches(t, dir, nil)
	defer stub.Close()

	shadow := &CommitmentShadow{
		KVPath:      alignedPath,
		Compression: seg.CompressNone,
		Baseline:    func([]byte) ([]byte, error) { return nil, nil },
	}
	stubPath := filepath.Join(dir, "v4.0-commitment.10-20.kv")
	stubStaged, err := WriteCommitmentStubFileV4(
		ctx, stub, shadow, []byte("stub-anchor"), stubPath, dir,
		seg.CompressNone, &fakeAccessorBuilder{}, log.New(),
	)
	requireEmit(t, stubStaged, err)

	got := readKV(t, stubPath)
	require.Len(t, got, 2)
	require.Equal(t, []byte{0x01}, got[0][0])
	require.Empty(t, got[0][1])
	require.True(t, commitment.IsCommitmentStateKey(got[1][0]))
	require.Equal(t, []byte("stub-anchor"), got[1][1])
}
