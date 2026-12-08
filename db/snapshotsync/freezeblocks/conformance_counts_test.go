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

package freezeblocks

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// writeCountedSegment lays down a .seg named for [from, to) holding words
// words, of which empty are empty.
func writeCountedSegment(t *testing.T, dir string, enum snaptype.Enum, ver snaptype.Version, from, to uint64, words, empty int) snaptype.FileInfo {
	t.Helper()
	name := snaptype.SegmentFileName(ver, from, to, enum)
	path := filepath.Join(dir, name)
	c, err := seg.NewCompressor(t.Context(), "counts", path, t.TempDir(), seg.DefaultCfg, log.LvlError, log.New())
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	for i := range words {
		if i < empty {
			require.NoError(t, c.AddWord(nil))
			continue
		}
		require.NoError(t, c.AddWord([]byte{byte(i), byte(i >> 8), 9, 9, 9, 9, 9, 9}))
	}
	require.NoError(t, c.Compress())

	info, _, ok := snaptype.ParseFileName(dir, name)
	require.True(t, ok)
	return info
}

// A file's name promises a block range; its header already says how many
// entries it holds. Checking the two against each other costs nothing and
// needs no agreement beyond the name, so it is the first conformance check
// that can run on every file.
func TestVerifyCountsAgainstName(t *testing.T) {
	t.Parallel()

	const from, to = 1000, 2000
	const blocks = to - from
	hdrVer := statecfg.Schema.HeadersBlock.FileVersion.DataSeg.Current
	txVer := statecfg.Schema.TransactionsBlock.FileVersion.DataSeg.Current

	t.Run("headers hold one entry per block", func(t *testing.T) {
		dir := t.TempDir()
		good := writeCountedSegment(t, dir, snaptype2.Enums.Headers, hdrVer, from, to, blocks, 0)
		require.NoError(t, VerifyCountsAgainstName(good))
	})

	t.Run("a short headers file under a full-range name is caught", func(t *testing.T) {
		dir := t.TempDir()
		short := writeCountedSegment(t, dir, snaptype2.Enums.Headers, hdrVer, from, to, blocks-1, 0)
		err := VerifyCountsAgainstName(short)
		require.ErrorIs(t, err, ErrCountsDisagreeWithName)
	})

	t.Run("transactions carry two system txns per block", func(t *testing.T) {
		dir := t.TempDir()
		good := writeCountedSegment(t, dir, snaptype2.Enums.Transactions, txVer, from, to, 3*blocks, 2*blocks)
		require.NoError(t, VerifyCountsAgainstName(good))
	})

	t.Run("a transactions file missing a block's system txns is caught", func(t *testing.T) {
		dir := t.TempDir()
		bad := writeCountedSegment(t, dir, snaptype2.Enums.Transactions, txVer, from, to, 3*blocks, 2*blocks-2)
		err := VerifyCountsAgainstName(bad)
		require.ErrorIs(t, err, ErrCountsDisagreeWithName)
	})
}

// writeAccessor builds an index for path's companion .seg with the given key
// count and base, so a mismatch against the primary can be constructed.
func writeAccessor(t *testing.T, dir, idxName string, keyCount int, baseDataID uint64) {
	t.Helper()
	salt := uint32(3)
	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		KeyCount:   keyCount,
		BucketSize: 10,
		LeafSize:   8,
		TmpDir:     t.TempDir(),
		IndexFile:  filepath.Join(dir, idxName),
		Enums:      true,
		BaseDataID: baseDataID,
		Salt:       &salt,
	}, log.New())
	require.NoError(t, err)
	defer idx.Close()
	idx.DisableFsync()
	for i := range keyCount {
		require.NoError(t, idx.AddKey([]byte{byte(i), byte(i >> 8)}, uint64(i)))
	}
	require.NoError(t, idx.Build(t.Context()))
}

// An accessor belongs to one primary. If it indexes a different number of
// entries, or is based at a different block, it is not this file's accessor -
// which a lookup discovers as corruption rather than as a mismatch.
func TestVerifyAccessorsAgainstPrimary(t *testing.T) {
	t.Parallel()

	const from, to = 1000, 2000
	const blocks = to - from
	hdrVer := statecfg.Schema.HeadersBlock.FileVersion.DataSeg.Current

	newCase := func(t *testing.T, keyCount int, base uint64) snaptype.FileInfo {
		dir := t.TempDir()
		info := writeCountedSegment(t, dir, snaptype2.Enums.Headers, hdrVer, from, to, blocks, 0)
		for _, n := range info.Type.IdxFileNames(from, to) {
			writeAccessor(t, dir, n, keyCount, base)
		}
		return info
	}

	t.Run("a matching accessor passes", func(t *testing.T) {
		require.NoError(t, VerifyAccessorsAgainstPrimary(newCase(t, blocks, from)))
	})

	t.Run("an accessor over a different entry count is caught", func(t *testing.T) {
		err := VerifyAccessorsAgainstPrimary(newCase(t, blocks-1, from))
		require.ErrorIs(t, err, ErrAccessorDisagreesWithPrimary)
	})

	t.Run("an accessor based at another block is caught", func(t *testing.T) {
		err := VerifyAccessorsAgainstPrimary(newCase(t, blocks, from+1))
		require.ErrorIs(t, err, ErrAccessorDisagreesWithPrimary)
	})
}
