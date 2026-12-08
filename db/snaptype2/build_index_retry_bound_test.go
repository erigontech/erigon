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

package snaptype2

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// A collision between distinct keys clears on a fresh salt, so retrying is
// right. Byte-identical keys collide under every salt, so retrying them never
// ends - the build has to fault and say why, as the transactions builder
// already does.
func TestBuildIndexFaultsOnDuplicateKeys(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	ver := statecfg.Schema.HeadersBlock.FileVersion.DataSeg.Current
	name := snaptype.SegmentFileName(ver, 0, 1000, Enums.Headers)
	path := filepath.Join(dir, name)

	c, err := seg.NewCompressor(t.Context(), "dup", path, dir, seg.DefaultCfg, log.LvlError, log.New())
	require.NoError(t, err)
	c.DisableFsync()
	for range 64 {
		require.NoError(t, c.AddWord([]byte{7, 7, 7, 7, 7, 7, 7, 7}))
	}
	require.NoError(t, c.Compress())
	c.Close()

	info, _, ok := snaptype.ParseFileName(dir, name)
	require.True(t, ok)

	salt := uint32(1)
	cfg := recsplit.RecSplitArgs{
		Enums:      true,
		BucketSize: 10,
		LeafSize:   8,
		TmpDir:     dir,
		Salt:       &salt,
	}

	done := make(chan error, 1)
	go func() {
		done <- snaptype.BuildIndex(t.Context(), info, Indexes.HeaderHash.Version, cfg, log.LvlError, nil,
			func(idx *recsplit.RecSplit, i, offset uint64, word []byte) error {
				return idx.AddKey(word, offset)
			}, log.New())
	}()

	select {
	case err := <-done:
		require.Error(t, err, "duplicate keys cannot be indexed, so the build must fault")
		require.ErrorIs(t, err, recsplit.ErrCollision)
	case <-time.After(30 * time.Second):
		t.Fatal("BuildIndex is still retrying: identical keys collide under every salt, so an unbounded retry is a silent hang")
	}
}
