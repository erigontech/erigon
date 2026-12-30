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

//go:build unix

package snapshotsync

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	commonDir "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/mvcc"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/node/ethconfig"
)

func TestReclaimPinsFailedUnlinkUntilRetryOrClose(t *testing.T) {
	for _, action := range []string{"retry", "close", "close before reader"} {
		t.Run(action, func(t *testing.T) {
			dir := t.TempDir()
			typ := snaptype.BeaconBlocks
			ver := typ.Versions().Current
			logger := log.New()
			createTestSegmentOnlyFile(t, 0, 2, typ.Enum(), dir, ver, logger)
			s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{}, dir, []snaptype.Type{typ}, typ, true, logger)
			t.Cleanup(s.Close)
			sn := NewDirtySegment(typ, ver, 0, 2, false)
			f, err := sn.openFile(dir)
			require.NoError(t, err)
			require.NoError(t, sn.decompress(f))
			s.dirty[typ.Enum()].Set(sn)
			view := s.View()
			t.Cleanup(view.Close)
			require.NoError(t, s.retireFiles(mvcc.RetireReasonAged, sn.FileName()))
			path := f.Name()
			require.NoError(t, os.Rename(path, path+".saved"))
			require.NoError(t, os.Mkdir(path, 0o755))
			if action == "close before reader" {
				s.Close()
			}
			view.Close()
			if action != "close before reader" {
				require.Contains(t, s.failedUnlinks, path)
				require.NoError(t, commonDir.RemoveFile(path+".saved"))
				_, err = f.Stat()
				require.NoError(t, err, "pending unlink must pin the original inode")
				if action == "retry" {
					require.NoError(t, commonDir.RemoveFile(path))
					createTestSegmentOnlyFile(t, 0, 2, typ.Enum(), dir, ver, logger)
					require.NoError(t, s.OpenFolder())
					require.FileExists(t, path)
				} else {
					s.Close()
				}
			}
			_, err = f.Stat()
			require.ErrorIs(t, err, os.ErrClosed)
			require.Empty(t, s.failedUnlinks)
		})
	}
}

func TestDirtySegmentUsesOpenedDescriptorAfterPathReplacement(t *testing.T) {
	dir := t.TempDir()
	typ := snaptype.BeaconBlocks
	ver := typ.Versions().Current
	path := filepath.Join(dir, typ.FileName(ver, 0, 2))
	createTestSegmentOnlyFile(t, 0, 2, typ.Enum(), dir, ver, log.New())

	sn := NewDirtySegment(typ, ver, 0, 2, false)
	f, err := sn.openFile(dir)
	require.NoError(t, err)
	replacement := path + ".replacement"
	require.NoError(t, os.WriteFile(replacement, []byte("corrupt"), 0o644))
	require.NoError(t, os.Rename(replacement, path))

	require.NoError(t, sn.decompress(f))
	t.Cleanup(sn.closeSeg)
	require.Equal(t, 1, sn.Decompressor.Count())
}
