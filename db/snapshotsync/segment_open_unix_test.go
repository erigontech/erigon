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

func TestReclaimClosesFileBeforeRetry(t *testing.T) {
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
	s.removeFile = func(string) error { return os.ErrPermission }
	require.NoError(t, s.retireFiles(mvcc.RetireReasonAged, sn.FileName()))
	_, err = f.Stat()
	require.ErrorIs(t, err, os.ErrClosed)
	require.FileExists(t, f.Name())
	require.Len(t, s.visible.Load().retired, 1)
	s.removeFile = commonDir.RemoveFile
	require.NoError(t, s.OpenFolder())
	require.Empty(t, s.visible.Load().retired)
	require.NoFileExists(t, f.Name())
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
