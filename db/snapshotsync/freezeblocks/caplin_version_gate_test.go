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
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

func recoverPanic(f func()) (p any) {
	defer func() { p = recover() }()
	f()
	return nil
}

var caplinOpeners = []struct {
	name string
	open func(*CaplinSnapshots, string) error
}{
	{name: "folder", open: func(s *CaplinSnapshots, _ string) error { return s.OpenFolder() }},
	{name: "list", open: func(s *CaplinSnapshots, name string) error { return s.OpenList([]string{name}, false) }},
}

func TestCaplinSnapshotOpenRejectsUnsupportedVersions(t *testing.T) {
	for _, typ := range []snaptype.Type{snaptype.BeaconBlocks, snaptype.BlobSidecars} {
		for _, ver := range []version.Version{{Major: 0, Minor: 1}, version.V2_0} {
			for _, opener := range caplinOpeners {
				t.Run(typ.Name()+"/"+ver.String()+"/"+opener.name, func(t *testing.T) {
					dirs := datadir.New(t.TempDir())
					name := typ.FileName(ver, 0, 2)
					writeCaplinSegmentVersion(t, dirs, typ, 0, 2, ver, true, func(uint64) []byte { return []byte{1} })
					s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
					t.Cleanup(s.Close)

					panicValue := recoverPanic(func() { _ = opener.open(s, name) })
					require.Contains(t, fmt.Sprint(panicValue), name)
					require.Contains(t, fmt.Sprint(panicValue), "Snapshot file")
				})
			}
		}
	}
}

func TestCaplinSnapshotOpenAcceptsSupportedVersions(t *testing.T) {
	for _, typ := range []snaptype.Type{snaptype.BeaconBlocks, snaptype.BlobSidecars} {
		for _, ver := range []version.Version{version.V1_0, version.V1_1, version.V1_2, {Major: 1, Minor: 9}} {
			t.Run(typ.Name()+"/"+ver.String(), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				name := typ.FileName(ver, 0, 2)
				writeCaplinSegmentVersion(t, dirs, typ, 0, 2, ver, true, func(uint64) []byte { return []byte{1} })
				s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
				t.Cleanup(s.Close)
				require.NoError(t, s.OpenFolder())
				require.Contains(t, s.Files(), name)
			})
		}
	}
}

func TestVersionGateSkipsELTypes(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	name := snaptype.SegmentFileName(version.V2_0, 0, 2, snaptype2.Headers.Enum())
	createTestSegmentFile(t, 0, 2, snaptype2.Headers.Enum(), dirs.Snap, version.V2_0, log.New())
	createTestSegmentFile(t, 0, 2, snaptype2.Bodies.Enum(), dirs.Snap, version.V2_0, log.New())
	createTestSegmentFile(t, 0, 2, snaptype2.Transactions.Enum(), dirs.Snap, version.V2_0, log.New())
	s := blocksnapshots.NewRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs.Snap, log.New())
	t.Cleanup(s.Close)
	require.NoError(t, s.OpenFolder())
	require.Contains(t, s.Files(), name)
}

func TestOpenFolderPanicsOnUnsupportedAfterBrokenSegment(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	typ := snaptype.BeaconBlocks
	broken := typ.FileName(version.V1_1, 0, 2)
	writeCaplinSegmentVersion(t, dirs, typ, 0, 2, version.V1_1, true, func(uint64) []byte { return []byte{1} })
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, broken), []byte("corrupt"), 0o644))
	unsupported := typ.FileName(version.V2_0, 2, 4)
	writeCaplinSegmentVersion(t, dirs, typ, 2, 4, version.V2_0, true, func(uint64) []byte { return []byte{1} })

	s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(s.Close)
	panicValue := recoverPanic(func() { _ = s.OpenFolder() })
	require.Contains(t, fmt.Sprint(panicValue), unsupported)
}

func TestOpenListReportsUnsupportedVersionBeforeIndexError(t *testing.T) {
	for _, tc := range []struct {
		name  string
		files func(snaptype.Type) []string
	}{
		{name: "supported-first", files: func(typ snaptype.Type) []string {
			return []string{typ.FileName(typ.Versions().Current, 0, 2), typ.IdxFileName(version.V2_0, 2, 4)}
		}},
		{name: "unsupported-index-first", files: func(typ snaptype.Type) []string {
			return []string{typ.IdxFileName(version.V2_0, 2, 4), typ.FileName(typ.Versions().Current, 0, 2)}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			typ := snaptype.BeaconBlocks
			writeCaplinSegmentVersion(t, dirs, typ, 0, 2, typ.Versions().Current, true, func(uint64) []byte { return []byte{1} })
			require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, typ.IdxFileName(typ.Versions().Current, 0, 2)), []byte("corrupt"), 0o644))
			unsupported := typ.FileName(version.V2_0, 2, 4)
			writeCaplinSegmentVersion(t, dirs, typ, 2, 4, version.V2_0, true, func(uint64) []byte { return []byte{1} })

			s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
			t.Cleanup(s.Close)
			panicValue := recoverPanic(func() { require.NoError(t, s.OpenList(tc.files(typ), false)) })
			require.Contains(t, fmt.Sprint(panicValue), unsupported)
		})
	}
}

func TestOpenListIgnoresUnsupportedNamesWithoutSegment(t *testing.T) {
	unsupported := snaptype.BeaconBlocks.FileName(version.V2_0, 0, 2)
	for _, tc := range []struct {
		name         string
		listed       string
		writeSegment bool
	}{
		{name: "missing-segment", listed: unsupported},
		{name: "partial-torrent", listed: unsupported + ".torrent4014494284", writeSegment: true},
		{name: "torrent-of-missing-segment", listed: unsupported + ".torrent"},
	} {
		for _, optimistic := range []bool{false, true} {
			t.Run(fmt.Sprint(tc.name, "/", optimistic), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				if tc.writeSegment {
					writeCaplinSegmentVersion(t, dirs, snaptype.BeaconBlocks, 0, 2, version.V2_0, true, func(uint64) []byte { return []byte{1} })
				}
				s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
				t.Cleanup(s.Close)

				var err error
				panicValue := recoverPanic(func() { err = s.OpenList([]string{tc.listed}, optimistic) })
				require.Nil(t, panicValue)
				require.NoError(t, err)
				require.Empty(t, s.Files())
			})
		}
	}
}

func TestOpenListPanicsWhenMajorOnlyNameBackedByV2Segment(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	typ := snaptype.BeaconBlocks
	writeCaplinSegmentVersion(t, dirs, typ, 0, 2, version.V2_0, true, func(uint64) []byte { return []byte{1} })
	name := "v2-000000000-000000002-beaconblocks.seg"
	s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(s.Close)
	panicValue := recoverPanic(func() { _ = s.OpenList([]string{name}, false) })
	require.Contains(t, fmt.Sprint(panicValue), typ.FileName(version.V2_0, 0, 2))
	require.Contains(t, fmt.Sprint(panicValue), "Snapshot file")
}

func TestOpenListReportsUnsupportedMajorOnlySegmentName(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	name := "v2-000000000-000000010-beaconblocks.seg"
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte("corrupt"), 0o644))
	s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(s.Close)
	panicValue := recoverPanic(func() { _ = s.OpenList([]string{name}, false) })
	require.Contains(t, fmt.Sprint(panicValue), name)
}

func TestOpenListReportsUnsupportedIndexAfterBrokenSegment(t *testing.T) {
	for _, tc := range []struct {
		name    string
		corrupt bool
	}{
		{name: "missing"},
		{name: "corrupt", corrupt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			typ := snaptype.BeaconBlocks
			supported := typ.FileName(version.V1_1, 0, 2)
			if tc.corrupt {
				writeCaplinSegmentVersion(t, dirs, typ, 0, 2, version.V1_1, true, func(uint64) []byte { return []byte{1} })
				require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, supported), []byte("corrupt"), 0o644))
			}
			unsupported := typ.FileName(version.V2_0, 2, 4)
			writeCaplinSegmentVersion(t, dirs, typ, 2, 4, version.V2_0, true, func(uint64) []byte { return []byte{1} })
			unsupportedIndex := typ.IdxFileName(version.V2_0, 2, 4)

			s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
			t.Cleanup(s.Close)
			panicValue := recoverPanic(func() { require.NoError(t, s.OpenList([]string{supported, unsupportedIndex}, false)) })
			require.Contains(t, fmt.Sprint(panicValue), unsupported)
		})
	}
}

func TestOpenListUsesOpenedBeaconSegmentVersion(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	typ := snaptype.BeaconBlocks
	name := typ.FileName(typ.Versions().Current, 0, 2)
	writeCaplinSegmentVersion(t, dirs, typ, 0, 2, typ.Versions().Current, true, func(uint64) []byte { return []byte{1} })
	index := typ.IdxFileName(version.ZeroVersion, 0, 2)
	require.NoError(t, os.Rename(filepath.Join(dirs.Snap, typ.IdxFileName(typ.Versions().Current, 0, 2)), filepath.Join(dirs.Snap, index)))

	s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(s.Close)
	for _, names := range [][]string{{index}, {index, name}} {
		require.NoError(t, s.OpenList(names, false))
		require.Empty(t, s.Files())
		var openVersions []version.Version
		s.WalkDirtySegments(typ.Enum(), func(segment *snapshotsync.DirtySegment) bool {
			openVersions = append(openVersions, segment.Version())
			return true
		})
		require.Equal(t, []version.Version{typ.Versions().Current}, openVersions)
	}
	require.NoError(t, s.BuildMissingIndices(t.Context(), log.New()))
	require.Equal(t, []string{name}, s.Files())
	require.FileExists(t, filepath.Join(dirs.Snap, typ.IdxFileName(typ.Versions().Current, 0, 2)))
}

func TestOpenListRebuildsMismatchedBeaconIndex(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	typ := snaptype.BeaconBlocks
	name := typ.FileName(version.V1_0, 0, 2)
	writeCaplinSegmentVersion(t, dirs, typ, 0, 2, version.V1_0, true, func(uint64) []byte { return []byte{1} })
	index := typ.IdxFileName(version.V2_0, 0, 2)
	require.NoError(t, os.Rename(filepath.Join(dirs.Snap, typ.IdxFileName(version.V1_0, 0, 2)), filepath.Join(dirs.Snap, index)))

	s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(s.Close)
	panicValue := recoverPanic(func() { require.NoError(t, s.OpenList([]string{index, name}, true)) })
	require.Nil(t, panicValue)
	require.Empty(t, s.Files())
	require.NoError(t, s.BuildMissingIndices(t.Context(), log.New()))
	require.Equal(t, []string{name}, s.Files())
	require.FileExists(t, filepath.Join(dirs.Snap, index))
	view := s.View()
	defer view.Close()
	segment, ok := view.BeaconBlocksSegment(0)
	require.True(t, ok)
	require.Equal(t, typ.IdxFileName(version.V1_0, 0, 2), segment.Src().Index().FileName())
}

func TestOpenListRejectsUnsupportedVersionWhenOptimistic(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	typ := snaptype.BeaconBlocks
	name := typ.FileName(version.V2_0, 0, 2)
	writeCaplinSegmentVersion(t, dirs, typ, 0, 2, version.V2_0, true, func(uint64) []byte { return []byte{1} })
	s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(s.Close)
	panicValue := recoverPanic(func() { _ = s.OpenList([]string{name}, true) })
	require.Contains(t, fmt.Sprint(panicValue), name)
}

func TestCaplinSnapshotOpenRejectsZeroVersionSegmentFile(t *testing.T) {
	for _, typ := range []snaptype.Type{snaptype.BeaconBlocks, snaptype.BlobSidecars} {
		for _, opener := range caplinOpeners {
			t.Run(typ.Name()+"/"+opener.name, func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				writeCaplinSegmentVersion(t, dirs, typ, 0, 2, typ.Versions().Current, true, func(uint64) []byte { return []byte{1} })
				name := snaptype.SegmentFileName(version.ZeroVersion, 0, 2, typ.Enum())
				require.NoError(t, os.Rename(filepath.Join(dirs.Snap, typ.FileName(typ.Versions().Current, 0, 2)), filepath.Join(dirs.Snap, name)))
				s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
				t.Cleanup(s.Close)

				panicValue := recoverPanic(func() { _ = opener.open(s, name) })
				require.Contains(t, fmt.Sprint(panicValue), "file="+name+",")
				require.Contains(t, fmt.Sprint(panicValue), "too old")
			})
		}
	}
}

func TestOpenListStopsAtMissingSegmentBeforeReversedRangeName(t *testing.T) {
	for _, reversed := range []string{
		"v2.0-000000004-000000002-beaconblocks.idx",
		"v2.0-000000004-000000002-beaconblocks.seg.torrent",
	} {
		t.Run(filepath.Ext(reversed), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			typ := snaptype.BeaconBlocks
			s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
			t.Cleanup(s.Close)

			var err error
			panicValue := recoverPanic(func() {
				err = s.OpenList([]string{typ.FileName(typ.Versions().Current, 0, 2), reversed}, false)
			})
			require.Nil(t, panicValue)
			require.NoError(t, err)
			require.Empty(t, s.Files())
		})
	}
}

func TestOpenListPanicsOnMajorOnlyNameAfterBrokenSegment(t *testing.T) {
	for _, optimistic := range []bool{false, true} {
		t.Run(fmt.Sprint(optimistic), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			typ := snaptype.BeaconBlocks
			broken := typ.FileName(version.V1_1, 0, 2)
			writeCaplinSegmentVersion(t, dirs, typ, 0, 2, version.V1_1, true, func(uint64) []byte { return []byte{1} })
			require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, broken), []byte("corrupt"), 0o644))
			writeCaplinSegmentVersion(t, dirs, typ, 2, 4, version.V2_0, true, func(uint64) []byte { return []byte{1} })
			s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
			t.Cleanup(s.Close)

			var err error
			panicValue := recoverPanic(func() {
				err = s.OpenList([]string{broken, "v2-000000002-000000004-beaconblocks.seg"}, optimistic)
			})
			require.Contains(t, fmt.Sprint(panicValue), typ.FileName(version.V2_0, 2, 4), "err=%v", err)
		})
	}
}

func TestOpenListDoesNotPanicOnDirectoryNamedLikeUnsupportedSegment(t *testing.T) {
	for _, optimistic := range []bool{false, true} {
		t.Run(fmt.Sprint(optimistic), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			name := snaptype.BeaconBlocks.FileName(version.V2_0, 0, 2)
			require.NoError(t, os.Mkdir(filepath.Join(dirs.Snap, name), 0o755))
			s := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
			t.Cleanup(s.Close)

			panicValue := recoverPanic(func() { _ = s.OpenList([]string{name}, optimistic) })
			require.Nil(t, panicValue)
		})
	}
}
