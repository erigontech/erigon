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

package snapshotsync

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	commonDir "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

func recoverPanic(f func()) (p any) {
	defer func() { p = recover() }()
	f()
	return nil
}

type blockedIndexType struct {
	snaptype.Type
	release <-chan struct{}
	entered chan<- struct{}
}

func (typ blockedIndexType) IdxFileNames(from, to uint64) []string {
	if typ.entered != nil {
		typ.entered <- struct{}{}
	}
	<-typ.release
	return typ.Type.IdxFileNames(from, to)
}

func TestStrictOpenListWaitsForIndexOnSegmentError(t *testing.T) {
	dir := t.TempDir()
	typ := snaptype.BeaconBlocks
	ver := typ.Versions().Current
	logger := log.New()
	createTestSegmentFile(t, 0, 2, typ.Enum(), dir, ver, logger)
	broken := typ.FileName(ver, 2, 4)
	require.NoError(t, os.WriteFile(filepath.Join(dir, broken), []byte("corrupt"), 0o644))

	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{typ}, typ, false, logger)
	defer s.Close()

	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		sn := &DirtySegment{segType: blockedIndexType{Type: typ, release: release}, version: ver, Range: NewRange(0, 2)}
		require.NoError(t, sn.Open(dir))
		s.dirty[typ.Enum()].Set(sn)

		name := sn.FileName()
		result := make(chan error, 1)
		go func() { result <- s.OpenList([]string{name, broken}, false) }()
		synctest.Wait()
		returned := len(result) != 0
		close(release)

		require.False(t, returned, "strict open returned while the index worker was blocked")
		require.ErrorContains(t, <-result, broken)
		require.Equal(t, []string{name}, s.Files())
	})
}

func openListAfterPreScan(t *testing.T, s *BaseRoSnapshots, dir string, listed []string, optimistic bool, afterPreScan func(*testing.T)) (panicValue any, returnedBeforeIndexWorkers bool, err error) {
	typ := snaptype.BeaconBlocks
	ver := typ.Versions().Current
	busy := uint64(estimate.HalfCPUs()) + 1
	for i := range busy {
		createTestSegmentOnlyFile(t, 1000+2*i, 1002+2*i, typ.Enum(), dir, ver, log.New())
	}

	synctest.Test(t, func(t *testing.T) {
		first, rest := make(chan struct{}), make(chan struct{})
		names := make([]string, 0, int(busy)+len(listed))
		for i := range busy {
			release := rest
			if i == 0 {
				release = first
			}
			sn := &DirtySegment{segType: blockedIndexType{Type: typ, release: release}, version: ver, Range: NewRange(1000+2*i, 1002+2*i)}
			require.NoError(t, sn.Open(dir))
			s.dirty[typ.Enum()].Set(sn)
			names = append(names, sn.FileName())
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			panicValue = recoverPanic(func() { err = s.OpenList(append(names, listed...), optimistic) })
		}()
		synctest.Wait()
		releaseFirst := sync.OnceFunc(func() { close(first) })
		releaseRest := sync.OnceFunc(func() { close(rest) })
		defer func() { <-done }()
		defer releaseRest()
		defer releaseFirst()
		afterPreScan(t)
		releaseFirst()
		synctest.Wait()
		select {
		case <-done:
			returnedBeforeIndexWorkers = true
		default:
		}
		releaseRest()
		<-done
	})
	return panicValue, returnedBeforeIndexWorkers, err
}

func TestOpenSegmentsOpensExistingClosedSegment(t *testing.T) {
	dir := t.TempDir()
	typ := snaptype.BeaconBlocks
	ver := typ.Versions().Current
	name := typ.FileName(ver, 0, 2)
	createTestSegmentOnlyFile(t, 0, 2, typ.Enum(), dir, ver, log.New())
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{typ}, typ, false, log.New())
	defer s.Close()

	require.NoError(t, s.openSegments([]string{name}, false, false))
	sn, ok := findSegment(s.dirty[typ.Enum()], func(sn *DirtySegment) bool { return sn.FileName() == name })
	require.True(t, ok)
	require.Nil(t, sn.Decompressor)

	require.NoError(t, s.openSegments([]string{name}, true, false))
	sn, ok = findSegment(s.dirty[typ.Enum()], func(sn *DirtySegment) bool { return sn.FileName() == name })
	require.True(t, ok)
	require.NotNil(t, sn.Decompressor, "a segment listed before opening must be readable")
	require.Equal(t, 1, sn.Decompressor.Count())
}

func TestRangeClaimWaitsForOpenListOfMissingSegment(t *testing.T) {
	dir := t.TempDir()
	typ := snaptype.BeaconBlocks
	ver := typ.Versions().Current
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{typ}, typ, false, log.New())
	defer s.Close()

	slots := estimate.HalfCPUs()
	releaseChannel := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseChannel) })
	entered := make(chan struct{}, slots)
	names := make([]string, 0, slots+1)
	for i := range slots {
		from := uint64(1000 + 2*i)
		createTestSegmentOnlyFile(t, from, from+2, typ.Enum(), dir, ver, log.New())
		sn := &DirtySegment{
			segType: blockedIndexType{Type: typ, release: releaseChannel, entered: entered},
			version: ver,
			Range:   NewRange(from, from+2),
		}
		require.NoError(t, sn.Open(dir))
		s.dirty[typ.Enum()].Set(sn)
		names = append(names, sn.FileName())
	}
	missing := typ.FileName(ver, 0, 2)

	done := make(chan struct{})
	var openErr error
	go func() {
		openErr = s.OpenList(append(names, missing), false)
		close(done)
	}()
	defer func() {
		release()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("OpenList did not finish after releasing index workers")
		}
	}()
	enteredTimer := time.NewTimer(time.Second)
	defer enteredTimer.Stop()
	for range slots {
		select {
		case <-entered:
		case <-done:
			require.Fail(t, "OpenList finished before all index workers entered")
		case <-enteredTimer.C:
			require.Fail(t, "OpenList did not start all index workers")
		}
	}

	claimed := make(chan bool, 1)
	go func() { claimed <- s.TryAcquireRange(typ.Enum(), 0, 2) }()
	select {
	case got := <-claimed:
		require.Failf(t, "range claim completed while OpenList held the open decision", "got=%t", got)
	case <-time.After(100 * time.Millisecond):
	}

	release()
	<-done
	require.NoError(t, openErr)
	require.True(t, <-claimed)
}

func TestOpenListSkipsClaimedMissingRangeAndOpensReadySegment(t *testing.T) {
	dir := t.TempDir()
	typ := snaptype.BeaconBlocks
	ver := typ.Versions().Current
	ready := typ.FileName(ver, 2, 4)
	createTestSegmentFile(t, 2, 4, typ.Enum(), dir, ver, log.New())
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{typ}, typ, false, log.New())
	defer s.Close()
	require.True(t, s.TryAcquireRange(typ.Enum(), 0, 2))
	defer s.ReleaseRange(typ.Enum(), 0, 2)

	require.NoError(t, s.OpenList([]string{typ.FileName(ver, 0, 2), ready}, false))
	require.Equal(t, []string{ready}, s.Files(), "a claimed missing range must not stop ready segments")
}

func dirtyRanges(s *BaseRoSnapshots, typ snaptype.Type) (ranges []Range) {
	s.WalkDirtySegments(typ.Enum(), func(sn *DirtySegment) bool {
		ranges = append(ranges, sn.Range)
		return true
	})
	return ranges
}

func TestOpenListRejectsUnsupportedSegmentPublishedAfterPreScan(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		for _, optimistic := range []bool{false, true} {
			t.Run(fmt.Sprint("corrupt=", corrupt, "/optimistic=", optimistic), func(t *testing.T) {
				dir, staging := t.TempDir(), t.TempDir()
				typ := snaptype.BeaconBlocks
				late := typ.FileName(version.V2_0, 0, 2)
				if corrupt {
					require.NoError(t, os.WriteFile(filepath.Join(staging, late), []byte("corrupt"), 0o644))
				} else {
					createTestSegmentOnlyFile(t, 0, 2, typ.Enum(), staging, version.V2_0, log.New())
				}
				s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{typ}, typ, false, log.New())
				defer s.Close()

				var fds int
				panicValue, returnedBeforeIndexWorkers, _ := openListAfterPreScan(t, s, dir, []string{late}, optimistic, func(t *testing.T) {
					fds = openFds(t)
					require.NoError(t, os.Rename(filepath.Join(staging, late), filepath.Join(dir, late)))
				})
				require.Contains(t, fmt.Sprint(panicValue), late)
				require.False(t, returnedBeforeIndexWorkers, "the version panic must wait for the started index workers")
				rejectedPath := filepath.Join(dir, late)
				if runtime.GOOS == "windows" {
					require.NoError(t, commonDir.RemoveFile(rejectedPath), "the rejected segment must be closed")
				} else {
					require.Equal(t, fds, openFds(t), "the rejected segment must be closed")
					require.NoError(t, commonDir.RemoveFile(rejectedPath), "the rejected segment must be closed")
				}
				require.NotContains(t, dirtyRanges(s, typ), NewRange(0, 2))
			})
		}
	}
}

func TestOpenListChecksVersionForClosedPublishedSegment(t *testing.T) {
	dir, staging := t.TempDir(), t.TempDir()
	typ := snaptype.BeaconBlocks
	late := typ.FileName(version.V2_0, 0, 2)
	createTestSegmentOnlyFile(t, 0, 2, typ.Enum(), staging, version.V2_0, log.New())
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{typ}, typ, false, log.New())
	defer s.Close()
	require.NoError(t, s.openSegments([]string{late}, false, false))

	panicValue, returnedBeforeIndexWorkers, _ := openListAfterPreScan(t, s, dir, []string{late}, false, func(t *testing.T) {
		require.NoError(t, os.Rename(filepath.Join(staging, late), filepath.Join(dir, late)))
	})
	require.Contains(t, fmt.Sprint(panicValue), late)
	require.False(t, returnedBeforeIndexWorkers, "the version panic must wait for the started index workers")
}

func TestCaplinStateSnapshotOpenRejectsUnsupportedVersions(t *testing.T) {
	for _, ver := range []version.Version{{Major: 0, Minor: 1}, version.V2_0} {
		t.Run(ver.String(), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			typ := snaptype.PendingDepositsDump
			segPath, _ := writeCaplinStateFixtureVersion(t, dirs.SnapCaplin, typ.Name(), 0, 2, ver, log.New())
			s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, SnapshotTypes{
				KeyValueGetters: map[string]KeyValueGetter{typ.Name(): nil},
				Compression:     map[string]bool{},
			}, log.New())
			t.Cleanup(s.Close)

			panicValue := recoverPanic(func() { _ = s.OpenFolder() })
			require.Contains(t, fmt.Sprint(panicValue), filepath.Base(segPath))
			require.Contains(t, fmt.Sprint(panicValue), "Snapshot file")
		})
	}
}

func TestCaplinStateSnapshotOpenAcceptsSupportedVersions(t *testing.T) {
	for _, ver := range []version.Version{version.V1_0, version.V1_1, version.V1_2, {Major: 1, Minor: 9}} {
		t.Run(ver.String(), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			typ := snaptype.PendingDepositsDump
			segPath, _ := writeCaplinStateFixtureVersion(t, dirs.SnapCaplin, typ.Name(), 0, 2, ver, log.New())
			s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, SnapshotTypes{
				KeyValueGetters: map[string]KeyValueGetter{typ.Name(): nil},
				Compression:     map[string]bool{},
			}, log.New())
			t.Cleanup(s.Close)
			require.NoError(t, s.OpenFolder())
			require.Contains(t, s.Files(), filepath.Base(segPath))
		})
	}
}

func TestOpenListKeepsNewestVersionAfterClosedListing(t *testing.T) {
	dir := t.TempDir()
	logger := log.New()
	typ := snaptype.BeaconBlocks
	s := NewBaseRoSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dir, []snaptype.Type{typ}, typ, false, logger)
	t.Cleanup(s.Close)

	placeholder := snaptype.SegmentFileName(version.ZeroVersion, 0, 2, typ.Enum())
	require.NoError(t, s.openSegments([]string{placeholder}, false, false))

	older := typ.FileName(version.V1_0, 0, 2)
	current := typ.FileName(typ.Versions().Current, 0, 2)
	createTestSegmentFile(t, 0, 2, typ.Enum(), dir, version.V1_0, logger)
	createTestSegmentFile(t, 0, 2, typ.Enum(), dir, typ.Versions().Current, logger)

	require.NoError(t, s.OpenList([]string{older, current}, false))
	require.Equal(t, []string{current}, s.Files(), "the newest indexed version must remain visible")
}
