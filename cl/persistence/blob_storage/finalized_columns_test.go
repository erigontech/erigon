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

package blob_storage

import (
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"runtime"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
)

func compactionFS(t *testing.T) afero.Fs {
	t.Helper()
	if runtime.GOOS == "windows" {
		return afero.NewMemMapFs()
	}
	return afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())
}

func TestCompactFinalizedLooseColumns(t *testing.T) {
	fs := compactionFS(t)
	s := implOf(newBatchHarness(t, fs))
	root := common.Hash{1}
	const slot = 35123
	for _, i := range []int64{0, 2} {
		require.NoError(t, s.WriteColumnSidecars(t.Context(), root, i, createTestDataColumnSidecar(slot, i)))
	}
	require.NoError(t, s.compactColumns(t.Context(), slot, root))
	requirePacked(t, s, slot, root, 0, 2)
}

func requirePacked(t *testing.T, s *dataColumnStorageImpl, slot uint64, root common.Hash, indices ...int64) {
	t.Helper()
	for _, i := range indices {
		loose, err := s.exists(slot, root, uint64(i))
		require.NoError(t, err)
		require.False(t, loose, "column %d is still loose", i)
	}
	requireAllReadable(t, NewDataColumnStore(s.fs, s.beaconChainConfig, nil), slot, root, indices...)
}

func TestCompactOnlyFinalizedCanonical(t *testing.T) {
	db := setupTestDB(t)
	s := implOf(newBatchHarness(t, compactionFS(t)))
	s.beaconChainConfig.FuluForkEpoch = 0
	epoch := s.beaconChainConfig.SlotsPerEpoch
	end := 3 * epoch
	start := end - epoch
	ctx := t.Context()
	a, b, c := common.Hash{1}, common.Hash{2}, common.Hash{3}
	for root, slot := range map[common.Hash]uint64{a: start, b: start, c: end} {
		for _, i := range []int64{0, 1} {
			require.NoError(t, s.WriteColumnSidecars(ctx, root, i, createTestDataColumnSidecar(slot, i)))
		}
	}
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, start, a))
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, end, c))
		return beacon_indicies.WriteHighestFinalized(tx, end)
	}))
	next, err := s.compactNext(ctx, db, 0)
	require.NoError(t, err)
	require.Equal(t, start+1, next)
	next, err = s.compactNext(ctx, db, next)
	require.NoError(t, err)
	require.Equal(t, start+2, next, "skip missing slot")
	next, err = s.compactNext(ctx, db, end)
	require.NoError(t, err)
	require.Equal(t, end, next)
	for root, slot := range map[common.Hash]uint64{a: start, b: start, c: end} {
		loose, err := s.exists(slot, root, 0)
		require.NoError(t, err)
		require.Equal(t, root != a, loose)
	}
}

type interruptedCompactionFS struct {
	afero.Fs
	pause, fail      string
	unlinked, resume chan struct{}
}

func (f *interruptedCompactionFS) Remove(name string) error {
	if name == f.fail {
		return os.ErrPermission
	}
	err := f.Fs.Remove(name)
	if name == f.pause && err == nil {
		close(f.unlinked)
		<-f.resume
	}
	return err
}

func TestCompactMixedPackInterrupted(t *testing.T) {
	root := common.Hash{7}
	const slot = 35123
	base := compactionFS(t)
	hold := newRenameHoldFs(t, base, testPackFile(slot, root))
	fs := &interruptedCompactionFS{Fs: hold, unlinked: make(chan struct{}), resume: make(chan struct{})}
	s := implOf(newBatchHarness(t, fs))
	ctx := t.Context()
	require.NoError(t, s.WriteColumnSidecarsBatch(ctx, root, batchTestSidecars(slot, 0, 1)))
	for _, i := range []int64{2, 3, 4} {
		require.NoError(t, s.WriteColumnSidecars(ctx, root, i, createTestDataColumnSidecar(slot, i)))
	}
	_, fs.pause = s.path(slot, root, 2)
	_, fs.fail = s.path(slot, root, 3)
	hold.armed.Store(true)
	done := make(chan error, 1)
	go func() { done <- s.compactColumns(ctx, slot, root) }()
	func() {
		defer closeOnce(t, fs.resume)()
		hold.waitForRename(t)
		response := NewColumnResponse(s)
		defer response.Close()
		require.NoError(t, response.WriteStream(io.Discard, slot, root, 0))
		hold.let()
		select {
		case <-fs.unlinked:
		case err := <-done:
			t.Fatalf("compaction ended before unlink: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("waiting for partial unlink")
		}
		// At this point 0 and 1 came from the old pack, 2 has just
		// moved into the new pack and 3 still has both copies.
		require.NoError(t, response.WriteStream(io.Discard, slot, root, 2))
		requireAllReadable(t, s, slot, root, 0, 1, 2, 3)
	}()
	unlinkErr := waitForResult(t, done)
	require.ErrorIs(t, unlinkErr, os.ErrPermission)
	require.ErrorContains(t, unlinkErr, "column 3")
	loose, err := s.exists(slot, root, 4)
	require.NoError(t, err)
	require.False(t, loose)
	s = implOf(newBatchHarness(t, base))
	requireAllReadable(t, s, slot, root, 0, 1, 2, 3, 4)
	require.NoError(t, s.compactColumns(ctx, slot, root))
	saved, err := s.GetSavedColumnIndex(ctx, slot, root)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 1, 2, 3, 4}, saved)
	_, err = base.Stat(fs.fail)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestCompactPreservesOriginalsOnFailure(t *testing.T) {
	fs := newRenameFailingFs(compactionFS(t), nil)
	s := implOf(newBatchHarness(t, fs))
	root := common.Hash{5}
	const slot = 35123
	ctx := t.Context()
	require.NoError(t, s.WriteColumnSidecarsBatch(ctx, root, batchTestSidecars(slot, 0, 1)))
	require.NoError(t, s.WriteColumnSidecars(ctx, root, 2, createTestDataColumnSidecar(slot, 2)))
	_, packName := s.packPath(slot, root)
	before, err := afero.ReadFile(fs, packName)
	require.NoError(t, err)
	fs.err = syscall.ENOSPC
	require.ErrorIs(t, s.compactColumns(ctx, slot, root), syscall.ENOSPC)
	fs.err = nil
	_, err = fs.Stat(packName + tmpSuffix)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, shadow := s.path(slot, root, 0)
	_, other := s.path(slot, root, 2)
	data, err := afero.ReadFile(fs, other)
	require.NoError(t, err)
	require.NoError(t, afero.WriteFile(fs, shadow, data, 0o600))
	require.ErrorIs(t, s.compactColumns(ctx, slot, root), errColumnConflict)
	after, err := afero.ReadFile(fs, packName)
	require.NoError(t, err)
	require.Equal(t, before, after)
	warm, err := s.GetSavedColumnIndex(ctx, slot, root)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 1, 2}, warm)
	require.NoError(t, afero.WriteFile(fs, packName, []byte("corrupt"), 0o600))
	require.ErrorIs(t, s.compactColumns(ctx, slot, root), errCorruptPack)
	saved, err := s.GetSavedColumnIndex(ctx, slot, root)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 2}, saved)
	for _, name := range []string{shadow, other} {
		got, err := afero.ReadFile(fs, name)
		require.NoError(t, err)
		require.Equal(t, data, got)
	}
}

func TestCompactGloasColumns(t *testing.T) {
	s := implOf(newBatchHarness(t, compactionFS(t)))
	cfg := s.beaconChainConfig
	cfg.NumberOfColumns = 64
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
	cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0, 0
	root := common.Hash{9}
	const slot = 35123
	for _, i := range []int64{0, 63} {
		col := cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)
		col.Slot, col.Index = slot, uint64(i)
		require.NoError(t, s.WriteColumnSidecars(t.Context(), root, i, col))
	}
	require.NoError(t, s.compactColumns(t.Context(), slot, root))
	requirePacked(t, s, slot, root, 0, 63)
	requireEarliest(t, NewDataColumnStore(s.fs, cfg, nil), slot)
}

func TestCompactWorkerFullCustody(t *testing.T) {
	db := setupTestDB(t)
	fs := compactionFS(t)
	s := implOf(newBatchHarness(t, fs))
	cfg := s.beaconChainConfig
	cfg.FuluForkEpoch, cfg.SecondsPerSlot = 0, 1
	slot := 2 * cfg.SlotsPerEpoch
	root := common.Hash{12}
	for i := range int64(cfg.NumberOfColumns) {
		require.NoError(t, s.WriteColumnSidecars(t.Context(), root, i, createTestDataColumnSidecar(slot, i)))
	}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, root))
		return beacon_indicies.WriteHighestFinalized(tx, slot+cfg.SlotsPerEpoch)
	}))
	stop := StartColumnCompaction(t.Context(), db, s)
	defer stop()
	_, last := s.path(slot, root, cfg.NumberOfColumns-1)
	require.Eventually(t, func() bool {
		_, err := fs.Stat(last)
		return os.IsNotExist(err)
	}, 5*time.Second, 10*time.Millisecond)
	stop()
	requirePacked(t, s, slot, root, batchTestIndices(128)...)
}

func TestCompactAllowsUnrelatedPruningAndWrites(t *testing.T) {
	const expired, packing, live = subdivisionSlot, 65 * subdivisionSlot, 66 * subdivisionSlot
	oldRoot, root, liveRoot := common.Hash{1}, common.Hash{2}, common.Hash{3}
	fs := newRenameHoldFs(t, afero.NewMemMapFs(), testPackFile(packing, root))
	s := implOf(newBatchHarness(t, fs))
	ctx := t.Context()
	writeLoose(t, s, oldRoot, expired)
	writeLoose(t, s, root, packing)
	require.NoError(t, s.WriteColumnSidecars(ctx, root, 1, createTestDataColumnSidecar(packing, 1)))

	fs.armed.Store(true)
	defer fs.let()
	packed := make(chan error, 1)
	go func() { packed <- s.compactColumns(ctx, packing, root) }()
	fs.waitForRename(t)

	pruned := make(chan error, 1)
	go func() { pruned <- s.PruneBelow(t.Context(), packing) }()
	require.NoError(t, waitForResult(t, pruned))
	require.False(t, columnExists(t, s, expired, oldRoot, 0))

	// Expiring the bucket being packed must wait for publication. The
	// floor can still advance and admit writes in the next bucket.
	go func() { pruned <- s.PruneBelow(t.Context(), live) }()
	require.Eventually(t, func() bool { return s.pruneFloor.Load() == live }, 5*time.Second, time.Millisecond)
	written := make(chan error, 1)
	go func() { written <- s.WriteColumnSidecars(ctx, liveRoot, 0, createTestDataColumnSidecar(live, 0)) }()
	require.NoError(t, waitForResult(t, written))
	requireAllReadable(t, s, packing, root, 0, 1)

	fs.let()
	require.NoError(t, waitForResult(t, packed))
	require.NoError(t, waitForResult(t, pruned))
	require.False(t, columnExists(t, s, packing, root, 0))
	requireAllReadable(t, s, live, liveRoot, 0)
	require.Empty(t, s.bucketLocks.active)
}

func TestEarliestStoredSlotDuringCompaction(t *testing.T) {
	const slot = 35_123
	fs := &openHookFs{Fs: compactionFS(t)}
	s := implOf(newBatchHarness(t, fs))
	root := common.Hash{1}
	writeLoose(t, s, root, slot)
	require.NoError(t, s.WriteColumnSidecars(t.Context(), root, 1, createTestDataColumnSidecar(slot, 1)))
	writeLoose(t, s, common.Hash{2}, slot+1)

	// Publish the pack after the scan lists the loose files but before
	// it opens either of them. Directory iteration order is unspecified.
	_, first := s.path(slot, root, 0)
	_, second := s.path(slot, root, 1)
	fs.setOnOpen(func(name string) {
		if name != first && name != second {
			return
		}
		fs.setOnOpen(nil)
		require.NoError(t, s.compactColumns(t.Context(), slot, root))
	})

	requireEarliest(t, s, slot)
	_, err := fs.Stat(testPackFile(slot, root))
	require.NoError(t, err)
	requireAllReadable(t, s, slot, root, 0, 1)
	requireEarliest(t, s, slot)
}

func TestCompactionDoesNotBlockAnotherRoot(t *testing.T) {
	const slot = 35123
	root, live := common.Hash{2}, common.Hash{66}
	fs := newRenameHoldFs(t, afero.NewMemMapFs(), testPackFile(slot, root))
	s := implOf(newBatchHarness(t, fs))
	ctx := t.Context()
	writeLoose(t, s, root, slot)
	require.NoError(t, s.WriteColumnSidecars(ctx, root, 1, createTestDataColumnSidecar(slot, 1)))
	writeLoose(t, s, live, slot+96)

	fs.armed.Store(true)
	defer fs.let()
	packed := make(chan error, 1)
	go func() { packed <- s.compactColumns(ctx, slot, root) }()
	fs.waitForRename(t)
	lock := s.roots.retain(root)
	defer lock.release()
	require.False(t, lock.TryRLock(), "the compacted root must stay locked through publication")

	done := make(chan error, 1)
	go func() {
		_, err := s.GetSavedColumnIndex(ctx, slot+96, live)
		if err == nil {
			err = s.WriteColumnSidecars(ctx, live, 1, createTestDataColumnSidecar(slot+96, 1))
		}
		done <- err
	}()
	require.NoError(t, waitForResult(t, done))
	requireAllReadable(t, s, slot+96, live, 0, 1)
	fs.let()
	require.NoError(t, waitForResult(t, packed))
	requireAllReadable(t, s, slot, root, 0, 1)
}

func TestCompactDirectorySync(t *testing.T) {
	const slot = 35123
	root := common.Hash{1}
	packs := path.Dir(testPackFile(slot, root))
	for _, dir := range []string{packs, path.Dir(packs)} {
		t.Run(dir, func(t *testing.T) {
			fs := newFailingFs(afero.NewMemMapFs())
			s := implOf(newBatchHarness(t, fs))
			writeLoose(t, s, root, slot)
			require.NoError(t, s.WriteColumnSidecars(t.Context(), root, 1, createTestDataColumnSidecar(slot, 1)))
			fs.failSyncAt(dir, os.ErrPermission)
			require.ErrorIs(t, s.compactColumns(t.Context(), slot, root), os.ErrPermission)
			for i := range uint64(2) {
				loose, err := s.exists(slot, root, i)
				require.NoError(t, err)
				require.True(t, loose)
			}
			fs.clearFailures()
			s = implOf(newBatchHarness(t, fs))
			require.NoError(t, s.compactColumns(t.Context(), slot, root))
			requirePacked(t, s, slot, root, 0, 1)
		})
	}
}

func TestCompactWorkerStopJoins(t *testing.T) {
	db := setupTestDB(t)
	synctest.Test(t, func(t *testing.T) {
		const slot = 64
		root := common.Hash{12}
		fs := newRenameHoldFs(t, afero.NewMemMapFs(), testPackFile(slot, root))
		s := implOf(newBatchHarness(t, fs))
		cfg := s.beaconChainConfig
		cfg.FuluForkEpoch, cfg.SecondsPerSlot = 0, 1
		writeLoose(t, s, root, slot)
		require.NoError(t, s.WriteColumnSidecars(t.Context(), root, 1, createTestDataColumnSidecar(slot, 1)))
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, root))
			return beacon_indicies.WriteHighestFinalized(tx, slot+cfg.SlotsPerEpoch)
		}))
		fs.armed.Store(true)
		stop := StartColumnCompaction(t.Context(), db, s)
		defer stop()
		defer fs.let()
		fs.waitForRename(t)
		done := make(chan error, 1)
		go func() { stop(); done <- nil }()
		synctest.Wait()
		require.Empty(t, done)
		fs.let()
		require.NoError(t, waitForResult(t, done))
	})
}

func TestCompactConflicts(t *testing.T) {
	const slot = 35123
	root := common.Hash{6}
	for _, tc := range []string{"slot", "index", "length", "bytes"} {
		t.Run(tc, func(t *testing.T) {
			fs := afero.NewMemMapFs()
			s := implOf(newBatchHarness(t, fs))
			ctx := t.Context()
			cols := batchTestSidecars(slot, 0, 1)
			cols[0].SignedBlockHeader.Header.ProposerIndex = 1
			require.NoError(t, s.WriteColumnSidecarsBatch(ctx, root, cols))
			packName := testPackFile(slot, root)
			before, err := afero.ReadFile(fs, packName)
			require.NoError(t, err)
			_, name := s.path(slot, root, 0)
			switch tc {
			case "slot", "index":
				col := createTestDataColumnSidecar(slot, 2)
				if tc == "slot" {
					col.SignedBlockHeader.Header.Slot++
				} else {
					col.Index++
				}
				_, name = s.path(slot, root, 2)
				require.NoError(t, s.encodeTo(name, col))
			case "length", "bytes":
				frame := packFrames(t, fs, slot, root, s.beaconChainConfig.NumberOfColumns)[0]
				if tc == "length" {
					// Extend into the next frame so the byte comparison alone would pass.
					data := before[frame.off : frame.off+uint64(frame.n)+1]
					require.NoError(t, afero.WriteFile(fs, name, data, 0o600))
				} else {
					cols[0].SignedBlockHeader.Header.ProposerIndex = 2
					require.NoError(t, s.encodeTo(name, cols[0]))
					info, err := fs.Stat(name)
					require.NoError(t, err)
					require.Equal(t, int64(frame.n), info.Size())
				}
			}
			loose, err := afero.ReadFile(fs, name)
			require.NoError(t, err)
			require.ErrorIs(t, s.compactColumns(ctx, slot, root), errColumnConflict)
			after, err := afero.ReadFile(fs, packName)
			require.NoError(t, err)
			require.Equal(t, before, after)
			got, err := afero.ReadFile(fs, name)
			require.NoError(t, err)
			require.Equal(t, loose, got)
		})
	}
}

type (
	failingCanonicalDB struct{ kv.RoDB }
	failingCanonicalTx struct{ kv.Tx }
)

func (db failingCanonicalDB) View(ctx context.Context, fn func(kv.Tx) error) error {
	return db.RoDB.View(ctx, func(tx kv.Tx) error { return fn(failingCanonicalTx{tx}) })
}

func (tx failingCanonicalTx) GetOne(table string, key []byte) ([]byte, error) {
	if table == kv.CanonicalBlockRoots {
		return nil, os.ErrPermission
	}
	return tx.Tx.GetOne(table, key)
}

func TestCompactBoundariesAndProgress(t *testing.T) {
	ctx := t.Context()
	db := setupTestDB(t)
	s := implOf(newBatchHarness(t, afero.NewMemMapFs()))
	cfg := s.beaconChainConfig
	cfg.FuluForkEpoch = 2
	start := cfg.SlotsPerEpoch * cfg.FuluForkEpoch
	root := common.Hash{7}
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return beacon_indicies.WriteHighestFinalized(tx, start) }))
	next, err := s.compactNext(ctx, db, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(1), next)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, start+2, root))
		return beacon_indicies.WriteHighestFinalized(tx, start+cfg.SlotsPerEpoch)
	}))
	next, err = s.compactNext(ctx, failingCanonicalDB{db}, 1)
	require.ErrorIs(t, err, os.ErrPermission)
	require.ErrorContains(t, err, fmt.Sprintf("slot %d", start))
	require.Equal(t, start, next)
	next, err = s.compactNext(ctx, db, next)
	require.NoError(t, err)
	require.Equal(t, start+1, next)
	writeLoose(t, s, root, start+2)
	require.NoError(t, s.WriteColumnSidecars(ctx, root, 1, createTestDataColumnSidecar(start+2, 1)))
	require.NoError(t, s.PruneBelow(t.Context(), start+2))
	_, name := s.path(start+2, root, 1)
	require.NoError(t, afero.WriteFile(s.fs, name, []byte{0x80}, 0o600))
	next, err = s.compactNext(ctx, db, next)
	require.ErrorIs(t, err, io.EOF)
	require.ErrorContains(t, err, root.String())
	require.ErrorContains(t, err, fmt.Sprintf("slot %d", start+2))
	require.ErrorContains(t, err, "column 1")
	require.Equal(t, start+3, next)
	require.NoError(t, s.PruneBelow(t.Context(), start+3))
	require.NoError(t, s.compactColumns(ctx, start+2, root))
}

type shadowStatFS struct {
	afero.Fs
	loose [2]string
}

func (fs shadowStatFS) Stat(name string) (os.FileInfo, error) {
	if name == fs.loose[0] || name == fs.loose[1] {
		return nil, os.ErrPermission
	}
	return fs.Fs.Stat(name)
}

func TestEarliestStoredSlotShadowStatFailure(t *testing.T) {
	const slot = 35123
	root := common.Hash{5}
	s := implOf(newBatchHarness(t, afero.NewMemMapFs()))
	require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), root, batchTestSidecars(slot, 0, 1)))
	var loose [2]string
	for i := range loose {
		_, loose[i] = s.path(slot, root, uint64(i))
	}
	fresh := NewDataColumnStore(shadowStatFS{s.fs, loose}, s.beaconChainConfig, nil)
	_, found, err := fresh.EarliestStoredSlot(t.Context())
	require.ErrorIs(t, err, os.ErrPermission)
	require.False(t, found)
}
