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
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
)

func TestCompactFinalizedLooseColumns(t *testing.T) {
	fs := afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())
	s := newBatchHarness(t, fs).storage.(*dataColumnStorageImpl)
	root := common.Hash{1}
	const slot = 35123
	for _, i := range []int64{0, 2} {
		require.NoError(t, s.WriteColumnSidecars(t.Context(), root, i, createTestDataColumnSidecar(slot, i)))
	}
	require.NoError(t, s.compactColumns(t.Context(), slot, root))
	for _, i := range []int64{0, 2} {
		exists, err := s.exists(slot, root, uint64(i))
		require.NoError(t, err)
		require.False(t, exists, "loose column remains after finalization")
		v, err := s.ReadColumnSidecarByColumnIndex(t.Context(), slot, root, i)
		require.NoError(t, err)
		require.Equal(t, uint64(i), v.Index)
	}
}

func TestCompactOnlyFinalizedCanonical(t *testing.T) {
	db := setupTestDB(t)
	s := newBatchHarness(t, afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())).storage.(*dataColumnStorageImpl)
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
	pause            string
	unlinked, resume chan struct{}
}

func (f *interruptedCompactionFS) Remove(name string) error {
	if name == f.pause {
		close(f.unlinked)
		<-f.resume
		return os.ErrPermission
	}
	return f.Fs.Remove(name)
}

func TestCompactMixedPackInterrupted(t *testing.T) {
	base := afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())
	fs := &interruptedCompactionFS{Fs: base, unlinked: make(chan struct{}), resume: make(chan struct{})}
	s := newBatchHarness(t, fs).storage.(*dataColumnStorageImpl)
	root := common.Hash{7}
	const slot = 35123
	ctx := t.Context()
	require.NoError(t, s.WriteColumnSidecarsBatch(ctx, root, batchTestSidecars(slot, 0, 1)))
	for _, i := range []int64{2, 3} {
		require.NoError(t, s.WriteColumnSidecars(ctx, root, i, createTestDataColumnSidecar(slot, i)))
	}
	_, fs.pause = s.path(slot, root, 3)
	done := make(chan error, 1)
	go func() { done <- s.compactColumns(ctx, slot, root) }()
	func() {
		defer close(fs.resume)
		select {
		case <-fs.unlinked:
		case err := <-done:
			t.Fatalf("compaction ended before unlink: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("waiting for partial unlink")
		}
		// At this point 0 and 1 came from the old pack, 2 has just
		// moved into the new pack and 3 still has both copies.
		for i := range int64(4) {
			v, err := s.ReadColumnSidecarByColumnIndex(ctx, slot, root, i)
			require.NoError(t, err)
			require.Equal(t, uint64(i), v.Index)
		}
	}()
	require.ErrorIs(t, <-done, os.ErrPermission)
	s = newBatchHarness(t, base).storage.(*dataColumnStorageImpl)
	require.NoError(t, s.compactColumns(ctx, slot, root))
	saved, err := s.GetSavedColumnIndex(ctx, slot, root)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 1, 2, 3}, saved)
	_, err = base.Stat(fs.pause)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestCompactPreservesOriginalsOnFailure(t *testing.T) {
	fs := newRenameFailingFs(afero.NewBasePathFs(afero.NewOsFs(), t.TempDir()), nil)
	s := newBatchHarness(t, fs).storage.(*dataColumnStorageImpl)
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
	require.NoError(t, afero.WriteFile(fs, packName, []byte("corrupt"), 0o600))
	require.ErrorIs(t, s.compactColumns(ctx, slot, root), errCorruptPack)
	for _, name := range []string{shadow, other} {
		got, err := afero.ReadFile(fs, name)
		require.NoError(t, err)
		require.Equal(t, data, got)
	}
}

func TestCompactGloasColumns(t *testing.T) {
	s := newBatchHarness(t, afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())).storage.(*dataColumnStorageImpl)
	s.beaconChainConfig.NumberOfColumns = 64
	s.beaconChainConfig.GloasForkEpoch = 0
	root := common.Hash{9}
	const slot = 35123
	for _, i := range []int64{0, 63} {
		col := cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)
		col.Slot, col.Index = slot, uint64(i)
		require.NoError(t, s.WriteColumnSidecars(t.Context(), root, i, col))
	}
	require.NoError(t, s.compactColumns(t.Context(), slot, root))
	requireEarliest(t, NewDataColumnStore(s.fs, s.beaconChainConfig, nil), slot)
}

func TestCompactWorkerFullCustody(t *testing.T) {
	db := setupTestDB(t)
	fs := afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())
	s := newBatchHarness(t, fs).storage.(*dataColumnStorageImpl)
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
	fresh := NewDataColumnStore(fs, cfg, nil)
	for i := range int64(cfg.NumberOfColumns) {
		col, err := fresh.ReadColumnSidecarByColumnIndex(t.Context(), slot, root, i)
		require.NoError(t, err)
		require.Equal(t, uint64(i), col.Index)
	}
}

func TestCompactAllowsUnrelatedPruningAndWrites(t *testing.T) {
	const expired, packing, live = subdivisionSlot, 3 * subdivisionSlot, 4 * subdivisionSlot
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
	go func() { pruned <- s.PruneBelow(packing) }()
	require.NoError(t, waitForResult(t, pruned))
	require.False(t, columnExists(t, s, expired, oldRoot, 0))

	// Expiring the bucket being packed must wait for publication. The
	// floor can still advance and admit writes in the next bucket.
	go func() { pruned <- s.PruneBelow(live) }()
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
}

func TestEarliestStoredSlotDuringCompaction(t *testing.T) {
	const slot = 35_123
	fs := &openHookFs{Fs: afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())}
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

// The two roots collide in the old 64-stripe lock table. An unrelated
// block must still make progress while a finalized pack is syncing.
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
