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

package state

import (
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/mvcc"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// oneBuiltStepWithMissedAccessors leaves a domain holding one step whose .kv is
// on disk and in dirtyFiles, with its btree accessors removed so they count as
// missed. The returned paths are where a build would put them back.
func oneBuiltStepWithMissedAccessors(t *testing.T) (*Domain, *FilesItem, string, string) {
	t.Helper()
	logger := log.New()
	db, d := testDbAndDomain(t, logger)
	require.True(t, d.Accessors.Has(statecfg.AccessorBTree))

	item := collateOneStep(t, db, d)

	btPath, kveiPath := d.kvBtAccessorPathForItem(item), d.kvExistenceIdxPathForItem(item)
	require.NoError(t, dir.RemoveFile(btPath))
	_ = dir.RemoveFile(kveiPath)
	require.NoFileExists(t, btPath)

	return d, item, btPath, kveiPath
}

// collateOneStep writes two keys and collates step 0, leaving the domain with
// one built step on disk and in dirtyFiles.
func collateOneStep(t *testing.T, db kv.RwDB, d *Domain) *FilesItem {
	t.Helper()
	ctx := t.Context()
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	domainRoTx := d.beginForTests()
	defer domainRoTx.Close()
	writer := domainRoTx.NewWriter()
	defer writer.Close()
	require.NoError(t, writer.PutWithPrev([]byte("k1"), []byte("v1"), 2, nil))
	require.NoError(t, writer.PutWithPrev([]byte("k2"), []byte("v2"), 3, nil))
	require.NoError(t, writer.Flush(ctx, tx))
	require.NoError(t, d.collateBuildIntegrate(ctx, 0, tx, background.NewProgressSet()))

	var item *FilesItem
	d.dirtyFiles.Walk(func(items []*FilesItem) bool {
		for _, it := range items {
			item = it
		}
		return true
	})
	require.NotNil(t, item, "collate must have produced a dirty file")
	return item
}

func missedBtreeOnly(item *FilesItem) *MissedAccessorDomainFiles {
	return &MissedAccessorDomainFiles{
		history: &MissedAccessorHistoryFiles{ii: &MissedAccessorIIFiles{}},
		files:   MissedFilesMap{statecfg.AccessorBTree: []*FilesItem{item}},
	}
}

func runMissedAccessorBuild(t *testing.T, d *Domain, files *MissedAccessorDomainFiles) {
	t.Helper()
	g, gCtx := errgroup.WithContext(t.Context())
	d.BuildMissedAccessors(gCtx, g, background.NewProgressSet(), files, (&Aggregator{}).publishAccessors)
	require.NoError(t, g.Wait())
}

// A merge retires a primary while a missed-accessor build, working from a
// dirtyFiles snapshot taken before the merge, is still writing accessors for
// it. Publishing them anyway leaves files indexing bytes that are being
// deleted, and nothing ever removes them.
func TestBuildMissedAccessors_RetiredPrimaryGetsNoAccessors(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	d, item, btPath, kveiPath := oneBuiltStepWithMissedAccessors(t)

	retire(mvcc.RetireReasonMerged, d.dirtyFiles, []*FilesItem{item}, d.FilenameBase, log.New())
	runMissedAccessorBuild(t, d, missedBtreeOnly(item))

	require.NoFileExists(t, btPath, "the .bt indexes a primary that is being deleted")
	require.NoFileExists(t, kveiPath, "the .kvei indexes a primary that is being deleted")
}

// The converse, so this cannot become a refusal to build: a live primary gets
// its whole accessor set.
func TestBuildMissedAccessors_LivePrimaryGetsItsAccessors(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	d, item, btPath, kveiPath := oneBuiltStepWithMissedAccessors(t)

	runMissedAccessorBuild(t, d, missedBtreeOnly(item))

	require.FileExists(t, btPath)
	require.FileExists(t, kveiPath)
}

// Retirement for a reason that leaves the file on disk is still retirement: the
// item is gone from dirtyFiles either way, and canDelete alone would not say so.
func TestBuildMissedAccessors_RetiredAfterExternalDeleteGetsNoAccessors(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	d, item, btPath, kveiPath := oneBuiltStepWithMissedAccessors(t)

	retire(mvcc.RetireReasonWasDeletedFromDisk, d.dirtyFiles, []*FilesItem{item}, d.FilenameBase, log.New())
	require.False(t, item.canDelete.Load(), "this reason leaves canDelete false")
	runMissedAccessorBuild(t, d, missedBtreeOnly(item))

	require.NoFileExists(t, btPath)
	require.NoFileExists(t, kveiPath)
}

// Something outside the aggregator unlinked the primary — an unwind removing
// files the aggregator still holds open. The item stays in dirtyFiles and its
// mmap keeps reading the deleted inode, so the build succeeds and publishes
// accessors for bytes that are no longer at any path. Nothing removes them.
func TestBuildMissedAccessors_PrimaryGoneFromDiskGetsNoAccessors(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	d, item, btPath, kveiPath := oneBuiltStepWithMissedAccessors(t)

	require.NoError(t, dir.RemoveFile(item.decompressor.FilePath()))
	_, ok := d.dirtyFiles.Get(item)
	require.True(t, ok, "the item must still be in dirtyFiles — that is the hazard")

	runMissedAccessorBuild(t, d, missedBtreeOnly(item))

	require.NoFileExists(t, btPath, "the .bt indexes a primary that is not on disk")
	require.NoFileExists(t, kveiPath, "the .kvei indexes a primary that is not on disk")
	require.NoFileExists(t, stagedAccessorPath(btPath))
	require.NoFileExists(t, stagedAccessorPath(kveiPath))
}

// A v4 emit writes its .kv to a staging path and something else renames it
// into place later. An accessor written straight to its live name in the
// meantime belongs to a set that may never be published — and if the emit is
// abandoned, nothing ever removes it. Accessors stage with their primary and
// publish with it.
func TestBuildKVAccessors_StagesUntilTheSetIsPublished(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)
	ctx := t.Context()

	const fromTxN, toTxN = uint64(1000), uint64(1500)
	finalPath := agg.DomainKVFilePathV4(kv.StorageDomain, fromTxN, toTxN)
	writeTinyKV(t, agg, kv.StorageDomain, finalPath+".regen")

	staged, err := agg.BuildKVAccessors(ctx, kv.StorageDomain, finalPath+".regen", finalPath)
	require.NoError(t, err)
	require.NotEmpty(t, staged.Names())

	for _, name := range staged.Names() {
		require.NoFileExists(t, name, "accessor published before its primary was")
		require.FileExists(t, stagedAccessorPath(name))
	}

	require.NoError(t, staged.Publish())
	for _, name := range staged.Names() {
		require.FileExists(t, name)
		require.NoFileExists(t, stagedAccessorPath(name))
	}
}

// The converse of publishing: an emit that is abandoned leaves nothing at a
// live name and nothing staged either.
func TestBuildKVAccessors_DiscardLeavesNothingBehind(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 1)
	ctx := t.Context()

	const fromTxN, toTxN = uint64(2000), uint64(2500)
	finalPath := agg.DomainKVFilePathV4(kv.CommitmentDomain, fromTxN, toTxN)
	writeTinyKV(t, agg, kv.CommitmentDomain, finalPath+".regen")

	staged, err := agg.BuildKVAccessors(ctx, kv.CommitmentDomain, finalPath+".regen", finalPath)
	require.NoError(t, err)
	require.NotEmpty(t, staged.Names())

	staged.Discard()
	for _, name := range staged.Names() {
		require.NoFileExists(t, name)
		require.NoFileExists(t, stagedAccessorPath(name))
	}
}

func writeTinyKV(t *testing.T, agg *Aggregator, domain kv.Domain, path string) {
	t.Helper()
	comp, err := seg.NewCompressor(t.Context(), "test", path, t.TempDir(), seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	writer := seg.NewWriter(comp, agg.d[domain].Compression)
	for _, pair := range [][2]string{{"k1", "v1"}, {"k2", "v2"}} {
		_, err = writer.Write([]byte(pair[0]))
		require.NoError(t, err)
		_, err = writer.Write([]byte(pair[1]))
		require.NoError(t, err)
	}
	require.NoError(t, comp.Compress())
	comp.Close()
}
