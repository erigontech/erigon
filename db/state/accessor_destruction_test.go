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
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

// closeAccessorHandles drops the item's accessor handles while leaving the
// files where they are, which is the state a member downloaded after its item
// was opened is in: present on disk, unknown to the item.
func closeAccessorHandles(item *FilesItem) {
	if item.index != nil {
		item.index.Close()
		item.index = nil
	}
	if item.bindex != nil {
		item.bindex.Close()
		item.bindex = nil
	}
	if item.existence != nil {
		item.existence.Close()
		item.existence = nil
	}
}

// An accessor is useless without the bytes it was built from, so whatever ends
// a primary's life ends its accessors'. Enumerating them from the handles the
// item happens to hold open misses any member that reached disk without being
// opened, and nothing else ever removes it.
func TestCloseFilesAndRemove_RemovesAccessorsItNeverOpened(t *testing.T) {
	logger := log.New()
	db, d := testDbAndDomain(t, logger)
	item := collateOneStep(t, db, d)

	btPath, kveiPath := d.kvBtAccessorPathForItem(item), d.kvExistenceIdxPathForItem(item)
	require.FileExists(t, btPath, "collate must have built the btree accessor")

	closeAccessorHandles(item)
	require.FileExists(t, btPath, "closing a handle must not remove the file")

	item.closeFilesAndRemove()

	require.NoFileExists(t, btPath, "accessor outlived the primary it describes")
	require.NoFileExists(t, kveiPath, "accessor outlived the primary it describes")
}

// Unlinking a member is not enough on its own: the downloader seeds by name and
// goes on advertising what it was never told to drop. The list that ends a
// set's life has to name every member, including the ones no handle was held
// on.
func TestSetMemberPaths_NamesAccessorsNoHandleWasHeldOn(t *testing.T) {
	logger := log.New()
	db, d := testDbAndDomain(t, logger)
	item := collateOneStep(t, db, d)

	btPath := d.kvBtAccessorPathForItem(item)
	require.FileExists(t, btPath)
	closeAccessorHandles(item)

	named := item.SetMemberPaths(d.dirs.Snap)

	require.Contains(t, named, "domain/"+filepath.Base(btPath),
		"a member on disk was left out of the list that ends the set")
}
