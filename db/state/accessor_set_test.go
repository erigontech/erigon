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

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
)

func TestBuildAccessorSet_BTreeStagesEveryDeclaredMember(t *testing.T) {
	d, item, btPath, kveiPath := oneBuiltStepWithMissedAccessors(t)
	require.True(t, d.Accessors.Has(statecfg.AccessorExistence))

	staged, err := d.buildAccessorSet(t.Context(), d.accessorPathsForItem(item), item.decompressor, background.NewProgressSet())
	require.NoError(t, err)
	require.ElementsMatch(t, []string{btPath, kveiPath}, staged.Names())

	for _, name := range staged.Names() {
		require.FileExists(t, stagedPath(name))
		require.NoFileExists(t, name)
	}

	require.NoError(t, staged.Publish())
	for _, name := range staged.Names() {
		require.FileExists(t, name)
		require.NoFileExists(t, stagedPath(name))
	}
}

func TestBuildAccessorSet_HashMapStagesItsOneMember(t *testing.T) {
	cfg := statecfg.Schema.AccountsDomain
	cfg.Accessors = statecfg.AccessorHashMap
	cfg.FileVersion.AccessorKVI = version.V1_0_standart
	db, d := testDbAndDomainOfStep(t, cfg, 16, log.New())
	require.True(t, d.Accessors.Has(statecfg.AccessorHashMap))

	item := collateOneStep(t, db, d)
	paths := d.accessorPathsForItem(item)
	staged, err := d.buildAccessorSet(t.Context(), paths, item.decompressor, background.NewProgressSet())
	require.NoError(t, err)
	require.Equal(t, []string{paths.kvi}, staged.Names())
	require.FileExists(t, stagedPath(paths.kvi))

	require.NoError(t, staged.Publish())
	require.FileExists(t, paths.kvi)
}

func TestBuildFiles_PrimaryIsNotLiveUntilItsAccessorsAre(t *testing.T) {
	cfg := statecfg.Schema.AccountsDomain
	cfg.Accessors = statecfg.AccessorHashMap
	cfg.FileVersion.AccessorKVI = version.V1_0_standart
	db, d := testDbAndDomainOfStep(t, cfg, 16, log.New())

	kvPath := d.kvNewFilePath(0, 1)
	liveWhileBuilding := false
	d._testBuildAccessorHook = func(*recsplit.RecSplit) {
		exists, err := dir.FileExist(kvPath)
		require.NoError(t, err)
		liveWhileBuilding = exists
	}

	item := collateOneStep(t, db, d)
	require.NotNil(t, item)

	require.False(t, liveWhileBuilding, "the .kv is at its live name while its accessor is still being built")
	require.FileExists(t, kvPath)
	require.FileExists(t, d.kviAccessorNewFilePath(0, 1))
}
