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
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
)

// spec:Ownership.owner
// spec:Ownership.published_is_the_downloaders
// spec:Ownership.builder_may_not_establish_published
//
// A coordinate the manifest publishes is the downloader's, so the builder must
// fetch it rather than produce it: the copy that lands second sits beside the
// other's accessor, and an accessor's offsets mean nothing against bytes it was
// not built from.
func TestBuildFiles_DefersAStepTheDownloaderOwns(t *testing.T) {
	t.Parallel()
	db, agg := testDbAndAggregatorv3(t, 10)
	const step = kv.Step(0)

	var asked []string
	agg.SetDownloadable(func(name string) bool {
		asked = append(asked, name)
		return strings.HasPrefix(name, "domain/") && strings.HasSuffix(name, "-accounts.0-1.kv")
	})

	err := agg.buildFiles(context.Background(), db, step, agg.FirstTxNumOfStep(step+1), nil)
	require.ErrorIs(t, err, errStepOwnedByDownloader,
		"a published member makes the whole step the downloader's")
	require.ErrorIs(t, err, errStepNotReady,
		"the build loops already wait on this, so the deferral must read as not-ready")
	for _, name := range asked {
		require.True(t, strings.HasPrefix(name, "domain/"),
			"the question is asked under the name the manifest publishes, not a bare basename: %q", name)
	}
}

// Nothing published means the coordinate is the builder's, which is what a node
// with no manifest must assume.
func TestBuildFiles_BuildsWhenNothingIsPublished(t *testing.T) {
	t.Parallel()
	_, agg := testDbAndAggregatorv3(t, 10)
	agg.SetDownloadable(func(string) bool { return false })

	_, owned := agg.ownedByDownloader(kv.Step(0))
	require.False(t, owned)

	agg.SetDownloadable(nil)
	_, owned = agg.ownedByDownloader(kv.Step(0))
	require.False(t, owned, "no predicate installed means every coordinate is the builder's")
}
