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

package downloader

import (
	"testing"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/require"
)

func TestPublicSet_AFileIsPrivateUntilTheParentPublishedIt(t *testing.T) {
	parentManifest := metainfo.Hash{1}
	parentFile, forkFile := metainfo.Hash{2}, metainfo.Hash{3}
	set := NewPublicSet(parentManifest)

	require.False(t, set.Private(parentManifest), "the parent's manifest is the parent's own data")
	require.True(t, set.Private(parentFile), "nothing is public before the parent manifest says so")

	set.Add(parentFile)
	require.False(t, set.Private(parentFile))
	require.True(t, set.Private(forkFile))
}

// A fork off a root that publishes no manifest has nothing it can prove is
// the parent's, so it keeps everything private.
func TestPublicSet_NoParentManifestKeepsEverythingPrivate(t *testing.T) {
	set := NewPublicSet(metainfo.Hash{})
	require.True(t, set.Private(metainfo.Hash{}))
	require.True(t, set.Private(metainfo.Hash{7}))
}
