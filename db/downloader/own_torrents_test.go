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

	"github.com/anacrolix/torrent"
	"github.com/stretchr/testify/assert"
)

// The torrent client may be shared with anything else in the process that
// needs one, so what it holds is not the same question as what this
// downloader put there. Advertising and verification must ask the second.
func TestIsRegistered_DistinguishesOurTorrentsFromAStrangers(t *testing.T) {
	d := &Downloader{torrentsByName: map[snapshotName]*torrent.Torrent{
		snapshotNameKey("v1-000000-000500-headers.seg"): nil,
	}}

	assert.True(t, d.isRegistered("v1-000000-000500-headers.seg"))
	assert.False(t, d.isRegistered("bafyreigh2akiscaildcc3fhjmtqg4ewqgxpq7rnqxhscgmnqh2akiscai"),
		"a document named by its CID is not one of our snapshot files")
}

func TestOwnNames_KeepsOnlyWhatThePredicateClaims(t *testing.T) {
	mine := map[string]struct{}{"a.seg": {}, "b.seg": {}}
	registered := func(name string) bool { _, ok := mine[name]; return ok }

	got := ownNames([]string{"a.seg", "cid-document", "b.seg"}, registered)
	assert.Equal(t, []string{"a.seg", "b.seg"}, got)
}

func TestOwnNames_EmptyWhenNoneAreOurs(t *testing.T) {
	got := ownNames([]string{"one", "two"}, func(string) bool { return false })
	assert.Empty(t, got)
}
