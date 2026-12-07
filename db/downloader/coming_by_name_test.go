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

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snaptype"
)

// "Coming" has to mean a fetch that will deliver, because the index builder
// waits on it instead of building and the orchestrator declines to start
// another fetch for a name the local producer owns. A registered torrent that
// has been closed delivers nothing, so reporting it as coming leaves the name
// to be filled by nobody: the builder defers to the downloader, the downloader
// defers to the producer, and the producer is the builder.
func TestComingByNameIsFalseForAClosedTorrent(t *testing.T) {
	require := require.New(t)
	d := newDownloaderTest(t).downloader
	const name = "domain/v2.0-accounts.0-1024.bt"
	writeSnapFile(t, d, name)

	d.lock.Lock()
	tor, _, err := d.addTorrent(name, snaptype.Hex2InfoHash("bb"))
	d.lock.Unlock()
	require.NoError(err)
	require.True(d.ComingByName(name), "precondition: a registered torrent is coming")

	tor.Drop()
	require.False(d.ComingByName(name),
		"a closed torrent delivers nothing, so nothing is coming for this name")
}
