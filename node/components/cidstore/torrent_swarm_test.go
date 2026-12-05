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

package cidstore

import (
	"testing"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A peer chooses the metainfo behind an info-hash, so what it describes has to
// be checked before any of it is read. The CID check catches wrong bytes; this
// catches a torrent that would have us read the wrong thing in the first
// place.
func TestValidateInfo_AcceptsASingleFileNamedByTheCID(t *testing.T) {
	require.NoError(t, validateInfo(&metainfo.Info{Name: "bafy-doc", Length: 42}, "bafy-doc", 1<<20))
}

func TestValidateInfo_RefusesAMultiFileTorrent(t *testing.T) {
	info := &metainfo.Info{
		Name:  "bafy-doc",
		Files: []metainfo.FileInfo{{Length: 1}, {Length: 2}},
	}
	err := validateInfo(info, "bafy-doc", 1<<20)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "multi-file")
}

// The name is what the document is filed under, so a mismatch means the peer
// is answering a different question.
func TestValidateInfo_RefusesAMismatchedName(t *testing.T) {
	err := validateInfo(&metainfo.Info{Name: "something-else", Length: 42}, "bafy-doc", 1<<20)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "names")
}

// An operational document is kilobytes. A peer must not be able to make us
// download a snapshot-sized file by advertising it as one.
func TestValidateInfo_RefusesAnOversizedDocument(t *testing.T) {
	err := validateInfo(&metainfo.Info{Name: "bafy-doc", Length: 1 << 30}, "bafy-doc", 1<<20)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "bytes")
}

func TestValidateInfo_RefusesAnEmptyDocument(t *testing.T) {
	err := validateInfo(&metainfo.Info{Name: "bafy-doc", Length: 0}, "bafy-doc", 1<<20)
	require.Error(t, err)
}
