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

package flow

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/preverified"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// The preverified list reaches a node as a synthetic manifest and is
// narrowed twice over: once as a list of items, once as manifest entries.
// Both narrowings read the frontier from the same data, and they are only
// one rule for as long as the two derivations agree on it.
func TestTheOfferedFrontierAgreesWithTheManifestTip(t *testing.T) {
	t.Parallel()
	names := []string{
		"domain/v2.0-commitment.0-8192.kv",
		"domain/v2.0-commitment.406-407.kv",
		"domain/v2.1-accounts.406-407.kv",
		"history/v2.1-accounts.406-407.v",
		"idx/v3.1-accounts.406-407.ef",
	}

	items := make(snapcfg.PreverifiedItems, 0, len(names))
	entries := make([]*snapshot.FileEntry, 0, len(names))
	for i, name := range names {
		items = append(items, preverified.Item{Name: name, Hash: "00"})
		entries = append(entries, &snapshot.FileEntry{Name: name, ToStep: uint64(i)})
	}

	require.Equal(t,
		snapshotsync.DeriveManifestTips(items).StateTipStep,
		offeredStateFrontier(entries),
		"a manifest and the same manifest as entries must name one frontier")
	require.Equal(t, uint64(8192), offeredStateFrontier(entries))
}
