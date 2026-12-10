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

package storage

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// An archive publisher is expected to offer ranges a bounded consumer has
// retired — that is the archive working. Adopting the offer costs the consumer
// disk and bandwidth for files it can never answer a read from.
func TestConsumerRetentionRefusesAnOfferItCannotRead(t *testing.T) {
	t.Parallel()

	const offeredTip = 4_000_000
	wanted := consumerRetention(prune.MinimalMode, nil)
	require.NotNil(t, wanted, "a bounded policy has to narrow the fetch")

	keeps := func(name string) bool {
		return wanted(&snapshot.FileEntry{Name: name}, offeredTip)
	}

	require.True(t, keeps("domain/v1.0-accounts.0-1024.kv"))
	require.True(t, keeps("v1.0-003990-004000-bodies.seg"))
	require.False(t, keeps("history/v1.0-accountsHistory.0-1024.v"))
	require.False(t, keeps("idx/v1.0-accountsIdx.0-1024.ef"))
	require.False(t, keeps("v1.0-000000-000500-bodies.seg"))
}

// An archive narrows nothing, and the orchestrator reads a nil predicate as
// "fetch everything" — so an archive must not be given one at all.
func TestConsumerRetentionIsAbsentForAnArchive(t *testing.T) {
	t.Parallel()

	require.Nil(t, consumerRetention(prune.ArchiveMode, nil))
	require.Nil(t, consumerRetention(prune.Mode{}, nil))
}
