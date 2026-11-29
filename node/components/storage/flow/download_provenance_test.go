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
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// An entry has to say who produced its bytes. The orchestrator knows it is the
// downloader; one call later AddFile does not, which is what stops the set
// verbs being driven from there.
func TestDownloadComplete_RecordsWhoProducedTheBytes(t *testing.T) {
	bus := newBusForTest()
	storage := &recordingStorage{inv: snapshot.NewInventory()}
	o := NewWithStorage(bus, storage, logger())
	require.NoError(t, o.Start(context.Background()))
	t.Cleanup(func() { _ = o.Close() })

	const name = "v1.1-002990-002991-headers.seg"
	bus.Publish(DownloadComplete{FileName: name, Size: 642396})

	waitUntil(t, func() bool {
		return len(storage.snapshotRecorded()) == 1
	}, 2*time.Second, "RecordFile for the downloaded file")

	got := storage.snapshotRecorded()[0]
	require.Equal(t, snapshot.Downloader, got.ProducedBy.Role(),
		"bytes a peer sent are the downloader's")
	require.NotEqual(t, snapshot.ActorID{}, got.ProducedBy,
		"the identity must be one the inventory issued, not a zero value")
}
