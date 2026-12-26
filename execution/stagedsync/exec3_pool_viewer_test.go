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

package stagedsync

import (
	"testing"

	"github.com/erigontech/erigon/db/kv/temporal"
)

// TestProductionDBPinsOneBlockFilesGeneration pins the wiring, not the
// capability: the pool falls back to a per-worker generation for a database
// that does not satisfy blockFilesViewer, so the production type has to.
func TestProductionDBPinsOneBlockFilesGeneration(t *testing.T) {
	t.Parallel()
	var db any = (*temporal.DB)(nil)
	if _, ok := db.(blockFilesViewer); !ok {
		t.Fatal("*temporal.DB must satisfy blockFilesViewer, else every worker pins its own generation")
	}
}
