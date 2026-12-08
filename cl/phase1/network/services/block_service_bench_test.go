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

package services

import (
	"testing"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
)

func benchmarkFinalizedWriteService(b *testing.B) (*blockService, *mock_services.ForkChoiceStorageMock, *cltypes.SignedBeaconBlock) {
	b.Helper()
	db := mdbx.New(dbcfg.CaplinDB, log.New()).Path(b.TempDir()).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg { return kv.ChaindataTablesCfg }).MustOpen()
	b.Cleanup(db.Close)
	store := &mock_services.ForkChoiceStorageMock{FinalizedSlotVal: blockServiceFinalizedWriteTestSlot}
	service := &blockService{db: db, forkchoiceStore: store}
	block := persistedFinalizedWriteTestBlock(b, db, 1)
	if _, err := service.processAndStoreBlock(b.Context(), block, true); err != nil {
		b.Fatal(err)
	}
	return service, store, block
}

func BenchmarkFinalizedWriteUnchangedSlot(b *testing.B) {
	service, _, block := benchmarkFinalizedWriteService(b)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := service.processAndStoreBlock(b.Context(), block, true); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFinalizedWriteChangedSlot(b *testing.B) {
	service, store, block := benchmarkFinalizedWriteService(b)
	b.ReportAllocs()
	for b.Loop() {
		store.FinalizedSlotVal++
		if _, err := service.processAndStoreBlock(b.Context(), block, true); err != nil {
			b.Fatal(err)
		}
	}
}
