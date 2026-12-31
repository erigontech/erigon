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
	"bytes"
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
)

type pbinCancelOnSecondCheck struct {
	context.Context
	checks int
	done   chan struct{}
}

func (c *pbinCancelOnSecondCheck) Done() <-chan struct{} {
	if c.checks++; c.checks == 2 {
		close(c.done)
	}
	return c.done
}

func (c *pbinCancelOnSecondCheck) Err() error {
	select {
	case <-c.done:
		return context.Canceled
	default:
		return nil
	}
}

func TestPBinResumeWalkStopsInsideStorageRun(t *testing.T) {
	db, agg := testDbAndAggregatorv3(t, 8)
	at := agg.BeginFilesRo()
	writer := at.d[kv.StorageDomain].NewWriter(db)
	address := bytes.Repeat([]byte{0x11}, length.Addr)
	for slot := range byte(2) {
		key := append(append(bytes.Clone(address), make([]byte, 31)...), slot)
		require.NoError(t, writer.PutWithPrev(key, []byte{1}, 1, nil))
	}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return writer.Flush(t.Context(), tx) }))
	writer.Close()
	at.Close()
	require.NoError(t, agg.BuildFiles2(t.Context(), db, 0, 1, math.MaxUint64, false))
	agg.WaitForFiles()

	at = agg.BeginFilesRo()
	defer at.Close()
	collector := etl.NewCollector("pbin-resume-walk-test", t.TempDir(), etl.NewSortableBuffer(etl.BufferOptimalSize), log.New())
	defer collector.Close()
	ctx := &pbinCancelOnSecondCheck{Context: t.Context(), done: make(chan struct{})}
	err := pbinResumeWalkRange(ctx, at, pbinLeafAddressRange{}, PBinResumeOptions{SourceTxNum: 7}, collector)
	require.ErrorIs(t, err, context.Canceled)
}
