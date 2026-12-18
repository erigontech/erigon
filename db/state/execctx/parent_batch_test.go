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

package execctx_test

import (
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/execctx"
)

func TestBatchContinuesFromUncommittedParent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := newTestDb(t, 16)
	addr := common.Address{0xc1}
	slot := func(i byte) []byte {
		h := common.Hash{31: i}
		return composite(addr[:], h[:])
	}

	commit := func(sd *execctx.SharedDomains) {
		rwTx, err := db.BeginTemporalRw(ctx)
		require.NoError(t, err)
		defer rwTx.Rollback()
		require.NoError(t, sd.Commit(ctx, rwTx))
	}
	newBatch := func(tx kv.TemporalTx, opts ...execctx.SharedDomainOption) *execctx.SharedDomains {
		sd, err := execctx.NewSharedDomains(ctx, tx, log.New(), opts...)
		require.NoError(t, err)
		t.Cleanup(sd.Close)
		sd.SetDisableInlineTouchKey(true)
		return sd
	}
	slots := func(sd *execctx.SharedDomains, tx kv.Tx) map[string]string {
		got := map[string]string{}
		var order []string
		require.NoError(t, sd.IteratePrefix(kv.StorageDomain, addr[:], tx, func(k, v []byte) (bool, error) {
			got[string(k)] = string(v)
			order = append(order, string(k))
			return true, nil
		}))
		require.True(t, slices.IsSorted(order))
		require.Len(t, order, len(got))
		return got
	}

	baseTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer baseTx.Rollback()
	base := newBatch(baseTx)
	for i := byte(1); i <= 3; i++ {
		require.NoError(t, base.DomainPut(kv.StorageDomain, baseTx, slot(i), []byte{i}, 5, nil))
	}
	commit(base)

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	parent := newBatch(roTx)
	require.NoError(t, parent.DomainPut(kv.StorageDomain, roTx, slot(1), []byte{11}, 20, []byte{1}))
	require.NoError(t, parent.DomainDel(kv.StorageDomain, roTx, slot(2), 20, []byte{2}))
	require.NoError(t, parent.DomainPut(kv.StorageDomain, roTx, slot(4), []byte{14}, 20, nil))
	require.NoError(t, parent.DomainPut(kv.StorageDomain, roTx, slot(5), []byte{15}, 20, nil))

	child := newBatch(roTx, execctx.WithParent(parent))
	require.NoError(t, child.DomainPut(kv.StorageDomain, roTx, slot(5), []byte{25}, 40, []byte{15}))
	require.NoError(t, child.DomainPut(kv.StorageDomain, roTx, slot(6), []byte{26}, 40, nil))

	want := map[string]string{string(slot(1)): "\x0b", string(slot(3)): "\x03", string(slot(4)): "\x0e", string(slot(5)): "\x19", string(slot(6)): "\x1a"}
	check := func(stage string) {
		require.Equal(t, want, slots(child, roTx), stage)
		for i := byte(1); i <= 6; i++ {
			v, _, readErr := child.AsOfGetter(roTx).GetAsOf(kv.StorageDomain, slot(i), 41)
			require.NoError(t, readErr)
			require.Equal(t, want[string(slot(i))], string(v), "%s: as-of read of slot %d", stage, i)
			v, _, readErr = child.GetLatest(kv.StorageDomain, roTx, slot(i))
			require.NoError(t, readErr)
			require.Equal(t, want[string(slot(i))], string(v), "%s: latest read of slot %d", stage, i)
		}
	}
	check("parent not committed")
	v, ok, err := child.HistorySeek(kv.StorageDomain, slot(4), 41)
	require.NoError(t, err)
	require.True(t, ok, "history seek must read the parent's memory")
	require.Equal(t, "\x0e", string(v))
	commit(parent)
	check("parent committed after the child's snapshot")

	require.NoError(t, child.DomainDelPrefix(kv.StorageDomain, roTx, addr[:], 41))
	require.Empty(t, slots(child, roTx), "the wipe must cover the parent's slots")
	child.SetParent(nil)
	commit(child)

	endTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer endTx.Rollback()
	for k := range maps.Keys(want) {
		v, _, err := endTx.GetLatest(kv.StorageDomain, []byte(k), kv.GetLatestOptions{})
		require.NoError(t, err)
		require.Empty(t, v)
	}
}
