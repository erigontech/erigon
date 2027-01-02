// Copyright 2024 The Erigon Authors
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
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	v3 "github.com/erigontech/erigon/execution/commitment/v3"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/commitmenttest"
)

const collateAll = uint64(math.MaxUint64)

func NewTest(dirs datadir.Dirs) state.AggOpts { //nolint:gocritic
	return state.NewTest(dirs)
}

func newTestDb(tb testing.TB, stepSize uint64) kv.TemporalRwDB {
	tb.Helper()
	logger := log.New()
	dirs := datadir.New(tb.TempDir())
	db := mdbxtest.InMem(tb, mdbx.New(dbcfg.ChainDB, logger), dirs.Chaindata).GrowthStep(32 * datasize.MB).MapSize(2 * datasize.GB).MustOpen()
	tb.Cleanup(db.Close)

	agg := NewTest(dirs).StepSize(stepSize).Logger(logger).MustOpen(tb.Context())
	tb.Cleanup(agg.Close)
	err := agg.OpenFolder(db)
	require.NoError(tb, err)
	tdb, err := temporal.New(db, agg, nil)
	require.NoError(tb, err)
	return tdb
}

func composite(k, k2 []byte) []byte {
	return append(bytes.Clone(k), k2...)
}

func TestSharedDomain_UnwindAfterClose(t *testing.T) {
	db := newTestDb(t, 100)
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	sd.Close()
	require.PanicsWithValue(t, "assert: SharedDomains.Unwind after Close", func() { sd.Unwind(0, nil) })
}

func TestSharedDomain_Unwind(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()

	stepSize := uint64(100)
	db := newTestDb(t, stepSize)
	//db := wrapDbWithCtx(_db, agg)

	ctx := t.Context()
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(t, err)
	defer domains.Close()

	stateChangeset := &changeset.StateChangeSet{}
	domains.SetChangesetAccumulator(stateChangeset)

	maxTx := stepSize
	hashes := make([][]byte, maxTx)
	count := 10

	err = rwTx.Commit()
	require.NoError(t, err)

Loop:
	rwTx, err = db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	domains, err = execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(t, err)
	defer domains.Close()

	i := 0
	k0 := make([]byte, length.Addr)
	commitStep := 3

	var blockNum uint64
	for ; i < int(maxTx); i++ {
		txNum := uint64(i)
		for accs := range 256 {
			acc := accounts.Account{
				Nonce:       txNum,
				Balance:     *uint256.NewInt(uint64(i*10e6) + uint64(accs*10e2)),
				CodeHash:    accounts.EmptyCodeHash,
				Incarnation: 0,
			}
			v := accounts.SerialiseV3(&acc)
			k0[0] = byte(accs)
			pv, _, err := domains.GetLatest(kv.AccountsDomain, rwTx, k0)
			require.NoError(t, err)

			err = domains.DomainPut(kv.AccountsDomain, rwTx, k0, v, uint64(i), pv)
			require.NoError(t, err)
		}

		if i%commitStep == 0 {
			rh, err := domains.ComputeCommitment(ctx, rwTx, true, blockNum, txNum, "", nil)
			require.NoError(t, err)
			if hashes[uint64(i)] != nil {
				require.Equal(t, hashes[uint64(i)], rh)
			}
			require.NotNil(t, rh)
			hashes[uint64(i)] = rh
		}
	}

	err = domains.Flush(ctx, rwTx)
	require.NoError(t, err)

	unwindTo := uint64(commitStep * rand.IntN(int(maxTx)/commitStep))
	//domains.currentChangesAccumulator = nil

	var a [kv.DomainLen][]kv.DomainEntryDiff
	for idx, d := range stateChangeset.Diffs {
		a[idx] = d.GetDiffSet()
	}
	err = rwTx.Unwind(ctx, unwindTo, &a)
	require.NoError(t, err)

	err = rwTx.Commit()
	require.NoError(t, err)
	if count > 0 {
		count--
	}
	domains.Close()
	if count == 0 {
		return
	}

	goto Loop
}

// TestSharedDomain_UnwindDoesNotRestoreOverlayForNewKey reproduces the
// mainnet block-24898955 gas-used mismatch (diff = -17100 = SSTORE_RESET -
// SSTORE_SET). After a forkchoice-driven unwind, the TemporalMemBatch overlay
// still holds storage writes made INSIDE the unwound txNum range, because:
//
//   - `Unwind` stores `sd.unwindToTxNum` and `sd.unwindChangeset` but does
//     NOT remove post-target entries from `sd.storage` / `sd.domains[...]`.
//   - `getLatest` returns `dataWithTxNums[len(...)-1]` without comparing
//     its txNum against `sd.unwindToTxNum`.
//   - The `unwindChangeset` fallback only fires on an overlay miss.
//
// So a first-time storage write at `txNum=T_write > T_unwind` remains visible
// after `Unwind(T_unwind)`, and a re-executed SSTORE on that slot charges
// SSTORE_RESET (2900) instead of SSTORE_SET (20000) — the observed 17100 diff.
func TestSharedDomain_UnwindDoesNotRestoreOverlayForNewKey(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	stepSize := uint64(100)
	db := newTestDb(t, stepSize)
	ctx := t.Context()

	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer domains.Close()

	stateChangeset := &changeset.StateChangeSet{}
	domains.SetChangesetAccumulator(stateChangeset)

	// Storage key mirrors a USDT balance slot: 20-byte address + 32-byte slot hash.
	addr := common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7")
	slot := common.HexToHash("0x5ac7102aad1a639901bc2657323aaed9e90e40c550747c49170f1c82fd664e4f")
	key := composite(addr[:], slot[:])
	value := []byte{0x01, 0x02, 0x03, 0x04}

	const unwindTarget uint64 = 50 // pre-write txNum where slot is absent
	const writeTxNum uint64 = 100  // txNum inside a block that will be unwound

	// 1. Precondition: slot is absent at the unwind target.
	domains.SetTxNum(unwindTarget)
	v, _, err := domains.GetLatest(kv.StorageDomain, rwTx, key)
	require.NoError(t, err)
	require.Empty(t, v, "precondition: slot must be absent before any writes")

	// 2. Advance txNum and write the slot for the first time (prevVal = nil).
	domains.SetTxNum(writeTxNum)
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, key, value, writeTxNum, nil))

	// 3. Sanity: write is visible through the overlay.
	v, _, err = domains.GetLatest(kv.StorageDomain, rwTx, key)
	require.NoError(t, err)
	require.Equal(t, value, v, "sanity: write must be visible pre-unwind")

	// 4. Build the domain diff set from the accumulator, then unwind past the write.
	var diffSet [kv.DomainLen][]kv.DomainEntryDiff
	for idx, d := range stateChangeset.Diffs {
		diffSet[idx] = d.GetDiffSet()
	}
	domains.Unwind(unwindTarget, &diffSet)

	// 5. Simulate re-execution starting at the unwind target.
	domains.SetTxNum(unwindTarget)

	// 6. Failing assertion: the slot must be absent again.
	v, _, err = domains.GetLatest(kv.StorageDomain, rwTx, key)
	require.NoError(t, err)
	require.Empty(t, v,
		"after Unwind(txNum=%d), overlay must not return the write made at txNum=%d (got %x). "+
			"TemporalMemBatch.getLatest returns the latest entry from sd.storage without "+
			"consulting sd.unwindToTxNum, and the unwindChangeset fallback is unreachable "+
			"while the key remains in sd.storage.",
		unwindTarget, writeTxNum, v)
}

// A key written again after an unwind must be iterated with its new value, not
// hidden by the unwind changeset that still covers it until Flush.
func TestSharedDomain_IteratePrefixAfterUnwindSeesRewrite(t *testing.T) {
	t.Parallel()

	db := newTestDb(t, 100)
	ctx := t.Context()
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer domains.Close()
	stateChangeset := &changeset.StateChangeSet{}
	domains.SetChangesetAccumulator(stateChangeset)

	addr, slot := common.HexToAddress("0x01"), common.HexToHash("0x02")
	key := composite(addr[:], slot[:])
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, key, []byte{0x01}, 100, nil))

	var diffSet [kv.DomainLen][]kv.DomainEntryDiff
	for idx, d := range stateChangeset.Diffs {
		diffSet[idx] = d.GetDiffSet()
	}
	domains.Unwind(50, &diffSet)
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, key, []byte{0x05}, 60, nil))

	got := map[string][]byte{}
	require.NoError(t, domains.IteratePrefix(kv.StorageDomain, addr[:], rwTx, func(k, v []byte) (bool, error) {
		got[string(k)] = bytes.Clone(v)
		return true, nil
	}))
	require.Equal(t, map[string][]byte{string(key): {0x05}}, got)
}

// A slot deleted in the DB but restored by an in-memory unwind must be seen by
// IteratePrefix, so DomainDelPrefix clears it.
func TestSharedDomain_DelPrefixClearsSlotRestoredByUnwind(t *testing.T) {
	t.Parallel()

	db := newTestDb(t, 100)
	ctx := t.Context()
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	addr, slot := common.HexToAddress("0x01"), common.HexToHash("0x02")
	key := composite(addr[:], slot[:])
	val := []byte{0x01}

	committed, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer committed.Close()
	require.NoError(t, committed.DomainPut(kv.StorageDomain, rwTx, key, val, 10, nil))
	unwound := &changeset.StateChangeSet{}
	committed.SetChangesetAccumulator(unwound)
	require.NoError(t, committed.DomainDel(kv.StorageDomain, rwTx, key, 20, val))
	require.NoError(t, committed.Flush(ctx, rwTx))

	var diffSet [kv.DomainLen][]kv.DomainEntryDiff
	for idx, d := range unwound.Diffs {
		diffSet[idx] = d.GetDiffSet()
	}
	domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer domains.Close()
	domains.Unwind(15, &diffSet)

	v, _, err := domains.GetLatest(kv.StorageDomain, rwTx, key)
	require.NoError(t, err)
	require.Equal(t, val, v)

	got := map[string][]byte{}
	require.NoError(t, domains.IteratePrefix(kv.StorageDomain, addr[:], rwTx, func(k, v []byte) (bool, error) {
		got[string(k)] = bytes.Clone(v)
		return true, nil
	}))
	require.Equal(t, map[string][]byte{string(key): val}, got)

	require.NoError(t, domains.DomainDelPrefix(kv.StorageDomain, rwTx, addr[:], 16))
	v, _, err = domains.GetLatest(kv.StorageDomain, rwTx, key)
	require.NoError(t, err)
	require.Empty(t, v)
}

// The root after DomainDelPrefix over a slot restored by an in-memory unwind
// must equal the root of a state that never had the slot.
func TestSharedDomain_DelPrefixAfterUnwindCommitmentRoot(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	addr, slot := common.HexToAddress("0x01"), common.HexToHash("0x02")
	key := composite(addr[:], slot[:])
	val := []byte{0x01}
	acc := accounts.SerialiseV3(&accounts.Account{Nonce: 1, Balance: *uint256.NewInt(100)})

	setup := func() (kv.TemporalRwTx, *execctx.SharedDomains) {
		db := newTestDb(t, 100)
		rwTx, err := db.BeginTemporalRw(ctx)
		require.NoError(t, err)
		t.Cleanup(rwTx.Rollback)
		for bn := uint64(0); bn <= 2; bn++ {
			require.NoError(t, rawdbv3.TxNums.Append(rwTx, bn, bn))
		}
		domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
		require.NoError(t, err)
		t.Cleanup(domains.Close)
		return rwTx, domains
	}

	rwTx, domains := setup()
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, addr[:], acc, 1, nil))
	wantRoot, err := domains.ComputeCommitment(ctx, rwTx, true, 1, 1, "", nil)
	require.NoError(t, err)

	rwTx, domains = setup()
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, addr[:], acc, 1, nil))
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, key, val, 1, nil))
	_, err = domains.ComputeCommitment(ctx, rwTx, true, 1, 1, "", nil)
	require.NoError(t, err)
	unwound := &changeset.StateChangeSet{}
	domains.SetChangesetAccumulator(unwound)
	require.NoError(t, domains.DomainDel(kv.StorageDomain, rwTx, key, 2, val))
	_, err = domains.ComputeCommitment(ctx, rwTx, true, 2, 2, "", nil)
	require.NoError(t, err)
	domains.SetChangesetAccumulator(nil)
	require.NoError(t, domains.Flush(ctx, rwTx))
	domains.Close()

	var diffSet [kv.DomainLen][]kv.DomainEntryDiff
	for idx, d := range unwound.Diffs {
		diffSet[idx] = d.GetDiffSet()
	}
	domains, err = execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer domains.Close()
	domains.Unwind(2, &diffSet)
	_, _, err = domains.SeekCommitment(ctx, rwTx)
	require.NoError(t, err)

	require.NoError(t, domains.DomainDelPrefix(kv.StorageDomain, rwTx, addr[:], 2))
	gotRoot, err := domains.ComputeCommitment(ctx, rwTx, true, 2, 2, "", nil)
	require.NoError(t, err)
	require.Equal(t, wantRoot, gotRoot)
}

// Unwind(t) prunes overlay writes in [t, ∞) and keeps [0, t); t is the resume
// block's begin-system txNum, so the boundary write itself must not survive.
func TestSharedDomain_UnwindPrunesBoundaryTxNum(t *testing.T) {
	t.Parallel()

	db := newTestDb(t, uint64(100))
	ctx := t.Context()

	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer domains.Close()

	addr := common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7")
	keptSlot := common.HexToHash("0x01")
	keptKey := composite(addr[:], keptSlot[:])
	keptVal := []byte{0x0a}
	boundarySlot := common.HexToHash("0x02")
	boundaryKey := composite(addr[:], boundarySlot[:])
	boundaryVal := []byte{0x0b}
	const boundaryTxNum uint64 = 100

	committedCs := &changeset.StateChangeSet{}
	domains.SetChangesetAccumulator(committedCs)
	domains.SetTxNum(boundaryTxNum - 1)
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, keptKey, keptVal, boundaryTxNum-1, nil))

	unwoundCs := &changeset.StateChangeSet{}
	domains.SetChangesetAccumulator(unwoundCs)
	domains.SetTxNum(boundaryTxNum)
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, boundaryKey, boundaryVal, boundaryTxNum, nil))

	var diffSet [kv.DomainLen][]kv.DomainEntryDiff
	for idx, d := range unwoundCs.Diffs {
		diffSet[idx] = d.GetDiffSet()
	}
	domains.Unwind(boundaryTxNum, &diffSet)

	v, _, err := domains.GetLatest(kv.StorageDomain, rwTx, boundaryKey)
	require.NoError(t, err)
	require.Empty(t, v, "write at exactly the boundary txNum %d must be pruned", boundaryTxNum)

	v, _, err = domains.GetLatest(kv.StorageDomain, rwTx, keptKey)
	require.NoError(t, err)
	require.Equal(t, keptVal, v, "write below the boundary txNum must survive")
}

func putAndUnwind(t *testing.T, sd *execctx.SharedDomains, tx kv.TemporalTx, domain kv.Domain, key, val, prev []byte, txNum uint64) {
	t.Helper()
	unwound := &changeset.StateChangeSet{}
	sd.SetChangesetAccumulator(unwound)
	sd.SetTxNum(txNum)
	require.NoError(t, sd.DomainPut(domain, tx, key, val, txNum, prev))
	sd.SetChangesetAccumulator(nil)
	var diffs [kv.DomainLen][]kv.DomainEntryDiff
	for d := range diffs {
		diffs[d] = unwound.Diffs[d].GetDiffSet()
	}
	sd.Unwind(txNum, &diffs)
}

func TestSharedDomain_UnwindDropsWritesBufferedBeforeUnwind(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))

	addr := common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7")
	slot := common.HexToHash("0x01")
	keys := map[kv.Domain][]byte{
		kv.AccountsDomain:   addr[:],
		kv.StorageDomain:    composite(addr[:], slot[:]),
		kv.CodeDomain:       addr[:],
		kv.CommitmentDomain: {0xa0, 0x01},
	}
	for domain, key := range keys {
		t.Run(domain.String(), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db := newTestDb(t, 4)
			committed := []byte{0x10}

			rwTx, err := db.BeginTemporalRw(ctx)
			require.NoError(t, err)
			defer rwTx.Rollback()
			domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
			require.NoError(t, err)
			require.NoError(t, domains.DomainPut(domain, rwTx, key, committed, 1, nil))
			require.NoError(t, domains.Flush(ctx, rwTx))
			domains.Close()
			require.NoError(t, rwTx.Commit())

			rwTx, err = db.BeginTemporalRw(ctx)
			require.NoError(t, err)
			defer rwTx.Rollback()
			domains, err = execctx.NewSharedDomains(ctx, rwTx, log.New())
			require.NoError(t, err)
			defer domains.Close()
			const unwindTo = 2
			putAndUnwind(t, domains, rwTx, domain, key, []byte{0x20}, committed, unwindTo)
			require.NoError(t, domains.Flush(ctx, rwTx))
			require.NoError(t, rwTx.Commit())

			roTx, err := db.BeginTemporalRo(ctx)
			require.NoError(t, err)
			defer roTx.Rollback()
			got, _, err := roTx.GetLatest(domain, key, kv.GetLatestOptions{})
			require.NoError(t, err)
			require.Equal(t, committed, got, "latest after unwinding a write buffered before the unwind")
			history, err := roTx.HistoryRange(domain, unwindTo, -1, order.Asc, -1)
			require.NoError(t, err)
			defer history.Close()
			require.False(t, history.HasNext(), "history rows at txNum >= %d after unwind", unwindTo)
		})
	}
}

func TestSharedDomain_MergeKeepsOtherWritesBufferedBeforeUnwind(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))

	ctx := t.Context()
	db := newTestDb(t, 4)
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	receiver, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer receiver.Close()
	other, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer other.Close()

	addr := common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7")
	key := addr[:]
	kept := []byte{0x10}
	require.NoError(t, other.DomainPut(kv.AccountsDomain, rwTx, key, kept, 1, nil))
	require.NoError(t, other.IndexAdd(kv.TracesToIdx, key, 1))
	const unwindTo = 2
	require.NoError(t, other.IndexAdd(kv.TracesToIdx, key, unwindTo))
	putAndUnwind(t, other, rwTx, kv.AccountsDomain, key, []byte{0x20}, kept, unwindTo)

	require.NoError(t, receiver.Merge(ctx, 0, other, unwindTo))
	require.NoError(t, receiver.Flush(ctx, rwTx))
	it, err := rwTx.IndexRange(kv.AccountsHistoryIdx, key, 0, -1, order.Asc, -1)
	require.NoError(t, err)
	txNums, err := stream.ToArrayU64(it)
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, txNums, "history index after merging a batch unwound to txNum %d", unwindTo)
	it, err = rwTx.IndexRange(kv.TracesToIdx, key, 0, -1, order.Asc, -1)
	require.NoError(t, err)
	txNums, err = stream.ToArrayU64(it)
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, txNums, "traces index after merging a batch unwound to txNum %d", unwindTo)
}

func TestSharedDomain_DiscardWritesCoversWritesBufferedBeforeUnwind(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))

	ctx := t.Context()
	db := newTestDb(t, 4)
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer domains.Close()

	addr := common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7")
	key := addr[:]
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, key, []byte{0x10}, 1, nil))
	domains.Unwind(2, nil)
	domains.DiscardWrites(kv.AccountsDomain)
	require.NoError(t, domains.Flush(ctx, rwTx))

	got, _, err := rwTx.GetLatest(kv.AccountsDomain, key, kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Empty(t, got, "discarded domain written before an unwind")
}

func TestSharedDomain_MergeFlushesValuesInWriteOrder(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))

	addr := common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7")
	key := addr[:]
	older, newest := []byte{0x14}, []byte{0x15}
	for _, name := range []string{"receiver wrote first", "two merges", "merged batch wrote after its own merge", "two merges then unwind above them", "merged batch unwound above both"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db := newTestDb(t, 4)
			rwTx, err := db.BeginTemporalRw(ctx)
			require.NoError(t, err)
			defer rwTx.Rollback()
			newBatch := func() *execctx.SharedDomains {
				sd, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
				require.NoError(t, err)
				t.Cleanup(sd.Close)
				return sd
			}
			put := func(sd *execctx.SharedDomains, val []byte, txNum uint64) {
				require.NoError(t, sd.DomainPut(kv.AccountsDomain, rwTx, key, val, txNum, nil))
			}
			merge := func(into, from *execctx.SharedDomains, txNum uint64) {
				require.NoError(t, into.Merge(ctx, 0, from, txNum))
			}

			receiver, other := newBatch(), newBatch()
			switch name {
			case "receiver wrote first", "merged batch unwound above both":
				put(receiver, older, 4)
			case "two merges", "two merges then unwind above them":
				first := newBatch()
				put(first, older, 4)
				merge(receiver, first, 4)
			case "merged batch wrote after its own merge":
				child := newBatch()
				put(child, older, 4)
				merge(other, child, 4)
			}
			put(other, newest, 5)
			if name == "merged batch unwound above both" {
				other.Unwind(6, nil)
			}
			merge(receiver, other, 5)
			if name == "two merges then unwind above them" {
				receiver.Unwind(6, nil)
			}
			require.NoError(t, receiver.Flush(ctx, rwTx))

			got, _, err := rwTx.GetLatest(kv.AccountsDomain, key, kv.GetLatestOptions{})
			require.NoError(t, err)
			require.Equal(t, newest, got, "latest after merging a newer write to the same step")
		})
	}
}

func TestSharedDomain_HandOffBufferedThenFlushKeepsWriteOrder(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	ctx := t.Context()
	db := newTestDb(t, 4)
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	sd, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	out, commitmentOut := make(chan kv.BufferedWrites, 1), make(chan kv.BufferedWrites, 1)
	sd.SetBufferedOut(out, commitmentOut, 0)
	latest := func(domain kv.Domain, key []byte) []byte {
		v, _, err := rwTx.GetLatest(domain, key, kv.GetLatestOptions{})
		require.NoError(t, err)
		return v
	}

	addr := common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7")
	key := addr[:]
	branchKey := []byte{0x01}
	older, newest := []byte{0x14}, []byte{0x15}
	require.NoError(t, sd.DomainPut(kv.AccountsDomain, rwTx, key, older, 4, nil))
	require.NoError(t, sd.DomainPut(kv.CommitmentDomain, rwTx, branchKey, older, 4, nil))
	sd.HandOffBuffered()
	require.Len(t, out, 1)
	require.NoError(t, (<-out).Flush(ctx, rwTx))
	require.Equal(t, older, latest(kv.AccountsDomain, key), "the handed-off writes are flushed")
	require.Empty(t, latest(kv.CommitmentDomain, branchKey), "commitment writes have their own hand-off")
	sd.HandOffCommitment()
	require.Len(t, commitmentOut, 1)
	require.NoError(t, (<-commitmentOut).Flush(ctx, rwTx))
	require.Equal(t, older, latest(kv.CommitmentDomain, branchKey), "the handed-off commitment writes are flushed")

	require.NoError(t, sd.DomainPut(kv.AccountsDomain, rwTx, key, newest, 5, older))
	require.NoError(t, sd.DomainPut(kv.CommitmentDomain, rwTx, branchKey, newest, 5, older))
	require.NoError(t, sd.Flush(ctx, rwTx))
	require.Equal(t, newest, latest(kv.AccountsDomain, key), "a later write to the same step wins")
	require.Equal(t, newest, latest(kv.CommitmentDomain, branchKey), "a later commitment write to the same step wins")
	got, _, err := rwTx.GetAsOf(kv.AccountsDomain, key, 4)
	require.NoError(t, err)
	require.Empty(t, got, "the history row of txNum 4, which only the hand-off writes")
}

func TestSharedDomain_HandOffBufferedSkipsAFullChannelAndAnUnwoundBatch(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	ctx := t.Context()
	db := newTestDb(t, 4)
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	sd, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	out := make(chan kv.BufferedWrites, 1)
	sd.SetBufferedOut(out, nil, 0)

	addr := common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7")
	key := addr[:]
	require.NoError(t, sd.DomainPut(kv.AccountsDomain, rwTx, key, []byte{1}, 4, nil))
	sd.HandOffBuffered()
	sd.HandOffBuffered() // returns although out is full
	require.Len(t, out, 1)
	(<-out).Close()

	sd.Unwind(6, nil)
	sd.HandOffBuffered()
	require.Empty(t, out, "an unwound batch hands nothing off")
}

// The hand-off contract: the exec loop and the commitment calculator go on writing over a read tx while another
// goroutine flushes the handed-off writes into its own write tx, then the batch flushes the rest into the same tx.
func TestSharedDomain_HandOffBufferedWhileWritesGoOn(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	ctx := t.Context()
	db := newTestDb(t, 4)
	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	sd, err := execctx.NewSharedDomains(ctx, roTx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	out, commitmentOut := make(chan kv.BufferedWrites, 1), make(chan kv.BufferedWrites, 1)
	sd.SetBufferedOut(out, commitmentOut, 0)

	flushed := make(chan error, 1)
	var handedOff, commitmentHandedOff int
	go func() {
		flushed <- db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
			for out, commitmentOut := (<-chan kv.BufferedWrites)(out), (<-chan kv.BufferedWrites)(commitmentOut); out != nil || commitmentOut != nil; {
				var b kv.BufferedWrites
				var ok bool
				select {
				case b, ok = <-out:
					if !ok {
						out = nil
						continue
					}
					handedOff++
				case b, ok = <-commitmentOut:
					if !ok {
						commitmentOut = nil
						continue
					}
					commitmentHandedOff++
				case <-ctx.Done():
					return ctx.Err()
				}
				if err := b.Flush(ctx, tx); err != nil {
					return err
				}
			}
			return sd.Flush(ctx, tx)
		})
	}()

	const keys, txs = 10, 300
	branches := make([][]byte, keys)
	calculated := make(chan error, 1)
	calcTx, err := db.BeginTemporalRo(ctx) // a kv.Tx needs serialized access, so the calculator reads through its own
	require.NoError(t, err)
	defer calcTx.Rollback()
	go func() {
		defer close(commitmentOut)
		calculated <- func() error {
			for txNum := uint64(1); txNum <= txs; txNum++ {
				v := binary.BigEndian.AppendUint64(nil, txNum)
				if err := sd.DomainPutCommitmentDiff(calcTx, []byte{0xc0, byte(txNum % keys)}, v, txNum, branches[txNum%keys], nil); err != nil {
					return err
				}
				branches[txNum%keys] = v
				sd.HandOffCommitment()
			}
			return nil
		}()
	}()

	// A failed write stops the loop, not the test: the goroutines still use calcTx and sd until they return.
	addr := common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7")
	prev := make([][]byte, keys)
	var writeErr error
	for txNum := uint64(1); txNum <= txs && writeErr == nil; txNum++ {
		key := []byte{byte(txNum % keys)}
		v := binary.BigEndian.AppendUint64(nil, txNum)
		sd.SetChangesetAccumulator(&changeset.StateChangeSet{})
		if writeErr = sd.DomainPut(kv.AccountsDomain, roTx, key, v, txNum, prev[txNum%keys]); writeErr == nil {
			prev[txNum%keys] = v
			writeErr = sd.IndexAdd(kv.LogAddrIdx, addr[:], txNum)
		}
		sd.HandOffBuffered()
	}
	sd.SetChangesetAccumulator(nil)
	close(out)
	calcErr, flushErr := <-calculated, <-flushed
	require.NoError(t, writeErr)
	require.NoError(t, calcErr)
	require.NoError(t, flushErr)
	require.Positive(t, handedOff)
	require.Positive(t, commitmentHandedOff)

	require.NoError(t, db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		for k := range keys {
			got, _, err := tx.GetLatest(kv.AccountsDomain, []byte{byte(k)}, kv.GetLatestOptions{})
			require.NoError(t, err)
			require.Equal(t, prev[k], got, "key %d", k)
			got, _, err = tx.GetLatest(kv.CommitmentDomain, []byte{0xc0, byte(k)}, kv.GetLatestOptions{})
			require.NoError(t, err)
			require.Equal(t, branches[k], got, "branch %d", k)
		}
		got, ok, err := tx.GetAsOf(kv.AccountsDomain, []byte{1}, 12)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, binary.BigEndian.AppendUint64(nil, 11), got, "history of a handed-off write")
		it, err := tx.IndexRange(kv.LogAddrIdx, addr[:], -1, -1, order.Asc, kv.Unlim)
		require.NoError(t, err)
		n := 0
		for it.HasNext() {
			txNum, err := it.Next()
			require.NoError(t, err)
			n++
			require.Equal(t, uint64(n), txNum)
		}
		require.Equal(t, txs, n, "every index write is flushed once")
		return nil
	}))
}

func TestSharedDomain_MergeKeepsReceiverRowsWrittenAfterItsUnwind(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))

	ctx := t.Context()
	db := newTestDb(t, 4)
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	receiver, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer receiver.Close()
	other, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer other.Close()

	addr := common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7")
	key := addr[:]
	require.NoError(t, receiver.DomainPut(kv.AccountsDomain, rwTx, key, []byte{0x10}, 1, nil))
	putAndUnwind(t, receiver, rwTx, kv.AccountsDomain, key, []byte{0x20}, []byte{0x10}, 2)
	reexecuted := []byte{0x30}
	require.NoError(t, receiver.DomainPut(kv.AccountsDomain, rwTx, key, reexecuted, 2, []byte{0x10}))
	other.Unwind(3, nil)

	require.NoError(t, receiver.Merge(ctx, 2, other, 3))
	require.NoError(t, receiver.Flush(ctx, rwTx))
	got, _, err := rwTx.GetLatest(kv.AccountsDomain, key, kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Equal(t, reexecuted, got, "latest written after the receiver's unwind, merged with an unwound batch")
}

func TestSharedDomain_MergeKeepsEarliestHistoryValueAtSameTxNum(t *testing.T) {
	t.Parallel()

	addr := common.HexToAddress("0xdac17f958d2ee523a2206206994597c13d831ec7")
	key := addr[:]
	for _, tc := range []struct {
		name                                                       string
		earliest                                                   []byte
		receiverUnwound, otherUnwound, otherUnwoundFirst, viaMerge bool
	}{
		{name: "plain merge", earliest: []byte{0x10}},
		{name: "merged batch unwound", earliest: []byte{0x10}, otherUnwound: true},
		{name: "merged batch wrote after its unwind", earliest: []byte{0x10}, otherUnwoundFirst: true},
		{name: "receiver unwound", earliest: []byte{0x10}, receiverUnwound: true},
		{name: "receiver unwound, no earlier value", earliest: []byte{}, receiverUnwound: true},
		{name: "two batches merged into an unwound receiver", earliest: []byte{0x10}, receiverUnwound: true, viaMerge: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			db := newTestDb(t, 4)
			rwTx, err := db.BeginTemporalRw(ctx)
			require.NoError(t, err)
			defer rwTx.Rollback()
			receiver, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
			require.NoError(t, err)
			defer receiver.Close()
			other, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
			require.NoError(t, err)
			defer other.Close()

			first := receiver
			if tc.viaMerge {
				first, err = execctx.NewSharedDomains(ctx, rwTx, log.New())
				require.NoError(t, err)
				defer first.Close()
			}
			require.NoError(t, first.DomainPut(kv.CodeDomain, rwTx, key, []byte{0x20}, 5, tc.earliest))
			if tc.receiverUnwound {
				var noDiffs [kv.DomainLen][]kv.DomainEntryDiff
				receiver.Unwind(6, &noDiffs)
			}
			if tc.otherUnwoundFirst {
				other.Unwind(6, nil)
			}
			require.NoError(t, other.DomainPut(kv.CodeDomain, rwTx, key, []byte{0x30}, 5, []byte{0x20}))
			if tc.otherUnwound {
				other.Unwind(6, nil)
			}
			if tc.viaMerge {
				require.NoError(t, receiver.Merge(ctx, 5, first, 5))
			}
			require.NoError(t, receiver.Merge(ctx, 5, other, 5))
			require.NoError(t, receiver.Flush(ctx, rwTx))

			prev, ok, err := rwTx.HistorySeek(kv.CodeDomain, key, 5)
			require.NoError(t, err)
			require.True(t, ok)
			require.True(t, bytes.Equal(tc.earliest, prev), "value before txNum 5: %x", prev)
			latest, _, err := rwTx.GetLatest(kv.CodeDomain, key, kv.GetLatestOptions{})
			require.NoError(t, err)
			require.Equal(t, []byte{0x30}, latest)
		})
	}
}

// TestNewSharedDomains_StateAheadOfBlocks verifies that when the persisted
// commitment state is ahead of the TxNums index (catch-up scenario),
// NewSharedDomains returns ErrBehindCommitment but the SharedDomains itself
// is fully initialized (txNum set, patricia trie restored). Catch-up handlers
// like ExecModule.InsertBlocks and forkchoice rely on receiving a usable SD
// alongside the signal error.
func TestNewSharedDomains_StateAheadOfBlocks(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	stepSize := uint64(8)
	require := require.New(t)
	db := newTestDb(t, stepSize)

	ctx := t.Context()

	// Phase 1: write some accounts, compute commitment, flush, and append TxNums up to block N.
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(err)
	defer rwTx.Rollback()

	const lastBlock = uint64(10)
	for blockNum := uint64(0); blockNum <= lastBlock; blockNum++ {
		maxTxNum := blockNum*2 + 1
		require.NoError(rawdbv3.TxNums.Append(rwTx, blockNum, maxTxNum))
	}

	doms, err := execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(err)

	addr := make([]byte, length.Addr)
	for i := range uint64(4) {
		addr[0] = byte(i)
		acc := accounts.Account{
			Nonce:   i,
			Balance: *uint256.NewInt(i + 1),
		}
		require.NoError(doms.DomainPut(kv.AccountsDomain, rwTx, addr, accounts.SerialiseV3(&acc), uint64(i), nil))
	}
	commitTxNum := lastBlock*2 + 1
	_, err = doms.ComputeCommitment(ctx, rwTx, true, lastBlock, commitTxNum, "", nil)
	require.NoError(err)
	require.NoError(doms.Flush(ctx, rwTx))
	doms.Close()
	require.NoError(rwTx.Commit())

	// Phase 2: truncate TxNums so that lastBn < commitment block — this is the
	// "state ahead of blocks" condition.
	rwTx, err = db.BeginTemporalRw(ctx)
	require.NoError(err)
	defer rwTx.Rollback()
	require.NoError(rawdbv3.TxNums.Truncate(rwTx, lastBlock-3))
	lastBn, _, err := rawdbv3.TxNums.Last(rwTx)
	require.NoError(err)
	require.Less(lastBn, lastBlock, "TxNums must be behind commitment block for the test to be meaningful")

	// Phase 3: NewSharedDomains must return ErrBehindCommitment AND a fully-initialized SD.
	doms, err = execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.ErrorIs(err, commitmentdb.ErrBehindCommitment, "expected ErrBehindCommitment signal")
	require.NotNil(doms, "SD must be returned alongside the signal error")
	defer doms.Close()

	// SD is fully initialized: txNum set to commitment-state's txNum.
	require.Equal(commitTxNum, doms.TxNum(), "SD txNum must be set to the commitment state's txNum (full restore)")

	// Basic domain reads work — no panic, no nil deref.
	addr[0] = 0
	_, _, err = doms.GetLatest(kv.AccountsDomain, rwTx, addr)
	require.NoError(err)
}

// TestSharedDomain_RepeatedUnwindAcrossStepBoundary mimics the FCU-driven
// pattern that left a mainnet node with commitment one step ahead of all
// other domains: three successive unwinds, each followed by forward execution
// that re-advances past the step boundary.
//
// After the final unwind the commitment "state" key and the commitment values
// table must not contain entries at a step beyond the unwind target —
// otherwise the next `SeekCommitment` will return a blockNum > TxNums.Last()
// and execution will skip blocks.
func TestSharedDomain_RepeatedUnwindAcrossStepBoundary(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	stepSize := uint64(10)
	db := newTestDb(t, stepSize)
	ctx := t.Context()
	require := require.New(t)

	// 30 blocks covering 3 steps (0,1,2). Each FCU cycle will unwind back to
	// the middle of step 0, then re-execute forward, mirroring the ~54-block
	// unwinds we saw on mainnet.
	const lastBlock = uint64(29)
	const unwindTarget = uint64(4) // inside step 0

	addr := make([]byte, length.Addr)
	perBlockDiffs := make(map[uint64]*changeset.StateChangeSet)
	blockHashes := make(map[uint64]common.Hash)

	executeRange := func(doms *execctx.SharedDomains, rwTx kv.TemporalRwTx, from, to uint64) {
		for bn := from; bn <= to; bn++ {
			cs := &changeset.StateChangeSet{}
			doms.SetChangesetAccumulator(cs)
			for i := range 8 {
				addr[0] = byte(i)
				addr[1] = byte(bn)
				acc := accounts.Account{Nonce: bn, Balance: *uint256.NewInt(bn*1000 + uint64(i))}
				pv, _, err := doms.GetLatest(kv.AccountsDomain, rwTx, addr)
				require.NoError(err)
				require.NoError(doms.DomainPut(kv.AccountsDomain, rwTx, addr, accounts.SerialiseV3(&acc), bn, pv))
			}
			rh, err := doms.ComputeCommitment(ctx, rwTx, true, bn, bn, "", nil)
			require.NoError(err)
			blockHashes[bn] = common.BytesToHash(rh)
			doms.SavePastChangesetAccumulator(blockHashes[bn], bn, cs)
			perBlockDiffs[bn] = cs
			doms.SetChangesetAccumulator(nil)
		}
	}

	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(err)
	defer rwTx.Rollback()
	for bn := uint64(0); bn <= lastBlock; bn++ {
		require.NoError(rawdbv3.TxNums.Append(rwTx, bn, bn))
	}

	doms, err := execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(err)
	defer doms.Close()

	unwindTo := func(target uint64, curBlock uint64) {
		var merged [kv.DomainLen][]kv.DomainEntryDiff
		for bn := curBlock; bn > target; bn-- {
			for idx, d := range perBlockDiffs[bn].Diffs {
				keys := d.GetDiffSet()
				if merged[idx] == nil {
					merged[idx] = keys
				} else {
					merged[idx] = changeset.MergeDiffSets(merged[idx], keys)
				}
			}
		}
		doms.Unwind(target, &merged)
		doms.SetTxNum(target)
	}

	// Cycle 1: execute 0..lastBlock, flush, unwind, flush.
	executeRange(doms, rwTx, 0, lastBlock)
	require.NoError(doms.Flush(ctx, rwTx))
	unwindTo(unwindTarget, lastBlock)
	require.NoError(doms.Flush(ctx, rwTx))

	// Cycle 2: re-execute, unwind, flush.
	executeRange(doms, rwTx, unwindTarget+1, lastBlock)
	require.NoError(doms.Flush(ctx, rwTx))
	unwindTo(unwindTarget, lastBlock)
	require.NoError(doms.Flush(ctx, rwTx))

	// Cycle 3: re-execute, unwind, flush.
	executeRange(doms, rwTx, unwindTarget+1, lastBlock)
	require.NoError(doms.Flush(ctx, rwTx))
	unwindTo(unwindTarget, lastBlock)
	require.NoError(doms.Flush(ctx, rwTx))

	// Verify: commitment "state" key is at blockNum ≤ unwindTarget.
	stateVal, _, err := rwTx.GetLatest(kv.CommitmentDomain, commitmenttest.StateKey(), kv.GetLatestOptions{})
	require.NoError(err)
	require.GreaterOrEqual(len(stateVal), 16, "commitment state record must exist post-unwind (was forward-populated by executeRange)")
	_, postBlock, _, err := commitmenttest.DecodeState(stateVal)
	require.NoError(err)
	require.LessOrEqualf(postBlock, unwindTarget,
		"commitment state blockNum=%d must be ≤ unwindTarget=%d after repeated unwinds",
		postBlock, unwindTarget)
	// Verify: no commitment values table entries with step > unwindTarget/stepSize.
	requireNoCommitmentStepAbove(t, rwTx, unwindTarget/stepSize)
}

// requireNoCommitmentStepAbove fails when the commitment values table still holds
// an entry above maxStep.
func requireNoCommitmentStepAbove(t *testing.T, rwTx kv.TemporalRwTx, maxStep uint64) {
	t.Helper()
	require := require.New(t)

	c, err := rwTx.Cursor(kv.TblCommitmentVals)
	require.NoError(err)
	defer c.Close()

	offending := 0
	var exampleStep uint64
	for k, _, err := c.First(); k != nil; k, _, err = c.Next() {
		require.NoError(err)
		step := ^binary.BigEndian.Uint64(k)
		if step > maxStep {
			if offending == 0 {
				exampleStep = step
			}
			offending++
		}
	}
	require.Zerof(offending,
		"%d commitment values entries have step > %d after repeated unwinds (e.g. step %d); "+
			"these are the \"orphan\" entries that caused mainnet execution to start at stale commitment state",
		offending, maxStep, exampleStep)
}

// TestSharedDomain_MergeUnwindAcrossStepBoundary exercises the raw-changeset
// merge branch of TemporalMemBatch.Merge, which is what ForkValidator.MergeExtendingFork
// drives in production. It splits the unwind of a step-boundary-crossing range
// between two SharedDomains: sd1 carries the step-0 slice and sd2 carries the
// step-1 slice. Merging sd2 into sd1 must preserve every (key, step) entry so
// the subsequent Flush puts back the step-0 value at the unwind target. Under
// the pre-fix Merge, the collapsed (one-entry-per-real-key) map kept only the
// step-1 entry per key, so Flush put back a value newer than the target.
func TestSharedDomain_MergeUnwindAcrossStepBoundary(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	stepSize := uint64(10)
	db := newTestDb(t, stepSize)
	ctx := t.Context()
	require := require.New(t)

	// Blocks 0..14 span step 0 (0..9) and step 1 (10..14).
	const lastBlock = uint64(14)
	const unwindTarget = uint64(4) // inside step 0
	maxStep := unwindTarget / stepSize

	// Phase 1: forward-execute all blocks and flush so the values tables
	// actually contain step-0 and step-1 entries (otherwise there are no
	// orphans to miss, and the test trivially passes).
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(err)
	defer rwTx.Rollback()
	for bn := uint64(0); bn <= lastBlock; bn++ {
		require.NoError(rawdbv3.TxNums.Append(rwTx, bn, bn))
	}
	doms, err := execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(err)
	addr := make([]byte, length.Addr)
	var perBlockDiffs [lastBlock + 1]*changeset.StateChangeSet
	for bn := uint64(0); bn <= lastBlock; bn++ {
		cs := &changeset.StateChangeSet{}
		doms.SetChangesetAccumulator(cs)
		// Write the same 8 addresses every block so each key accumulates
		// values at both step 0 and step 1.
		for i := range 8 {
			addr[0] = byte(i)
			acc := accounts.Account{Nonce: bn, Balance: *uint256.NewInt(bn*1000 + uint64(i))}
			pv, _, err := doms.GetLatest(kv.AccountsDomain, rwTx, addr)
			require.NoError(err)
			require.NoError(doms.DomainPut(kv.AccountsDomain, rwTx, addr, accounts.SerialiseV3(&acc), bn, pv))
		}
		rh, err := doms.ComputeCommitment(ctx, rwTx, true, bn, bn, "", nil)
		require.NoError(err)
		doms.SavePastChangesetAccumulator(common.BytesToHash(rh), bn, cs)
		perBlockDiffs[bn] = cs
		doms.SetChangesetAccumulator(nil)
	}
	require.NoError(doms.Flush(ctx, rwTx))
	doms.Close()
	require.NoError(rwTx.Commit())

	// Merge the per-block diffs for [from..to] into a single changeset,
	// matching the pattern used by stage_exec's unwind path.
	mergeRange := func(from, to uint64) *[kv.DomainLen][]kv.DomainEntryDiff {
		var merged [kv.DomainLen][]kv.DomainEntryDiff
		for bn := int64(to); bn >= int64(from); bn-- {
			if perBlockDiffs[bn] == nil {
				continue
			}
			for idx, d := range perBlockDiffs[bn].Diffs {
				keys := d.GetDiffSet()
				if merged[idx] == nil {
					merged[idx] = keys
				} else {
					merged[idx] = changeset.MergeDiffSets(merged[idx], keys)
				}
			}
		}
		return &merged
	}

	// Phase 2: on a fresh tx, split the unwind between two SharedDomains.
	// sd1 gets diffs for blocks 5..9 (step-0 entries only); sd2 gets diffs
	// for blocks 10..14 (step-1 entries only). Both Unwind to the same
	// target, so neither the collapsed nor the raw merge can short-circuit
	// on unwindToTxNum.
	rwTx, err = db.BeginTemporalRw(ctx)
	require.NoError(err)
	defer rwTx.Rollback()

	sd1, err := execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(err)
	sd1.Unwind(unwindTarget, mergeRange(unwindTarget+1, 9))
	sd1.SetTxNum(unwindTarget)

	sd2, err := execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(err)
	sd2.Unwind(unwindTarget, mergeRange(10, lastBlock))
	sd2.SetTxNum(unwindTarget)

	// Merge sd2 into sd1. Both sides carry a non-nil unwindChangeset, so
	// TemporalMemBatch.Merge takes the raw-merge branch.
	require.NoError(sd1.Merge(ctx, unwindTarget, sd2, unwindTarget))
	pending, _, err := sd1.GetLatest(kv.CommitmentDomain, rwTx, commitmenttest.StateKey())
	require.NoError(err)
	_, pendingBlock, _, err := commitmenttest.DecodeState(pending)
	require.NoError(err)
	require.Equal(unwindTarget, pendingBlock)

	// Flush replays the combined raw changeset against MDBX.
	require.NoError(sd1.Flush(ctx, rwTx))
	sd1.Close()

	// Assertion 1: the commitment "state" key must decode to a blockNum
	// ≤ unwindTarget. This is the check that actually fails under the
	// collapsed-merge bug: the collapsed map keeps one entry per real key
	// (the higher-step one via MergeDiffSets' sorted tiebreaker), Flush
	// deletes that step's row and re-writes the restoration value at the
	// unwind step — but the value carried by the retained entry is the
	// pre-step-1-write value (block 9's state), not the unwindTarget's
	// state (block 4). A later GetLatest then sees blockNum=9 > target=4.
	stateVal, _, err := rwTx.GetLatest(kv.CommitmentDomain, commitmenttest.StateKey(), kv.GetLatestOptions{})
	require.NoError(err)
	require.GreaterOrEqual(len(stateVal), 16, "commitment state record must exist after Merge+Flush")
	_, postBlock, _, err := commitmenttest.DecodeState(stateVal)
	require.NoError(err)
	require.LessOrEqualf(postBlock, unwindTarget,
		"commitment state blockNum=%d must be ≤ unwindTarget=%d after Merge+Flush; "+
			"raw changeset merge lost the step-0 restoration value",
		postBlock, unwindTarget)

	// Assertion 2: no values-table entry at step > maxStep. The PR's
	// single-SharedDomains tests catch leftover step-1 rows this way; the
	// Merge path's collapsed tiebreaker happens to delete the step-1 row
	// (while corrupting the restored value), so this assertion is mostly
	// belt-and-braces — still worth guarding against a future regression
	// that drops entries outright instead of just mis-writing them.
	checkTableForOrphans := func(table string) {
		c, err := rwTx.Cursor(table)
		require.NoError(err)
		defer c.Close()
		offending := 0
		var exampleStep uint64
		for k, _, err := c.First(); k != nil; k, _, err = c.Next() {
			require.NoError(err)
			step := ^binary.BigEndian.Uint64(k)
			if step > maxStep {
				if offending == 0 {
					exampleStep = step
				}
				offending++
			}
		}
		require.Zerof(offending,
			"table %s has %d orphan values entries at step > %d after Merge+Flush (e.g. step %d)",
			table, offending, maxStep, exampleStep)
	}
	checkTableForOrphans(kv.TblAccountVals)
	checkTableForOrphans(kv.TblCommitmentVals)
}

// TestSharedDomain_UnwindAcrossStepBoundary reproduces the mainnet corruption
// where the commitment domain's persisted "state" key (and branch entries)
// stayed at a step beyond the unwind target after a forkchoice-driven unwind.
//
// Scenario: write accounts + commitment across two steps (blocks that span
// step boundary), flush, then unwind to a block inside the earlier step, flush.
// After unwind the commitment "state" key should decode to a blockNum ≤ the
// unwind target — otherwise execution will later start at commitment.blockNum+1
// against accounts that are still at the unwind-target's state, producing
// "nonce too high" errors.
func TestSharedDomain_UnwindAcrossStepBoundary(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	stepSize := uint64(10)
	db := newTestDb(t, stepSize)
	ctx := t.Context()
	require := require.New(t)

	// Phase 1: register txNums for blocks 0..14 (spans step 0 [0..9] and step 1 [10..19]).
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(err)
	defer rwTx.Rollback()
	const lastBlock = uint64(14)
	for bn := uint64(0); bn <= lastBlock; bn++ {
		// Each block gets 1 txNum for simplicity: maxTxNum(bn) = bn.
		require.NoError(rawdbv3.TxNums.Append(rwTx, bn, bn))
	}

	// Phase 2: forward execution of all 15 blocks — write accounts + commitment per block.
	doms, err := execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(err)
	stateChangeset := &changeset.StateChangeSet{}
	doms.SetChangesetAccumulator(stateChangeset)

	var perBlockDiffs [lastBlock + 1]*changeset.StateChangeSet
	blockHashes := make([]common.Hash, lastBlock+1)
	addr := make([]byte, length.Addr)
	for bn := uint64(0); bn <= lastBlock; bn++ {
		cs := &changeset.StateChangeSet{}
		doms.SetChangesetAccumulator(cs)
		// Write a handful of account updates so commitment has real branches.
		for i := range 8 {
			addr[0] = byte(i)
			addr[1] = byte(bn)
			acc := accounts.Account{Nonce: bn, Balance: *uint256.NewInt(bn*1000 + uint64(i))}
			pv, _, err := doms.GetLatest(kv.AccountsDomain, rwTx, addr)
			require.NoError(err)
			require.NoError(doms.DomainPut(kv.AccountsDomain, rwTx, addr, accounts.SerialiseV3(&acc), bn, pv))
		}
		rh, err := doms.ComputeCommitment(ctx, rwTx, true, bn, bn, "", nil)
		require.NoError(err)
		require.NotEmpty(rh)
		blockHashes[bn] = common.BytesToHash(rh)
		doms.SavePastChangesetAccumulator(blockHashes[bn], bn, cs)
		perBlockDiffs[bn] = cs
		doms.SetChangesetAccumulator(nil)
	}
	require.NoError(doms.Flush(ctx, rwTx))
	doms.Close()
	require.NoError(rwTx.Commit())

	// Phase 3: read the commitment "state" key — should decode to blockNum=lastBlock.
	rwTx, err = db.BeginTemporalRw(ctx)
	require.NoError(err)
	defer rwTx.Rollback()
	stateVal, _, err := rwTx.GetLatest(kv.CommitmentDomain, commitmenttest.StateKey(), kv.GetLatestOptions{})
	require.NoError(err)
	require.GreaterOrEqual(len(stateVal), 16)
	commitTxNum, commitBlock, _, err := commitmenttest.DecodeState(stateVal)
	require.NoError(err)
	require.Equal(lastBlock, commitBlock, "pre-unwind: commitment state should be at last block")
	require.Equal(lastBlock, commitTxNum, "pre-unwind: commitment state txNum")

	// Phase 4: unwind to block 4 (end of step 0). The per-block diffs for
	// blocks 5..14 are merged and passed to the domain-level Unwind.
	const unwindTarget = uint64(4)
	var merged [kv.DomainLen][]kv.DomainEntryDiff
	for bn := uint64(lastBlock); bn > unwindTarget; bn-- {
		for idx, d := range perBlockDiffs[bn].Diffs {
			currentKeys := d.GetDiffSet()
			if merged[idx] == nil {
				merged[idx] = currentKeys
			} else {
				merged[idx] = changeset.MergeDiffSets(merged[idx], currentKeys)
			}
		}
	}
	require.NoError(rwTx.Unwind(ctx, unwindTarget, &merged))

	// Phase 5: the commitment "state" key should now decode to blockNum ≤ unwindTarget.
	stateVal, _, err = rwTx.GetLatest(kv.CommitmentDomain, commitmenttest.StateKey(), kv.GetLatestOptions{})
	require.NoError(err)
	require.GreaterOrEqual(len(stateVal), 16, "post-unwind: commitment state record must exist (was populated in phase 2)")
	postTxNum, postBlock, _, err := commitmenttest.DecodeState(stateVal)
	require.NoError(err)
	require.LessOrEqualf(postBlock, unwindTarget,
		"post-unwind: commitment state blockNum=%d must be ≤ unwindTarget=%d (txNum=%d)",
		postBlock, unwindTarget, postTxNum)
	// Fix: also confirm no values table entries exist above the unwind-target step.
	maxStep := unwindTarget / stepSize // step 0 for target 4
	c, err := rwTx.Cursor(kv.TblCommitmentVals)
	require.NoError(err)
	defer c.Close()
	offending := 0
	for k, _, err := c.First(); k != nil; k, _, err = c.Next() {
		require.NoError(err)
		step := ^binary.BigEndian.Uint64(k)
		if step > maxStep {
			offending++
		}
	}
	require.Zerof(offending,
		"post-unwind: %d commitment values entries have step > %d (maxStep for unwindTarget=%d)",
		offending, maxStep, unwindTarget)
}

// TestSharedDomain_UnwindWithDeleteAcrossStepBoundary is the delete-path
// analogue of TestSharedDomain_RepeatedUnwindAcrossStepBoundary — PR review
// correctly raised that deletes go through a slightly different on-disk
// shape than live writes and deserve their own coverage. The forward flush
// emits a tombstone: a `^step + addr` row with an empty value, which
// getLatestFromDb treats as "key absent". If the SharedDomains Flush path
// keeps only the step-1 diff when collapsing `unwindChangeset`, the unwind
// removes the tombstone but keeps the step-0 row, so the account gets its
// block-5 value back instead of its block-0 value.
//
// The test must go through doms.Unwind()+doms.Flush() (not rwTx.Unwind
// directly) because the buggy code paths live in TemporalMemBatch.Unwind
// (building unwindChangeset) and TemporalMemBatch.Flush (replaying it).
func TestSharedDomain_UnwindWithDeleteAcrossStepBoundary(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	stepSize := uint64(10)
	db := newTestDb(t, stepSize)
	ctx := t.Context()
	require := require.New(t)

	// Blocks 0..19 span step 0 (0..9) and step 1 (10..19).
	const lastBlock = uint64(19)
	const unwindTarget = uint64(4) // inside step 0
	addr := make([]byte, length.Addr)
	addr[0] = 0x42

	perBlockDiffs := make(map[uint64]*changeset.StateChangeSet)
	executeBlock := func(doms *execctx.SharedDomains, rwTx kv.TemporalRwTx, bn uint64, fn func()) {
		cs := &changeset.StateChangeSet{}
		doms.SetChangesetAccumulator(cs)
		fn()
		rh, err := doms.ComputeCommitment(ctx, rwTx, true, bn, bn, "", nil)
		require.NoError(err)
		doms.SavePastChangesetAccumulator(common.BytesToHash(rh), bn, cs)
		perBlockDiffs[bn] = cs
		doms.SetChangesetAccumulator(nil)
	}

	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(err)
	defer rwTx.Rollback()
	for bn := uint64(0); bn <= lastBlock; bn++ {
		require.NoError(rawdbv3.TxNums.Append(rwTx, bn, bn))
	}

	doms, err := execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(err)
	defer doms.Close()

	// Forward execution:
	//   block 0 (step 0): write addr = {nonce=1, balance=100}
	//   block 5 (step 0): overwrite addr = {nonce=2, balance=200}
	//   block 15 (step 1): delete addr
	// After Flush, MDBX has two rows for addr:
	//   ^0 + addr -> acc2   — current step-0 value (acc1 was replaced by acc2)
	//   ^1 + addr -> empty  — the delete tombstone at step 1
	acc1 := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(100)}
	acc2 := accounts.Account{Nonce: 2, Balance: *uint256.NewInt(200)}
	acc1Bytes := accounts.SerialiseV3(&acc1)
	acc2Bytes := accounts.SerialiseV3(&acc2)

	pv0, _, err := doms.GetLatest(kv.AccountsDomain, rwTx, addr)
	require.NoError(err)
	executeBlock(doms, rwTx, 0, func() {
		require.NoError(doms.DomainPut(kv.AccountsDomain, rwTx, addr, acc1Bytes, 0, pv0))
	})
	pv5, _, err := doms.GetLatest(kv.AccountsDomain, rwTx, addr)
	require.NoError(err)
	executeBlock(doms, rwTx, 5, func() {
		require.NoError(doms.DomainPut(kv.AccountsDomain, rwTx, addr, acc2Bytes, 5, pv5))
	})
	pv15, _, err := doms.GetLatest(kv.AccountsDomain, rwTx, addr)
	require.NoError(err)
	executeBlock(doms, rwTx, 15, func() {
		require.NoError(doms.DomainDel(kv.AccountsDomain, rwTx, addr, 15, pv15))
	})
	require.NoError(doms.Flush(ctx, rwTx))

	// Sanity: post-forward, addr is absent (deleted in block 15).
	v, _, err := rwTx.GetLatest(kv.AccountsDomain, addr, kv.GetLatestOptions{})
	require.NoError(err)
	require.Empty(v, "post-forward: addr must be absent (was deleted in block 15)")

	// Unwind to block 4 — crosses the step boundary. Route the unwind
	// through doms.Unwind()+doms.Flush() so the SharedDomains layer's
	// collapse-then-replay logic is actually exercised. (rwTx.Unwind
	// directly would bypass TemporalMemBatch.Unwind and never hit the bug.)
	var merged [kv.DomainLen][]kv.DomainEntryDiff
	for bn := lastBlock; bn > unwindTarget; bn-- {
		cs, ok := perBlockDiffs[bn]
		if !ok {
			continue
		}
		for idx, d := range cs.Diffs {
			keys := d.GetDiffSet()
			if merged[idx] == nil {
				merged[idx] = keys
			} else {
				merged[idx] = changeset.MergeDiffSets(merged[idx], keys)
			}
		}
	}
	doms.Unwind(unwindTarget, &merged)
	doms.SetTxNum(unwindTarget)
	require.NoError(doms.Flush(ctx, rwTx))

	// Assertion 1: addr must be restored to acc1 (the block-0 value).
	v, _, err = rwTx.GetLatest(kv.AccountsDomain, addr, kv.GetLatestOptions{})
	require.NoError(err)
	require.NotEmpty(v, "post-unwind: addr must be restored")
	var post accounts.Account
	require.NoError(accounts.DeserialiseV3(&post, v))
	require.Equal(uint64(1), post.Nonce,
		"post-unwind: nonce must be the block-0 value; 2 means that the step-0 diff was lost")
	require.Equal(uint64(100), post.Balance.Uint64())

	// Assertion 2: no addr rows with step > unwindTarget/stepSize. This
	// is the direct orphan-tombstone check — the ^1 tombstone must be gone.
	maxStep := unwindTarget / stepSize
	c, err := rwTx.Cursor(kv.TblAccountVals)
	require.NoError(err)
	defer c.Close()
	offending := 0
	var exampleStep uint64
	for k, _, err := c.First(); k != nil; k, _, err = c.Next() {
		require.NoError(err)
		if !bytes.Equal(k[8:], addr) {
			continue
		}
		step := ^binary.BigEndian.Uint64(k)
		if step > maxStep {
			if offending == 0 {
				exampleStep = step
			}
			offending++
		}
	}
	require.Zerof(offending,
		"post-unwind: addr has %d rows at step > %d (example step %d); "+
			"step-1 tombstone for the deleted account was not cleaned up",
		offending, maxStep, exampleStep)
}

func TestSharedDomain_StorageIter(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()

	log.Root().SetHandler(log.LvlFilterHandler(log.LvlWarn, log.StderrHandler))

	stepSize := uint64(4)
	db := newTestDb(t, stepSize)
	//db := wrapDbWithCtx(_db, agg)

	ctx := t.Context()
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(t, err)
	defer domains.Close()

	maxTx := 3*stepSize + 10
	hashes := make([][]byte, maxTx)

	i := 0
	k0 := make([]byte, length.Addr)
	l0 := make([]byte, length.Hash)
	commitStep := 3
	noaccounts := 1

	var blockNum uint64
	for ; i < int(maxTx); i++ {
		txNum := uint64(i)
		for accs := range noaccounts {
			acc := accounts.Account{
				Nonce:       uint64(i),
				Balance:     *uint256.NewInt(uint64(i*10e6) + uint64(accs*10e2)),
				CodeHash:    accounts.EmptyCodeHash,
				Incarnation: 0,
			}
			v := accounts.SerialiseV3(&acc)
			k0[0] = byte(accs)

			pv, _, err := domains.GetLatest(kv.AccountsDomain, rwTx, k0)
			require.NoError(t, err)

			err = domains.DomainPut(kv.AccountsDomain, rwTx, k0, v, txNum, pv)
			require.NoError(t, err)
			binary.BigEndian.PutUint64(l0[16:24], uint64(accs))

			for locs := range 1000 {
				binary.BigEndian.PutUint64(l0[24:], uint64(locs))
				pv, _, err := domains.GetLatest(kv.AccountsDomain, rwTx, append(k0, l0...)) //nolint:makezero
				require.NoError(t, err)

				err = domains.DomainPut(kv.StorageDomain, rwTx, composite(k0, l0), l0[24:], txNum, pv)
				require.NoError(t, err)
			}
		}

		if i%commitStep == 0 {
			rh, err := domains.ComputeCommitment(ctx, rwTx, true, blockNum, txNum, "", nil)
			require.NoError(t, err)
			if hashes[uint64(i)] != nil {
				require.Equal(t, hashes[uint64(i)], rh)
			}
			require.NotNil(t, rh)
			hashes[uint64(i)] = rh
		}

	}
	fmt.Printf("calling build files step %d\n", maxTx/stepSize)
	err = domains.Flush(ctx, rwTx)
	require.NoError(t, err)
	domains.Close()

	err = rwTx.Commit()
	require.NoError(t, err)

	err = db.(state.HasAgg).Agg().(*state.Aggregator).BuildFiles(db, maxTx-stepSize, collateAll)
	require.NoError(t, err)

	{ // prune
		rwTx, err = db.BeginTemporalRw(ctx)
		require.NoError(t, err)
		defer rwTx.Rollback()
		_, err = rwTx.PruneSmallBatches(ctx, 1*time.Minute)
		require.NoError(t, err)
		err = rwTx.Commit()
		require.NoError(t, err)
	}

	rwTx, err = db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	t.Cleanup(rwTx.Rollback)

	domains, err = execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(t, err)
	defer domains.Close()

	txNum, _, err := domains.SeekCommitment(ctx, rwTx)
	require.NoError(t, err)
	for accs := range noaccounts {
		k0[0] = byte(accs)
		pv, _, err := domains.GetLatest(kv.AccountsDomain, rwTx, k0)
		require.NoError(t, err)

		existed := make(map[string]struct{})
		err = domains.IteratePrefix(kv.StorageDomain, k0, rwTx, func(k []byte, v []byte) (bool, error) {
			existed[string(k)] = struct{}{}
			return true, nil
		})
		require.NoError(t, err)

		missed := 0
		err = domains.IteratePrefix(kv.StorageDomain, k0, rwTx, func(k []byte, v []byte) (bool, error) {
			if _, been := existed[string(k)]; !been {
				missed++
			}
			return true, nil
		})
		require.NoError(t, err)
		require.Zero(t, missed)

		err = domains.DomainDel(kv.AccountsDomain, rwTx, k0, txNum, pv)
		require.NoError(t, err)

		notRemoved := 0
		err = domains.IteratePrefix(kv.StorageDomain, k0, rwTx, func(k []byte, v []byte) (bool, error) {
			notRemoved++
			if _, been := existed[string(k)]; !been {
				missed++
			}
			return true, nil
		})
		require.NoError(t, err)
		require.Zero(t, missed)
		require.Zero(t, notRemoved)
	}

	err = domains.Flush(ctx, rwTx)
	require.NoError(t, err)
	rwTx.Rollback()
}

func TestSharedDomain_IteratePrefix(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()

	stepSize := uint64(8)
	require := require.New(t)
	db := newTestDb(t, stepSize)

	ctx := t.Context()
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(err)
	defer rwTx.Rollback()

	iterCount := func(domains *execctx.SharedDomains) int {
		var list [][]byte
		require.NoError(domains.IteratePrefix(kv.StorageDomain, nil, rwTx, func(k []byte, v []byte) (bool, error) {
			list = append(list, k)
			return true, nil
		}))
		return len(list)
	}

	for i := uint64(0); i < stepSize*2; i++ {
		blockNum := i
		maxTxNum := blockNum*2 - 1
		err = rawdbv3.TxNums.Append(rwTx, blockNum, maxTxNum)
		require.NoError(err)
	}

	domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(err)
	defer domains.Close()

	acc := func(i uint64) []byte {
		buf := make([]byte, 20)
		binary.BigEndian.PutUint64(buf[20-8:], i)
		return buf
	}
	st := func(i uint64) []byte {
		buf := make([]byte, 32)
		binary.BigEndian.PutUint64(buf[32-8:], i)
		return buf
	}
	addr := acc(1)
	for i := range stepSize {
		txNum := i
		if err = domains.DomainPut(kv.AccountsDomain, rwTx, addr, acc(i), txNum, nil); err != nil {
			panic(err)
		}
		if err = domains.DomainPut(kv.StorageDomain, rwTx, composite(addr, st(i)), acc(i), txNum, nil); err != nil {
			panic(err)
		}
	}

	{ // no deletes
		err = domains.Flush(ctx, rwTx)
		require.NoError(err)
		domains.Close()

		domains, err = execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
		require.NoError(err)
		defer domains.Close()
		require.Equal(int(stepSize), iterCount(domains))
	}
	var txNum uint64
	{ // delete marker is in RAM
		require.NoError(domains.Flush(ctx, rwTx))
		domains.Close()
		domains, err = execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
		require.NoError(err)
		defer domains.Close()
		require.Equal(int(stepSize), iterCount(domains))

		txNum = stepSize
		if err := domains.DomainDel(kv.StorageDomain, rwTx, append(addr, st(1)...), txNum, nil); err != nil {
			panic(err)
		}
		if err := domains.DomainDel(kv.StorageDomain, rwTx, append(addr, st(2)...), txNum, nil); err != nil {
			panic(err)
		}
		for i := stepSize; i < stepSize*2+2; i++ {
			txNum = i
			if err = domains.DomainPut(kv.AccountsDomain, rwTx, addr, acc(i), txNum, nil); err != nil {
				panic(err)
			}
			if err = domains.DomainPut(kv.StorageDomain, rwTx, composite(addr, st(i)), acc(i), txNum, nil); err != nil {
				panic(err)
			}
		}
		require.Equal(int(stepSize*2+2-2), iterCount(domains))
	}
	{ // delete marker is in DB
		_, err = domains.ComputeCommitment(ctx, rwTx, true, txNum/2, txNum, "", nil)
		require.NoError(err)
		err = domains.Flush(ctx, rwTx)
		require.NoError(err)
		domains.Close()

		domains, err = execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
		require.NoError(err)
		defer domains.Close()
		require.Equal(int(stepSize*2+2-2), iterCount(domains))
	}
	{ // delete marker is in Files
		domains.Close()
		err = rwTx.Commit() // otherwise agg.BuildFiles will not see data
		require.NoError(err)
		require.NoError(db.(state.HasAgg).Agg().(*state.Aggregator).BuildFiles(db, stepSize*2, collateAll))

		rwTx, err = db.BeginTemporalRw(ctx)
		require.NoError(err)
		defer rwTx.Rollback()

		ac := state.AggTx(rwTx)
		require.Equal(int(stepSize*2), int(ac.TxNumsInFiles(kv.StateDomains...)))

		_, err := ac.PruneSmallBatches(ctx, time.Hour, rwTx)
		require.NoError(err)

		domains, err = execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
		require.NoError(err)
		defer domains.Close()
		require.Equal(int(stepSize*2+2-2), iterCount(domains))
	}

	{ // delete/update more keys in RAM
		require.NoError(domains.Flush(ctx, rwTx))
		domains.Close()
		domains, err = execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
		require.NoError(err)
		defer domains.Close()

		txNum = stepSize*2 + 1
		if err := domains.DomainDel(kv.StorageDomain, rwTx, append(addr, st(4)...), txNum, nil); err != nil {
			panic(err)
		}
		if err := domains.DomainPut(kv.StorageDomain, rwTx, append(addr, st(5)...), acc(5), txNum, nil); err != nil {
			panic(err)
		}
		require.Equal(int(stepSize*2+2-3), iterCount(domains))
	}
	{ // flush delete/updates to DB
		_, err = domains.ComputeCommitment(ctx, rwTx, true, txNum/2, txNum, "", nil)
		require.NoError(err)
		err = domains.Flush(ctx, rwTx)
		require.NoError(err)
		domains.Close()

		domains, err = execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
		require.NoError(err)
		defer domains.Close()
		require.Equal(int(stepSize*2+2-3), iterCount(domains))
	}
	{ // delete everything - must see 0
		err = domains.Flush(ctx, rwTx)
		require.NoError(err)
		domains.Close()

		domains, err = execctx.NewSharedDomains(ctx, rwTx, log.New(), execctx.WithParaTrieDB(db))
		require.NoError(err)
		defer domains.Close()
		err := domains.DomainDelPrefix(kv.StorageDomain, rwTx, []byte{}, txNum+1)
		require.NoError(err)
		require.Equal(0, iterCount(domains))
	}
}

func TestDomainPut_HistoryCorrectness(t *testing.T) {
	t.Parallel()

	type domainCase struct {
		domain          kv.Domain
		makeKey         func() []byte
		makeVal         func(i int) []byte
		historyKeyTable string
	}

	addr := make([]byte, length.Addr)
	addr[0] = 0xAA
	storageKey := composite(addr, make([]byte, length.Hash))

	domainCases := []domainCase{
		{
			domain:  kv.AccountsDomain,
			makeKey: func() []byte { return bytes.Clone(addr) },
			makeVal: func(i int) []byte {
				acc := accounts.Account{
					Nonce:    uint64(i),
					Balance:  *uint256.NewInt(uint64(i) * 100),
					CodeHash: accounts.EmptyCodeHash,
				}
				return accounts.SerialiseV3(&acc)
			},
			historyKeyTable: kv.TblAccountHistoryKeys,
		},
		{
			domain:          kv.StorageDomain,
			makeKey:         func() []byte { return bytes.Clone(storageKey) },
			makeVal:         func(i int) []byte { return binary.BigEndian.AppendUint64(nil, uint64(i)) },
			historyKeyTable: kv.TblStorageHistoryKeys,
		},
		{
			domain:          kv.CodeDomain,
			makeKey:         func() []byte { return bytes.Clone(addr) },
			makeVal:         func(i int) []byte { return binary.BigEndian.AppendUint64(nil, uint64(i)) },
			historyKeyTable: kv.TblCodeHistoryKeys,
		},
	}

	for _, dc := range domainCases {
		t.Run(dc.domain.String(), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			stepSize := uint64(1000)
			db := newTestDb(t, stepSize)

			rwTx, err := db.BeginTemporalRw(ctx)
			require.NoError(t, err)
			defer rwTx.Rollback()

			domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
			require.NoError(t, err)
			defer domains.Close()

			key := dc.makeKey()

			// Generate a random write sequence with deliberate repeated values.
			// valPalette has fewer entries than totalTxs so repeats are guaranteed.
			valPalette := make([][]byte, 5)
			for i := range valPalette {
				valPalette[i] = dc.makeVal(i)
			}

			rng := rand.New(rand.NewPCG(42, 0))
			totalTxs := uint64(30)

			// writes[txNum] = index into valPalette that was written at txNum
			writes := make([]int, totalTxs)
			for i := range writes {
				writes[i] = -1 // -1 means "no write at this txNum"
			}

			// Pick random txNums to write at (not every txNum gets a write)
			numWrites := 15 + rng.IntN(int(totalTxs)-15) // at least 15 writes
			writeTxNums := make([]int, totalTxs)
			for i := range writeTxNums {
				writeTxNums[i] = i
			}
			rng.Shuffle(len(writeTxNums), func(i, j int) {
				writeTxNums[i], writeTxNums[j] = writeTxNums[j], writeTxNums[i]
			})
			writeTxNums = writeTxNums[:numWrites]
			for _, txn := range writeTxNums {
				writes[txn] = rng.IntN(len(valPalette))
			}

			// Execute writes in txNum order
			for txNum := range totalTxs {
				if writes[txNum] < 0 {
					continue
				}
				v := valPalette[writes[txNum]]
				err := domains.DomainPut(dc.domain, rwTx, key, v, txNum, nil)
				require.NoError(t, err)
			}

			// Flush to DB
			err = domains.Flush(ctx, rwTx)
			require.NoError(t, err)

			// Property 1: GetAsOf returns the correct value at every txNum.
			// Build expected state: the value visible at query time ts is the last write with txNum < ts.
			expectedAtTx := make([][]byte, totalTxs+1) // expectedAtTx[ts] = value visible at GetAsOf(ts)
			var currentVal []byte
			for txNum := uint64(0); txNum <= totalTxs; txNum++ {
				expectedAtTx[txNum] = currentVal
				if txNum < totalTxs && writes[txNum] >= 0 {
					currentVal = valPalette[writes[txNum]]
				}
			}

			for ts := uint64(1); ts <= totalTxs; ts++ {
				got, ok, err := rwTx.GetAsOf(dc.domain, key, ts)
				require.NoError(t, err, "ts=%d", ts)
				want := expectedAtTx[ts]
				if want == nil {
					if ok {
						require.Empty(t, got, "ts=%d: expected nil/empty, got %x", ts, got)
					}
				} else {
					require.True(t, ok, "ts=%d: expected value %x but got not-found", ts, want)
					require.Equal(t, want, got, "ts=%d", ts)
				}
			}

			// Property 2: Number of history entries equals number of actual value changes
			// (i.e. no duplicate history entries for consecutive identical values).
			expectedChanges := 0
			var prevWrittenVal []byte
			for txNum := range totalTxs {
				if writes[txNum] < 0 {
					continue
				}
				v := valPalette[writes[txNum]]
				if !bytes.Equal(prevWrittenVal, v) {
					expectedChanges++
					prevWrittenVal = v
				}
			}

			c, err := rwTx.CursorDupSort(dc.historyKeyTable)
			require.NoError(t, err)
			defer c.Close()

			actualEntries := 0
			for k, _, err := c.First(); k != nil; k, _, err = c.Next() {
				require.NoError(t, err)
				actualEntries++
			}
			require.Equal(t, expectedChanges, actualEntries,
				"history entries (%d) should equal actual value changes (%d)", actualEntries, expectedChanges)
		})
	}
}

// History records the value as of BEFORE a txNum, so when a key is written
// more than once at the same txNum only the first write's prev is correct.
// The parallel executor's block cache flushes an EIP-8246 balance-preserving
// SELFDESTRUCT as DomainDel followed by DomainPut at one txNum; recording the
// put's intermediate "deleted" prev makes GetAsOf(ts <= txNum) lose the
// pre-existing account.
func TestDomainSameTxNumUpdate_HistoryKeepsFirstPrev(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		second func(domains *execctx.SharedDomains, rwTx kv.TemporalRwTx, key []byte, v1 []byte) error
	}{
		{name: "del-then-put", second: func(domains *execctx.SharedDomains, rwTx kv.TemporalRwTx, key []byte, v1 []byte) error {
			err := domains.DomainDel(kv.AccountsDomain, rwTx, key, 10, nil)
			if err != nil {
				return err
			}
			return domains.DomainPut(kv.AccountsDomain, rwTx, key, v1, 10, nil)
		}},
		{name: "put-then-put", second: func(domains *execctx.SharedDomains, rwTx kv.TemporalRwTx, key []byte, v1 []byte) error {
			interim := accounts.Account{Nonce: 7, Balance: *uint256.NewInt(7), CodeHash: accounts.EmptyCodeHash}
			err := domains.DomainPut(kv.AccountsDomain, rwTx, key, accounts.SerialiseV3(&interim), 10, nil)
			if err != nil {
				return err
			}
			return domains.DomainPut(kv.AccountsDomain, rwTx, key, v1, 10, nil)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db := newTestDb(t, 1000)
			rwTx, err := db.BeginTemporalRw(ctx)
			require.NoError(t, err)
			defer rwTx.Rollback()
			domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
			require.NoError(t, err)
			defer domains.Close()
			key := make([]byte, length.Addr)
			key[0] = 0xAB
			acc0 := accounts.Account{Nonce: 0, Balance: *uint256.NewInt(1), CodeHash: accounts.EmptyCodeHash}
			v0 := accounts.SerialiseV3(&acc0)
			acc1 := accounts.Account{Nonce: 0, Balance: *uint256.NewInt(2), CodeHash: accounts.EmptyCodeHash}
			v1 := accounts.SerialiseV3(&acc1)
			require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, key, v0, 5, nil))
			require.NoError(t, tc.second(domains, rwTx, key, v1))
			require.NoError(t, domains.Flush(ctx, rwTx))
			got, ok, err := rwTx.GetAsOf(kv.AccountsDomain, key, 10)
			require.NoError(t, err)
			require.True(t, ok, "value before txNum 10 must exist (written at txNum 5)")
			require.Equal(t, v0, got, "GetAsOf(10) must see the txNum-5 value, not the same-txNum intermediate")
			got, ok, err = rwTx.GetAsOf(kv.AccountsDomain, key, 11)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, v1, got, "GetAsOf(11) must see the final txNum-10 value")
			got, ok, err = rwTx.GetAsOf(kv.AccountsDomain, key, 5)
			require.NoError(t, err)
			require.False(t, ok, "the key was created at txNum 5, so before it there is nothing to find")
			require.Empty(t, got, "GetAsOf(5) is before the first write")
		})
	}
}

func TestSharedDomain_TouchChangedKeysFromHistory(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	stepSize := uint64(1)
	db1 := newTestDb(t, stepSize)

	db1RwTx, err := db1.BeginTemporalRw(ctx)
	require.NoError(t, err)
	t.Cleanup(db1RwTx.Rollback)
	sd1, err := execctx.NewSharedDomains(ctx, db1RwTx, log.New(), execctx.WithParaTrieDB(db1))
	require.NoError(t, err)
	t.Cleanup(sd1.Close)

	acc1Addr := common.HexToAddress("0x1234567890123456789012345678901234567890")
	acc1Slot := common.HexToHash("0x0000000000000000000000000000000000000000000000000000000000000001")
	storageK1 := append(append([]byte{}, acc1Addr[:]...), acc1Slot[:]...)
	storageV1 := []byte{1}
	acc1 := accounts.NewAccount()
	acc1.Balance.SetUint64(1)
	acc1Encoded := accounts.SerialiseV3(&acc1)

	// --- check 1: non-existing account & storage and empty commitment trie ---
	{
		acc1Value, _, err := sd1.GetLatest(kv.AccountsDomain, db1RwTx, acc1Addr[:])
		require.NoError(t, err)
		require.Nil(t, acc1Value)

		acc1SlotValue, _, err := sd1.GetLatest(kv.StorageDomain, db1RwTx, acc1Slot[:])
		require.NoError(t, err)
		require.Nil(t, acc1SlotValue)

		rootHash, err := sd1.GetCommitmentContext().Trie().RootHash()
		require.NoError(t, err)
		require.Equal(t, empty.RootHash[:], rootHash)
	}

	// --- check 2: write state in db1 and verify is present in history ---
	txNum := uint64(1)
	{
		// write account and storage in db1
		err = sd1.DomainPut(kv.AccountsDomain, db1RwTx, acc1Addr[:], acc1Encoded, txNum, nil)
		require.NoError(t, err)
		err = sd1.DomainPut(kv.StorageDomain, db1RwTx, storageK1, storageV1, txNum, nil)
		require.NoError(t, err)

		// flush and commit
		err = sd1.Flush(ctx, db1RwTx)
		require.NoError(t, err)
		err = db1RwTx.Commit()
		require.NoError(t, err)

		// verify account and storage are present in history
		db1RoTx, err := db1.BeginRo(ctx)
		require.NoError(t, err)
		t.Cleanup(db1RoTx.Rollback)
		c1, err := db1RoTx.Cursor(kv.TblAccountVals)
		require.NoError(t, err)
		t.Cleanup(c1.Close)
		k, v, err := c1.Next()
		require.NoError(t, err)
		step1 := binary.BigEndian.AppendUint64(nil, ^uint64(1))
		require.Equal(t, append(bytes.Clone(step1), acc1Addr[:]...), k)
		require.Equal(t, acc1Encoded, v)
		k, v, err = c1.Next()
		require.NoError(t, err)
		require.Nil(t, k)
		require.Nil(t, v)
		c2, err := db1RoTx.Cursor(kv.TblStorageVals)
		require.NoError(t, err)
		t.Cleanup(c2.Close)
		k, v, err = c2.Next()
		require.NoError(t, err)
		require.Equal(t, append(append(step1, acc1Addr[:]...), acc1Slot[:]...), k)
		require.Equal(t, storageV1, v)
		k, v, err = c2.Next()
		require.NoError(t, err)
		require.Nil(t, k)
		require.Nil(t, v)
	}

	// --- test: computing commitment by touching changed keys from history *must* produce the same commitment root
	{
		blockNum := uint64(1)
		fromTxNum := txNum
		toTxNum := txNum

		// compute the expected commitment root in db1 using sd1
		db1RoTx, err := db1.BeginTemporalRo(ctx)
		require.NoError(t, err)
		t.Cleanup(db1RoTx.Rollback)
		require.Equal(t, uint64(0), db1RoTx.Debug().TxNumsInFiles(kv.StorageDomain))
		expectedRootHash, err := sd1.ComputeCommitment(ctx, db1RoTx, false, blockNum, toTxNum, "", nil)
		require.NoError(t, err)

		// now create a new empty database db2 and SharedDomains sd2 over it
		db2 := newTestDb(t, stepSize)
		roTx2, err := db2.BeginTemporalRo(ctx)
		require.NoError(t, err)
		t.Cleanup(roTx2.Rollback)
		sd2, err := execctx.NewSharedDomains(ctx, roTx2, log.New(), execctx.WithParaTrieDB(db2))
		require.NoError(t, err)
		t.Cleanup(sd2.Close)

		// check that the initial commitment trie is empty in db2
		initialRootHash, err := sd2.GetCommitmentContext().Trie().RootHash()
		require.NoError(t, err)
		require.Equal(t, empty.RootHash[:], initialRootHash)

		// double-check: if we try to compute the initial commitment trie root in db2, it is empty
		initialRootHash, err = sd2.ComputeCommitment(ctx, roTx2, false, blockNum, toTxNum, "", nil)
		require.NoError(t, err)
		require.Equal(t, empty.RootHash[:], initialRootHash)

		// test core: touch in sd2 the changed keys in [fromTxNum, toTxNum+1) using historical state changes from db1
		accountChanges, storageChanges, err := sd2.TouchChangedKeysFromHistory(db1RoTx, fromTxNum, toTxNum+1)
		require.NoError(t, err)
		require.Equal(t, 1, accountChanges)
		require.Equal(t, 1, storageChanges)

		// compute the commitment trie root in sd2 reading state for touched keys from db1
		sd2.GetCommitmentContext().SetStateReader(commitmentdb.NewLatestStateReader(db1RoTx, sd1, commitmentdb.LatestStateReaderOptions{}))
		rootHash, err := sd2.ComputeCommitment(ctx, roTx2, false, blockNum, toTxNum, "", nil)
		require.NoError(t, err)
		require.Equal(t, expectedRootHash, rootHash)
	}
}

// Deleting an already-absent key must not record a redundant empty->empty
// history entry, for every prevVal shape an absent key can take:
//   - nil (same batch, resolved via sd.mem GetLatest)
//   - []byte{} (explicit — the EIP-161 0x04 path, rw_v3.go:356)
//   - []byte{} from a flushed DB tombstone (fresh SharedDomains, getLatestFromDb)
//
// Covers all three domains DomainDel handles: Accounts, Storage, Code.
func TestSharedDomain_DeleteAbsentKeyIsNoop(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	addr := common.HexToAddress("0x0000000000000000000000000000000000000004")
	slot := common.HexToHash("0x5ac7102aad1a639901bc2657323aaed9e90e40c550747c49170f1c82fd664e4f")

	acc := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(1000)}
	cases := []struct {
		name   string
		domain kv.Domain
		idx    kv.InvertedIdx
		key    []byte
		value  []byte
	}{
		{"accounts", kv.AccountsDomain, kv.AccountsHistoryIdx, addr[:], accounts.SerialiseV3(&acc)},
		{"storage", kv.StorageDomain, kv.StorageHistoryIdx, composite(addr[:], slot[:]), []byte{0x01, 0x02, 0x03, 0x04}},
		{"code", kv.CodeDomain, kv.CodeHistoryIdx, addr[:], []byte{0x60, 0x00, 0x60, 0x00}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := newTestDb(t, 100)
			ctx := t.Context()
			rwTx, err := db.BeginTemporalRw(ctx)
			require.NoError(t, err)
			defer rwTx.Rollback()

			domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
			require.NoError(t, err)

			const createTxNum, deleteTxNum uint64 = 1, 2

			domains.SetTxNum(createTxNum)
			require.NoError(t, domains.DomainPut(tc.domain, rwTx, tc.key, tc.value, createTxNum, nil))

			domains.SetTxNum(deleteTxNum)
			require.NoError(t, domains.DomainDel(tc.domain, rwTx, tc.key, deleteTxNum, nil))

			// Same-batch redundant deletes: nil, then an explicit empty slice.
			domains.SetTxNum(3)
			require.NoError(t, domains.DomainDel(tc.domain, rwTx, tc.key, 3, nil))
			domains.SetTxNum(4)
			require.NoError(t, domains.DomainDel(tc.domain, rwTx, tc.key, 4, []byte{}))

			// Flush the tombstone to the tx, then a fresh SharedDomains: GetLatest
			// now resolves prevVal from getLatestFromDb, which returns []byte{}
			// (non-nil) for a tombstone — the shape that slipped past == nil.
			require.NoError(t, domains.Flush(ctx, rwTx))
			domains.Close()

			domains2, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
			require.NoError(t, err)
			defer domains2.Close()

			domains2.SetTxNum(5)
			require.NoError(t, domains2.DomainDel(tc.domain, rwTx, tc.key, 5, nil))
			domains2.SetTxNum(6)
			require.NoError(t, domains2.DomainDel(tc.domain, rwTx, tc.key, 6, []byte{}))
			require.NoError(t, domains2.Flush(ctx, rwTx))

			it, err := rwTx.IndexRange(tc.idx, tc.key, 0, -1, order.Asc, -1)
			require.NoError(t, err)
			txNums, err := stream.ToArrayU64(it)
			require.NoError(t, err)

			require.Equal(t, []uint64{createTxNum, deleteTxNum}, txNums,
				"only the create and the real delete must be recorded; every redundant delete (same-batch nil, explicit []byte{}, and post-flush DB tombstone) must be a no-op")
		})
	}
}

func TestBlockOverlay_DomainReadsRegression(t *testing.T) {
	ctx := context.Background()
	stepSize := uint64(10)
	db := newTestDb(t, stepSize)

	tx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	sd, err := execctx.NewSharedDomains(ctx, tx, log.New())
	require.NoError(t, err)
	defer sd.Close()

	err = sd.InitBlockOverlay(tx)
	require.NoError(t, err)

	txNum := uint64(42)
	key := []byte("some-test-key")
	value := []byte("some-test-value")

	// Put value into a domain (e.g. ReceiptDomain) in sd
	err = sd.DomainPut(kv.ReceiptDomain, tx, key, value, txNum, nil)
	require.NoError(t, err)

	// --- Production path: overlay.NewReadView returns *MemoryMutation ---
	// This is the path exercised by Filters.WithTemporalOverlay and
	// Filters.WithOverlay in the RPC layer.
	overlay := sd.BlockOverlay()
	require.NotNil(t, overlay)
	readViewTx := overlay.NewReadView(tx)
	require.NotNil(t, readViewTx)

	gotVal, ok, err := readViewTx.GetAsOf(kv.ReceiptDomain, key, txNum+1)
	require.NoError(t, err)
	require.True(t, ok, "NewReadView (*MemoryMutation) GetAsOf must find in-memory receipt data")
	require.Equal(t, value, gotVal)

	gotValHist, ok, err := readViewTx.HistorySeek(kv.ReceiptDomain, key, txNum+1)
	require.NoError(t, err)
	require.True(t, ok, "NewReadView (*MemoryMutation) HistorySeek must find in-memory receipt data")
	require.Equal(t, value, gotValHist)

	// --- Secondary path: overlay.NewTemporalReadView returns *OverlayTemporalReadView ---
	overlayTx := sd.BlockOverlayTemporalTx(tx)
	require.NotNil(t, overlayTx)

	gotVal2, ok, err := overlayTx.GetAsOf(kv.ReceiptDomain, key, txNum+1)
	require.NoError(t, err)
	require.True(t, ok, "NewTemporalReadView GetAsOf must find in-memory receipt data")
	require.Equal(t, value, gotVal2)

	gotValHist2, ok, err := overlayTx.HistorySeek(kv.ReceiptDomain, key, txNum+1)
	require.NoError(t, err)
	require.True(t, ok, "NewTemporalReadView HistorySeek must find in-memory receipt data")
	require.Equal(t, value, gotValHist2)
}

// TestReceiptAsOf_InFlightBlockLogIndex pins the read that seeds per-transaction log
// indexes. A block whose commit is in flight has its receipt metadata only in
// SharedDomains, and on a history miss DomainRoTx.GetAsOf falls back to GetLatest — so
// a bare read answers with the last committed block's value. The overlay read view must
// see the in-flight value instead.
func TestReceiptAsOf_InFlightBlockLogIndex(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	logger := log.New()
	db := newTestDb(t, 10)

	tx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	const (
		committedTxNum  = uint64(5)
		committedLogIdx = uint32(7)
		inFlightTxNum   = uint64(9)
		inFlightLogIdx  = uint32(3)
	)

	committed, err := execctx.NewSharedDomains(ctx, tx, logger)
	require.NoError(t, err)
	defer committed.Close()
	require.NoError(t, rawtemporaldb.AppendReceiptMetadata(committed.AsPutDel(tx), committedLogIdx, 0, 0, committedTxNum))
	require.NoError(t, committed.Flush(ctx, tx))
	committed.Close()

	_, _, stale, err := rawtemporaldb.ReceiptAsOf(tx, inFlightTxNum+1)
	require.NoError(t, err)
	require.Equal(t, committedLogIdx, stale, "precondition: a bare read must return the stale committed value")

	sd, err := execctx.NewSharedDomains(ctx, tx, logger)
	require.NoError(t, err)
	defer sd.Close()
	require.NoError(t, sd.InitBlockOverlay(tx))
	require.NoError(t, rawtemporaldb.AppendReceiptMetadata(sd.AsPutDel(tx), inFlightLogIdx, 0, 0, inFlightTxNum))

	_, _, got, err := rawtemporaldb.ReceiptAsOf(sd.BlockOverlay().NewReadView(tx), inFlightTxNum+1)
	require.NoError(t, err)
	require.Equal(t, inFlightLogIdx, got, "must serve the in-flight block's log index, not the last committed one")
}

func TestCommitmentGetAsOfBeforeKeyCreation(t *testing.T) {
	for _, v3 := range []bool{false, true} {
		t.Run(fmt.Sprintf("v3=%t", v3), func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(v3))
			statecfg.EnableHistoricalCommitment()

			ctx := t.Context()
			db := newTestDb(t, 1000)
			rwTx, err := db.BeginTemporalRw(ctx)
			require.NoError(t, err)
			defer rwTx.Rollback()
			domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
			require.NoError(t, err)
			defer domains.Close()

			key, first, second := []byte{0x40, 0x01, 0x02}, []byte("first"), []byte("second")
			require.NoError(t, domains.DomainPut(kv.CommitmentDomain, rwTx, key, first, 5, nil))
			require.NoError(t, domains.DomainPut(kv.CommitmentDomain, rwTx, key, second, 9, first))
			require.NoError(t, domains.Flush(ctx, rwTx))

			beforeCreation := second
			if v3 {
				beforeCreation = nil
			}
			for _, tc := range []struct {
				ts   uint64
				want []byte
			}{{3, beforeCreation}, {5, beforeCreation}, {6, first}, {9, first}, {10, second}} {
				got, ok, err := rwTx.GetAsOf(kv.CommitmentDomain, key, tc.ts)
				require.NoError(t, err)
				if tc.want == nil {
					require.False(t, ok, "ts=%d: key not created yet, got %x", tc.ts, got)
					require.Nil(t, got, "ts=%d", tc.ts)
					continue
				}
				require.True(t, ok, "ts=%d", tc.ts)
				require.Equal(t, tc.want, got, "ts=%d", tc.ts)
			}
		})
	}
}

// TestSharedDomain_ZeroUpdateCommitmentAdvancesProgress verifies that a
// zero-update commitment advances the persisted execution position without
// changing the state root or serialized trie state.
func TestSharedDomain_ZeroUpdateCommitmentAdvancesProgress(t *testing.T) {
	const (
		stepSize = uint64(100)
		block1   = uint64(1)
		txNum1   = uint64(10)
		block2   = uint64(2)
		txNum2   = uint64(20)
	)

	db := newTestDb(t, stepSize)
	ctx := t.Context()

	rwTx1, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx1.Rollback()

	require.NoError(t, rawdbv3.TxNums.Append(rwTx1, 0, 0))
	require.NoError(t, rawdbv3.TxNums.Append(rwTx1, block1, txNum1))
	require.NoError(t, rawdbv3.TxNums.Append(rwTx1, block2, txNum2))

	domains1, err := execctx.NewSharedDomains(ctx, rwTx1, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(t, err)

	addr := make([]byte, length.Addr)
	addr[0] = 0x42

	acc := accounts.Account{
		Nonce:       1,
		Balance:     *uint256.NewInt(12345),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 0,
	}

	prev, _, err := domains1.GetLatest(
		kv.AccountsDomain,
		rwTx1,
		addr,
	)
	require.NoError(t, err)

	require.NoError(t, domains1.DomainPut(
		kv.AccountsDomain,
		rwTx1,
		addr,
		accounts.SerialiseV3(&acc),
		txNum1,
		prev,
	))

	root1, err := domains1.ComputeCommitment(
		ctx,
		rwTx1,
		true,
		block1,
		txNum1,
		"",
		nil,
	)
	require.NoError(t, err)
	require.NotEmpty(t, root1)

	require.NoError(t, domains1.Flush(ctx, rwTx1))
	domains1.Close()
	require.NoError(t, rwTx1.Commit())

	rwTx2, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx2.Rollback()

	state1, _, err := rwTx2.GetLatest(
		kv.CommitmentDomain,
		commitmenttest.StateKey(),
		kv.GetLatestOptions{},
	)
	require.NoError(t, err)
	require.Greater(t, len(state1), 16)

	storedTx1, storedBlock1, trieState1 := decodeStoredState(t, state1)

	require.Equal(t, block1, storedBlock1)
	require.Equal(t, txNum1, storedTx1)

	domains2, err := execctx.NewSharedDomains(
		ctx,
		rwTx2,
		log.New(),
		execctx.WithParaTrieDB(db),
	)
	require.NoError(t, err)

	// Deliberately perform NO DomainPut/DomainDel calls here.

	root2, err := domains2.ComputeCommitment(
		ctx,
		rwTx2,
		true,
		block2,
		txNum2,
		"",
		nil,
	)
	require.NoError(t, err)
	require.NotEmpty(t, root2)
	require.Equal(t, root1, root2)

	require.NoError(t, domains2.Flush(ctx, rwTx2))
	domains2.Close()
	require.NoError(t, rwTx2.Commit())

	rwTx3, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx3.Rollback()

	state2, _, err := rwTx3.GetLatest(
		kv.CommitmentDomain,
		commitmenttest.StateKey(),
		kv.GetLatestOptions{},
	)
	require.NoError(t, err)
	require.Greater(t, len(state2), 16)

	storedTx2, storedBlock2, trieState2 := decodeStoredState(t, state2)

	require.Equal(t, block2, storedBlock2)
	require.Equal(t, txNum2, storedTx2)
	require.Equal(t, trieState1, trieState2)
}

func decodeStoredState(t *testing.T, state []byte) (txNum, blockNum uint64, payload []byte) {
	t.Helper()
	txNum, blockNum, root, err := commitmenttest.DecodeState(state)
	require.NoError(t, err)
	if statecfg.ExperimentalCommitmentV3 {
		return txNum, blockNum, root
	}
	return txNum, blockNum, bytes.Clone(state[16:])
}

func TestSeekCommitmentRejectsOtherPlaneState(t *testing.T) {
	for _, tc := range []struct {
		name    string
		key     []byte
		openV3  bool
		wantErr string
	}{
		{"v3 rejects legacy state", commitmentdb.KeyCommitmentState, true, "the datadir holds legacy commitment state, but the commitment v3 trie is selected: select the legacy commitment trie with --experimental.commitment-v3=false (erigon seg and the other tools: ERIGON_COMMITMENT_V3=false, or COMMITMENT_V3=false where it is set)"},
		{"legacy rejects v3 state", commitment.KeyCommitmentV3State, false, "the datadir holds commitment v3 state, but the legacy commitment trie is selected: select the commitment v3 trie with --experimental.commitment-v3 (erigon seg and the other tools: ERIGON_COMMITMENT_V3=true, or COMMITMENT_V3=true where it is set)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(false))
			ctx := t.Context()
			db := newTestDb(t, 16)
			rwTx, err := db.BeginTemporalRw(ctx)
			require.NoError(t, err)
			defer rwTx.Rollback()

			sd, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
			require.NoError(t, err)
			require.NoError(t, sd.DomainPut(kv.CommitmentDomain, rwTx, tc.key, make([]byte, 32), 1, nil))
			require.NoError(t, sd.Flush(ctx, rwTx))
			sd.Close()

			t.Cleanup(statecfg.SetCommitmentV3(tc.openV3))
			sd, err = execctx.NewSharedDomains(ctx, rwTx, log.New())
			require.ErrorContains(t, err, tc.wantErr)
			require.Nil(t, sd)
		})
	}
}

func TestTouchChangedKeysFromHistoryRestoresTheStoredRoot(t *testing.T) {
	for _, v3 := range []bool{false, true} {
		t.Run(fmt.Sprintf("v3=%t", v3), func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(v3))
			ctx := t.Context()
			db1 := newTestDb(t, 1)
			rw, err := db1.BeginTemporalRw(ctx)
			require.NoError(t, err)
			t.Cleanup(rw.Rollback)
			sd1, err := execctx.NewSharedDomains(ctx, rw, log.New())
			require.NoError(t, err)
			t.Cleanup(sd1.Close)
			for i, a := range []common.Address{common.HexToAddress("0x01"), common.HexToAddress("0x8000000000000000000000000000000000000002")} {
				acc := accounts.NewAccount()
				acc.Balance = *uint256.NewInt(uint64(i + 1))
				require.NoError(t, sd1.DomainPut(kv.AccountsDomain, rw, a[:], accounts.SerialiseV3(&acc), uint64(i+1), nil))
			}
			want, err := sd1.ComputeCommitment(ctx, rw, true, 1, 2, "", nil)
			require.NoError(t, err)
			require.NotEqual(t, empty.RootHash[:], want)
			require.NoError(t, sd1.Flush(ctx, rw))
			require.NoError(t, rw.Commit())

			ro, err := db1.BeginTemporalRo(ctx)
			require.NoError(t, err)
			t.Cleanup(ro.Rollback)
			ro2, err := newTestDb(t, 1).BeginTemporalRo(ctx)
			require.NoError(t, err)
			t.Cleanup(ro2.Rollback)
			sd2, err := execctx.NewSharedDomains(ctx, ro2, log.New())
			require.NoError(t, err)
			t.Cleanup(sd2.Close)
			sd2.GetCommitmentContext().SetStateReader(commitmentdb.NewLatestStateReader(ro, sd1, commitmentdb.LatestStateReaderOptions{}))
			n, _, err := sd2.TouchChangedKeysFromHistory(ro, 0, 3)
			require.NoError(t, err)
			require.Equal(t, 2, n)
			got, err := sd2.ComputeCommitment(ctx, ro2, false, 1, 2, "", nil)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

type countingStateReader struct {
	commitmentdb.StateReader
	reads map[string]int
}

func (r *countingStateReader) Read(d kv.Domain, plainKey []byte, stepSize uint64) ([]byte, kv.Step, error) {
	r.reads[string(plainKey)]++
	return r.StateReader.Read(d, plainKey, stepSize)
}

func TestTouchChangedKeysFromHistoryReadsEachKeyOnce(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))
	ctx := t.Context()
	rw, err := newTestDb(t, 1).BeginTemporalRw(ctx)
	require.NoError(t, err)
	t.Cleanup(rw.Rollback)
	sd1, err := execctx.NewSharedDomains(ctx, rw, log.New())
	require.NoError(t, err)
	t.Cleanup(sd1.Close)
	addr := common.HexToAddress("0x01")
	for txNum := uint64(1); txNum <= 3; txNum++ {
		acc := accounts.NewAccount()
		acc.Balance = *uint256.NewInt(txNum)
		require.NoError(t, sd1.DomainPut(kv.AccountsDomain, rw, addr[:], accounts.SerialiseV3(&acc), txNum, nil))
	}
	require.NoError(t, sd1.Flush(ctx, rw))

	sd2, err := execctx.NewSharedDomains(ctx, rw, log.New())
	require.NoError(t, err)
	t.Cleanup(sd2.Close)
	reader := &countingStateReader{StateReader: commitmentdb.NewLatestStateReader(rw, sd2, commitmentdb.LatestStateReaderOptions{}), reads: map[string]int{}}
	sd2.GetCommitmentContext().SetStateReader(reader)
	n, _, err := sd2.TouchChangedKeysFromHistory(rw, 0, 4)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Equal(t, map[string]int{string(addr[:]): 1}, reader.reads)
}

func TestUnwindRevertsCollectedTouches(t *testing.T) {
	below, above := common.HexToAddress("0x01"), common.HexToAddress("0x8000000000000000000000000000000000000002")
	location := common.HexToHash("0x03")
	slot := bytes.Join([][]byte{below[:], location[:]}, nil)
	balance := func(b uint64) []byte {
		acc := accounts.NewAccount()
		acc.Balance = *uint256.NewInt(b)
		return accounts.SerialiseV3(&acc)
	}
	for _, tc := range []struct{ v3, changeset bool }{{false, true}, {true, true}, {false, false}, {true, false}} {
		t.Run(fmt.Sprintf("v3=%t/changeset=%t", tc.v3, tc.changeset), func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			ctx := t.Context()
			open := func() (*execctx.SharedDomains, kv.TemporalRwTx) {
				rw, err := newTestDb(t, 1).BeginTemporalRw(ctx)
				require.NoError(t, err)
				t.Cleanup(rw.Rollback)
				sd, err := execctx.NewSharedDomains(ctx, rw, log.New())
				require.NoError(t, err)
				t.Cleanup(sd.Close)
				return sd, rw
			}
			writeBelow := func(sd *execctx.SharedDomains, rw kv.TemporalRwTx) {
				require.NoError(t, sd.DomainPut(kv.AccountsDomain, rw, below[:], balance(1), 1, nil))
				require.NoError(t, sd.DomainPut(kv.StorageDomain, rw, slot, []byte{5}, 1, nil))
			}

			post, postRw := open()
			writeBelow(post, postRw)
			want, err := post.ComputeCommitment(ctx, postRw, false, 1, 1, "", nil)
			require.NoError(t, err)

			sd, rw := open()
			writeBelow(sd, rw)
			unwound := &changeset.StateChangeSet{}
			sd.SetChangesetAccumulator(unwound)
			require.NoError(t, sd.DomainPut(kv.AccountsDomain, rw, below[:], balance(3), 2, nil))
			require.NoError(t, sd.DomainPut(kv.StorageDomain, rw, slot, []byte{7}, 2, nil))
			require.NoError(t, sd.DomainPut(kv.AccountsDomain, rw, above[:], balance(2), 2, nil))
			var diffs [kv.DomainLen][]kv.DomainEntryDiff
			for d := range unwound.Diffs {
				diffs[d] = unwound.Diffs[d].GetDiffSet()
			}
			if tc.changeset {
				sd.Unwind(2, &diffs)
			} else {
				sd.Unwind(2, nil)
			}

			got, err := sd.ComputeCommitment(ctx, rw, false, 1, 1, "", nil)
			require.NoError(t, err)
			require.Equal(t, want, got, "the fold after an unwind sees the post-unwind state")
		})
	}
}

func TestPickTrieVariant(t *testing.T) {
	for _, tc := range []struct {
		v3   bool
		want commitment.TrieVariant
	}{
		{false, commitment.VariantParallelHexPatricia},
		{true, commitment.VariantCommitmentV3},
	} {
		t.Run(fmt.Sprintf("v3=%t", tc.v3), func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			require.Equal(t, tc.want, execctx.PickTrieVariant())
		})
	}
}

func TestSharedDomain_MergeUnwindKeepsDeeperTarget(t *testing.T) {
	t.Parallel()

	stepSize := uint64(10)
	db := newTestDb(t, stepSize)
	ctx := t.Context()
	require := require.New(t)

	const lastBlock = uint64(14)
	const deepTarget = uint64(4)
	const shallowTarget = uint64(9)

	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(err)
	defer rwTx.Rollback()
	for bn := uint64(0); bn <= lastBlock; bn++ {
		require.NoError(rawdbv3.TxNums.Append(rwTx, bn, bn))
	}
	doms, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(err)
	addr := make([]byte, length.Addr)
	var perBlockDiffs [lastBlock + 1]*changeset.StateChangeSet
	for bn := uint64(0); bn <= lastBlock; bn++ {
		cs := &changeset.StateChangeSet{}
		doms.SetChangesetAccumulator(cs)
		acc := accounts.Account{Nonce: bn, Balance: *uint256.NewInt(bn * 1000)}
		pv, _, err := doms.GetLatest(kv.AccountsDomain, rwTx, addr)
		require.NoError(err)
		require.NoError(doms.DomainPut(kv.AccountsDomain, rwTx, addr, accounts.SerialiseV3(&acc), bn, pv))
		perBlockDiffs[bn] = cs
		doms.SetChangesetAccumulator(nil)
	}
	require.NoError(doms.Flush(ctx, rwTx))
	doms.Close()
	require.NoError(rwTx.Commit())

	mergeRange := func(from, to uint64) *[kv.DomainLen][]kv.DomainEntryDiff {
		var merged [kv.DomainLen][]kv.DomainEntryDiff
		for bn := int64(to); bn >= int64(from); bn-- {
			for idx, d := range perBlockDiffs[bn].Diffs {
				keys := d.GetDiffSet()
				if merged[idx] == nil {
					merged[idx] = keys
				} else {
					merged[idx] = changeset.MergeDiffSets(merged[idx], keys)
				}
			}
		}
		return &merged
	}

	mergeAndCheck := func(target1, target2 uint64) {
		rwTx, err := db.BeginTemporalRw(ctx)
		require.NoError(err)
		defer rwTx.Rollback()

		sd1, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
		require.NoError(err)
		sd1.Unwind(target1+1, mergeRange(target1+1, lastBlock))
		sd1.SetTxNum(target1)

		sd2, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
		require.NoError(err)
		sd2.Unwind(target2+1, mergeRange(target2+1, lastBlock))
		sd2.SetTxNum(target2)

		require.NoError(sd1.Merge(ctx, shallowTarget, sd2, shallowTarget))
		require.NoError(sd1.Flush(ctx, rwTx))
		sd1.Close()

		latest, _, err := rwTx.GetLatest(kv.AccountsDomain, addr, kv.GetLatestOptions{})
		require.NoError(err)
		var latestAcc accounts.Account
		require.NoError(accounts.DeserialiseV3(&latestAcc, latest))
		require.Equal(deepTarget, latestAcc.Nonce)

		for ts := deepTarget + 1; ts <= lastBlock; ts++ {
			v, ok, err := rwTx.GetAsOf(kv.AccountsDomain, addr, ts)
			require.NoError(err)
			require.True(ok)
			var acc accounts.Account
			require.NoError(accounts.DeserialiseV3(&acc, v))
			require.Equalf(deepTarget, acc.Nonce, "GetAsOf(ts=%d) must not see history of unwound blocks", ts)
		}

		it, err := rwTx.IndexRange(kv.AccountsHistoryIdx, addr, int(deepTarget+1), -1, order.Asc, kv.Unlim)
		require.NoError(err)
		txNums, err := stream.ToArrayU64(it)
		require.NoError(err)
		require.Empty(txNums)
	}

	mergeAndCheck(deepTarget, shallowTarget)
	mergeAndCheck(shallowTarget, deepTarget)
}

func newSharedDomainsBatch(t *testing.T) (kv.TemporalRwTx, *execctx.SharedDomains) {
	t.Helper()
	db := newTestDb(t, 4)
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)
	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	t.Cleanup(sd.Close)
	return tx, sd
}

func TestSharedDomain_HistoryOwnsEqualPrev(t *testing.T) {
	for _, domain := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain} {
		for _, source := range []string{"caller", "transaction"} {
			t.Run(domain.String()+"/"+source, func(t *testing.T) {
				tx, sd := newSharedDomainsBatch(t)
				key := flushGoldenAddress(0x91)
				if domain == kv.StorageDomain {
					key = flushGoldenStorageKey(key, 1)
				}
				mem := sd.GetMemBatch()
				require.NoError(t, mem.DomainPut(domain, string(key), []byte("first"), 1, nil))
				prev := []byte("first")
				if source == "transaction" {
					require.NoError(t, mem.Flush(t.Context(), tx))
					var err error
					prev, _, err = tx.GetLatest(domain, key, kv.GetLatestOptions{})
					require.NoError(t, err)
				}
				owned, _, ok := mem.GetLatest(domain, key)
				require.True(t, ok)
				require.Equal(t, owned, prev)
				require.NotSame(t, &owned[0], &prev[0])
				require.NoError(t, mem.DomainPut(domain, string(key), []byte("second"), 2, prev))
				copy(prev, "xxxxx")
				require.Equal(t, "first", string(owned))
				require.NoError(t, mem.Flush(t.Context(), tx))
				got, ok, err := tx.HistorySeek(domain, key, 2)
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, []byte("first"), got)

				cursor, err := tx.CursorDupSort(statecfg.Schema.GetDomainCfg(domain).Hist.ValuesTable)
				require.NoError(t, err)
				defer cursor.Close()
				txNum := binary.BigEndian.AppendUint64(nil, 2)
				row, err := cursor.SeekBothRange(key, txNum)
				require.NoError(t, err)
				require.Equal(t, append(txNum, "first"...), row)
			})
		}
	}
}

func TestSharedDomain_MergePreservesParentHistory(t *testing.T) {
	for _, last := range []uint64{2, 3} {
		t.Run(fmt.Sprintf("receiverThrough%d", last), func(t *testing.T) {
			tx, sd := newSharedDomainsBatch(t)
			key := flushGoldenAddress(0x91)
			mem := sd.GetMemBatch()
			for i := uint64(1); i <= last; i++ {
				require.NoError(t, mem.DomainPut(kv.AccountsDomain, string(key), []byte{byte(i)}, i, []byte{byte(i - 1)}))
			}
			child := newChildDomains(t, tx, sd)
			flushGoldenPut(t, child, tx, kv.AccountsDomain, key, flushGoldenAccount(9), 2)
			require.NoError(t, mem.Merge(child.GetMemBatch()))
			require.NoError(t, mem.Flush(t.Context(), tx))
			var got []string
			cursor, err := tx.Cursor(kv.TblAccountHistoryVals)
			require.NoError(t, err)
			defer cursor.Close()
			for k, v, err := cursor.First(); k != nil; k, v, err = cursor.Next() {
				require.NoError(t, err)
				got = append(got, fmt.Sprintf("%x", v))
			}
			want := []string{"000000000000000100", "000000000000000201", fmt.Sprintf("0000000000000002%02x", last)}
			if last == 3 {
				want = append(want, "000000000000000302")
			}
			if fmt.Sprint(want) != fmt.Sprint(got) {
				t.Errorf("parent history rows: want %v, got %v", want, got)
			}
			n, err := tx.Count(kv.TblAccountHistoryKeys)
			require.NoError(t, err)
			if n != last {
				t.Errorf("parent history-key rows: want %d, got %d", last, n)
			}
			valueCursor, err := tx.Cursor(kv.TblAccountVals)
			require.NoError(t, err)
			defer valueCursor.Close()
			valueKey, value, err := valueCursor.First()
			require.NoError(t, err)
			require.Equal(t, append(bytes.Repeat([]byte{0xff}, 8), key...), valueKey)
			wantValue := flushGoldenAccount(9)
			if !bytes.Equal(wantValue, value) {
				t.Errorf("parent value row: want %x, got %x", wantValue, value)
			}
			valueKey, value, err = valueCursor.Next()
			require.NoError(t, err)
			require.Nil(t, valueKey)
			require.Nil(t, value)
			if last == 3 {
				value, ok, err := tx.GetAsOf(kv.AccountsDomain, key, 3)
				require.NoError(t, err)
				require.True(t, ok)
				if !bytes.Equal(value, []byte{2}) {
					t.Errorf("GetAsOf at txNum 3: want 02, got %x", value)
				}
			}
		})
	}
}

func TestMergeOverlapAdoptsChildValues(t *testing.T) {
	tx, receiver := newSharedDomainsBatch(t)
	keyA := flushGoldenAddress(0x91)
	keyB := flushGoldenAddress(0x92)
	mem := receiver.GetMemBatch()
	require.NoError(t, mem.DomainPut(kv.AccountsDomain, string(keyA), []byte{0x11}, 1, nil))
	require.NoError(t, mem.DomainPut(kv.AccountsDomain, string(keyA), []byte{0x14}, 5, []byte{0x11}))
	require.NoError(t, mem.DomainPut(kv.AccountsDomain, string(keyB), []byte{0x21}, 1, nil))
	require.NoError(t, mem.DomainDel(kv.AccountsDomain, string(keyB), 5, []byte{0x21}))
	child := newChildDomains(t, tx, receiver)
	flushGoldenPut(t, child, tx, kv.AccountsDomain, keyA, flushGoldenAccount(0x15), 5)
	flushGoldenPut(t, child, tx, kv.AccountsDomain, keyB, flushGoldenAccount(0x25), 5)
	require.NoError(t, mem.Merge(child.GetMemBatch()))
	require.NoError(t, mem.Flush(t.Context(), tx))

	rows := func(table string) []string {
		cursor, err := tx.Cursor(table)
		require.NoError(t, err)
		defer cursor.Close()
		var rows []string
		for key, value, err := cursor.First(); key != nil; key, value, err = cursor.Next() {
			require.NoError(t, err)
			rows = append(rows, fmt.Sprintf("%x:%x", key, value))
		}
		return rows
	}
	stepKey := func(step uint64, key []byte) []byte {
		return append(binary.BigEndian.AppendUint64(nil, ^step), key...)
	}
	historyValue := func(txNum uint64, value []byte) []byte {
		return append(binary.BigEndian.AppendUint64(nil, txNum), value...)
	}
	row := func(key, value []byte) string { return fmt.Sprintf("%x:%x", key, value) }
	require.Equal(t, []string{
		row(stepKey(1, keyA), flushGoldenAccount(0x15)),
		row(stepKey(1, keyB), flushGoldenAccount(0x25)),
		row(stepKey(0, keyA), []byte{0x11}),
		row(stepKey(0, keyB), []byte{0x21}),
	}, rows(kv.TblAccountVals))
	require.Equal(t, []string{
		row(keyA, historyValue(1, nil)),
		row(keyA, historyValue(5, []byte{0x11})),
		row(keyA, historyValue(5, []byte{0x14})),
		row(keyB, historyValue(1, nil)),
		row(keyB, historyValue(5, nil)),
		row(keyB, historyValue(5, []byte{0x21})),
	}, rows(kv.TblAccountHistoryVals))
}

func TestSharedDomain_UnwindEarlierCommittedBatch(t *testing.T) {
	for _, domain := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain, kv.CommitmentDomain} {
		t.Run(domain.String(), func(t *testing.T) {
			db := newTestDb(t, 4)
			tx, err := db.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer func() { tx.Rollback() }()
			domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
			require.NoError(t, err)
			key := flushGoldenAddress(0x91)
			if domain == kv.StorageDomain {
				key = flushGoldenStorageKey(key, 1)
			} else if domain == kv.CommitmentDomain {
				key = []byte{0xa0, 0x01}
			}
			want := flushGoldenAccount(0x10)
			flushGoldenPut(t, domains, tx, domain, key, want, 1)
			older := executeGoldenBlock(t, domains, tx, "unwind-committed", 2, func() {
				flushGoldenPut(t, domains, tx, domain, key, flushGoldenAccount(0x20), 2)
			})
			require.NoError(t, domains.Flush(t.Context(), tx))
			require.NoError(t, tx.Commit())
			domains.Close()

			tx, err = db.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			domains, err = execctx.NewSharedDomains(t.Context(), tx, log.New())
			require.NoError(t, err)
			defer domains.Close()
			newer := executeGoldenBlock(t, domains, tx, "unwind-committed", 3, func() {
				flushGoldenPut(t, domains, tx, domain, key, flushGoldenAccount(0x30), 3)
			})
			var diffs [kv.DomainLen][]kv.DomainEntryDiff
			for d := range diffs {
				diffs[d] = changeset.MergeDiffSets(newer.Diffs[d].GetDiffSet(), older.Diffs[d].GetDiffSet())
			}
			domains.Unwind(2, &diffs)
			require.NoError(t, domains.Flush(t.Context(), tx))
			require.NoError(t, tx.Commit())
			roTx, err := db.BeginTemporalRo(t.Context())
			require.NoError(t, err)
			defer roTx.Rollback()
			got, _, err := roTx.GetLatest(domain, key, kv.GetLatestOptions{})
			require.NoError(t, err)
			if !bytes.Equal(want, got) {
				t.Fatalf("committed GetLatest after unwind: want %x, got %x", want, got)
			}
		})
	}
}

func TestSharedDomain_DomainPutOwnedKeepsTheValue(t *testing.T) {
	t.Parallel()

	db := newTestDb(t, 100)
	ctx := t.Context()
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer domains.Close()

	ownedAddr, copiedAddr := common.HexToAddress("0x01"), common.HexToAddress("0x02")
	owned, copied := []byte{0x60, 0x00}, []byte{0x60, 0x01}
	require.NoError(t, domains.DomainPutOwned(kv.CodeDomain, rwTx, ownedAddr[:], owned, 1, nil))
	require.NoError(t, domains.DomainPut(kv.CodeDomain, rwTx, copiedAddr[:], copied, 1, nil))

	got, _, err := domains.GetLatest(kv.CodeDomain, rwTx, ownedAddr[:])
	require.NoError(t, err)
	require.Same(t, &owned[0], &got[0])
	got, _, err = domains.GetLatest(kv.CodeDomain, rwTx, copiedAddr[:])
	require.NoError(t, err)
	require.Equal(t, copied, got)
	require.NotSame(t, &copied[0], &got[0])
}

// DomainDel of an account removes its storage and code; DeleteAccountNoCascade removes only the account.
func TestSharedDomain_DeleteAccountNoCascadeKeepsStorageAndCode(t *testing.T) {
	addr := common.HexToAddress("0x0000000000000000000000000000000000000004")
	slot := common.Hash{31: 1}
	storageKey := composite(addr[:], slot[:])
	acc := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(1000)}
	for _, tc := range []struct {
		name string
		del  func(sd *execctx.SharedDomains, tx kv.TemporalTx) error
		kept bool
	}{
		{"DomainDel", func(sd *execctx.SharedDomains, tx kv.TemporalTx) error {
			return sd.DomainDel(kv.AccountsDomain, tx, addr[:], 2, nil)
		}, false},
		{"DeleteAccountNoCascade", func(sd *execctx.SharedDomains, tx kv.TemporalTx) error {
			return sd.DeleteAccountNoCascade(tx, addr[:], 2, nil)
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDb(t, 100)
			rwTx, err := db.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer rwTx.Rollback()
			domains, err := execctx.NewSharedDomains(t.Context(), rwTx, log.New())
			require.NoError(t, err)
			defer domains.Close()

			require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, addr[:], accounts.SerialiseV3(&acc), 1, nil))
			require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, storageKey, []byte{1}, 1, nil))
			require.NoError(t, domains.DomainPut(kv.CodeDomain, rwTx, addr[:], []byte{0x60, 0x00}, 1, nil))
			require.NoError(t, tc.del(domains, rwTx))

			for _, d := range []struct {
				domain kv.Domain
				key    []byte
			}{{kv.AccountsDomain, addr[:]}, {kv.StorageDomain, storageKey}, {kv.CodeDomain, addr[:]}} {
				v, _, err := domains.GetLatest(d.domain, rwTx, d.key)
				require.NoError(t, err)
				require.Equal(t, tc.kept && d.domain != kv.AccountsDomain, len(v) > 0, "%s", d.domain)
			}
		})
	}
}

func TestSharedDomain_UnwindSameTxAfterFlush(t *testing.T) {
	for _, domain := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain, kv.CommitmentDomain} {
		t.Run(domain.String(), func(t *testing.T) {
			db := newTestDb(t, 1)
			tx, err := db.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
			require.NoError(t, err)
			defer domains.Close()
			key := flushGoldenAddress(0x91)
			if domain == kv.StorageDomain {
				key = flushGoldenStorageKey(key, 1)
			} else if domain == kv.CommitmentDomain {
				key = []byte{0xa0, 0x01}
			}
			want := flushGoldenAccount(0x10)
			flushGoldenPut(t, domains, tx, domain, key, want, 1)
			change := executeGoldenBlock(t, domains, tx, "unwind-same-tx", 2, func() {
				flushGoldenPut(t, domains, tx, domain, key, flushGoldenAccount(0x20), 2)
			})
			require.NoError(t, domains.Flush(t.Context(), tx))
			flushGoldenPut(t, domains, tx, domain, key, flushGoldenAccount(0x30), 2)
			var diffs [kv.DomainLen][]kv.DomainEntryDiff
			diffs[domain] = change.Diffs[domain].GetDiffSet()
			domains.Unwind(2, &diffs)
			require.NoError(t, domains.Flush(t.Context(), tx))
			require.NoError(t, tx.Commit())
			roTx, err := db.BeginTemporalRo(t.Context())
			require.NoError(t, err)
			defer roTx.Rollback()
			got, _, err := roTx.GetLatest(domain, key, kv.GetLatestOptions{})
			require.NoError(t, err)
			if !bytes.Equal(want, got) {
				t.Fatalf("committed GetLatest after same-tx unwind: want %x, got %x", want, got)
			}
		})
	}
}

func newChildDomains(t *testing.T, tx kv.TemporalRwTx, parent *execctx.SharedDomains) *execctx.SharedDomains {
	t.Helper()
	child, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	t.Cleanup(child.Close)
	child.SetParent(parent)
	return child
}

func TestMergeUnwoundChild(t *testing.T) {
	address := flushGoldenAddress(0x91)
	before, dropped, replacement := flushGoldenAccount(1), flushGoldenAccount(2), flushGoldenAccount(3)
	for domain, key := range map[kv.Domain][]byte{
		kv.AccountsDomain:   address,
		kv.StorageDomain:    flushGoldenStorageKey(address, 1),
		kv.CodeDomain:       address,
		kv.CommitmentDomain: {0xa0, 0x01},
	} {
		for _, mode := range []string{"buffered", "flushed", "handed off", "unwound", "flushed child", "both flushed"} {
			t.Run(domain.String()+"/"+mode, func(t *testing.T) {
				tx, parent := newSharedDomainsBatch(t)
				if mode == "unwound" {
					parent.Unwind(1, &[kv.DomainLen][]kv.DomainEntryDiff{})
				}
				untouched := bytes.Clone(key)
				untouched[len(key)-1]++
				created := bytes.Clone(untouched)
				created[len(key)-1]++
				for _, k := range [][]byte{key, untouched} {
					flushGoldenPut(t, parent, tx, domain, k, before, 1)
				}
				change := executeGoldenBlock(t, parent, tx, "old fork", 2, func() {
					for _, k := range [][]byte{key, untouched, created} {
						flushGoldenPut(t, parent, tx, domain, k, dropped, 2)
					}
				})
				switch mode {
				case "flushed", "both flushed":
					require.NoError(t, parent.Flush(t.Context(), tx))
				case "handed off":
					out := make(chan kv.BufferedWrites, 2)
					parent.SetBufferedOut(out, out, 0)
					parent.HandOffBuffered()
					parent.HandOffCommitment()
					require.Len(t, out, 2)
					for range 2 {
						require.NoError(t, (<-out).Flush(t.Context(), tx))
					}
				}
				child := newChildDomains(t, tx, parent)
				var diffs [kv.DomainLen][]kv.DomainEntryDiff
				diffs[domain] = change.Diffs[domain].GetDiffSet()
				child.Unwind(2, &diffs)
				flushGoldenPut(t, child, tx, domain, key, replacement, 3)
				if mode == "flushed child" || mode == "both flushed" {
					require.NoError(t, child.Flush(t.Context(), tx))
				}
				if mode == "flushed child" {
					require.ErrorContains(t, parent.Merge(t.Context(), 2, child, 3), "flushed unwind")
					got, _, err := parent.GetLatest(domain, tx, key)
					require.NoError(t, err)
					require.Equal(t, dropped, got)
					got, _, err = child.GetLatest(domain, tx, key)
					require.NoError(t, err)
					require.Equal(t, replacement, got)
					got, _, err = tx.GetLatest(domain, key, kv.GetLatestOptions{})
					require.NoError(t, err)
					require.Equal(t, replacement, got)
					return
				}
				require.NoError(t, parent.Merge(t.Context(), 2, child, 3))
				for _, k := range [][]byte{key, untouched} {
					got, ok, err := parent.GetAsOf(domain, k, 3)
					require.NoError(t, err)
					require.True(t, ok)
					if !bytes.Equal(got, before) {
						t.Errorf("GetAsOf(%x, 3) = %x, want %x", k, got, before)
					}
				}
				got, _, err := parent.GetLatest(domain, tx, created)
				require.NoError(t, err)
				require.Empty(t, got)
				got, _, err = parent.GetLatest(domain, tx, untouched)
				require.NoError(t, err)
				require.Equal(t, before, got)
				require.NoError(t, parent.Flush(t.Context(), tx))
				got, _, err = tx.GetLatest(domain, created, kv.GetLatestOptions{})
				require.NoError(t, err)
				require.Empty(t, got)
				for k, want := range map[string][]byte{string(key): replacement, string(untouched): before} {
					got, _, err := tx.GetLatest(domain, []byte(k), kv.GetLatestOptions{})
					require.NoError(t, err)
					require.Equal(t, want, got)
				}
				require.NoError(t, parent.Flush(t.Context(), tx))
				got, _, err = tx.GetLatest(domain, key, kv.GetLatestOptions{})
				require.NoError(t, err)
				require.Equal(t, replacement, got)
			})
		}
	}
}

func TestSharedDomain_ConsecutiveUnwinds(t *testing.T) {
	tx, seed := newSharedDomainsBatch(t)
	k, j := flushGoldenAddress(1), flushGoldenAddress(2)
	before, after := flushGoldenAccount(1), flushGoldenAccount(2)
	for _, key := range [][]byte{k, j} {
		flushGoldenPut(t, seed, tx, kv.AccountsDomain, key, before, 70)
	}
	write := func(sd *execctx.SharedDomains, key []byte, n uint64) *[kv.DomainLen][]kv.DomainEntryDiff {
		cs := executeGoldenBlock(t, sd, tx, "old", n, func() {
			flushGoldenPut(t, sd, tx, kv.AccountsDomain, key, after, n)
		})
		return &[kv.DomainLen][]kv.DomainEntryDiff{kv.AccountsDomain: cs.Diffs[kv.AccountsDomain].GetDiffSet()}
	}
	oldJ, oldK := write(seed, j, 90), write(seed, k, 120)
	require.NoError(t, seed.Flush(t.Context(), tx))
	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	sd.Unwind(100, oldK)
	sd.Unwind(80, oldJ)
	for _, key := range [][]byte{k, j} {
		got, _, err := sd.GetLatest(kv.AccountsDomain, tx, key)
		require.NoError(t, err)
		assert.Equal(t, before, got)
	}
	require.NoError(t, sd.IndexAdd(kv.TracesToIdx, k, 110))
	for range 2 {
		require.NoError(t, sd.Flush(t.Context(), tx))
		it, err := tx.IndexRange(kv.TracesToIdx, k, 0, -1, order.Asc, -1)
		require.NoError(t, err)
		got, err := stream.ToArrayU64(it)
		require.NoError(t, err)
		assert.Equal(t, []uint64{110}, got)
	}
}

func TestMergeChildWithConsecutiveUnwinds(t *testing.T) {
	tx, parent := newSharedDomainsBatch(t)
	k, j := flushGoldenAddress(1), flushGoldenAddress(2)
	change := executeGoldenBlock(t, parent, tx, "old", 120, func() {
		flushGoldenPut(t, parent, tx, kv.AccountsDomain, k, flushGoldenAccount(1), 120)
	})
	child := newChildDomains(t, tx, parent)
	child.Unwind(100, &[kv.DomainLen][]kv.DomainEntryDiff{kv.AccountsDomain: change.Diffs[kv.AccountsDomain].GetDiffSet()})
	change = executeGoldenBlock(t, child, tx, "new", 150, func() {
		flushGoldenPut(t, child, tx, kv.AccountsDomain, j, flushGoldenAccount(2), 150)
	})
	child.Unwind(140, &[kv.DomainLen][]kv.DomainEntryDiff{kv.AccountsDomain: change.Diffs[kv.AccountsDomain].GetDiffSet()})
	require.NoError(t, parent.Merge(t.Context(), 120, child, 140))
	for _, key := range [][]byte{k, j} {
		got, _, err := parent.GetLatest(kv.AccountsDomain, tx, key)
		require.NoError(t, err)
		assert.Empty(t, got)
	}
	require.NoError(t, parent.Flush(t.Context(), tx))
	for _, key := range [][]byte{k, j} {
		got, _, err := tx.GetLatest(kv.AccountsDomain, key, kv.GetLatestOptions{})
		require.NoError(t, err)
		assert.Empty(t, got)
	}
}

func TestMergeUnwindsAroundIndexWrites(t *testing.T) {
	tx, parent := newSharedDomainsBatch(t)
	key := flushGoldenAddress(1)
	parent.Unwind(2, &[kv.DomainLen][]kv.DomainEntryDiff{})
	require.NoError(t, parent.IndexAdd(kv.TracesToIdx, key, 3))
	require.NoError(t, parent.IndexAdd(kv.TracesToIdx, key, 5))
	child := newChildDomains(t, tx, parent)
	child.Unwind(5, &[kv.DomainLen][]kv.DomainEntryDiff{})
	require.NoError(t, parent.Merge(t.Context(), 4, child, 5))
	require.NoError(t, parent.Flush(t.Context(), tx))
	it, err := tx.IndexRange(kv.TracesToIdx, key, 0, -1, order.Asc, -1)
	require.NoError(t, err)
	got, err := stream.ToArrayU64(it)
	require.NoError(t, err)
	require.Equal(t, []uint64{3}, got)
}

func TestBatchProjectsOnlyNewRows(t *testing.T) {
	for _, mode := range []string{"flush", "hand off"} {
		t.Run(mode, func(t *testing.T) {
			tx, sd := newSharedDomainsBatch(t)
			first, second := flushGoldenAddress(1), flushGoldenAddress(2)
			flushGoldenPut(t, sd, tx, kv.AccountsDomain, first, flushGoldenAccount(1), 1)
			if mode == "flush" {
				require.NoError(t, sd.Flush(t.Context(), tx))
			} else {
				out := make(chan kv.BufferedWrites, 1)
				sd.SetBufferedOut(out, nil, 0)
				sd.HandOffBuffered()
				require.Len(t, out, 1)
				require.NoError(t, (<-out).Flush(t.Context(), tx))
			}
			putAndUnwind(t, sd, tx, kv.AccountsDomain, second, flushGoldenAccount(2), nil, 2)
			flushGoldenPut(t, sd, tx, kv.AccountsDomain, second, flushGoldenAccount(3), 3)

			delta, _ := newSharedDomainsBatch(t)
			require.NoError(t, sd.Flush(t.Context(), delta))
			for _, table := range []string{kv.TblAccountVals, kv.TblAccountHistoryVals, kv.TblAccountHistoryKeys} {
				n, err := delta.Count(table)
				require.NoError(t, err)
				require.Equal(t, uint64(1), n, table)
			}
			got, _, err := delta.GetLatest(kv.AccountsDomain, second, kv.GetLatestOptions{})
			require.NoError(t, err)
			require.Equal(t, flushGoldenAccount(3), got)
		})
	}
}

func TestBatchProjectionErrors(t *testing.T) {
	for _, mode := range []string{"unwind", "hand off", "hand off commitment"} {
		t.Run(mode, func(t *testing.T) {
			tx, sd := newSharedDomainsBatch(t)
			domain := kv.AccountsDomain
			if mode == "hand off commitment" {
				domain = kv.CommitmentDomain
			}
			key := string(make([]byte, etl.MaxKeyLen+1))
			require.NoError(t, sd.GetMemBatch().DomainPut(domain, key, []byte{1}, 1, nil))
			if mode == "unwind" {
				sd.Unwind(1, nil)
				require.ErrorContains(t, sd.Flush(t.Context(), tx), "bytes exceeds")
				return
			}
			out := make(chan kv.BufferedWrites, 1)
			sd.SetBufferedOut(out, out, 0)
			if domain == kv.CommitmentDomain {
				sd.HandOffCommitment()
			} else {
				sd.HandOffBuffered()
			}
			require.Len(t, out, 1)
			require.ErrorContains(t, (<-out).Flush(t.Context(), tx), "bytes exceeds")
		})
	}
}

func TestSharedDomain_MergeFlushedChild(t *testing.T) {
	tx, sd := newSharedDomainsBatch(t)
	child := newChildDomains(t, tx, sd)
	key := flushGoldenAddress(0x91)
	require.NoError(t, child.GetMemBatch().DomainPut(kv.AccountsDomain, string(key), []byte{2}, 2, nil))
	require.NoError(t, child.GetMemBatch().Flush(t.Context(), tx))
	if err := sd.GetMemBatch().Merge(child.GetMemBatch()); err != nil {
		t.Fatalf("merge of flushed child: want nil, got %v", err)
	}
	require.NoError(t, sd.GetMemBatch().Flush(t.Context(), tx))
}

func TestSharedDomain_MergeRejectsDiscardedWrites(t *testing.T) {
	address := flushGoldenAddress(0x91)
	storageKey := flushGoldenStorageKey(address, 1)
	for _, tc := range []struct {
		name     string
		domain   kv.Domain
		receiver bool
	}{
		{"child/accounts", kv.AccountsDomain, false},
		{"child/storage", kv.StorageDomain, false},
		{"child/code", kv.CodeDomain, false},
		{"child/commitment", kv.CommitmentDomain, false},
		{"child/rcache", kv.RCacheDomain, false},
		{"receiver/accounts", kv.AccountsDomain, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.domain == kv.RCacheDomain {
				saved := statecfg.Schema.RCacheDomain
				statecfg.EnableHistoricalRCache()
				t.Cleanup(func() { statecfg.Schema.RCacheDomain = saved })
			}
			tx, sd := newSharedDomainsBatch(t)
			child := newChildDomains(t, tx, sd)
			mem := sd.GetMemBatch()
			key := address
			if tc.domain == kv.StorageDomain {
				key = storageKey
			}
			switch {
			case tc.receiver:
				require.NoError(t, child.GetMemBatch().DomainPut(tc.domain, string(key), []byte{2}, 2, nil))
				sd.DiscardWrites(tc.domain)
			case tc.domain == kv.RCacheDomain:
				child.DiscardWrites(tc.domain)
			default:
				require.NoError(t, mem.DomainPut(tc.domain, string(key), []byte{1}, 1, nil))
				require.NoError(t, child.GetMemBatch().DomainPut(tc.domain, string(key), []byte{2}, 2, []byte{1}))
				child.DiscardWrites(tc.domain)
			}
			err := mem.Merge(child.GetMemBatch())
			require.EqualError(t, err, fmt.Sprintf("can't merge batches with discarded writes in %s", tc.domain))
			if tc.receiver || tc.domain == kv.RCacheDomain {
				return
			}
			value, _, ok := mem.GetLatest(tc.domain, key)
			require.True(t, ok)
			require.Equal(t, []byte{1}, value)
			require.NoError(t, mem.Flush(t.Context(), tx))
			n, err := tx.Count(statecfg.Schema.GetDomainCfg(tc.domain).ValuesTable)
			require.NoError(t, err)
			require.Equal(t, uint64(1), n)
			value, _, err = tx.GetLatest(tc.domain, key, kv.GetLatestOptions{})
			require.NoError(t, err)
			require.Equal(t, []byte{1}, value)
		})
	}

	t.Run("child/accounts_and_storage", func(t *testing.T) {
		tx, sd := newSharedDomainsBatch(t)
		mem := sd.GetMemBatch()
		require.NoError(t, mem.DomainPut(kv.AccountsDomain, string(address), []byte{1}, 1, nil))
		require.NoError(t, mem.DomainPut(kv.StorageDomain, string(storageKey), []byte{1}, 1, nil))
		child := newChildDomains(t, tx, sd)
		flushGoldenPut(t, child, tx, kv.AccountsDomain, address, flushGoldenAccount(2), 2)
		flushGoldenPut(t, child, tx, kv.StorageDomain, storageKey, []byte{2}, 2)
		child.DiscardWrites(kv.AccountsDomain)
		child.DiscardWrites(kv.StorageDomain)
		require.EqualError(t, mem.Merge(child.GetMemBatch()), "can't merge batches with discarded writes in accounts")
		value, _, ok := mem.GetLatest(kv.AccountsDomain, address)
		require.True(t, ok)
		require.Equal(t, []byte{1}, value)
		value, _, ok = mem.GetLatest(kv.StorageDomain, storageKey)
		require.True(t, ok)
		require.Equal(t, []byte{1}, value)
		require.NoError(t, mem.Flush(t.Context(), tx))
		for _, table := range []string{kv.TblAccountHistoryVals, kv.TblAccountHistoryKeys, kv.TblStorageHistoryVals, kv.TblStorageVals} {
			n, err := tx.Count(table)
			require.NoError(t, err)
			require.Equal(t, uint64(1), n, table)
		}
	})
}

func TestSharedDomain_MergeNestedChild(t *testing.T) {
	tx, sd := newSharedDomainsBatch(t)
	child := newChildDomains(t, tx, sd)
	grandchild := newChildDomains(t, tx, child)
	greatgrandchild := newChildDomains(t, tx, grandchild)
	key := flushGoldenAddress(0x91)
	require.NoError(t, child.GetMemBatch().DomainPut(kv.AccountsDomain, string(key), []byte{1}, 1, nil))
	require.NoError(t, grandchild.GetMemBatch().DomainPut(kv.AccountsDomain, string(key), []byte{2}, 2, []byte{1}))
	require.NoError(t, greatgrandchild.GetMemBatch().DomainPut(kv.AccountsDomain, string(key), []byte{3}, 2, []byte{2}))
	require.NoError(t, grandchild.GetMemBatch().Merge(greatgrandchild.GetMemBatch()))
	require.NoError(t, child.GetMemBatch().Merge(grandchild.GetMemBatch()))
	if err := sd.GetMemBatch().Merge(child.GetMemBatch()); err != nil {
		t.Fatalf("merge of previously merged child: want nil, got %v", err)
	}
	require.NoError(t, sd.GetMemBatch().Flush(t.Context(), tx))

	var historyRows []string
	cursor, err := tx.Cursor(kv.TblAccountHistoryVals)
	require.NoError(t, err)
	defer cursor.Close()
	for keyRow, value, err := cursor.First(); keyRow != nil; keyRow, value, err = cursor.Next() {
		require.NoError(t, err)
		historyRows = append(historyRows, fmt.Sprintf("%x:%x", keyRow, value))
	}
	require.Equal(t, []string{
		fmt.Sprintf("%x:%x", key, binary.BigEndian.AppendUint64(nil, 1)),
		fmt.Sprintf("%x:%x", key, append(binary.BigEndian.AppendUint64(nil, 2), 1)),
		fmt.Sprintf("%x:%x", key, append(binary.BigEndian.AppendUint64(nil, 2), 2)),
	}, historyRows)
	value, _, err := tx.GetLatest(kv.AccountsDomain, key, kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Equal(t, []byte{3}, value)
}

func TestMergeLargeValueOverlapKeepsReceiverPrev(t *testing.T) {
	tx, sd := newSharedDomainsBatch(t)
	key := flushGoldenAddress(0x92)
	mem := sd.GetMemBatch()
	require.NoError(t, mem.DomainPut(kv.CodeDomain, string(key), []byte{'A'}, 1, nil))
	require.NoError(t, mem.DomainPut(kv.CodeDomain, string(key), []byte{'B'}, 2, []byte{'A'}))
	child := newChildDomains(t, tx, sd)
	require.NoError(t, child.GetMemBatch().DomainPut(kv.CodeDomain, string(key), []byte{'C'}, 2, []byte{'B'}))
	require.NoError(t, mem.Merge(child.GetMemBatch()))
	require.NoError(t, mem.Flush(t.Context(), tx))

	var historyRows []string
	cursor, err := tx.Cursor(kv.TblCodeHistoryVals)
	require.NoError(t, err)
	defer cursor.Close()
	for historyKey, historyValue, err := cursor.First(); historyKey != nil; historyKey, historyValue, err = cursor.Next() {
		require.NoError(t, err)
		historyRows = append(historyRows, fmt.Sprintf("%x:%x", historyKey, historyValue))
	}
	require.Equal(t, []string{
		fmt.Sprintf("%x:%x", append(bytes.Clone(key), binary.BigEndian.AppendUint64(nil, 1)...), []byte(nil)),
		fmt.Sprintf("%x:%x", append(bytes.Clone(key), binary.BigEndian.AppendUint64(nil, 2)...), []byte{'A'}),
	}, historyRows)
	value, ok, err := tx.GetAsOf(kv.CodeDomain, key, 2)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []byte{'A'}, value)
}

func TestFlushReadersRaceWithMarkFlushed(t *testing.T) {
	tx, domains := newSharedDomainsBatch(t)
	mem := domains.GetMemBatch()
	accounts := make([][]byte, 400)
	storage := make([][]byte, 400)
	for i := range accounts {
		accounts[i] = flushGoldenAddress(byte(i))
		storage[i] = flushGoldenStorageKey(accounts[i], 1)
		require.NoError(t, mem.DomainPut(kv.AccountsDomain, string(accounts[i]), []byte{1}, 1, nil))
		require.NoError(t, mem.DomainPut(kv.StorageDomain, string(storage[i]), []byte{1}, 1, nil))
	}

	done := make(chan struct{})
	var readers sync.WaitGroup
	read := func(domain kv.Domain, keys [][]byte) {
		defer readers.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			for _, key := range keys {
				mem.GetLatest(domain, key)
				if _, _, err := mem.GetAsOf(domain, key, 2); err != nil {
					panic(err)
				}
			}
		}
	}
	readers.Add(2)
	go read(kv.AccountsDomain, accounts)
	go read(kv.StorageDomain, storage)
	require.NoError(t, mem.Flush(t.Context(), tx))
	close(done)
	readers.Wait()
}

// With storage wiped in memory, DomainDelPrefix hides the account's stored slots without deleting each one.
func TestSharedDomain_InMemStorageWipes(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))
	addr := common.HexToAddress("0x0000000000000000000000000000000000000005")
	other := common.HexToAddress("0x0000000000000000000000000000000000000006")
	slot := func(b byte) []byte { h := common.Hash{31: b}; return h[:] }
	stored, writtenBefore, writtenAfter := composite(addr[:], slot(1)), composite(addr[:], slot(2)), composite(addr[:], slot(3))
	otherSlot := composite(other[:], slot(1))

	db := newTestDb(t, 100)
	rwTx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()
	base, err := execctx.NewSharedDomains(t.Context(), rwTx, log.New())
	require.NoError(t, err)
	require.NoError(t, base.DomainPut(kv.StorageDomain, rwTx, stored, []byte{1}, 1, nil))
	require.NoError(t, base.DomainPut(kv.StorageDomain, rwTx, otherSlot, []byte{1}, 1, nil))
	require.NoError(t, base.Flush(t.Context(), rwTx))
	base.Close()

	domains, err := execctx.NewSharedDomains(t.Context(), rwTx, log.New())
	require.NoError(t, err)
	defer domains.Close()
	require.NoError(t, domains.EnableInMemStorageWipes())
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, writtenBefore, []byte{2}, 2, nil))
	require.NoError(t, domains.DomainDelPrefix(kv.StorageDomain, rwTx, addr[:], 3))
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, writtenAfter, []byte{3}, 4, nil))
	_, _, inMem := domains.GetMemBatch().GetLatest(kv.StorageDomain, stored)
	require.False(t, inMem, "the wipe wrote a delete for a stored slot")
	require.NoError(t, domains.EnableInMemStorageWipes())

	for _, tc := range []struct {
		key  []byte
		want []byte
	}{{stored, nil}, {writtenBefore, nil}, {writtenAfter, []byte{3}}, {otherSlot, []byte{1}}} {
		v, _, err := domains.GetLatest(kv.StorageDomain, rwTx, tc.key)
		require.NoError(t, err)
		require.Equal(t, len(tc.want) > 0, len(v) > 0, "%x", tc.key)
		if len(tc.want) > 0 {
			require.Equal(t, tc.want, v, "%x", tc.key)
		}
	}
	var left [][]byte
	require.NoError(t, domains.IteratePrefix(kv.StorageDomain, addr[:], rwTx, func(k, _ []byte) (bool, error) {
		left = append(left, bytes.Clone(k))
		return true, nil
	}))
	require.Equal(t, [][]byte{writtenAfter}, left)
	require.Error(t, domains.IteratePrefix(kv.StorageDomain, addr[:length.Addr-1], rwTx, func(k, _ []byte) (bool, error) { return true, nil }))
	require.Error(t, domains.Flush(t.Context(), rwTx))

	target, err := execctx.NewSharedDomains(t.Context(), rwTx, log.New())
	require.NoError(t, err)
	defer target.Close()
	require.Error(t, target.Merge(t.Context(), 0, domains, 4))
	require.Error(t, domains.Merge(t.Context(), 4, target, 4))

	require.Panics(t, func() { domains.Unwind(4, nil) })

	unwound, err := execctx.NewSharedDomains(t.Context(), rwTx, log.New())
	require.NoError(t, err)
	defer unwound.Close()
	unwound.Unwind(1, nil)
	require.Error(t, unwound.EnableInMemStorageWipes())

	unwiped, err := execctx.NewSharedDomains(t.Context(), rwTx, log.New())
	require.NoError(t, err)
	defer unwiped.Close()
	require.NoError(t, unwiped.EnableInMemStorageWipes())
	require.Error(t, unwiped.Merge(t.Context(), 0, unwound, 4))
}

type storageBranchReads struct {
	commitmentdb.StateReader
	prefix []byte
	reads  *int
}

func (r storageBranchReads) Read(d kv.Domain, plainKey []byte, stepSize uint64) ([]byte, kv.Step, error) {
	if d == kv.CommitmentDomain && bytes.HasPrefix(plainKey, r.prefix) {
		*r.reads++
	}
	return r.StateReader.Read(d, plainKey, stepSize)
}

func (r storageBranchReads) Clone(tx kv.TemporalTx) commitmentdb.StateReader {
	return storageBranchReads{r.StateReader.Clone(tx), r.prefix, r.reads}
}

func (r storageBranchReads) CloneForWorker(ctx context.Context, tx kv.TemporalTx) commitmentdb.StateReader {
	return storageBranchReads{r.StateReader.CloneForWorker(ctx, tx), r.prefix, r.reads}
}

func wipeTestDomains(t *testing.T) (kv.TemporalRwTx, func() *execctx.SharedDomains) {
	t.Helper()
	db := newTestDb(t, 100)
	rwTx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	t.Cleanup(rwTx.Rollback)
	for bn := uint64(0); bn <= 5; bn++ {
		require.NoError(t, rawdbv3.TxNums.Append(rwTx, bn, bn))
	}
	return rwTx, func() *execctx.SharedDomains {
		domains, err := execctx.NewSharedDomains(t.Context(), rwTx, log.New())
		require.NoError(t, err)
		t.Cleanup(domains.Close)
		return domains
	}
}

func setupStoredAccount(t *testing.T, rwTx kv.TemporalRwTx, newDomains func() *execctx.SharedDomains, slots []common.Hash) (common.Address, []byte) {
	t.Helper()
	addr := common.HexToAddress("0x0000000000000000000000000000000000000005")
	acc := accounts.SerialiseV3(&accounts.Account{Nonce: 1, Balance: *uint256.NewInt(100)})
	base := newDomains()
	require.NoError(t, base.DomainPut(kv.AccountsDomain, rwTx, addr[:], acc, 1, nil))
	for _, slot := range slots {
		require.NoError(t, base.DomainPut(kv.StorageDomain, rwTx, composite(addr[:], slot[:]), []byte{1}, 1, nil))
	}
	_, err := base.ComputeCommitment(t.Context(), rwTx, true, 1, 1, "", nil)
	require.NoError(t, err)
	require.NoError(t, base.Flush(t.Context(), rwTx))
	base.Close()
	return addr, acc
}

func countStorageBranchReads(domains *execctx.SharedDomains, rwTx kv.TemporalRwTx, addr common.Address) *int {
	reads := new(int)
	domains.GetCommitmentContext().SetStateReader(storageBranchReads{
		StateReader: commitmentdb.NewLatestStateReader(rwTx, domains, commitmentdb.LatestStateReaderOptions{}),
		prefix:      v3.StorageNodeKey(crypto.Keccak256Hash(addr[:]), nil, nil)[:1+length.Hash],
		reads:       reads,
	})
	return reads
}

func TestSharedDomain_InMemStorageWipesRejectDeferredCommitment(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))
	rwTx, newDomains := wipeTestDomains(t)
	t.Run("deferred first", func(t *testing.T) {
		addr, _ := setupStoredAccount(t, rwTx, newDomains, []common.Hash{{31: 1}})
		domains := newDomains()
		domains.SetDeferCommitmentUpdates(true)
		require.NoError(t, domains.EnableInMemStorageWipes())
		slot := common.Hash{31: 1}
		require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, composite(addr[:], slot[:]), []byte{2}, 2, nil))
		_, err := domains.ComputeCommitment(t.Context(), rwTx, false, 2, 2, "", nil)
		require.NoError(t, err)
		require.Error(t, domains.DomainDelPrefix(kv.StorageDomain, rwTx, addr[:], 3))
		require.False(t, domains.StorageWiped(composite(addr[:], slot[:])))
	})
	t.Run("deferred after enable", func(t *testing.T) {
		addr, _ := setupStoredAccount(t, rwTx, newDomains, []common.Hash{{31: 1}})
		domains := newDomains()
		require.NoError(t, domains.EnableInMemStorageWipes())
		domains.SetDeferCommitmentUpdates(true)
		slot := common.Hash{31: 1}
		require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, composite(addr[:], slot[:]), []byte{2}, 2, nil))
		_, err := domains.ComputeCommitment(t.Context(), rwTx, false, 2, 2, "", nil)
		require.NoError(t, err)
		require.Error(t, domains.DomainDelPrefix(kv.StorageDomain, rwTx, addr[:], 3))
		require.False(t, domains.StorageWiped(composite(addr[:], slot[:])))
	})
	t.Run("pending update after deferral off", func(t *testing.T) {
		addr, _ := setupStoredAccount(t, rwTx, newDomains, []common.Hash{{31: 1}})
		domains := newDomains()
		domains.SetDeferCommitmentUpdates(true)
		slot := common.Hash{31: 1}
		require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, composite(addr[:], slot[:]), []byte{2}, 2, nil))
		_, err := domains.ComputeCommitment(t.Context(), rwTx, false, 2, 2, "", nil)
		require.NoError(t, err)
		require.True(t, domains.GetCommitmentContext().HasPendingUpdate())
		domains.SetDeferCommitmentUpdates(false)
		require.Error(t, domains.EnableInMemStorageWipes())
	})
}

func storageRoot(t *testing.T, addr common.Address, acc []byte, slots map[common.Hash][]byte) []byte {
	t.Helper()
	rwTx, newDomains := wipeTestDomains(t)
	domains := newDomains()
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, addr[:], acc, 1, nil))
	for slot, v := range slots {
		require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, composite(addr[:], slot[:]), v, 1, nil))
	}
	root, err := domains.ComputeCommitment(t.Context(), rwTx, true, 1, 1, "", nil)
	require.NoError(t, err)
	return root
}

func TestSharedDomain_InMemStorageWipeReadsNoStoredBranches(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))

	rwTx, newDomains := wipeTestDomains(t)
	slots := make([]common.Hash, 1000)
	for i := range slots {
		slots[i] = common.Hash{30: byte(i >> 8), 31: byte(i)}
	}
	addr, acc := setupStoredAccount(t, rwTx, newDomains, slots)

	domains := newDomains()
	require.NoError(t, domains.EnableInMemStorageWipes())
	reads := countStorageBranchReads(domains, rwTx, addr)
	require.NoError(t, domains.DomainDelPrefix(kv.StorageDomain, rwTx, addr[:], 2))
	root, err := domains.ComputeCommitment(t.Context(), rwTx, false, 2, 2, "", nil)
	require.NoError(t, err)
	require.LessOrEqual(t, *reads, 1, "storage branch records read for a wiped account")
	require.Equal(t, storageRoot(t, addr, acc, nil), root)
}

func TestSharedDomain_InMemStorageWipeOfAPartlyStoredTrie(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))

	rwTx, newDomains := wipeTestDomains(t)
	slots := []common.Hash{{31: 1}, {31: 6}, {31: 8}}
	addr, acc := setupStoredAccount(t, rwTx, newDomains, slots)

	domains := newDomains()
	require.NoError(t, domains.EnableInMemStorageWipes())
	one, two := slots[0], common.Hash{31: 2}
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, composite(addr[:], one[:]), []byte{2}, 2, nil))
	_, err := domains.ComputeCommitment(t.Context(), rwTx, false, 2, 2, "", nil)
	require.NoError(t, err)

	reads := countStorageBranchReads(domains, rwTx, addr)
	require.NoError(t, domains.DomainDelPrefix(kv.StorageDomain, rwTx, addr[:], 3))
	root, err := domains.ComputeCommitment(t.Context(), rwTx, false, 3, 3, "", nil)
	require.NoError(t, err)
	require.LessOrEqual(t, *reads, 1, "storage branch records read for a wiped account")
	require.Equal(t, storageRoot(t, addr, acc, nil), root, "after the wipe")

	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, composite(addr[:], two[:]), []byte{7}, 4, nil))
	root, err = domains.ComputeCommitment(t.Context(), rwTx, false, 4, 4, "", nil)
	require.NoError(t, err)
	require.Equal(t, storageRoot(t, addr, acc, map[common.Hash][]byte{two: {7}}), root, "a write after the wipe")

	three := common.Hash{31: 3}
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, composite(addr[:], three[:]), []byte{9}, 5, nil))
	root, err = domains.ComputeCommitment(t.Context(), rwTx, false, 5, 5, "", nil)
	require.NoError(t, err)
	require.Equal(t, storageRoot(t, addr, acc, map[common.Hash][]byte{two: {7}, three: {9}}), root, "a second write after the wipe")
}
