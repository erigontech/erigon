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
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/commitment/v2/branchcache"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func encAccount(nonce uint64) []byte {
	a := accounts.Account{Nonce: nonce, Balance: *uint256.NewInt(nonce * 1000)}
	return accounts.SerialiseV3(&a)
}

// twoStepRows commits two versions of one account key so MDBX holds rows at
// step 0 (txNum 5, v1) and step 1 (txNum 20, v2), and returns a delete-only
// unwind diff for the step-1 row — the legacy-changeset shape that makes the
// mem overlay publish a per-key maxStep bound while MDBX still holds the
// dying row.
func twoStepRows(t *testing.T, db kv.TemporalRwDB, sc *cache.StateCache) (key, v1, v2 []byte, diffs [kv.DomainLen][]kv.DomainEntryDiff) {
	t.Helper()
	ctx := t.Context()
	key = make([]byte, 20)
	key[0] = 0xaa
	v1, v2 = encAccount(1), encAccount(2)

	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	sd, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	sd.BindStateCache(sc)

	sd.SetTxNum(5)
	require.NoError(t, sd.DomainPut(kv.AccountsDomain, rwTx, key, v1, 5, nil))
	sd.SetTxNum(20)
	require.NoError(t, sd.DomainPut(kv.AccountsDomain, rwTx, key, v2, 20, v1))
	require.NoError(t, sd.Commit(ctx, rwTx))

	stepBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(stepBytes, ^uint64(1))
	diffs[kv.AccountsDomain] = []kv.DomainEntryDiff{{Key: string(key) + string(stepBytes), Value: nil}}
	return key, v1, v2, diffs
}

func newSmallStateCache() *cache.StateCache {
	b := 1 * datasize.MB
	return cache.NewStateCache(b, b, b, b)
}

func frontierAt(end uint64) cache.Frontier {
	return cache.FrontierFunc(func(kv.Domain) (uint64, bool) { return end, true })
}

func frontierAtStateVersion(t *testing.T, tx kv.Tx, frontier cache.Frontier) cache.Frontier {
	t.Helper()
	stateVersion, err := rawdb.GetStateVersion(tx)
	require.NoError(t, err)
	return cache.FrontierWithStateVersion(frontier, stateVersion)
}

// seed fills from a view through txNum without moving the applied frontier.
func seed(t *testing.T, sc *cache.StateCache, tx kv.Tx, domain kv.Domain, k, v []byte, txNum uint64) {
	t.Helper()
	end := txNum + 1
	sc.View(frontierAtStateVersion(t, tx, frontierAt(end))).Fill(domain, k, v, txNum)
}

type visibleEndCountingDebugTx struct {
	kv.TemporalDebugTx
	calls uint64
	last  uint64
}

func (tx *visibleEndCountingDebugTx) DomainVisibleEnd(domain kv.Domain) (uint64, bool) {
	tx.calls++
	end, ok := tx.TemporalDebugTx.DomainVisibleEnd(domain)
	tx.last = end
	return end, ok
}

type visibleEndCountingRwTx struct {
	kv.TemporalRwTx
	debug *visibleEndCountingDebugTx
}

func (tx *visibleEndCountingRwTx) Debug() kv.TemporalDebugTx {
	return tx.debug
}

type failStateVersionOnceRwTx struct {
	kv.TemporalRwTx
	stateVersionReads int
}

func (tx *failStateVersionOnceRwTx) ReadSequence(table string) (uint64, error) {
	if table == string(kv.PlainStateVersion) {
		tx.stateVersionReads++
		if tx.stateVersionReads == 1 {
			return 0, errors.New("temporary state-version read failure")
		}
	}
	return tx.TemporalRwTx.ReadSequence(table)
}

type stateVersionCountingTx struct {
	kv.TemporalTx
	stateVersionReads int
}

func (tx *stateVersionCountingTx) ReadSequence(table string) (uint64, error) {
	if table == string(kv.PlainStateVersion) {
		tx.stateVersionReads++
	}
	return tx.TemporalTx.ReadSequence(table)
}

func TestNewSharedDomains_StateVersionReadErrorFailsConstruction(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	db := newTestDb(t, 16)
	baseTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer baseTx.Rollback()
	tx := &failStateVersionOnceRwTx{TemporalRwTx: baseTx}

	domains, err := execctx.NewSharedDomains(ctx, tx, log.New())
	if domains != nil {
		defer domains.Close()
	}
	require.ErrorContains(t, err, "read base state version")
	require.Nil(t, domains)
	require.Equal(t, 1, tx.stateVersionReads)
}

func TestStaleGetterResolvesCacheStateVersionOnce(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	db := newTestDb(t, 16)

	seedTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer seedTx.Rollback()
	seedDomains, err := execctx.NewSharedDomains(ctx, seedTx, log.New())
	require.NoError(t, err)
	require.NoError(t, seedDomains.Commit(ctx, seedTx))
	seedDomains.Close()

	staleTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer staleTx.Rollback()

	advanceTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer advanceTx.Rollback()
	advanceDomains, err := execctx.NewSharedDomains(ctx, advanceTx, log.New())
	require.NoError(t, err)
	require.NoError(t, advanceDomains.Commit(ctx, advanceTx))
	advanceDomains.Close()

	currentTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer currentTx.Rollback()
	currentDomains, err := execctx.NewSharedDomains(ctx, currentTx, log.New())
	require.NoError(t, err)
	defer currentDomains.Close()
	stateCache := newSmallStateCache()
	t.Cleanup(stateCache.Close)
	currentDomains.BindStateCache(stateCache)

	countingTx := &stateVersionCountingTx{TemporalTx: staleTx}
	getter := currentDomains.AsStateGetter(countingTx, execctxapi.StateGetterOptions{})
	require.Equal(t, 1, countingTx.stateVersionReads, "getter construction resolves its transaction version")

	for i := byte(1); i <= 3; i++ {
		missing := make([]byte, 20)
		missing[0] = i
		value, _, err := getter.GetLatest(kv.AccountsDomain, missing, kv.GetLatestOptions{})
		require.NoError(t, err)
		require.Empty(t, value)
	}

	require.Equal(t, 1, countingTx.stateVersionReads,
		"a transaction older than the cache cannot become eligible, so misses must not retry its binding")
}

func TestStateCache_MergedUnwindPublishesInvalidation(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	parent, err := execctx.NewSharedDomains(ctx, tx, log.New())
	require.NoError(t, err)
	defer parent.Close()
	stateCache := newSmallStateCache()
	t.Cleanup(stateCache.Close)
	parent.BindStateCache(stateCache)

	key := make([]byte, 20)
	key[0] = 0x01
	seed(t, stateCache, tx, kv.AccountsDomain, key, encAccount(1), 12)
	_, ok := stateCache.View(nil).Get(kv.AccountsDomain, key)
	require.True(t, ok)
	var parentDiffs [kv.DomainLen][]kv.DomainEntryDiff
	parent.Unwind(15, &parentDiffs)
	_, ok = stateCache.View(nil).Get(kv.AccountsDomain, key)
	require.True(t, ok, "an entry below the parent's unwind boundary must remain live")

	child, err := execctx.NewSharedDomains(ctx, tx, log.New())
	require.NoError(t, err)
	var childDiffs [kv.DomainLen][]kv.DomainEntryDiff
	child.Unwind(10, &childDiffs)
	require.NoError(t, parent.Merge(ctx, 0, child, 0))
	_, ok = stateCache.View(nil).Get(kv.AccountsDomain, key)
	require.False(t, ok, "the merged unwind must invalidate the cache before the parent serves reads")

	seed(t, stateCache, tx, kv.AccountsDomain, key, encAccount(1), 12)
	_, ok = stateCache.View(nil).Get(kv.AccountsDomain, key)
	require.True(t, ok, "a fill admitted after staging exercises commit-time invalidation")
	require.NoError(t, parent.Commit(ctx, tx))

	_, ok = stateCache.View(nil).Get(kv.AccountsDomain, key)
	require.False(t, ok, "the merged unwind must invalidate entries from the discarded range")
}

func TestReadFill_CurrentStepIsVisibleToSnapshotGetter(t *testing.T) {
	t.Parallel()

	db := newTestDb(t, 16)
	stateCache := newSmallStateCache()
	t.Cleanup(stateCache.Close)
	addr := make([]byte, 20)
	addr[0] = 1
	storageKey := make([]byte, 52)
	copy(storageKey, addr)
	code := []byte{0x60, 0x01}
	account := accounts.SerialiseV3(&accounts.Account{
		Nonce: 1, CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(code)),
	})
	cases := []struct {
		name       string
		domain     kv.Domain
		key, value []byte
		overlay    bool
	}{
		{"account", kv.AccountsDomain, addr, account, false},
		{"storage", kv.StorageDomain, storageKey, []byte{1}, false},
		{"code", kv.CodeDomain, addr, code, false},
		{"owning overlay/account", kv.AccountsDomain, addr, account, true},
		{"owning overlay/storage", kv.StorageDomain, storageKey, []byte{1}, true},
		{"owning overlay/code", kv.CodeDomain, addr, code, true},
	}
	rwTx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()
	written, err := execctx.NewSharedDomains(t.Context(), rwTx, log.New())
	require.NoError(t, err)
	defer written.Close()
	written.BindStateCache(stateCache)
	written.SetTxNum(10)
	for _, tc := range cases {
		if tc.overlay {
			continue
		}
		require.NoError(t, written.DomainPut(tc.domain, rwTx, tc.key, tc.value, 10, nil))
	}
	require.NoError(t, written.Commit(t.Context(), rwTx))

	roTx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer roTx.Rollback()
	domains, err := execctx.NewSharedDomains(t.Context(), roTx, log.New())
	require.NoError(t, err)
	defer domains.Close()
	domains.BindStateCache(stateCache)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stateCache.Applier().Clear()
			tx := &countingLatestTx{TemporalTx: roTx}
			var readTx kv.TemporalTx = tx
			if tc.overlay {
				require.NoError(t, domains.InitBlockOverlay(tx))
				readTx = domains.BlockOverlay()
			}
			reader := domains.AsStateGetter(readTx, execctxapi.StateGetterOptions{})
			if tc.domain == kv.CodeDomain {
				_, _, err = reader.GetCode(tc.key, 10)
			} else {
				_, _, err = reader.GetLatest(tc.domain, tc.key, kv.GetLatestOptions{})
			}
			require.NoError(t, err)
			reads := tx.reads
			getter := domains.AsSnapshotGetter(tx)
			for range 2 {
				got, _, err := getter.GetLatest(tc.domain, tc.key, kv.GetLatestOptions{})
				require.NoError(t, err)
				require.Equal(t, tc.value, got)
			}
			require.Equal(t, reads, tx.reads, "an SD read-fill must be visible to a getter on the same snapshot")

			end, ok := roTx.Debug().DomainVisibleEnd(tc.domain)
			require.True(t, ok)
			stateCache.Applier().Unwind(end)
			_, hit := stateCache.View(nil).Get(tc.domain, tc.key)
			require.True(t, hit, "an unwind after the snapshot must preserve the fill")
			stateCache.Applier().Unwind(end - 1)
			_, hit = stateCache.View(nil).Get(tc.domain, tc.key)
			require.False(t, hit, "an unwind into the snapshot must invalidate the fill")
		})
	}
}

func TestReadFill_WritableKeepsStepEndStamp(t *testing.T) {
	t.Parallel()

	const stepSize = uint64(16)
	db := newTestDb(t, stepSize)
	stateCache := newSmallStateCache()
	t.Cleanup(stateCache.Close)
	key, _, value, _ := twoStepRows(t, db, stateCache)
	stateCache.Applier().Clear()

	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer domains.Close()
	domains.BindStateCache(stateCache)

	got, step, err := domains.AsGetter(tx).GetLatest(kv.AccountsDomain, key, kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Equal(t, value, got)
	end, ok := tx.Debug().DomainVisibleEnd(kv.AccountsDomain)
	require.True(t, ok)
	require.Less(t, end-1, step.LastTxNum(stepSize), "the fixture must distinguish the visible end from the step end")
	cached, stamp, hit := stateCache.View(nil).GetWithTxNum(kv.AccountsDomain, key)
	require.True(t, hit)
	require.Equal(t, value, cached)
	require.Equal(t, step.LastTxNum(stepSize), stamp, "a writable read must keep the conservative step-end stamp")
}

func TestReadFill_MemoizesWritableVisibleEndUntilFlush(t *testing.T) {
	t.Parallel()

	const stepSize = uint64(16)
	ctx := t.Context()
	db := newTestDb(t, stepSize)

	baseTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer baseTx.Rollback()
	debug := &visibleEndCountingDebugTx{TemporalDebugTx: baseTx.Debug()}
	rwTx := &visibleEndCountingRwTx{TemporalRwTx: baseTx, debug: debug}
	domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer domains.Close()
	stateCache := newSmallStateCache()
	t.Cleanup(stateCache.Close)
	domains.BindStateCache(stateCache)

	for i := byte(2); i <= 3; i++ {
		missing := make([]byte, 20)
		missing[0] = i
		value, _, err := domains.GetLatest(kv.AccountsDomain, rwTx, missing)
		require.NoError(t, err)
		require.Empty(t, value)
	}
	require.Equal(t, uint64(1), debug.calls)
	initialEnd := debug.last

	written := make([]byte, 20)
	written[0] = 4
	domains.SetTxNum(20)
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, written, encAccount(2), 20, nil))
	require.NoError(t, domains.Flush(ctx, rwTx))

	missing := make([]byte, 20)
	missing[0] = 5
	value, _, err := domains.GetLatest(kv.AccountsDomain, rwTx, missing)
	require.NoError(t, err)
	require.Empty(t, value)
	require.Equal(t, uint64(2), debug.calls)
	require.Greater(t, debug.last, initialEnd)
}

// During an in-flight unwind the mem overlay bounds reads of an affected key
// by maxStep while MDBX still holds the not-yet-deleted dying row inside that
// bound. A cache hit legitimately below the unwind floor then diverges from
// the maxStep-bounded DB read, and the ASSERT_STATE_CACHE comparison must not
// blame the cache for it.
func TestAssertStateCache_NoFalsePanicDuringInFlightUnwind(t *testing.T) {
	// Mutates dbg.AssertStateCache — must not run in parallel with tests that
	// read it on the SD read path.

	const stepSize = uint64(16)
	ctx := t.Context()
	db := newTestDb(t, stepSize)
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)
	key, v1, _, diffs := twoStepRows(t, db, sc)

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()

	sd, err := execctx.NewSharedDomains(ctx, roTx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	sd.BindStateCache(sc)

	sd.Unwind(10, &diffs) // in-flight: mem publishes maxStep=1; MDBX still holds the step-1 row
	// A live cache entry below the unwind floor: the restored (correct) value,
	// as a post-unwind fill would insert it.
	seed(t, sc, roTx, kv.AccountsDomain, key, v1, 9)

	old := dbg.AssertStateCache
	dbg.AssertStateCache = true
	t.Cleanup(func() { dbg.AssertStateCache = old })

	var v []byte
	require.NotPanics(t, func() {
		v, _, err = sd.GetLatest(kv.AccountsDomain, roTx, key)
	}, "assert must not fire on a legitimately-bounded cache hit during an in-flight unwind")
	require.NoError(t, err)
	require.Equal(t, v1, v, "the cache serves the restored value")
}

// Same invariant with the unwound key bound at step 0 — a young chain's whole
// state lives there. A step-0 bound must not read as "no bound": the assert
// must stay silenced while MDBX still holds the dying step-0 row, and the
// cache serves the correct negative (the key was created inside the unwound
// range, so the delete-shape diff restores nothing).
func TestAssertStateCache_NoFalsePanicDuringInFlightUnwindStepZero(t *testing.T) {
	// Mutates dbg.AssertStateCache — must not run in parallel with tests that
	// read it on the SD read path.

	const stepSize = uint64(16)
	ctx := t.Context()
	db := newTestDb(t, stepSize)
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)

	key := make([]byte, 20)
	key[0] = 0xbb
	v1 := encAccount(1)

	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	sd, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	sd.SetTxNum(5)
	require.NoError(t, sd.DomainPut(kv.AccountsDomain, rwTx, key, v1, 5, nil))
	require.NoError(t, sd.Commit(ctx, rwTx))

	stepBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(stepBytes, collateAll)
	var diffs [kv.DomainLen][]kv.DomainEntryDiff
	diffs[kv.AccountsDomain] = []kv.DomainEntryDiff{{Key: string(key) + string(stepBytes), Value: nil}}

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	sd2, err := execctx.NewSharedDomains(ctx, roTx, log.New())
	require.NoError(t, err)
	defer sd2.Close()
	sd2.BindStateCache(sc)

	sd2.Unwind(3, &diffs)
	seed(t, sc, roTx, kv.AccountsDomain, key, nil, 2)

	old := dbg.AssertStateCache
	dbg.AssertStateCache = true
	t.Cleanup(func() { dbg.AssertStateCache = old })

	var v []byte
	require.NotPanics(t, func() {
		v, _, err = sd2.GetLatest(kv.AccountsDomain, roTx, key)
	}, "assert must not fire when the in-flight unwind bound is at step 0")
	require.NoError(t, err)
	require.Empty(t, v, "the cache serves the correct negative")
}

// The read-fill after a fall-through read must not replace a live cache
// entry: it never carries newer information than a post-commit apply, and during an
// in-flight unwind the bounded DB read can even return the not-yet-deleted
// dying row.
func TestReadFill_DoesNotClobberLiveEntry(t *testing.T) {
	t.Parallel()

	const stepSize = uint64(16)
	ctx := t.Context()
	db := newTestDb(t, stepSize)
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)
	key, _, v2, diffs := twoStepRows(t, db, sc)

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()

	sd, err := execctx.NewSharedDomains(ctx, roTx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	sd.BindStateCache(sc)

	sd.Unwind(10, &diffs)
	// A live (current-epoch) entry above the read bound: the maxStep gate turns
	// the hit into a miss, so the read falls through to the bounded DB read.
	v3 := encAccount(3)
	seed(t, sc, roTx, kv.AccountsDomain, key, v3, 40)

	v, _, err := sd.GetLatest(kv.AccountsDomain, roTx, key)
	require.NoError(t, err)
	require.Equal(t, v2, v, "fall-through read serves the maxStep-bounded DB row")

	got, ok := sc.View(nil).Get(kv.AccountsDomain, key)
	require.True(t, ok)
	require.Equal(t, v3, got, "read-fill must not clobber the live entry")
}

func TestReadFill_SkipsInFlightUnwindRow(t *testing.T) {
	t.Parallel()

	const stepSize = uint64(16)
	ctx := t.Context()
	db := newTestDb(t, stepSize)
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)
	key, _, v2, diffs := twoStepRows(t, db, sc)

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()

	sd, err := execctx.NewSharedDomains(ctx, roTx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	sd.BindStateCache(sc)
	sd.Unwind(10, &diffs)

	tx := &latestOptionsCaptureTx{TemporalTx: roTx}
	for name, getter := range map[string]kv.TemporalGetter{
		"shared":   sd.AsGetter(tx),
		"snapshot": sd.AsSnapshotGetter(tx),
	} {
		t.Run(name, func(t *testing.T) {
			tx.opts = kv.GetLatestOptions{}
			got, _, err := getter.GetLatest(kv.AccountsDomain, key, kv.GetLatestOptions{})
			require.NoError(t, err)
			require.Equal(t, v2, got)
			require.Equal(t, kv.Step(1), tx.opts.MaxStep(), "the staged bound must reach the backing transaction")

			_, ok := sc.View(nil).Get(kv.AccountsDomain, key)
			require.False(t, ok, "a bounded in-flight unwind read must not populate the shared cache")
		})
	}
}

func TestGetLatest_RejectsParentMemHitAboveStagedUnwindBound(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(16)
	ctx := t.Context()
	db := newTestDb(t, stepSize)
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	parent, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer parent.Close()
	child, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer child.Close()
	child.SetParent(parent)

	addr := make([]byte, 20)
	addr[0] = 0xc1
	deadForkAccount := encAccount(1)
	require.NoError(t, parent.DomainPut(kv.AccountsDomain, rwTx, addr, deadForkAccount, 40, nil)) // step 2

	stepBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(stepBytes, ^uint64(1))
	var diffs [kv.DomainLen][]kv.DomainEntryDiff
	diffs[kv.AccountsDomain] = []kv.DomainEntryDiff{{Key: string(addr) + string(stepBytes), Value: nil}}
	child.Unwind(10, &diffs)

	got, _, err := child.GetLatest(kv.AccountsDomain, rwTx, addr)
	require.NoError(t, err)
	require.Empty(t, got, "a parent value above the child's unwind bound belongs to the discarded fork")
}

func TestGetCode_RejectsParentAccountAboveStagedUnwindBound(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(16)
	ctx := t.Context()
	db := newTestDb(t, stepSize)
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	parent, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer parent.Close()
	child, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer child.Close()
	child.SetParent(parent)

	addr := make([]byte, 20)
	addr[0] = 0xc2
	deadForkCode := []byte{0x60, 0x01, 0x60, 0x00, 0x55}
	codeHash := crypto.Keccak256Hash(deadForkCode)
	deadForkAccount := accounts.SerialiseV3(&accounts.Account{
		Nonce:    1,
		CodeHash: accounts.InternCodeHash(codeHash),
	})
	require.NoError(t, parent.DomainPut(kv.AccountsDomain, rwTx, addr, deadForkAccount, 40, nil)) // step 2

	stateCache := newSmallStateCache()
	t.Cleanup(stateCache.Close)
	child.BindStateCache(stateCache)
	cachedAddr := common.Address{0xc3}
	seed(t, stateCache, rwTx, kv.CodeDomain, cachedAddr[:], deadForkCode, 5)

	stepBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(stepBytes, ^uint64(1))
	var diffs [kv.DomainLen][]kv.DomainEntryDiff
	diffs[kv.AccountsDomain] = []kv.DomainEntryDiff{{Key: string(addr) + string(stepBytes), Value: nil}}
	child.Unwind(10, &diffs)

	cachedCode, cached := stateCache.View(nil).GetCodeByHash(codeHash[:])
	require.True(t, cached)
	require.Equal(t, deadForkCode, cachedCode)

	got, ok, err := child.GetCode(rwTx, addr, 40)
	require.NoError(t, err)
	require.False(t, ok, "an above-bound parent account must not resolve dead-fork code")
	require.Empty(t, got)
}

func TestCodeHashFill_SkipsInFlightUnwindRow(t *testing.T) {
	t.Parallel()

	const stepSize = uint64(16)
	ctx := t.Context()
	db := newTestDb(t, stepSize)
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)

	key := make([]byte, 20)
	key[0] = 0xcc
	var codeHash common.Hash
	codeHash[0] = 0xdd
	value := accounts.SerialiseV3(&accounts.Account{
		Nonce:    1,
		CodeHash: accounts.InternCodeHash(codeHash),
	})

	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	sd, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	sd.BindStateCache(sc)
	sd.SetTxNum(20)
	require.NoError(t, sd.DomainPut(kv.AccountsDomain, rwTx, key, value, 20, nil))
	require.NoError(t, sd.Commit(ctx, rwTx))

	stepBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(stepBytes, ^uint64(1))
	var diffs [kv.DomainLen][]kv.DomainEntryDiff
	diffs[kv.AccountsDomain] = []kv.DomainEntryDiff{{Key: string(key) + string(stepBytes)}}

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	sd2, err := execctx.NewSharedDomains(ctx, roTx, log.New())
	require.NoError(t, err)
	defer sd2.Close()
	sd2.BindStateCache(sc)
	sd2.Unwind(10, &diffs)

	got := sd2.CodeHashForAddr(roTx, key, 20)
	require.Equal(t, codeHash[:], got)

	_, ok := sc.View(nil).GetAddrCodeHash(key)
	require.False(t, ok, "a bounded in-flight unwind read must not seed a code-hash mapping")
}

func TestGetCode_RespectsStagedUnwindBound(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(16)
	ctx := t.Context()
	db := newTestDb(t, stepSize)
	stateCache := newSmallStateCache()
	t.Cleanup(stateCache.Close)

	addr := make([]byte, 20)
	addr[0] = 0xdd
	code := []byte{0x60, 0x01, 0x60, 0x00, 0x55}
	account := accounts.SerialiseV3(&accounts.Account{
		Nonce:    1,
		CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(code)),
	})

	seedTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer seedTx.Rollback()
	seedDomains, err := execctx.NewSharedDomains(ctx, seedTx, log.New())
	require.NoError(t, err)
	defer seedDomains.Close()
	seedDomains.BindStateCache(stateCache)
	seedDomains.SetTxNum(20)
	require.NoError(t, seedDomains.DomainPut(kv.AccountsDomain, seedTx, addr, account, 20, nil))
	require.NoError(t, seedDomains.DomainPut(kv.CodeDomain, seedTx, addr, code, 20, nil))
	require.NoError(t, seedDomains.Commit(ctx, seedTx))

	stepBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(stepBytes, ^uint64(1))
	var diffs [kv.DomainLen][]kv.DomainEntryDiff
	diffs[kv.AccountsDomain] = []kv.DomainEntryDiff{{Key: string(addr) + string(stepBytes)}}
	diffs[kv.CodeDomain] = []kv.DomainEntryDiff{{Key: string(addr) + string(stepBytes)}}

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	unwindDomains, err := execctx.NewSharedDomains(ctx, roTx, log.New())
	require.NoError(t, err)
	defer unwindDomains.Close()
	unwindDomains.BindStateCache(stateCache)
	unwindDomains.Unwind(10, &diffs)

	futureAddr := make([]byte, 20)
	futureAddr[0] = 0xee
	futureCode := []byte{0x60, 0x02, 0x60, 0x00, 0x55}
	futureHash := crypto.Keccak256Hash(futureCode)
	futureView := stateCache.View(frontierAtStateVersion(t, roTx, frontierAt(math.MaxUint64)))
	futureView.Fill(kv.CodeDomain, futureAddr, futureCode, 40)
	futureView.SeedAddrCodeHash(addr, [32]byte(futureHash), 40)

	got, ok, err := unwindDomains.GetCode(roTx, addr, 20)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, code, got,
		"the code-hash fast path must ignore cache entries above the staged unwind bound")
}

// A negative reflects transactions below the read view's exclusive frontier,
// so its unwind stamp is the last included txNum.
func TestReadFill_NegativeUsesLastVisibleTxNum(t *testing.T) {
	t.Parallel()

	const stepSize = uint64(16)
	ctx := t.Context()
	db := newTestDb(t, stepSize)
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)

	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()

	sd, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	sd.BindStateCache(sc)

	written := make([]byte, 20)
	written[0] = 0x01
	sd.SetTxNum(100)
	require.NoError(t, sd.DomainPut(kv.AccountsDomain, rwTx, written, encAccount(7), 100, nil))
	require.NoError(t, sd.Commit(ctx, rwTx))

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	visibleEnd, ok := roTx.Debug().DomainVisibleEnd(kv.AccountsDomain)
	require.True(t, ok)
	require.NotZero(t, visibleEnd)
	sd2, err := execctx.NewSharedDomains(ctx, roTx, log.New())
	require.NoError(t, err)
	defer sd2.Close()
	sd2.BindStateCache(sc)

	missing := make([]byte, 20)
	missing[0] = 0x02
	v, _, err := sd2.GetLatest(kv.AccountsDomain, roTx, missing)
	require.NoError(t, err)
	require.Empty(t, v)
	_, ok = sc.View(nil).Get(kv.AccountsDomain, missing)
	require.True(t, ok, "the negative result must be cached")

	sc.Applier().Unwind(visibleEnd)
	_, ok = sc.View(nil).Get(kv.AccountsDomain, missing)
	require.True(t, ok, "an unwind starting after the read view must preserve the negative")

	sc.Applier().Unwind(visibleEnd - 1)
	_, ok = sc.View(nil).Get(kv.AccountsDomain, missing)
	require.False(t, ok, "an unwind of the view's last included txNum must invalidate the negative")
}

type fakeForbidder struct {
	called  bool
	handler func(uint64)
}

func (f *fakeForbidder) ForbidVisibilityLowering() { f.called = true }

func (f *fakeForbidder) OnVisibilityLowering(handle func(uint64)) { f.handler = handle }

type fakeHasAgg struct{ f *fakeForbidder }

func (h fakeHasAgg) Agg() any { return h.f }

type fakeHasBadAgg struct{}

func (fakeHasBadAgg) Agg() any { return struct{}{} }

// The guard is load-bearing: for a fill-enabled cache it must either bind the
// invariant or fail loudly — never silently drop it on a DB shape mismatch.
// A nil or apply-only cache needs no guard at all.
func TestGuardAggregatorForCache(t *testing.T) {
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)

	f := &fakeForbidder{}
	execctx.GuardAggregatorForCache(fakeHasAgg{f}, sc)
	require.True(t, f.called, "the invariant is raised")
	require.NotNil(t, f.handler, "and a lowering has somewhere to be reported")

	require.NotPanics(t, func() { execctx.GuardAggregatorForCache(struct{}{}, nil) },
		"no cache, no invariant to bind — shape is irrelevant")
	require.Panics(t, func() { execctx.GuardAggregatorForCache(struct{}{}, sc) },
		"a db that cannot produce its aggregator must fail loudly, not drop the guard")
	require.Panics(t, func() { execctx.GuardAggregatorForCache(fakeHasBadAgg{}, sc) },
		"an aggregator without ForbidVisibilityLowering must fail loudly, not drop the guard")
}

// An apply-only cache (STATE_CACHE_FILLS=false) has no fills for a lowered
// frontier to poison, so the guard must not constrain the aggregator.
func TestGuardAggregatorForCache_ApplyOnlySkips(t *testing.T) {
	t.Setenv("STATE_CACHE_FILLS", "false")
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)

	f := &fakeForbidder{}
	execctx.GuardAggregatorForCache(fakeHasAgg{f}, sc)
	require.False(t, f.called)
}

func TestValidationUnwindPreservesCanonicalCache(t *testing.T) {
	t.Parallel()
	db := newTestDb(t, 16)
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)
	key, older, current, diffs := twoStepRows(t, db, sc)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	candidate, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithLocalCacheUnwind())
	require.NoError(t, err)
	defer candidate.Close()
	candidate.BindStateCache(sc)
	diffs[kv.AccountsDomain][0].Value = older
	candidate.Unwind(16, &diffs)
	got, _, err := candidate.GetLatest(kv.AccountsDomain, tx, key)
	require.NoError(t, err)
	require.Equal(t, older, got)
	got, ok := sc.View(nil).Get(kv.AccountsDomain, key)
	require.True(t, ok, "discarded validation must preserve the canonical cache entry")
	require.Equal(t, current, got)
}

func TestValidationUnwindPreservesCanonicalBranches(t *testing.T) {
	t.Parallel()
	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	candidate, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithLocalCacheUnwind())
	require.NoError(t, err)
	defer candidate.Close()
	branches := tx.AggTx().(branchcache.BranchCacheProvider).BranchCache()
	key := []byte{1, 2}
	branches.Put(key, []byte("canonical"), 1, 20)
	candidate.Unwind(16, nil)
	got, _, err := candidate.GetLatest(kv.CommitmentDomain, tx, key)
	require.NoError(t, err)
	require.Empty(t, got)
	got, _, ok := branches.Get(key)
	require.True(t, ok)
	require.Equal(t, []byte("canonical"), got)
}

func TestValidationUnwindAdoptionInvalidatesSharedCache(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)
	parent, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer parent.Close()
	parent.BindStateCache(sc)
	child, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithLocalCacheUnwind())
	require.NoError(t, err)
	defer child.Close()
	child.BindStateCache(sc)
	key := make([]byte, 20)
	seed(t, sc, tx, kv.AccountsDomain, key, encAccount(2), 20)
	branches := tx.AggTx().(branchcache.BranchCacheProvider).BranchCache()
	branches.Put([]byte{1, 2}, []byte{3}, 1, 20)
	child.Unwind(16, nil)
	require.NoError(t, parent.Merge(t.Context(), 0, child, 0))
	_, ok := sc.View(nil).Get(kv.AccountsDomain, key)
	require.False(t, ok)
	_, _, ok = branches.Get([]byte{1, 2})
	require.False(t, ok)
}

func TestValidationAdoptionInvalidatesChildCache(t *testing.T) {
	t.Parallel()
	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	target := newSmallStateCache()
	t.Cleanup(target.Close)
	candidate := newSmallStateCache()
	t.Cleanup(candidate.Close)
	parent, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer parent.Close()
	parent.BindStateCache(target)
	child, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithLocalCacheUnwind())
	require.NoError(t, err)
	defer child.Close()
	child.BindStateCache(candidate)
	key := make([]byte, 20)
	seed(t, target, tx, kv.AccountsDomain, key, encAccount(2), 20)
	seed(t, candidate, tx, kv.AccountsDomain, key, encAccount(2), 20)
	child.Unwind(16, nil)
	require.NoError(t, parent.Merge(t.Context(), 0, child, 0))
	_, ok := target.View(nil).Get(kv.AccountsDomain, key)
	require.False(t, ok, "adoption must invalidate the target's cache")
	_, ok = candidate.View(nil).Get(kv.AccountsDomain, key)
	require.False(t, ok, "adoption must invalidate the candidate's own cache, which its local unwind deliberately skipped")
}

func TestValidationUnwindDoesNotRevokeCanonicalFills(t *testing.T) {
	t.Parallel()
	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)
	child, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithLocalCacheUnwind())
	require.NoError(t, err)
	defer child.Close()
	child.BindStateCache(sc)
	view := sc.View(frontierAtStateVersion(t, tx, frontierAt(32)))
	child.Unwind(16, nil)
	key := make([]byte, 20)
	view.Fill(kv.AccountsDomain, key, encAccount(2), 20)
	got, ok := view.Get(kv.AccountsDomain, key)
	require.True(t, ok)
	require.Equal(t, encAccount(2), got)
	got, _, err = child.GetLatest(kv.AccountsDomain, tx, key)
	require.NoError(t, err)
	require.Empty(t, got, "the candidate must reject a later canonical fill")
	got, ok = view.Get(kv.AccountsDomain, key)
	require.True(t, ok)
	require.Equal(t, encAccount(2), got, "candidate misses must not overwrite canonical entries")
}

func TestValidationCachePublicationRequiresCommit(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	for _, fail := range []bool{false, true} {
		name := "commit"
		if fail {
			name = "abort"
		}
		t.Run(name, func(t *testing.T) {
			db := newTestDb(t, 16)
			tx, err := db.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			sc := newSmallStateCache()
			t.Cleanup(sc.Close)
			sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithLocalCacheUnwind())
			require.NoError(t, err)
			defer sd.Close()
			sd.BindStateCache(sc)
			key := make([]byte, 20)
			seed(t, sc, tx, kv.AccountsDomain, key, encAccount(2), 20)
			branches := tx.AggTx().(branchcache.BranchCacheProvider).BranchCache()
			branches.Put([]byte{1, 2}, []byte{3}, 1, 20)
			sd.Unwind(16, nil)
			stop := errors.New("cancel publication")
			err = sd.Commit(t.Context(), tx, func(kv.RwTx) error {
				if fail {
					return stop
				}
				return nil
			})
			if fail {
				require.ErrorIs(t, err, stop)
			} else {
				require.NoError(t, err)
			}
			_, ok := sc.View(nil).Get(kv.AccountsDomain, key)
			require.Equal(t, fail, ok)
			_, _, ok = branches.Get([]byte{1, 2})
			require.Equal(t, fail, ok)
		})
	}
}

func TestValidationUnwindBoundsCodeSizeRead(t *testing.T) {
	t.Parallel()
	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)
	child, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithLocalCacheUnwind())
	require.NoError(t, err)
	defer child.Close()
	child.BindStateCache(sc)
	view := sc.View(frontierAtStateVersion(t, tx, frontierAt(32)))
	child.Unwind(16, nil)
	addr := make([]byte, 20)
	addr[0] = 0xc7
	code := []byte{0x60, 0x00, 0x60, 0x00, 0x55}
	view.Fill(kv.CodeDomain, addr, code, 20)
	got, ok := view.Get(kv.CodeDomain, addr)
	require.True(t, ok)
	require.Equal(t, code, got)

	size, ok, err := child.GetCodeSize(tx, addr, 40)
	require.NoError(t, err)
	require.False(t, ok, "the candidate must reject a code entry stamped at or above its unwind bound")
	require.Zero(t, size)

	got, ok = view.Get(kv.CodeDomain, addr)
	require.True(t, ok, "the read bound must reject without evicting the canonical entry")
	require.Equal(t, code, got)
}

func TestValidationUnwindBoundsAddrCodeHashShortcut(t *testing.T) {
	t.Parallel()
	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)
	child, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithLocalCacheUnwind())
	require.NoError(t, err)
	defer child.Close()
	child.BindStateCache(sc)
	view := sc.View(frontierAtStateVersion(t, tx, frontierAt(32)))
	child.Unwind(16, nil)
	addr := make([]byte, 20)
	addr[0] = 0xc8
	code := []byte{0x60, 0x01, 0x60, 0x00, 0x55}
	codeHash := crypto.Keccak256Hash(code)
	view.SeedAddrCodeHash(addr, codeHash, 20)
	view.FillCodeSize(codeHash[:], len(code), 20)
	seeded, ok := view.GetAddrCodeHash(addr)
	require.True(t, ok, "the fixture needs an addr binding above the unwind bound")
	require.Equal(t, codeHash, common.Hash(seeded))

	size, ok, err := child.GetCodeSize(tx, addr, 40)
	require.NoError(t, err)
	require.False(t, ok, "the candidate must not resolve code through an addr binding above its unwind bound")
	require.Zero(t, size)

	seeded, ok = view.GetAddrCodeHash(addr)
	require.True(t, ok, "the read bound must reject without evicting the canonical binding")
	require.Equal(t, codeHash, common.Hash(seeded))
}

func TestValidationUnwindRejectsEntryAtTheBound(t *testing.T) {
	t.Parallel()
	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)
	candidate, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithLocalCacheUnwind())
	require.NoError(t, err)
	defer candidate.Close()
	candidate.BindStateCache(sc)
	key := make([]byte, 20)
	key[0] = 0xc9
	seed(t, sc, tx, kv.AccountsDomain, key, encAccount(2), 16)
	candidate.Unwind(16, nil)
	got, _, err := candidate.GetLatest(kv.AccountsDomain, tx, key)
	require.NoError(t, err)
	require.Empty(t, got, "an entry stamped exactly at the unwind bound belongs to the discarded range")
}

func TestLocalCacheUnwindDoesNotFillSharedStateCache(t *testing.T) {
	t.Parallel()
	db := newTestDb(t, 16)
	committed := newSmallStateCache()
	t.Cleanup(committed.Close)
	key, _, _, _ := twoStepRows(t, db, committed)
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	candidate, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithLocalCacheUnwind())
	require.NoError(t, err)
	defer candidate.Close()
	candidate.BindStateCache(sc)
	candidate.Unwind(16, nil)
	_, _, err = candidate.GetLatest(kv.AccountsDomain, tx, key)
	require.NoError(t, err)
	_, ok := sc.View(nil).Get(kv.AccountsDomain, key)
	require.False(t, ok, "a speculative session must not seed the shared state cache from a database read")
}

func TestCanonicalUnwindStillFillsSharedStateCache(t *testing.T) {
	t.Parallel()
	db := newTestDb(t, 16)
	committed := newSmallStateCache()
	t.Cleanup(committed.Close)
	key, _, _, _ := twoStepRows(t, db, committed)
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	sd.BindStateCache(sc)
	sd.Unwind(16, nil)
	_, _, err = sd.GetLatest(kv.AccountsDomain, tx, key)
	require.NoError(t, err)
	_, ok := sc.View(nil).Get(kv.AccountsDomain, key)
	require.True(t, ok, "a canonical session must keep filling the shared state cache after its own unwind")
}

func TestValidationCommitAppliesDeferredBranchUnwind(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db := newTestDb(t, 16)
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	branches := tx.AggTx().(branchcache.BranchCacheProvider).BranchCache()
	key := []byte{1, 2}
	branches.Put(key, []byte("stale"), 1, 20)

	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithLocalCacheUnwind())
	require.NoError(t, err)
	defer sd.Close()
	sd.Unwind(16, nil)
	_, _, ok := branches.Get(key)
	require.True(t, ok, "a speculative session must leave the shared branch cache intact")

	require.NoError(t, sd.Commit(t.Context(), tx))
	_, _, ok = branches.Get(key)
	require.False(t, ok, "commit must apply the deferred unwind to the shared branch cache")
}

type fakePermitter struct {
	fakeForbidder
	permits int
}

func (p *fakePermitter) PermitVisibilityLowering() func() {
	p.permits++
	return func() { p.permits-- }
}

type fakeHasPermitter struct{ p *fakePermitter }

func (h fakeHasPermitter) Agg() any { return h.p }

// An unwind lowers the file frontier, so it is the one lowering the forbid
// assert must let through - and the entries filled above that frontier have to
// go with it. The frontier drops in phases, so the window is a pair the caller
// holds open across them, not a scope around one call.
func TestUnwindStateCache_HoldsTheWindowOpenUntilClosed(t *testing.T) {
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)

	p := &fakePermitter{}
	closeWindow := execctx.UnwindStateCache(fakeHasPermitter{p}, sc, 42)
	require.Equal(t, 1, p.permits, "the window must stay open past the call that opened it")
	closeWindow()
	require.Equal(t, 0, p.permits, "closing must end the window")
}

// The window is the aggregator's, so a db that cannot produce one must fail
// loudly rather than let the trim run with the assert still armed.
func TestUnwindStateCache_FailsLoudOnAShapeMismatch(t *testing.T) {
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)

	require.NotPanics(t, func() { execctx.UnwindStateCache(struct{}{}, nil, 42)() },
		"no cache, no assert to lift")
	require.Panics(t, func() { execctx.UnwindStateCache(struct{}{}, sc, 42) },
		"a db that cannot produce its aggregator must fail loudly")
	require.Panics(t, func() { execctx.UnwindStateCache(fakeHasBadAgg{}, sc, 42) },
		"an aggregator without PermitVisibilityLowering must fail loudly")
}

func TestReadFill_DomainsWithoutFillsDoNotFill(t *testing.T) {
	t.Parallel()
	db := newTestDb(t, 16)
	sc := newSmallStateCache()
	t.Cleanup(sc.Close)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	noFills, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer noFills.Close()
	noFills.BindStateCache(sc)
	noFills.WithoutFills()
	other, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer other.Close()
	other.BindStateCache(sc)

	byNoFills, byOther := make([]byte, 52), make([]byte, 52)
	byNoFills[0], byOther[0] = 1, 2
	_, _, err = noFills.AsGetter(tx).GetLatest(kv.StorageDomain, byNoFills, kv.GetLatestOptions{})
	require.NoError(t, err)
	_, _, err = noFills.GetLatest(kv.StorageDomain, tx, byNoFills)
	require.NoError(t, err)
	_, _, err = noFills.AsSnapshotGetter(tx).GetLatest(kv.StorageDomain, byNoFills, kv.GetLatestOptions{})
	require.NoError(t, err)
	_, _, err = other.AsGetter(tx).GetLatest(kv.StorageDomain, byOther, kv.GetLatestOptions{})
	require.NoError(t, err)
	_, ok := sc.View(nil).Get(kv.StorageDomain, byNoFills)
	require.False(t, ok, "reads through domains without fills must not fill the cache")
	_, ok = sc.View(nil).Get(kv.StorageDomain, byOther)
	require.True(t, ok, "other domains on the same cache still fill it")
}
