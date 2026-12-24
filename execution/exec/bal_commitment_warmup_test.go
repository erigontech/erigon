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

package exec

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/nibbles"
	"github.com/erigontech/erigon/execution/commitment/v2/branch"
	"github.com/erigontech/erigon/execution/commitment/v2/branchcache"
	commitmentv3 "github.com/erigontech/erigon/execution/commitment/v3"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type commitmentRecordingTx struct {
	kv.TemporalTx
	mu      sync.Mutex
	domains []kv.Domain
}

func (tx *commitmentRecordingTx) GetLatest(domain kv.Domain, _ []byte, _ kv.GetLatestOptions) ([]byte, kv.Step, error) {
	tx.mu.Lock()
	tx.domains = append(tx.domains, domain)
	tx.mu.Unlock()
	return nil, 0, nil
}

func (*commitmentRecordingTx) Rollback() {}

func (*commitmentRecordingTx) AggTx() any { return nil }

type commitmentBeginErrorDB struct {
	kv.RoDB
	errs []error
	next atomic.Uint64
}

func (db *commitmentBeginErrorDB) BeginRo(context.Context) (kv.Tx, error) {
	return nil, db.errs[db.next.Add(1)-1]
}

type commitmentBeginFuncDB struct {
	kv.RoDB
	begin func(context.Context) (kv.Tx, error)
	calls atomic.Int64
}

func (db *commitmentBeginFuncDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	db.calls.Add(1)
	return db.begin(ctx)
}

func threeAccountChanges() types.BlockAccessList {
	var bal types.BlockAccessList
	for i := range 3 {
		bal = append(bal, types.AccountChanges{
			Address:        common.Address{19: byte(i + 1)},
			BalanceChanges: []*types.BalanceChange{{Value: *uint256.NewInt(1)}},
		})
	}
	return bal
}

type commitmentBranchLookupTx struct {
	kv.TemporalTx
	data  []byte
	step  kv.Step
	aggTx any
	opts  kv.GetLatestOptions
	calls int
}

func (tx *commitmentBranchLookupTx) GetLatest(_ kv.Domain, _ []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	tx.opts = opts
	tx.calls++
	return tx.data, tx.step, nil
}

func (tx *commitmentBranchLookupTx) AggTx() any {
	return tx.aggTx
}

func (*commitmentBranchLookupTx) Rollback() {}

type commitmentBranchCacheProvider struct {
	cache *branchcache.BranchCache
}

func (p commitmentBranchCacheProvider) BranchCache() *branchcache.BranchCache {
	return p.cache
}

func TestBALCommitmentWarmupKeysUseChangesOnly(t *testing.T) {
	readOnlyAddress := accounts.InternAddress(common.Address{19: 1})
	accountAddress := accounts.InternAddress(common.Address{19: 2})
	storageAddress := accounts.InternAddress(common.Address{19: 3})
	readSlot := accounts.InternKey(common.Hash{31: 4})
	changedSlot := accounts.InternKey(common.Hash{31: 5})
	otherSlot := accounts.InternKey(common.Hash{31: 6})
	slotChange := func(slot accounts.StorageKey) types.SlotChanges {
		return types.SlotChanges{Slot: slot, Changes: []*types.StorageChange{{Value: *uint256.NewInt(2)}}}
	}
	bal := types.BlockAccessList{
		{Address: readOnlyAddress.Value(), StorageReads: []common.Hash{readSlot.Value()}},
		{
			Address:        accountAddress.Value(),
			BalanceChanges: []*types.BalanceChange{{Value: *uint256.NewInt(1)}},
			StorageChanges: []types.SlotChanges{slotChange(changedSlot), slotChange(otherSlot)},
		},
		{Address: storageAddress.Value(), StorageChanges: []types.SlotChanges{slotChange(changedSlot), slotChange(otherSlot)}},
	}

	storageKey := func(address accounts.Address, slot accounts.StorageKey) []byte {
		addressValue, slotValue := address.Value(), slot.Value()
		return commitment.KeyToHexNibbleHash(append(addressValue[:], slotValue[:]...))
	}
	accountValue := accountAddress.Value()
	want := [][]byte{
		commitment.KeyToHexNibbleHash(accountValue[:]),
		storageKey(accountAddress, changedSlot),
		storageKey(accountAddress, otherSlot),
		storageKey(storageAddress, changedSlot),
		storageKey(storageAddress, otherSlot),
	}
	slices.SortFunc(want, bytes.Compare)

	got := balCommitmentWarmupKeys(bal)
	require.Equal(t, want, got)
	require.True(t, slices.IsSortedFunc(got, bytes.Compare))
}

func TestWarmBALCommitmentReadsCommitmentDomain(t *testing.T) {
	tx := new(commitmentRecordingTx)
	db := &singleTxRoDB{tx: tx}
	bal := types.BlockAccessList{{
		Address:        common.Address{19: 2},
		BalanceChanges: []*types.BalanceChange{{Value: *uint256.NewInt(1)}},
	}}

	require.NoError(t, warmBALCommitment(t.Context(), db, balCommitmentWarmupKeys(bal), 2))

	tx.mu.Lock()
	defer tx.mu.Unlock()
	require.NotEmpty(t, tx.domains)
	for _, domain := range tx.domains {
		require.Equal(t, kv.CommitmentDomain, domain)
	}
}

func TestWarmBALCommitmentCollectsWorkerFactoryErrors(t *testing.T) {
	firstErr := errors.New("first factory error")
	secondErr := errors.New("second factory error")
	db := &commitmentBeginErrorDB{errs: []error{firstErr, secondErr}}
	bal := types.BlockAccessList{
		{
			Address:        common.Address{19: 1},
			BalanceChanges: []*types.BalanceChange{{Value: *uint256.NewInt(1)}},
		},
		{
			Address:        common.Address{19: 2},
			BalanceChanges: []*types.BalanceChange{{Value: *uint256.NewInt(2)}},
		},
	}

	err := warmBALCommitment(t.Context(), db, balCommitmentWarmupKeys(bal), 2)
	require.ErrorIs(t, err, firstErr)
	require.ErrorIs(t, err, secondErr)
}

// A warmup whose context is already done does not open any read transaction.
func TestWarmBALCommitmentSkipsAnEndedContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	db := &commitmentBeginFuncDB{begin: func(context.Context) (kv.Tx, error) { return nil, errors.New("unexpected BeginRo") }}

	err := warmBALCommitment(ctx, db, balCommitmentWarmupKeys(threeAccountChanges()), 3)

	require.Equal(t, context.Canceled, err)
	require.Zero(t, db.calls.Load())
}

// A cancellation reaches every worker; it is reported once, not joined per worker.
func TestWarmBALCommitmentReportsACancellationOnce(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	db := &commitmentBeginFuncDB{begin: func(context.Context) (kv.Tx, error) {
		cancel()
		return nil, context.Canceled
	}}

	err := warmBALCommitment(ctx, db, balCommitmentWarmupKeys(threeAccountChanges()), 3)

	require.Equal(t, context.Canceled, err)
}

// The first worker error cancels the other workers. Their context errors are consequences, so only
// the cause is reported, once.
func TestWarmBALCommitmentReportsAWorkerErrorOnce(t *testing.T) {
	db := &commitmentBeginFuncDB{begin: func(ctx context.Context) (kv.Tx, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, kv.ErrReadTxLimitExceeded
	}}

	err := warmBALCommitment(t.Context(), db, balCommitmentWarmupKeys(threeAccountChanges()), 3)

	require.Equal(t, int64(3), db.calls.Load())
	require.Equal(t, kv.ErrReadTxLimitExceeded, err)
}

// Workers that fail with errors allocated per call, such as a closed database's, report the
// message once.
func TestWarmBALCommitmentReportsAnErrorMessageOnce(t *testing.T) {
	db := &commitmentBeginFuncDB{begin: func(context.Context) (kv.Tx, error) { return nil, errors.New("db closed") }}

	err := warmBALCommitment(t.Context(), db, balCommitmentWarmupKeys(threeAccountChanges()), 3)

	require.EqualError(t, err, "db closed")
}

func TestBALCommitmentContextUsesAvailableBranchCache(t *testing.T) {
	key := []byte{0x12, 0x34, 0x56}

	for _, testCase := range []struct {
		name               string
		cacheAvailable     bool
		cacheHit           bool
		wantData           string
		wantStep           kv.Step
		wantCalls          int
		wantBranchCacheOpt bool
		wantHits           uint64
		wantMisses         uint64
		wantFillRequests   uint64
		wantCallbackMisses int
	}{
		{name: "cache unavailable", wantData: "database", wantStep: 9, wantCalls: 1},
		{name: "cache hit", cacheAvailable: true, cacheHit: true, wantData: "cached", wantStep: 7, wantHits: 1},
		{name: "cache miss", cacheAvailable: true, wantData: "database", wantStep: 9, wantCalls: 1, wantBranchCacheOpt: true, wantMisses: 1, wantFillRequests: 1, wantCallbackMisses: 1},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			var cache *branchcache.BranchCache
			if testCase.cacheAvailable {
				cache = branchcache.NewBranchCache(100)
				defer cache.Close()
				if testCase.cacheHit {
					cache.Put(key, []byte("cached"), 7, 0)
				}
			}
			callbackMisses := 0
			if cache != nil {
				cache.SetMissCallback(func([]byte) { callbackMisses++ })
			}
			tx := &commitmentBranchLookupTx{data: []byte("database"), step: 9}
			stats := new(balCommitmentCacheStats)
			ctx := &balCommitmentContext{tx: tx, cache: cache, cacheStats: stats}

			got, step, err := ctx.Branch(key)
			require.NoError(t, err)
			require.Equal(t, testCase.wantData, string(got))
			require.Equal(t, testCase.wantStep, step)
			require.Equal(t, testCase.wantCalls, tx.calls)
			require.Equal(t, testCase.wantBranchCacheOpt, tx.opts.BranchCache())
			require.Equal(t, testCase.wantHits, stats.hits.Load())
			require.Equal(t, testCase.wantMisses, stats.misses.Load())
			require.Equal(t, testCase.wantFillRequests, stats.fillRequests.Load())
			require.Equal(t, testCase.wantCallbackMisses, callbackMisses)
		})
	}
}

func TestWarmBALCommitmentUsesAvailableBranchCache(t *testing.T) {
	cache := branchcache.NewBranchCache(100)
	defer cache.Close()
	tx := &commitmentBranchLookupTx{
		data:  []byte("database"),
		step:  9,
		aggTx: commitmentBranchCacheProvider{cache: cache},
	}
	db := &singleTxRoDB{tx: tx}
	bal := types.BlockAccessList{{
		Address:        common.Address{19: 2},
		BalanceChanges: []*types.BalanceChange{{Value: *uint256.NewInt(1)}},
	}}

	require.NoError(t, warmBALCommitment(t.Context(), db, balCommitmentWarmupKeys(bal), 1))
	require.Positive(t, tx.calls)
	require.True(t, tx.opts.BranchCache())
}

func TestBranchPrefetchReadsTouchedKeysThroughBranchCache(t *testing.T) {
	cache := branchcache.NewBranchCache(100)
	defer cache.Close()
	tx := &commitmentBranchLookupTx{
		data:  []byte("database"),
		step:  9,
		aggTx: commitmentBranchCacheProvider{cache: cache},
	}
	prefetch := StartBranchPrefetch(t.Context(), &singleTxRoDB{tx: tx}, 1)
	address := common.Address{19: 2}
	prefetch.WarmKey(commitment.KeyToHexNibbleHash(address[:]), 0, 0)
	require.NoError(t, prefetch.WaitBufferFree(0))
	prefetch.CloseAndWait()

	require.Positive(t, tx.calls, "a touched key's path is read")
	require.True(t, tx.opts.BranchCache(), "reads fill the shared BranchCache the calculator consults")
}

type coldPagesPrefetcher struct {
	coldPerKey int
	err        error
}

func (p coldPagesPrefetcher) PrefetchLatest(_ context.Context, _ kv.Domain, keys [][]byte) (int, error) {
	return p.coldPerKey * len(keys), p.err
}

func TestTrieMostlyResidentSkipsAResidentTrie(t *testing.T) {
	keys := balCommitmentWarmupKeys(threeAccountChanges())
	require.True(t, trieMostlyResident(context.Background(), coldPagesPrefetcher{coldPerKey: 0}, keys))
	require.False(t, trieMostlyResident(context.Background(), coldPagesPrefetcher{coldPerKey: 1}, keys))
}

func TestBALPrefetchKeys(t *testing.T) {
	a1, a2 := common.Address{19: 1}, common.Address{19: 2}
	s1, s2, s3 := common.Hash{31: 1}, common.Hash{31: 2}, common.Hash{31: 3}
	bal := types.BlockAccessList{
		{Address: a1, StorageChanges: []types.SlotChanges{{Slot: accounts.InternKey(s1)}}, StorageReads: []common.Hash{s2}},
		{Address: a2, StorageReads: []common.Hash{s3}},
	}
	accs, slots := balPrefetchKeys(bal)
	require.Equal(t, [][]byte{a1[:], a2[:]}, accs)
	require.Equal(t, [][]byte{append(a1[:], s1[:]...), append(a1[:], s2[:]...), append(a2[:], s3[:]...)}, slots)

	// Keys are independent: appending to one must not overwrite its neighbour.
	_ = append(slots[0], 0xff)
	require.Equal(t, append(a1[:], s2[:]...), slots[1])
}

func TestBALPrefetchSampleIsTheEvenSampleOfAllKeys(t *testing.T) {
	bal := make(types.BlockAccessList, 700)
	for i := range bal {
		bal[i].Address = common.Address{18: byte(i >> 8), 19: byte(i)}
		for j := range i % 5 {
			bal[i].StorageChanges = append(bal[i].StorageChanges, types.SlotChanges{Slot: accounts.InternKey(common.Hash{30: byte(j), 31: byte(i)})})
			bal[i].StorageReads = append(bal[i].StorageReads, common.Hash{29: 1, 30: byte(j), 31: byte(i)})
		}
	}
	accs, slots := balPrefetchKeys(bal)
	sampleAccs, sampleSlots := balPrefetchSample(bal)
	require.Equal(t, sampleEvenly(accs, 2*residencySampleKeys), sampleAccs)
	require.Equal(t, sampleEvenly(slots, 2*residencySampleKeys), sampleSlots)
}

func TestBALPrefetchKeysOfAnEmptyBAL(t *testing.T) {
	accs, slots := balPrefetchKeys(nil)
	require.Empty(t, accs)
	require.Empty(t, slots)
}

// coldStorageTriePrefetcher reports a cold page only for prefixes below the storage root.
type coldStorageTriePrefetcher struct{}

func (coldStorageTriePrefetcher) PrefetchLatest(_ context.Context, _ kv.Domain, keys [][]byte) (int, error) {
	cold := 0
	for _, k := range keys {
		if len(k) > storageTrieDepth/2 {
			cold++
		}
	}
	return cold, nil
}

func TestTrieMostlyResidentSeesAColdStorageTrieOfOneAccount(t *testing.T) {
	var keys [][]byte
	for i := range 64 {
		k := make([]byte, 128)
		k[64], k[65], k[66] = byte(i>>4)&0xf, byte(i)&0xf, 3
		keys = append(keys, k)
	}
	require.False(t, trieMostlyResident(context.Background(), coldStorageTriePrefetcher{}, keys))
}

func TestTrieMostlyResidentWithoutKeysSkipsTheWalk(t *testing.T) {
	require.True(t, trieMostlyResident(context.Background(), coldPagesPrefetcher{coldPerKey: 1}, nil))
}

func TestSampleColdCountsColdPagesPerSampledKey(t *testing.T) {
	keys := make([][]byte, 10_000)
	for i := range keys {
		keys[i] = []byte{byte(i >> 8), byte(i)}
	}
	sample := sampleEvenly(keys, residencySampleKeys)
	require.Len(t, sample, residencySampleKeys)
	require.Equal(t, keys[0], sample[0])
	require.Len(t, sampleEvenly(keys[:2*residencySampleKeys-1], residencySampleKeys), residencySampleKeys)
	require.Len(t, sampleEvenly(keys[:100], residencySampleKeys), 100)
	for _, c := range []struct {
		coldPerKey int
		sample     [][]byte
		want       bool
	}{{0, sample, false}, {1, sample, true}, {1, nil, false}} {
		got, err := sampleCold(context.Background(), coldPagesPrefetcher{coldPerKey: c.coldPerKey}, kv.StorageDomain, c.sample)
		require.NoError(t, err)
		require.Equal(t, c.want, got, "coldPerKey=%d keys=%d", c.coldPerKey, len(c.sample))
	}
}

// sharedPagesPrefetcher finds cold pages only on its first call: pages that all keys share,
// which the first probe reads.
type sharedPagesPrefetcher struct{ calls *atomic.Int32 }

func (p sharedPagesPrefetcher) PrefetchLatest(_ context.Context, _ kv.Domain, keys [][]byte) (int, error) {
	if p.calls.Add(1) == 1 {
		return len(keys), nil
	}
	return 0, nil
}

func TestStateSampleColdIgnoresPagesTheFirstProbeRead(t *testing.T) {
	keys := make([][]byte, 2*residencySampleKeys)
	for i := range keys {
		keys[i] = []byte{byte(i >> 8), byte(i)}
	}
	var calls atomic.Int32
	require.False(t, stateSampleCold(context.Background(), sharedPagesPrefetcher{calls: &calls}, nil, keys, 0, 10*len(keys)).any())
}

func TestStateSampleColdKeepsThePerKeyWarmupWhenTheSampleReadEveryKey(t *testing.T) {
	keys := [][]byte{{1}, {2}, {3}}
	cold := coldPagesPrefetcher{coldPerKey: 1}
	require.False(t, stateSampleCold(context.Background(), cold, nil, keys, 0, len(keys)).any(), "the probes already read every page of the domain")
	require.True(t, stateSampleCold(context.Background(), cold, nil, keys, 0, 10*len(keys)).any())
}

// domainErrPrefetcher reports every page cold and fails its reads in one domain.
type domainErrPrefetcher struct{ failing kv.Domain }

func (p domainErrPrefetcher) PrefetchLatest(_ context.Context, domain kv.Domain, keys [][]byte) (int, error) {
	if domain == p.failing {
		return len(keys), errors.New("read failed")
	}
	return len(keys), nil
}

func TestStateSampleColdKeepsThePerKeyWarmupWhenOneDomainCannotRead(t *testing.T) {
	keys := [][]byte{{1}, {2}, {3}}
	for _, failing := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain} {
		require.False(t, stateSampleCold(context.Background(), domainErrPrefetcher{failing: failing}, keys, keys, 1000, 1000).any(), "failing %s", failing)
	}
}

// domainColdPrefetcher reports every page cold in one domain and none in the others.
type domainColdPrefetcher struct{ cold kv.Domain }

func (p domainColdPrefetcher) PrefetchLatest(_ context.Context, domain kv.Domain, keys [][]byte) (int, error) {
	if domain == p.cold {
		return len(keys), nil
	}
	return 0, nil
}

func TestStateSampleColdGatesEachDomain(t *testing.T) {
	keys := [][]byte{{1}, {2}, {3}}
	require.Equal(t, coldState{storage: true}, stateSampleCold(context.Background(), domainColdPrefetcher{cold: kv.StorageDomain}, keys, keys, 1000, 1000))
	require.Equal(t, coldState{accounts: true}, stateSampleCold(context.Background(), domainColdPrefetcher{cold: kv.AccountsDomain}, keys, keys, 1000, 1000))
	require.Equal(t, coldState{code: true}, stateSampleCold(context.Background(), domainColdPrefetcher{cold: kv.CodeDomain}, keys, keys, 1000, 1000))
}

// domainRecorder records the keys each domain was asked to prefetch.
type domainRecorder struct {
	mu   *sync.Mutex
	keys map[kv.Domain][][]byte
}

func (r domainRecorder) PrefetchLatest(_ context.Context, domain kv.Domain, keys [][]byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.keys[domain] = append(r.keys[domain], keys...)
	return 0, nil
}

func TestPrefetchBALStateReadsTheCodeOfColdCode(t *testing.T) {
	bal := types.BlockAccessList{{Address: common.Address{1}}, {Address: common.Address{2}}}
	rec := domainRecorder{mu: &sync.Mutex{}, keys: map[kv.Domain][][]byte{}}
	prefetchBALState(context.Background(), prefetcherDB{p: rec}, bal, coldState{code: true})
	require.ElementsMatch(t, [][]byte{bal[0].Address[:], bal[1].Address[:]}, rec.keys[kv.CodeDomain])
	require.Empty(t, rec.keys[kv.AccountsDomain])
}

func TestStateSampleColdKeepsThePerKeyWarmupWhenTheBatchCannotRead(t *testing.T) {
	keys := [][]byte{{1}, {2}, {3}}
	broken := coldPagesPrefetcher{coldPerKey: 1, err: errors.New("no batch ring")}
	require.False(t, stateSampleCold(context.Background(), broken, keys, keys, 1000, 1000).any())
}

func TestStateSampleColdPicksTheBatchPrefetchOnlyForColdState(t *testing.T) {
	keys := [][]byte{{1}, {2}, {3}}
	require.False(t, stateSampleCold(context.Background(), coldPagesPrefetcher{coldPerKey: 0}, keys, keys, 1000, 1000).any())
	require.True(t, stateSampleCold(context.Background(), coldPagesPrefetcher{coldPerKey: 1}, keys, nil, 1000, 0).any())
	require.False(t, stateSampleCold(context.Background(), coldPagesPrefetcher{coldPerKey: 1}, nil, nil, 0, 0).any(), "no state keys: nothing to batch")
}

// prefetcherTx hands p to the code under test as its AggTx.
type prefetcherTx struct {
	kv.TemporalTx
	p latestPrefetcher
}

func (t prefetcherTx) AggTx() any { return t.p }
func (prefetcherTx) Rollback()    {}

// prefetcherDB opens read txs whose AggTx is p.
type prefetcherDB struct {
	kv.RoDB
	p latestPrefetcher
}

func (d prefetcherDB) BeginRo(context.Context) (kv.Tx, error) { return prefetcherTx{p: d.p}, nil }

func TestPrefetchKeysKeepsTheFirstReadError(t *testing.T) {
	keys := make([][]byte, 4*prefetchPar) // spread over every planner tx
	for i := range keys {
		keys[i] = []byte{byte(i)}
	}
	parent := prefetcherTx{p: coldPagesPrefetcher{}}
	failing := prefetcherDB{p: domainErrPrefetcher{failing: kv.CommitmentDomain}}
	require.Error(t, prefetchKeys(context.Background(), failing, parent, kv.CommitmentDomain, keys), "an error from a planner's own tx")
	require.NoError(t, prefetchKeys(context.Background(), prefetcherDB{p: coldPagesPrefetcher{}}, parent, kv.CommitmentDomain, keys))
}

// branchTx serves raw commitment branches from a small trie: compact prefix -> child bitmap.
type branchTx struct {
	kv.TemporalTx
	children map[string]uint16
}

func (t branchTx) AggTx() any { return t }

func (t branchTx) GetLatestBranchRaw(prefix []byte, _ kv.Tx) ([]byte, bool, error) {
	bits, ok := t.children[string(prefix)]
	if !ok {
		return nil, false, nil
	}
	return []byte{0, 0, byte(bits >> 8), byte(bits)}, true, nil
}

func TestKeysWithChildKeepsKeysWhoseBranchHasTheirNextNibble(t *testing.T) {
	compact := func(path ...byte) string { return string(nibbles.HexToCompactInto(nil, path)) }
	tx := branchTx{children: map[string]uint16{
		compact(1): 1 << 2, // branch 1 has only child 2
	}}
	keys := [][]byte{{1, 2, 0}, {1, 5, 0}, {3, 0, 0}, {4}}
	got := keysWithChild(context.Background(), nil, tx, keys, 1)
	require.Equal(t, [][]byte{{1, 2, 0}}, got, "1-5 has no child at branch 1, 3 has no branch, 4 ends above depth 1")
}

func TestFirstFailurePrefersAReadFailureOverAnIncompleteBatch(t *testing.T) {
	failed := errors.New("io_uring read failed")
	require.Equal(t, failed, firstFailure(nil, kv.ErrPrefetchIncomplete, failed))
	require.Equal(t, failed, firstFailure(context.Canceled, failed), "a cancelled chunk does not hide a read failure")
	require.Equal(t, kv.ErrPrefetchIncomplete, firstFailure(nil, kv.ErrPrefetchIncomplete))
	require.NoError(t, firstFailure(nil, nil))
}

func TestV3TrieKeysAreDistinctAndCoverEveryPath(t *testing.T) {
	addr, storageOnly := make([]byte, 20), make([]byte, 20)
	addr[19], storageOnly[19] = 1, 2
	s1, s2 := slices.Concat(addr, make([]byte, 32)), slices.Concat(addr, make([]byte, 32))
	s2[51] = 2
	s3 := slices.Concat(storageOnly, make([]byte, 32))
	hashed := [][]byte{commitment.KeyToHexNibbleHash(addr), commitment.KeyToHexNibbleHash(s1), commitment.KeyToHexNibbleHash(s2), commitment.KeyToHexNibbleHash(s3)}

	keys := v3TrieKeys(hashed)
	seen := map[string]bool{}
	for _, k := range keys {
		require.Falsef(t, seen[string(k)], "duplicate key %x", k)
		seen[string(k)] = true
	}
	for _, hk := range hashed {
		for _, k := range commitmentv3.PathNodeKeys(nil, hk, prefetchFlatDepth) {
			require.Truef(t, seen[string(k)], "path key %x missing", k)
		}
	}
	for _, k := range commitmentv3.PathNodeKeys(nil, hashed[3][:64], prefetchFlatDepth) {
		require.Truef(t, seen[string(k)], "account path key %x of a storage-only account missing", k)
	}
}

func TestPrefetchBALCommitmentV3BatchesAllKeysWhenTheSampleIsCold(t *testing.T) {
	var hashed [][]byte
	for i := range residencySampleKeys + 50 {
		addr := make([]byte, 20)
		addr[18], addr[19] = byte(i>>8), byte(i)
		hashed = append(hashed, commitment.KeyToHexNibbleHash(addr))
	}
	tx := &prefetchRecordingTx{coldPagesPerCall: 1 << 20}
	prefetchBALCommitmentV3(t.Context(), &singleTxRoDB{tx: tx}, hashed)

	got := map[string]bool{}
	for _, k := range tx.commitmentKeys {
		got[string(k)] = true
	}
	for _, k := range v3TrieKeys(hashed) {
		require.Truef(t, got[string(k)], "node key %x of a cold trie was not batch-prefetched", k)
	}
}

func TestPrefetchBALCommitmentV3SkipsAWarmTrie(t *testing.T) {
	var hashed [][]byte
	for i := range residencySampleKeys + 50 {
		addr := make([]byte, 20)
		addr[18], addr[19] = byte(i>>8), byte(i)
		hashed = append(hashed, commitment.KeyToHexNibbleHash(addr))
	}
	tx := &prefetchRecordingTx{}
	prefetchBALCommitmentV3(t.Context(), &singleTxRoDB{tx: tx}, hashed)
	require.Less(t, len(tx.commitmentKeys), len(v3TrieKeys(hashed)), "a warm sample stops before the full batch")
}

type leafValueReadKey struct {
	domain kv.Domain
	key    string
}

type leafPrefetchRecordingDB struct {
	kv.RoDB
	branches map[string][]byte
	mu       sync.Mutex
	reads    map[leafValueReadKey]int
}

func (db *leafPrefetchRecordingDB) BeginRo(context.Context) (kv.Tx, error) {
	return &leafPrefetchRecordingTx{db: db}, nil
}

func (db *leafPrefetchRecordingDB) count(domain kv.Domain, key []byte) int {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.reads[leafValueReadKey{domain: domain, key: string(key)}]
}

func (db *leafPrefetchRecordingDB) totalLeafReads() int {
	db.mu.Lock()
	defer db.mu.Unlock()
	total := 0
	for k, n := range db.reads {
		if k.domain == kv.AccountsDomain || k.domain == kv.StorageDomain {
			total += n
		}
	}
	return total
}

type leafPrefetchRecordingTx struct {
	kv.TemporalTx
	db *leafPrefetchRecordingDB
}

func (tx *leafPrefetchRecordingTx) GetLatest(domain kv.Domain, k []byte, _ kv.GetLatestOptions) ([]byte, kv.Step, error) {
	tx.db.mu.Lock()
	tx.db.reads[leafValueReadKey{domain: domain, key: string(k)}]++
	tx.db.mu.Unlock()
	if domain == kv.CommitmentDomain {
		return tx.db.branches[string(k)], 1, nil
	}
	return []byte{0x42}, 1, nil
}

func (*leafPrefetchRecordingTx) AggTx() any { return nil }
func (*leafPrefetchRecordingTx) Rollback()  {}

func encodeTestBranch(cells map[int]branch.BranchCell) []byte {
	var bitmap uint16
	for n := range cells {
		bitmap |= 1 << n
	}
	var out []byte
	out = binary.BigEndian.AppendUint16(out, bitmap)
	out = binary.BigEndian.AppendUint16(out, bitmap)
	for n := range 16 {
		c, ok := cells[n]
		if !ok {
			continue
		}
		idx := len(out)
		out = append(out, 0)
		add := func(flag branch.CellFields, v []byte) {
			if len(v) == 0 {
				return
			}
			out[idx] |= byte(flag)
			out = binary.AppendUvarint(out, uint64(len(v)))
			out = append(out, v...)
		}
		add(branch.FieldExtension, c.Extension)
		add(branch.FieldAccountAddr, c.AccountAddr)
		add(branch.FieldStorageAddr, c.StorageAddr)
		add(branch.FieldHash, c.Hash)
		add(branch.FieldStateHash, c.StateHash)
	}
	return out
}

func runBranchPrefetch(t *testing.T, branches map[string][]byte, workers int, keys ...[]byte) *leafPrefetchRecordingDB {
	t.Helper()
	db := &leafPrefetchRecordingDB{branches: branches, reads: map[leafValueReadKey]int{}}
	prefetch := StartBranchPrefetch(t.Context(), db, workers)
	defer prefetch.CloseAndWait()
	for _, k := range keys {
		prefetch.WarmKey(k, 0, 0)
	}
	require.NoError(t, prefetch.WaitBufferFree(0))
	return db
}

func TestBranchPrefetchReadsSplitLeafValues(t *testing.T) {
	otherAcc := common.Address{19: 0x01}
	sharedAcc := common.Address{19: 0x02}
	singleAcc := common.Address{19: 0x03}
	singleSlot := common.Hash{31: 0x04}
	singleStor := slices.Concat(singleAcc[:], singleSlot[:])
	childAcc := common.Address{19: 0x05}
	shortAcc := []byte{0x01, 0x02}
	shortStor := []byte{0x03, 0x04, 0x05}
	fullStateHash := bytes.Repeat([]byte{0xaa}, length.Hash)

	rootBranch := encodeTestBranch(map[int]branch.BranchCell{
		0x0: {AccountAddr: otherAcc[:], StateHash: fullStateHash},
		0x2: {AccountAddr: sharedAcc[:], StateHash: fullStateHash},
		0x3: {Extension: []byte{0x0a}, AccountAddr: singleAcc[:], StorageAddr: singleStor, StateHash: fullStateHash},
		0x4: {AccountAddr: shortAcc, StorageAddr: shortStor, StateHash: fullStateHash},
		0x5: {Hash: fullStateHash},
	})
	childBranch := encodeTestBranch(map[int]branch.BranchCell{
		0x9: {AccountAddr: childAcc[:], StateHash: fullStateHash},
	})
	rootPrefix := string(nibbles.HexToCompact(nil))
	childPrefix := string(nibbles.HexToCompact([]byte{0x5}))
	branches := map[string][]byte{rootPrefix: rootBranch, childPrefix: childBranch}

	keyAt := func(nibbles ...byte) []byte {
		k := make([]byte, 64)
		copy(k, nibbles)
		return k
	}

	t.Run("stops at leaf of another key with 32-byte stateHash", func(t *testing.T) {
		db := runBranchPrefetch(t, branches, 2, keyAt(0x0, 0xf))

		require.Equal(t, 1, db.count(kv.AccountsDomain, otherAcc[:]))
		require.Equal(t, 1, db.totalLeafReads())
	})

	t.Run("empty slot reads nothing", func(t *testing.T) {
		db := runBranchPrefetch(t, branches, 1, keyAt(0x1, 0x0))

		require.Equal(t, 0, db.totalLeafReads())
	})

	t.Run("two keys stopping at same leaf read it once", func(t *testing.T) {
		db := runBranchPrefetch(t, branches, 2, keyAt(0x2, 0x1), keyAt(0x2, 0x2))

		require.Equal(t, 1, db.count(kv.AccountsDomain, sharedAcc[:]))
		require.Equal(t, 1, db.totalLeafReads())
	})

	t.Run("single-slot contract cell reads both account and storage", func(t *testing.T) {
		db := runBranchPrefetch(t, branches, 1, keyAt(0x3, 0x1))

		require.Equal(t, 1, db.count(kv.AccountsDomain, singleAcc[:]))
		require.Equal(t, 1, db.count(kv.StorageDomain, singleStor))
		require.Equal(t, 2, db.totalLeafReads())
	})

	t.Run("non-full plain keys are skipped", func(t *testing.T) {
		db := runBranchPrefetch(t, branches, 1, keyAt(0x4, 0x1))

		require.Equal(t, 0, db.totalLeafReads())
	})

	t.Run("child branch leaf is read once", func(t *testing.T) {
		db := runBranchPrefetch(t, branches, 1, keyAt(0x5, 0x9, 0x1))

		require.Equal(t, 1, db.count(kv.AccountsDomain, childAcc[:]))
		require.Equal(t, 1, db.totalLeafReads())
	})

	t.Run("single-slot cell reads only the part the touched key is not", func(t *testing.T) {
		acc := common.Address{19: 0x07}
		slot := common.Hash{31: 0x08}
		stor := slices.Concat(acc[:], slot[:])
		accHashed := commitment.KeyToHexNibbleHash(acc[:])
		storHashed := commitment.KeyToHexNibbleHash(stor)
		cellBranches := map[string][]byte{rootPrefix: encodeTestBranch(map[int]branch.BranchCell{
			int(accHashed[0]): {AccountAddr: acc[:], StorageAddr: stor, StateHash: fullStateHash},
		})}
		for _, tc := range []struct {
			name      string
			key       []byte
			acc, stor int
		}{
			{"touched slot reads neither its account nor itself", storHashed, 0, 0},
			{"touched account reads the slot", accHashed, 0, 1},
		} {
			db := runBranchPrefetch(t, cellBranches, 1, tc.key)

			require.Equal(t, tc.acc, db.count(kv.AccountsDomain, acc[:]), tc.name)
			require.Equal(t, tc.stor, db.count(kv.StorageDomain, stor), tc.name)
		}
	})

	t.Run("cell with a truncated trailing field reads nothing", func(t *testing.T) {
		full := encodeTestBranch(map[int]branch.BranchCell{0x0: {AccountAddr: otherAcc[:], StateHash: fullStateHash}})
		truncated := full[:len(full)-3]
		db := runBranchPrefetch(t, map[string][]byte{rootPrefix: truncated}, 1, keyAt(0x0, 0xf))

		require.Equal(t, 0, db.totalLeafReads())
	})

	t.Run("warmBALCommitment reads no leaf", func(t *testing.T) {
		db := &leafPrefetchRecordingDB{branches: branches, reads: map[leafValueReadKey]int{}}
		keys := [][]byte{keyAt(0x0, 0xf), keyAt(0x2, 0x1), keyAt(0x3, 0x1), keyAt(0x5, 0x9, 0x1)}
		require.NoError(t, warmBALCommitment(t.Context(), db, keys, 2))

		require.Equal(t, 0, db.totalLeafReads())
	})
}

type failFirstAccountReadDB struct {
	*leafPrefetchRecordingDB
	failed atomic.Bool
}

func (db *failFirstAccountReadDB) BeginRo(context.Context) (kv.Tx, error) {
	return &failFirstAccountReadTx{leafPrefetchRecordingTx: &leafPrefetchRecordingTx{db: db.leafPrefetchRecordingDB}, failed: &db.failed}, nil
}

type failFirstAccountReadTx struct {
	*leafPrefetchRecordingTx
	failed *atomic.Bool
}

func (tx *failFirstAccountReadTx) GetLatest(domain kv.Domain, k []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	v, step, err := tx.leafPrefetchRecordingTx.GetLatest(domain, k, opts)
	if domain == kv.AccountsDomain && tx.failed.CompareAndSwap(false, true) {
		return nil, 0, errors.New("account read failed")
	}
	return v, step, err
}

func TestBranchPrefetchRetriesALeafAfterAFailedRead(t *testing.T) {
	acc := common.Address{19: 0x03}
	branches := map[string][]byte{string(nibbles.HexToCompact(nil)): encodeTestBranch(map[int]branch.BranchCell{
		0x3: {AccountAddr: acc[:], StateHash: bytes.Repeat([]byte{0xaa}, length.Hash)},
	})}
	db := &failFirstAccountReadDB{leafPrefetchRecordingDB: &leafPrefetchRecordingDB{branches: branches, reads: map[leafValueReadKey]int{}}}

	prefetch := StartBranchPrefetch(t.Context(), db, 1)
	for _, n := range []byte{0x1, 0x2} {
		k := make([]byte, 64)
		k[0], k[1] = 0x3, n
		prefetch.WarmKey(k, 0, 0)
		require.NoError(t, prefetch.WaitBufferFree(0))
	}
	prefetch.CloseAndWait()

	require.Equal(t, 2, db.count(kv.AccountsDomain, acc[:]))
}

type closeDuringReadDB struct {
	*leafPrefetchRecordingDB
	blockOn kv.Domain
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (db *closeDuringReadDB) BeginRo(context.Context) (kv.Tx, error) {
	return &closeDuringReadTx{leafPrefetchRecordingTx: &leafPrefetchRecordingTx{db: db.leafPrefetchRecordingDB}, db: db}, nil
}

type closeDuringReadTx struct {
	*leafPrefetchRecordingTx
	db *closeDuringReadDB
}

func (tx *closeDuringReadTx) GetLatest(domain kv.Domain, k []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if domain == tx.db.blockOn {
		tx.db.once.Do(func() {
			close(tx.db.started)
			<-tx.db.release
		})
	}
	return tx.leafPrefetchRecordingTx.GetLatest(domain, k, opts)
}

func TestBranchPrefetchStartsNoLeafReadAfterClose(t *testing.T) {
	acc := common.Address{19: 0x03}
	slot := common.Hash{31: 0x04}
	stor := slices.Concat(acc[:], slot[:])
	branches := map[string][]byte{string(nibbles.HexToCompact(nil)): encodeTestBranch(map[int]branch.BranchCell{
		0x3: {AccountAddr: acc[:], StorageAddr: stor, StateHash: bytes.Repeat([]byte{0xaa}, length.Hash)},
	})}
	for _, tc := range []struct {
		name      string
		blockOn   kv.Domain
		acc, stor int
	}{
		{"close during the branch read", kv.CommitmentDomain, 0, 0},
		{"close during the account read", kv.AccountsDomain, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &closeDuringReadDB{
				leafPrefetchRecordingDB: &leafPrefetchRecordingDB{branches: branches, reads: map[leafValueReadKey]int{}},
				blockOn:                 tc.blockOn,
				started:                 make(chan struct{}),
				release:                 make(chan struct{}),
			}
			prefetch := StartBranchPrefetch(t.Context(), db, 1)
			k := make([]byte, 64)
			k[0], k[1] = 0x3, 0x1
			prefetch.WarmKey(k, 0, 0)
			select {
			case <-db.started:
			case <-time.After(10 * time.Second):
				t.Fatal("the walk did not reach the blocked read")
			}
			prefetch.Close()
			close(db.release)
			prefetch.CloseAndWait()

			require.Equal(t, tc.acc, db.count(kv.AccountsDomain, acc[:]))
			require.Equal(t, tc.stor, db.count(kv.StorageDomain, stor))
		})
	}
}

type absentValueTx struct{ kv.TemporalTx }

func (absentValueTx) GetLatest(kv.Domain, []byte, kv.GetLatestOptions) ([]byte, kv.Step, error) {
	return nil, 0, nil
}

func TestBranchPrefetchLeafWithoutValue(t *testing.T) {
	seen, err := lru.New[string, struct{}](16)
	require.NoError(t, err)
	c := &branchPrefetchContext{balCommitmentContext: &balCommitmentContext{tx: absentValueTx{}}, seen: seen}
	acc := common.Address{19: 0x01}
	stor := slices.Concat(acc[:], make([]byte, length.Hash))
	require.NotPanics(t, func() { c.PrefetchLeaf(make([]byte, 64), acc[:], stor) })
}

func TestV3TrieKeysMatchIndependentPaths(t *testing.T) {
	slot := make([]byte, 128)
	for _, depth := range []int{0, 1, prefetchFlatDepth - 1, prefetchFlatDepth, 63} {
		other := slices.Clone(slot)
		other[depth] = 1
		storage := slices.Clone(slot)
		storage[64+depth] = 1
		hashes := [][]byte{slot, storage, storage, slot[:64], other[:64], other, slot}
		var want [][]byte
		for _, h := range hashes {
			want = commitmentv3.PathNodeKeys(want, h, prefetchFlatDepth)
		}
		slices.SortFunc(want, bytes.Compare)
		want = slices.CompactFunc(want, bytes.Equal)
		require.Equal(t, want, v3TrieKeys(hashes))
		slices.SortFunc(hashes, bytes.Compare)
		require.Equal(t, want, v3TrieKeys(hashes))
	}
}
