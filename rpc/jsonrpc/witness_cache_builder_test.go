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

package jsonrpc

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/concurrent"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

// encodeSyntheticHeader RLP-encodes a header carrying only a block number, as the
// header subscription would deliver it, and returns its bytes and canonical hash.
func encodeSyntheticHeader(t *testing.T, num uint64) ([]byte, common.Hash) {
	t.Helper()
	h := &types.Header{Number: *uint256.NewInt(num)}
	b, err := rlp.EncodeToBytes(h)
	require.NoError(t, err)
	return b, h.Hash()
}

func TestDecodeHeaderRefs(t *testing.T) {
	h10, hash10 := encodeSyntheticHeader(t, 10)

	refs, err := decodeHeaderRefs([][]byte{h10})
	require.NoError(t, err)
	require.Len(t, refs, 1)
	require.Equal(t, uint64(10), refs[0].num)
	require.Equal(t, hash10, refs[0].hash)

	refs, err = decodeHeaderRefs([][]byte{{}, h10, {}})
	require.NoError(t, err)
	require.Len(t, refs, 1, "empty payloads are skipped")

	_, err = decodeHeaderRefs([][]byte{{0xff, 0xff, 0xff}})
	require.Error(t, err, "garbage RLP is a decode error")
}

func TestProcessHeaderBatch(t *testing.T) {
	h5, _ := encodeSyntheticHeader(t, 5)
	newest, single, valid := processHeaderBatch([][]byte{h5})
	require.True(t, valid)
	require.True(t, single)
	require.Equal(t, uint64(5), newest.num)

	// Out-of-order multi-header batch: newest is the highest number, not the first entry.
	h6, _ := encodeSyntheticHeader(t, 6)
	h7, hash7 := encodeSyntheticHeader(t, 7)
	newest, single, valid = processHeaderBatch([][]byte{h7, h6})
	require.True(t, valid)
	require.False(t, single)
	require.Equal(t, uint64(7), newest.num)
	require.Equal(t, hash7, newest.hash)

	_, _, valid = processHeaderBatch(nil)
	require.False(t, valid, "empty batch is not usable")

	_, _, valid = processHeaderBatch([][]byte{{0xff, 0xff, 0xff}})
	require.False(t, valid, "decode error is not usable")
}

func TestWitnessCacheShouldBuild(t *testing.T) {
	cases := []struct {
		name          string
		single        bool
		alreadyCached bool
		want          bool
	}{
		{"clean single advance", true, false, true},
		{"already cached", true, true, false},
		{"multi-header catch-up batch", false, false, false},
		{"reorged head, uncached hash rebuilds", true, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, shouldBuild(tc.single, tc.alreadyCached))
		})
	}
}

// TestCoalesceTip drives the header-batch coalescer. A burst of catch-up headers must
// collapse to the tip, and — the head-capture cache-only case — a within-burst reorg to a
// lower canonical head must leave the coalesced tip at the new lower height, not stay pinned
// to the higher block that was superseded.
func TestCoalesceTip(t *testing.T) {
	t.Run("empty channel keeps the initial header", func(t *testing.T) {
		ch := make(chan [][]byte)
		newest, single := coalesceTip(headerRef{num: 5}, true, ch)
		require.Equal(t, uint64(5), newest.num)
		require.True(t, single)
	})

	t.Run("catch-up burst collapses to the highest tip", func(t *testing.T) {
		h6, _ := encodeSyntheticHeader(t, 6)
		h7, hash7 := encodeSyntheticHeader(t, 7)
		ch := make(chan [][]byte, 4)
		ch <- [][]byte{h6}
		ch <- [][]byte{h7}
		newest, single := coalesceTip(headerRef{num: 5}, true, ch)
		require.Equal(t, uint64(7), newest.num, "coalesce advances to the freshest queued tip")
		require.Equal(t, hash7, newest.hash)
		require.True(t, single)
	})

	t.Run("within-burst reorg to a lower tip ends at the new tip", func(t *testing.T) {
		h6, hash6 := encodeSyntheticHeader(t, 6)
		ch := make(chan [][]byte, 4)
		ch <- [][]byte{h6}
		newest, single := coalesceTip(headerRef{num: 7}, true, ch)
		require.Equal(t, uint64(6), newest.num, "the current tip after a reorg to a lower height is 6, not the superseded 7")
		require.Equal(t, hash6, newest.hash)
		require.True(t, single)
	})
}

func TestWitnessCacheDecideCommittedHead(t *testing.T) {
	want := hashN(0xaa)
	other := hashN(0xbb)

	require.Equal(t, headWait, decideCommittedHead(4, 5, common.Hash{}, want),
		"committed head below num must wait")
	require.Equal(t, headBuild, decideCommittedHead(5, 5, want, want),
		"head reached num with matching hash must build")
	require.Equal(t, headBuild, decideCommittedHead(7, 5, want, want),
		"head past num with matching hash must build")
	require.Equal(t, headReorged, decideCommittedHead(5, 5, other, want),
		"head reached num with a different hash means reorged away")
}

// buildTestChainHeader returns the canonical hash of blockNum and its RLP-encoded
// header, as the header subscription would deliver it.
func buildTestChainHeader(t *testing.T, m *execmoduletester.ExecModuleTester, blockNum uint64) (common.Hash, []byte) {
	t.Helper()
	var (
		hash      common.Hash
		headerRLP []byte
	)
	err := m.DB.View(m.Ctx, func(tx kv.Tx) error {
		h, _, err := m.BlockReader.CanonicalHash(m.Ctx, tx, blockNum)
		if err != nil {
			return err
		}
		hash = h
		header, err := m.BlockReader.Header(m.Ctx, tx, hash, blockNum)
		if err != nil {
			return err
		}
		headerRLP, err = rlp.EncodeToBytes(header)
		return err
	})
	require.NoError(t, err)
	return hash, headerRLP
}

func TestWitnessCacheStorePublishes(t *testing.T) {
	cache := newWitnessResultCache(96, 0, false, false)
	api := &DebugAPIImpl{witnessCache: cache}

	ch := cache.subscribe()
	defer cache.unsubscribe(ch)

	hash := hashN(0x42)
	result := mkResult()
	api.storeWitness(7, hash, result)

	cached, ok := cache.Get(hash)
	require.True(t, ok, "storeWitness must insert into the cache")
	require.Same(t, result, cached, "the cache must hold the stored result")

	select {
	case push := <-ch:
		require.Equal(t, uint64(7), push.num)
		require.Equal(t, hash, push.hash)
		require.Same(t, result, push.result, "the push must carry the cached result")
	case <-time.After(time.Second):
		t.Fatal("storeWitness must publish to the feed")
	}
}

// TestCacheAddAloneDoesNotPublish names the bypass the build paths are exposed to: the
// promoted LRU Add caches without publishing, so a path that reaches for it directly
// serves witnesses and pushes nothing. store is what couples the two.
func TestCacheAddAloneDoesNotPublish(t *testing.T) {
	cache := newWitnessResultCache(96, 0, false, false)
	ch := cache.subscribe()
	defer cache.unsubscribe(ch)

	hash := hashN(0x77)
	result := mkResult()

	cache.Add(hash, result)
	require.True(t, cache.Contains(hash), "Add caches")
	require.Empty(t, ch, "Add alone must not publish")

	cache.store(9, hash, result)
	require.Len(t, ch, 1, "store caches and publishes")
}

// TestBuildPathsPublish pins the feed hookup on both build paths, durable and
// head-capture. Either one can be refactored to insert into the cache directly
// instead of through store, which stops the push with nothing else failing.
func TestBuildPathsPublish(t *testing.T) {
	t.Run("durable", func(t *testing.T) {
		previousSchema := statecfg.Schema
		statecfg.EnableHistoricalCommitment()
		t.Cleanup(func() { statecfg.Schema = previousSchema })

		m, _, _ := rpcdaemontest.CreateTestExecModule(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
			return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
		}))

		cache := newWitnessResultCache(96, 0, false, false)
		builder := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
		builder.witnessCache = cache

		ch := cache.subscribe()
		defer cache.unsubscribe(ch)

		headerCh := make(chan [][]byte, 8)
		builderDone := make(chan struct{})
		go func() { defer close(builderDone); RunWitnessCacheBuilder(ctx, builder, headerCh) }()
		defer func() { cancel(); <-builderDone }()

		const blockNum = uint64(3)
		hash, headerRLP := buildTestChainHeader(t, m, blockNum)
		headerCh <- [][]byte{headerRLP}

		requireBuildPublished(t, ch, cache, blockNum, hash)
	})

	t.Run("head-capture", func(t *testing.T) {
		ctx := context.Background()
		const buildNum = uint64(6)
		m, pin, hash := insertHeadCaptureChain(t, ctx, buildNum)

		api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
		api.witnessCache = newWitnessResultCache(96, 0, true, true)

		ch := api.witnessCache.subscribe()
		defer api.witnessCache.unsubscribe(ch)

		next := api.buildAndCacheHeadCapture(ctx, pin, buildNum, hash)
		defer next.close()

		requireBuildPublished(t, ch, api.witnessCache, buildNum, hash)
	})
}

// requireBuildPublished asserts a build published (num, hash) exactly once carrying the
// result it cached. A witness that lands in the cache with no push is the bypass this
// guards: the insert went somewhere other than store.
func requireBuildPublished(t *testing.T, ch chan witnessPush, cache *witnessResultCache, num uint64, hash common.Hash) {
	t.Helper()
	select {
	case push := <-ch:
		require.Equal(t, num, push.num)
		require.Equal(t, hash, push.hash)
		cached, ok := cache.Get(hash)
		require.True(t, ok, "a published witness must also be cached")
		require.Same(t, cached, push.result, "the push must carry the cached result")
		require.Empty(t, ch, "one build publishes exactly once")
	case <-time.After(30 * time.Second):
		if cache.Contains(hash) {
			t.Fatal("build cached the witness but never published it: this path inserts without going through store")
		}
		t.Fatal("build path produced no witness at all")
	}
}

func TestDecidePin(t *testing.T) {
	t.Parallel()
	parent := hashN(0x11)
	other := hashN(0x22)
	cases := []struct {
		name                string
		havePin             bool
		pinNum              uint64
		pinHash             common.Hash
		blockNum            uint64
		canonicalParentHash common.Hash
		want                pinVerdict
	}{
		{"no pin yet (cold start)", false, 0, common.Hash{}, 5, parent, pinStale},
		{"pin at B-1 with canonical hash builds", true, 4, parent, 5, parent, pinUsable},
		{"pin lags by two (tip jumped a coalesced gap)", true, 3, parent, 5, parent, pinStale},
		{"pin rolled ahead of the parent", true, 5, parent, 5, parent, pinStale},
		{"pin at B-1 but parent reorged to a new hash", true, 4, other, 5, parent, pinStale},
		{"genesis block has no parent to pin", true, 0, parent, 0, parent, pinStale},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, decidePin(tc.havePin, tc.pinNum, tc.pinHash, tc.blockNum, tc.canonicalParentHash))
		})
	}
}

// TestOpenRollingPin pins the current committed head against a real temporal DB and
// asserts the pin tags that head's number and canonical hash; close is idempotent.
func TestOpenRollingPin(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()

	pin, err := openRollingPin(ctx, m.DB)
	require.NoError(t, err)
	require.NotNil(t, pin)
	t.Cleanup(pin.close)

	roTx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	head, err := stages.GetStageProgress(roTx, stages.Finish)
	require.NoError(t, err)
	require.Equal(t, head, pin.num, "pin tags the committed head")
	wantHash, err := rawdb.ReadCanonicalHash(roTx, head)
	require.NoError(t, err)
	require.Equal(t, wantHash, pin.hash, "pin tags the head's canonical hash")

	pin.close()
	pin.close() // idempotent
}

func TestOpenRollingPinWarmTxsOnlyForV3(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	t.Cleanup(statecfg.SetCommitmentV3(false))
	pin, err := openRollingPin(ctx, m.DB)
	require.NoError(t, err)
	require.NotNil(t, pin)
	t.Cleanup(pin.close)
	require.Empty(t, pin.warm)

	t.Cleanup(statecfg.SetCommitmentV3(true))
	pin, err = openRollingPin(ctx, m.DB)
	require.NoError(t, err)
	require.NotNil(t, pin)
	t.Cleanup(pin.close)
	require.NotEmpty(t, pin.warm)
}

func TestOpenRollingPinWithFullReadTxLimiter(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))
	rawDB := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, log.New()), t.TempDir()).
		RoTxsLimiter(concurrent.NewSemaphore(2)).MustOpen()
	agg := state.NewTest(datadir.New(t.TempDir())).MustOpen(t.Context())
	db, err := temporal.New(rawDB, agg, nil)
	require.NoError(t, err)
	t.Cleanup(db.Close)
	hash := hashN(0x42)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := stages.SaveStageProgress(tx, stages.Finish, 1); err != nil {
			return err
		}
		return rawdb.WriteCanonicalHash(tx, hash, 1)
	}))
	committedTx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer committedTx.Rollback()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	var pin *rollingPin
	var pinErr error
	go func() {
		defer close(done)
		pin, pinErr = openRollingPin(ctx, db)
	}()
	defer func() {
		cancel()
		<-done
		pin.close()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("openRollingPin blocked on optional warm transactions with a full read-tx limiter")
	}
	require.NoError(t, pinErr)
	require.NotNil(t, pin)
	require.NotNil(t, pin.tx)
	require.Equal(t, uint64(1), pin.num)
	require.Equal(t, hash, pin.hash)
	require.Empty(t, pin.warm)
}

type headAdvancingDB struct {
	kv.TemporalRwDB
	advance func(context.Context) error
	opened  int
}

func (db *headAdvancingDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	db.opened++
	if db.opened == 2 {
		if err := db.advance(ctx); err != nil {
			return nil, err
		}
	}
	return db.TemporalRwDB.BeginTemporalRo(ctx) //nolint:gocritic
}

func TestOpenRollingPinDropsWarmTxAtAnotherHead(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	db := &headAdvancingDB{TemporalRwDB: m.DB, advance: func(ctx context.Context) error {
		return m.DB.Update(ctx, func(tx kv.RwTx) error {
			head, err := stages.GetStageProgress(tx, stages.Finish)
			if err != nil {
				return err
			}
			if err := stages.SaveStageProgress(tx, stages.Finish, head+1); err != nil {
				return err
			}
			return rawdb.WriteCanonicalHash(tx, hashN(0x42), head+1)
		})
	}}

	pin, err := openRollingPin(ctx, db)
	require.NoError(t, err)
	require.NotNil(t, pin)
	t.Cleanup(pin.close)
	require.Equal(t, 2, db.opened)
	require.Empty(t, pin.warm)
}

// TestBuildAndCacheHeadCaptureStalePin drives the head-capture build with no held pin.
// The parent-commitment gate rejects it, so nothing is cached and the pin is
// re-established at the committed head for the next block.
func TestBuildAndCacheHeadCaptureStalePin(t *testing.T) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })

	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))

	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	api.witnessCache = newWitnessResultCache(96, 0, true, true)

	const blockNum = uint64(3)
	hash, _ := buildTestChainHeader(t, m, blockNum)

	next := api.buildAndCacheHeadCapture(ctx, nil, blockNum, hash)
	defer next.close()

	require.False(t, api.witnessCache.Contains(hash), "a stale (nil) pin must cache nothing")
	require.Equal(t, 0, api.witnessCache.Len())
	require.NotNil(t, next, "the pin is re-established at the committed head")
}

// TestBuildAndCacheHeadCaptureHappyPath commits blocks 1..B-1, pins that snapshot as
// parent(B), commits B, then builds B's witness head-capture. The pinned-parent build
// must populate the cache and be byte-identical to the durable on-demand build that reads
// the same parent commitment from history.
func TestBuildAndCacheHeadCaptureHappyPath(t *testing.T) {
	previousAssert, previousSchema := dbg.AssertEnabled, statecfg.Schema
	dbg.AssertEnabled = true
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { dbg.AssertEnabled, statecfg.Schema = previousAssert, previousSchema })

	m, testChain := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	ctx := context.Background()
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))

	const buildNum = uint64(6)
	require.NoError(t, m.InsertChain(testChain.Slice(0, int(buildNum)-1)))

	pin, err := openRollingPin(ctx, m.DB)
	require.NoError(t, err)
	require.NotNil(t, pin)
	t.Cleanup(pin.close)
	require.Equal(t, buildNum-1, pin.num, "pin sits one block behind the block to build")

	require.NoError(t, m.InsertChain(testChain.Slice(int(buildNum)-1, int(buildNum))))

	hash, _ := buildTestChainHeader(t, m, buildNum)

	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	api.witnessCache = newWitnessResultCache(96, 0, true, true)

	onDemand := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	bn := rpc.BlockNumber(buildNum)
	want, err := onDemand.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil, nil)
	require.NoError(t, err, "durable on-demand build must succeed")

	next := api.buildAndCacheHeadCapture(ctx, pin, buildNum, hash)
	defer next.close()

	cached, ok := api.witnessCache.Get(hash)
	require.True(t, ok, "head-capture build must populate the cache")

	wantBytes, err := jsonstream.Marshal(want)
	require.NoError(t, err)
	gotBytes, err := jsonstream.Marshal(cached)
	require.NoError(t, err)
	require.Equal(t, wantBytes, gotBytes, "head-capture witness must match the durable on-demand build")
}

func TestRunWitnessCacheBuilderParentReadsByVariant(t *testing.T) {
	for _, tc := range []struct {
		name        string
		v3          bool
		headCapture bool
	}{
		{name: "legacy", headCapture: true},
		{name: "v3", v3: true, headCapture: true},
		{name: "v3 durable", v3: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			commitmentdb.WantParentReads(false)
			cache := newWitnessResultCache(1, 0, tc.headCapture, tc.headCapture)
			header, hash := encodeSyntheticHeader(t, 1)
			cache.Add(hash, &ExecutionWitnessResult{})
			dbg := &DebugAPIImpl{witnessCache: cache}
			headerCh := make(chan [][]byte, 1)
			headerCh <- [][]byte{header}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan struct{})
			go func() {
				RunWitnessCacheBuilder(ctx, dbg, headerCh)
				close(done)
			}()
			require.Eventually(t, func() bool { return len(headerCh) == 0 }, time.Second, time.Millisecond)
			require.Equal(t, tc.v3 && tc.headCapture, commitmentdb.ParentReadsWanted())
			cancel()
			select {
			case <-done:
				require.False(t, commitmentdb.ParentReadsWanted())
			case <-time.After(time.Second):
				t.Fatal("builder did not stop")
			}
		})
	}
}

func TestBuildAndCacheHeadCaptureReadsParentRecords(t *testing.T) {
	t.Cleanup(func() { commitmentdb.PublishParentRecords(nil) })
	m, testChain := newV3HistoryTestExecModule(t)
	ctx := context.Background()
	const buildNum = uint64(6)
	require.NoError(t, m.InsertChain(testChain.Slice(0, int(buildNum)-1)))
	parentHash, _ := buildTestChainHeader(t, m, buildNum-1)
	parentTx := func() kv.TemporalTx {
		tx, err := m.DB.BeginTemporalRo(ctx)
		require.NoError(t, err)
		t.Cleanup(tx.Rollback)
		return tx
	}
	pinA, recsA, pinB := parentTx(), parentTx(), parentTx()
	require.NoError(t, m.InsertChain(testChain.Slice(int(buildNum)-1, int(buildNum))))
	hash, _ := buildTestChainHeader(t, m, buildNum)

	onDemand := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	bn := rpc.BlockNumber(buildNum)
	want, err := onDemand.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil, nil)
	require.NoError(t, err)
	wantBytes, err := jsonstream.Marshal(want)
	require.NoError(t, err)

	build := func(pinTx kv.TemporalTx, get func(k []byte) ([]byte, kv.Step, bool)) (*ExecutionWitnessResult, bool) {
		commitmentdb.PublishParentRecords(&commitmentdb.ParentRecords{BlockNum: buildNum, BlockHash: hash, ParentHash: parentHash, Get: get})
		committedTx, err := m.DB.BeginTemporalRo(ctx)
		require.NoError(t, err)
		defer committedTx.Rollback()
		api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
		api.witnessCache = newWitnessResultCache(96, 0, true, true)
		api.tryHeadCaptureBuild(ctx, committedTx, &rollingPin{tx: pinTx, num: buildNum - 1, hash: parentHash}, buildNum, hash)
		return api.witnessCache.Get(hash)
	}

	served := 0
	parentGet := func(k []byte) ([]byte, kv.Step, bool) {
		v, step, err := recsA.GetLatest(kv.CommitmentDomain, k, kv.GetLatestOptions{})
		require.NoError(t, err)
		served++
		return v, step, true
	}
	got, ok := build(pinA, parentGet)
	require.True(t, ok, "a build over correct parent records is cached")
	require.NotZero(t, served, "the build reads commitment through the parent records")
	gotBytes, err := jsonstream.Marshal(got)
	require.NoError(t, err)
	require.Equal(t, wantBytes, gotBytes, "the witness over parent records matches the durable build")

	_, ok = build(pinB, func(k []byte) ([]byte, kv.Step, bool) { return []byte{0x01, 0x02}, 0, true })
	require.False(t, ok, "wrong parent records fail a gate and cache nothing")
}

// TestNewWitnessCacheBuilderAPISelectsMode pins that the head-capture argument routes
// straight into the shared cache's mode fields: head-capture construction yields a
// cache-only, head-capture cache; durable construction yields a recompute-capable one.
func TestNewWitnessCacheBuilderAPISelectsMode(t *testing.T) {
	m, _ := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	cfg := &httpcfg.HttpCfg{WitnessCacheBlocks: 8, Dirs: m.Dirs}

	headCapture, hcImpl := NewWitnessCacheBuilderAPI(true, true, m.DB, nil, nil, m.StateCache, m.BlockReader, cfg, m.Engine)
	require.NotNil(t, headCapture)
	require.NotNil(t, hcImpl)
	require.True(t, headCapture.HeadCapture(), "head-capture construction must set HeadCapture")
	require.True(t, headCapture.CacheOnly(), "head-capture construction must set CacheOnly")

	durable, durImpl := NewWitnessCacheBuilderAPI(true, false, m.DB, nil, nil, m.StateCache, m.BlockReader, cfg, m.Engine)
	require.NotNil(t, durable)
	require.NotNil(t, durImpl)
	require.False(t, durable.HeadCapture(), "durable construction must stay recompute-capable")
	require.False(t, durable.CacheOnly(), "durable construction must stay recompute-capable")
}

// TestWitnessCacheBuilderParity drives the full builder path against the test exec
// module and asserts the cached witness bytes are identical to the on-demand build.
func TestWitnessCacheBuilderParity(t *testing.T) {
	runCommitmentV3Tests(t, testWitnessCacheBuilderParity)
}

func testWitnessCacheBuilderParity(t *testing.T, v3 bool) {
	previousAssert, previousSchema := dbg.AssertEnabled, statecfg.Schema
	dbg.AssertEnabled = true
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { dbg.AssertEnabled, statecfg.Schema = previousAssert, previousSchema })

	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	})
	require.NoError(t, err)
	requireCommitmentVariant(t, m, v3)

	onDemand := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})

	cache := newWitnessResultCache(96, 0, false, false)
	builder := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	builder.witnessCache = cache

	headerCh := make(chan [][]byte, 8)
	builderDone := make(chan struct{})
	go func() { defer close(builderDone); RunWitnessCacheBuilder(ctx, builder, headerCh) }()
	// Join the builder before the test module's DB is torn down so no in-flight build
	// touches a closed DB under -race.
	defer func() { cancel(); <-builderDone }()

	const blockNum = uint64(3)
	hash, headerRLP := buildTestChainHeader(t, m, blockNum)

	headerCh <- [][]byte{headerRLP}

	var cached *ExecutionWitnessResult
	require.Eventually(t, func() bool {
		cached, _ = cache.Get(hash)
		return cached != nil
	}, 30*time.Second, 20*time.Millisecond, "builder must populate the cache")

	bn := rpc.BlockNumber(blockNum)
	want, err := onDemand.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil, nil)
	require.NoError(t, err)

	// Compare the served form: the cache stores a shell carrying only pre-marshaled
	// bytes, so MarshalFastJSONTo is what a hit serves.
	wantBytes, err := jsonstream.Marshal(want)
	require.NoError(t, err)
	gotBytes, err := jsonstream.Marshal(cached)
	require.NoError(t, err)
	require.Equal(t, wantBytes, gotBytes, "builder-path witness must be byte-identical to on-demand")
}

func TestBuildAndCacheJoinsRunningBuild(t *testing.T) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })

	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	const blockNum = uint64(3)
	hash, _ := buildTestChainHeader(t, m, blockNum)

	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	api.witnessCache = newWitnessResultCache(96, 0, false, false)
	running := mkResult()
	registerFinishedBuild(api.witnessCache, hash, running)

	samplesBefore := buildDurationSamples(t)
	require.True(t, api.buildAndCache(ctx, blockNum, hash))
	cached, ok := api.witnessCache.Get(hash)
	require.True(t, ok)
	require.Same(t, running, cached, "the builder must cache the running build's result, not build again")
	require.Equal(t, samplesBefore+1, buildDurationSamples(t), "a joined build must still record its duration")
}

func buildDurationSamples(t *testing.T) uint64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, witnessCacheBuildDuration.Write(&m))
	return m.GetHistogram().GetSampleCount()
}

func TestWitnessCacheBuildsDefaultPBT(t *testing.T) {
	var pin *rollingPin
	var block4Hash common.Hash
	api, m := pbinWitnessFixtureWithHook(t, 20, func(m *execmoduletester.ExecModuleTester, pack *blockgen.ChainPack) error {
		if err := m.InsertChain(pack.Slice(0, 3)); err != nil {
			return err
		}
		var err error
		pin, err = openRollingPin(t.Context(), m.DB)
		if err != nil {
			return err
		}
		block4Hash = pack.Blocks[3].Hash()
		return m.InsertChain(pack.Slice(3, 4))
	})
	t.Cleanup(func() { pin.close() })

	api.witnessCache = newWitnessResultCache(96, 0, false, false)
	ctx := t.Context()
	var block3Hash common.Hash
	require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
		var err error
		block3Hash, _, err = m.BlockReader.CanonicalHash(ctx, tx, 3)
		return err
	}))
	failuresBefore := witnessCacheBuildFailOtherCounter.GetValueUint64()
	require.True(t, api.buildAndCache(ctx, 3, block3Hash))
	require.Equal(t, failuresBefore, witnessCacheBuildFailOtherCounter.GetValueUint64())
	require.True(t, api.witnessCache.Contains(block3Hash))

	committedTx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer committedTx.Rollback()
	require.True(t, api.tryHeadCaptureBuild(ctx, committedTx, pin, 4, block4Hash))
	require.Equal(t, failuresBefore, witnessCacheBuildFailOtherCounter.GetValueUint64())
	require.True(t, api.witnessCache.Contains(block4Hash))
}

func TestBuildAndCacheHeadCaptureJoinsRunningBuild(t *testing.T) {
	ctx := context.Background()
	const buildNum = uint64(6)
	m, pin, hash := insertHeadCaptureChain(t, ctx, buildNum)

	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	api.witnessCache = newWitnessResultCache(96, 0, true, true)
	running := mkResult()
	registerFinishedBuild(api.witnessCache, hash, running)

	samplesBefore := buildDurationSamples(t)
	next := api.buildAndCacheHeadCapture(ctx, pin, buildNum, hash)
	defer next.close()
	cached, ok := api.witnessCache.Get(hash)
	require.True(t, ok)
	require.Same(t, running, cached, "the head-capture builder must cache the running build's result, not build again")
	require.Equal(t, samplesBefore+1, buildDurationSamples(t), "a joined build must still record its duration")
}

// insertHeadCaptureChain enables historical commitment, builds a module with no inserted
// blocks, commits blocks 1..buildNum-1, pins that snapshot as parent(buildNum), then commits
// buildNum. It returns the module, the still-open parent pin, and buildNum's canonical hash —
// the shared setup for the head-capture builder tests.
func insertHeadCaptureChain(t *testing.T, ctx context.Context, buildNum uint64) (*execmoduletester.ExecModuleTester, *rollingPin, common.Hash) {
	t.Helper()
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })

	m, testChain := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))

	require.NoError(t, m.InsertChain(testChain.Slice(0, int(buildNum)-1)))
	pin, err := openRollingPin(ctx, m.DB)
	require.NoError(t, err)
	require.NotNil(t, pin)
	t.Cleanup(pin.close)
	require.Equal(t, buildNum-1, pin.num, "pin sits one block behind the block to build")

	require.NoError(t, m.InsertChain(testChain.Slice(int(buildNum)-1, int(buildNum))))
	hash, _ := buildTestChainHeader(t, m, buildNum)
	return m, pin, hash
}

// writeForkHeader stores a non-canonical fork header at height num (a copy of the canonical
// one with a perturbed Extra) and returns its hash, which resolves by-hash to num but is not
// canonical there — a reorged-out sibling.
func writeForkHeader(t *testing.T, ctx context.Context, m *execmoduletester.ExecModuleTester, num uint64) common.Hash {
	t.Helper()
	var hdr *types.Header
	require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
		var err error
		hdr, err = m.BlockReader.HeaderByNumber(ctx, tx, num)
		return err
	}))
	require.NotNil(t, hdr)
	fork := types.CopyHeader(hdr)
	fork.Extra = append(append([]byte{}, fork.Extra...), 0xff)
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteHeader(tx, fork)
	}))
	return fork.Hash()
}

// TestBuildAndCacheHeadCaptureReorgDropsLosingFork drives the head-capture builder against a
// losing-fork head: a non-canonical hash at height B is dropped at the committed-head
// canonical gate, caching nothing and leaving the pin intact, while the winning canonical
// hash — built with that same pin — is cached. A by-hash request for the reorged-out sibling
// then returns the typed reorged-away error, never the resident winning entry.
func TestBuildAndCacheHeadCaptureReorgDropsLosingFork(t *testing.T) {
	ctx := context.Background()
	const buildNum = uint64(6)
	m, pin, canonHash := insertHeadCaptureChain(t, ctx, buildNum)

	forkHash := writeForkHeader(t, ctx, m, buildNum)
	require.NotEqual(t, canonHash, forkHash)

	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	api.witnessCache = newWitnessResultCache(96, 0, true, true)

	pinAfterLosing := api.buildAndCacheHeadCapture(ctx, pin, buildNum, forkHash)
	require.Same(t, pin, pinAfterLosing, "a losing-fork head is dropped before the pin is consumed")
	require.False(t, api.witnessCache.Contains(forkHash), "a losing-fork hash is never cached")
	require.Equal(t, 0, api.witnessCache.Len(), "the canonical gate caches nothing for a losing fork")

	next := api.buildAndCacheHeadCapture(ctx, pinAfterLosing, buildNum, canonHash)
	defer next.close()
	require.True(t, api.witnessCache.Contains(canonHash), "the winning canonical hash is cached")
	require.False(t, api.witnessCache.Contains(forkHash), "the losing fork stays absent")

	_, err := api.ExecutionWitness(ctx, rpc.BlockNumberOrHashWithHash(forkHash, false), nil, nil)
	require.ErrorIs(t, err, errWitnessReorgedAway, "a by-hash request for the reorged-out sibling is out-of-window, never served")
}

// TestHeadCaptureBuildIsRootNeutral asserts the head-capture build path is read-only: a full
// build against a valid pin leaves the committed commitment plane (Finish stage and the
// commitment-state latest) byte-identical, so it can never perturb the canonical root.
func TestHeadCaptureBuildIsRootNeutral(t *testing.T) {
	ctx := context.Background()
	const buildNum = uint64(6)
	m, pin, hash := insertHeadCaptureChain(t, ctx, buildNum)

	beforeFinish, beforeState := readCommittedCommitmentState(t, ctx, m.DB)

	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	api.witnessCache = newWitnessResultCache(96, 0, true, true)

	next := api.buildAndCacheHeadCapture(ctx, pin, buildNum, hash)
	defer next.close()
	require.True(t, api.witnessCache.Contains(hash), "sanity: the head-capture build must succeed")

	afterFinish, afterState := readCommittedCommitmentState(t, ctx, m.DB)
	require.Equal(t, beforeFinish, afterFinish, "the read-only builder must not advance the Finish stage")
	require.Equal(t, beforeState, afterState, "the read-only builder must not write to the canonical commitment domain")
}

// readCommittedCommitmentState reads the committed head's Finish stage and the
// commitment-domain latest state key through a fresh RO tx.
func readCommittedCommitmentState(t *testing.T, ctx context.Context, db kv.TemporalRoDB) (uint64, []byte) {
	t.Helper()
	tx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	finish, err := stages.GetStageProgress(tx, stages.Finish)
	require.NoError(t, err)
	state, _, err := tx.GetLatest(kv.CommitmentDomain, commitment.KeyCommitmentState, kv.GetLatestOptions{})
	require.NoError(t, err)
	return finish, bytes.Clone(state)
}

// TestRollingPinStableUnderTipAdvance is the mmap-pin race/soak guard (run under -race):
// while the rolling pin is held, a writer advances the tip and fresh RO readers churn
// independent snapshots. The held pin must keep resolving its original committed snapshot —
// Finish, canonical hash, and commitment-state latest all unchanged — with no use-after-free.
func TestRollingPinStableUnderTipAdvance(t *testing.T) {
	previousSchema := statecfg.Schema
	statecfg.EnableHistoricalCommitment()
	t.Cleanup(func() { statecfg.Schema = previousSchema })

	m, testChain := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	ctx := context.Background()
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))

	const pinAt = uint64(4)
	require.NoError(t, m.InsertChain(testChain.Slice(0, int(pinAt))))
	pin, err := openRollingPin(ctx, m.DB)
	require.NoError(t, err)
	require.NotNil(t, pin)
	t.Cleanup(pin.close)
	require.Equal(t, pinAt, pin.num)

	baseHash, err := rawdb.ReadCanonicalHash(pin.tx, pinAt)
	require.NoError(t, err)
	baseState, _, err := pin.tx.GetLatest(kv.CommitmentDomain, commitment.KeyCommitmentState, kv.GetLatestOptions{})
	require.NoError(t, err)
	baseState = bytes.Clone(baseState)

	stop := make(chan struct{})
	errCh := make(chan error, 2)

	// Reader of the held pin: the pin owns its tx, so only this goroutine touches pin.tx.
	go func() {
		for {
			select {
			case <-stop:
				errCh <- nil
				return
			default:
			}
			finish, e := stages.GetStageProgress(pin.tx, stages.Finish)
			if e != nil {
				errCh <- e
				return
			}
			if finish != pinAt {
				errCh <- fmt.Errorf("held pin Finish drifted to %d, want %d", finish, pinAt)
				return
			}
			h, e := rawdb.ReadCanonicalHash(pin.tx, pinAt)
			if e != nil {
				errCh <- e
				return
			}
			if h != baseHash {
				errCh <- fmt.Errorf("held pin canonical hash drifted at %d", pinAt)
				return
			}
			s, _, e := pin.tx.GetLatest(kv.CommitmentDomain, commitment.KeyCommitmentState, kv.GetLatestOptions{})
			if e != nil {
				errCh <- e
				return
			}
			if !bytes.Equal(s, baseState) {
				errCh <- fmt.Errorf("held pin commitment-state latest drifted")
				return
			}
		}
	}()

	// Fresh readers churn independent snapshots concurrently with the writer.
	go func() {
		for {
			select {
			case <-stop:
				errCh <- nil
				return
			default:
			}
			// Rolled back explicitly at the end of each iteration; a deferred rollback
			// would accumulate across the loop and is inapplicable here.
			rtx, e := m.DB.BeginTemporalRo(ctx) //nolint:gocritic
			if e != nil {
				errCh <- e
				return
			}
			_, e = stages.GetStageProgress(rtx, stages.Finish)
			rtx.Rollback()
			if e != nil {
				errCh <- e
				return
			}
		}
	}()

	// Advance the tip (sole writer) while the pin is held and both readers run.
	for b := int(pinAt); b < int(pinAt)+3; b++ {
		require.NoError(t, m.InsertChain(testChain.Slice(b, b+1)))
	}
	close(stop)
	require.NoError(t, <-errCh)
	require.NoError(t, <-errCh)

	finish, err := stages.GetStageProgress(pin.tx, stages.Finish)
	require.NoError(t, err)
	require.Equal(t, pinAt, finish, "the held pin still resolves its original snapshot after the churn")
}

// A panic in the build pipeline must be contained so the builder goroutine (which runs in an
// errgroup with no recover) degrades to a cache-miss instead of crashing the node.
func TestRecoverWitnessBuildContainsPanic(t *testing.T) {
	require.NotPanics(t, func() {
		defer recoverWitnessBuild(42)
		panic("simulated build pipeline panic")
	})
}

type panicGetTx struct {
	kv.TemporalTx
	rolledBack bool
}

func (tx *panicGetTx) GetOne(string, []byte) ([]byte, error) { panic("boom") }
func (tx *panicGetTx) Rollback()                             { tx.rolledBack = true }

type panicGetDB struct {
	kv.TemporalRoDB
	tx *panicGetTx
}

func (db panicGetDB) BeginTemporalRo(context.Context) (kv.TemporalTx, error) { return db.tx, nil }

func TestWaitCommittedHeadPanicRollsBack(t *testing.T) {
	tx := &panicGetTx{}
	require.Panics(t, func() { _, _, _ = waitCommittedHead(context.Background(), panicGetDB{tx: tx}, 1, common.Hash{}) })
	require.True(t, tx.rolledBack)
}

func newV3HistoryTestExecModule(t *testing.T) (*execmoduletester.ExecModuleTester, *blockgen.ChainPack) {
	t.Helper()
	t.Cleanup(statecfg.SetCommitmentV3(true))
	statecfg.EnableHistoricalCommitment()

	m, testChain := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	require.NoError(t, m.DB.Update(context.Background(), func(tx kv.RwTx) error {
		return rawdb.WriteDBCommitmentHistoryEnabled(tx, true)
	}))
	return m, testChain
}

func TestHeadCaptureOverParentRecordsMatchesDurablePerBlock(t *testing.T) {
	previousAssert := dbg.AssertEnabled
	t.Cleanup(func() { dbg.AssertEnabled = previousAssert })
	dbg.AssertEnabled = true
	commitmentdb.WantParentReads(true)
	t.Cleanup(func() { commitmentdb.WantParentReads(false) })
	t.Cleanup(func() { commitmentdb.PublishParentRecords(nil) })
	m, testChain := newV3HistoryTestExecModule(t)
	runHeadCaptureOverParentRecords(t, m, testChain)

	t.Run("collapse chain", func(t *testing.T) {
		golden := newWitnessGoldenRun(t)
		runHeadCaptureOverParentRecords(t, golden.m, golden.chain)
	})
}

func runHeadCaptureOverParentRecords(t *testing.T, m *execmoduletester.ExecModuleTester, testChain *blockgen.ChainPack) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, m.InsertChain(testChain.Slice(0, 1)))

	used := witnessCacheParentRecordsCounter.GetValueUint64()
	stateHits := witnessCacheParentStateHitCounter.GetValueUint64()
	warmed := witnessCacheWarmRecordsCounter.GetValueUint64()
	onDemand := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	traces := 0
	for n := uint64(2); n <= uint64(testChain.Length()); n++ {
		pin, err := openRollingPin(ctx, m.DB)
		require.NoError(t, err)
		require.NotNil(t, pin)
		t.Cleanup(pin.close)
		require.NoError(t, m.InsertChain(testChain.Slice(int(n)-1, int(n))), "block %d", n)
		hash, _ := buildTestChainHeader(t, m, n)
		parentHash, _ := buildTestChainHeader(t, m, n-1)
		if r := commitmentdb.ParentRecordsFor(n, hash, parentHash); r != nil {
			traces++
		}
		if n%2 == 1 {
			commitmentdb.PublishParentRecords(nil)
		}

		api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
		api.witnessCache = newWitnessResultCache(96, 0, true, true)
		func() {
			committedTx, err := m.DB.BeginTemporalRo(ctx)
			require.NoError(t, err)
			defer committedTx.Rollback()
			api.tryHeadCaptureBuild(ctx, committedTx, pin, n, hash)
		}()
		pin.close()
		got, ok := api.witnessCache.Get(hash)
		require.True(t, ok, "block %d head-capture build", n)

		bn := rpc.BlockNumber(n)
		want, err := onDemand.ExecutionWitness(ctx, rpc.BlockNumberOrHash{BlockNumber: &bn}, nil, nil)
		require.NoError(t, err)
		wantBytes, err := jsonstream.Marshal(want)
		require.NoError(t, err)
		gotBytes, err := jsonstream.Marshal(got)
		require.NoError(t, err)
		require.Equal(t, wantBytes, gotBytes, "block %d", n)
	}
	require.Positive(t, witnessCacheParentRecordsCounter.GetValueUint64()-used, "head-capture builds read the published records")
	require.Positive(t, traces, "some blocks enable the head-capture trace")
	require.Positive(t, witnessCacheParentStateHitCounter.GetValueUint64()-stateHits, "head-capture re-execution reads the validation's parent state")
	require.Positive(t, witnessCacheWarmRecordsCounter.GetValueUint64()-warmed, "head-capture warms accessed paths the validation's records miss")
}

func TestHeadCaptureWarmPanicIsContained(t *testing.T) {
	t.Cleanup(func() { commitmentdb.PublishParentRecords(nil) })
	m, testChain := newV3HistoryTestExecModule(t)
	ctx := context.Background()
	require.NoError(t, m.InsertChain(testChain.Slice(0, 1)))
	pin, err := openRollingPin(ctx, m.DB)
	require.NoError(t, err)
	t.Cleanup(pin.close)
	require.NotEmpty(t, pin.warm, "the pin opens warm txs")
	require.NoError(t, m.InsertChain(testChain.Slice(1, 2)))
	hash, _ := buildTestChainHeader(t, m, 2)
	parentHash, _ := buildTestChainHeader(t, m, 1)
	var panicked atomic.Bool
	commitmentdb.PublishParentRecords(&commitmentdb.ParentRecords{BlockNum: 2, BlockHash: hash, ParentHash: parentHash, Get: func([]byte) ([]byte, kv.Step, bool) {
		if panicked.CompareAndSwap(false, true) {
			panic("simulated parent records panic")
		}
		return nil, 0, false
	}})
	failed := witnessCacheBuildFailOtherCounter.GetValueUint64()

	api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
	api.witnessCache = newWitnessResultCache(96, 0, true, true)
	committedTx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer committedTx.Rollback()
	require.False(t, api.tryHeadCaptureBuild(ctx, committedTx, pin, 2, hash), "a warm worker panic fails the build")
	_, ok := api.witnessCache.Get(hash)
	require.False(t, ok)
	require.Equal(t, failed+1, witnessCacheBuildFailOtherCounter.GetValueUint64(), "the failed build is counted once")
}

func TestHeadCaptureWarmedRecordsMatchPinnedState(t *testing.T) {
	m, testChain := newV3HistoryTestExecModule(t)
	require.NoError(t, m.InsertChain(testChain.Slice(0, 2)))
	pin, err := openRollingPin(t.Context(), m.DB)
	require.NoError(t, err)
	t.Cleanup(pin.close)
	accessed := &accessedState{Addresses: map[common.Address]struct{}{}, Storage: map[common.Address]map[common.Hash]struct{}{}}
	for _, domain := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain} {
		it, err := pin.tx.Debug().RangeLatest(domain, nil, nil, kv.Unlim)
		require.NoError(t, err)
		for it.HasNext() {
			key, _, err := it.Next()
			require.NoError(t, err)
			addr := common.BytesToAddress(key[:20])
			accessed.Addresses[addr] = struct{}{}
			if domain == kv.StorageDomain {
				if accessed.Storage[addr] == nil {
					accessed.Storage[addr] = map[common.Hash]struct{}{}
				}
				accessed.Storage[addr][common.BytesToHash(key[20:])] = struct{}{}
			}
		}
		it.Close()
	}
	hc := &headCaptureSource{pinnedParentTx: pin.tx, warmTxs: pin.warm}
	hc.warmPaths(accessed)
	reader := hc.recordReader()
	count, live := 0, 0
	hc.warm.Range(func(key, _ any) bool {
		k := []byte(key.(string))
		want, step, err := pin.tx.GetLatest(kv.CommitmentDomain, k, kv.GetLatestOptions{})
		require.NoError(t, err)
		got, gotStep, ok := reader.Get(k)
		require.True(t, ok, "warmed key %x", k)
		require.Equal(t, want, got, "warmed key %x", k)
		require.Equal(t, step, gotStep)
		count++
		if len(want) != 0 {
			live++
		}
		return true
	})
	require.Positive(t, count)
	require.Positive(t, live)
}
