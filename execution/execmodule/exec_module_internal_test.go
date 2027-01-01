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

package execmodule

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/c2h5oh/datasize"
	mapset "github.com/deckarep/golang-set/v3"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/blockmetrics"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

type headerNumberErrorReader struct {
	dbservices.FullBlockReader
	err error
}

func TestBlockEndStateWithoutHistory(t *testing.T) {
	for _, domain := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain} {
		t.Run(domain.String(), func(t *testing.T) {
			db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
			tx, err := db.BeginTemporalRo(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
			require.NoError(t, err)
			defer sd.Close()
			sd.SetInMemHistoryReads(false)
			changes := &changeset.StateChangeSet{}
			sd.SetChangesetAccumulator(changes)
			key := make([]byte, 20)
			if domain == kv.StorageDomain {
				key = make([]byte, 52)
			}
			v1, v2 := []byte{1}, []byte{2}
			if domain == kv.AccountsDomain {
				v1 = accounts.SerialiseV3(&accounts.Account{Nonce: 1, CodeHash: accounts.EmptyCodeHash})
				v2 = accounts.SerialiseV3(&accounts.Account{Nonce: 2, CodeHash: accounts.EmptyCodeHash})
			}
			sd.SetTxNum(1)
			require.NoError(t, sd.DomainPut(domain, tx, key, v1, 1, nil))
			sd.SetTxNum(2)
			require.NoError(t, sd.DomainPut(domain, tx, key, v2, 2, v1))

			copied, err := newBlockEndState(sd, changes, 3)
			require.NoError(t, err)
			value, ok, err := copied.GetAsOf(domain, key, 3)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, v2, value)

			sd.SetTxNum(3)
			require.NoError(t, sd.DomainDel(domain, tx, key, 3, v2))
			deleted, err := newBlockEndState(sd, changes, 4)
			require.NoError(t, err)
			value, ok, err = deleted.GetAsOf(domain, key, 4)
			require.NoError(t, err)
			require.True(t, ok)
			require.Empty(t, value)
		})
	}
}

func (r headerNumberErrorReader) HeaderNumber(context.Context, kv.Getter, common.Hash) (*uint64, error) {
	return nil, r.err
}

type emptyStageProgressTx struct {
	kv.TemporalRwTx
}

func (emptyStageProgressTx) GetOne(string, []byte) ([]byte, error) {
	return nil, nil
}

type sideForkReader struct {
	dbservices.FullBlockReader
	canonicalHash common.Hash
	forkHeader    *types.Header
	forkBody      *types.Body
}

// viewedBlock is a block the tests' databases and block readers do not hold until a test commits it.
var viewedBlock = types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(1)}, nil)

func (e *ExecModule) ModuleFree() bool {
	if !e.semaphore.TryAcquire(1) {
		return false
	}
	e.semaphore.Release(1)
	return true
}

func TestInsertBlockChecksRejectionUnderSemaphore(t *testing.T) {
	module := &ExecModule{semaphore: semaphore.NewWeighted(1)}
	rejected := errors.New("block rejected")
	_, err := module.InsertBlockWithCheck(t.Context(), viewedBlock, func() error {
		require.False(t, module.ModuleFree(), "forkchoice must be excluded until insertion finishes")
		return rejected
	})
	require.ErrorIs(t, err, rejected)
	require.True(t, module.ModuleFree())
}

// The payload witness view runs under the engine lock, so a module that stays busy must not make it wait longer than its wait.
func TestValidateChainAndViewGivesUpOnABusyModule(t *testing.T) {
	module := &ExecModule{db: temporaltest.NewTestDB(t, datadir.New(t.TempDir())), semaphore: semaphore.NewWeighted(1), blockReader: sideForkReader{}, logger: log.New()}
	require.NoError(t, module.semaphore.Acquire(t.Context(), 1))
	t.Cleanup(func() { module.semaphore.Release(1) })

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	result, _, err := module.ValidateChainAndView(ctx, viewedBlock, 10*time.Millisecond, func(kv.TemporalTx, kv.TemporalGetter) error { return nil })
	require.NoError(t, err)
	require.Equal(t, ExecutionStatusBusy, result.ValidationStatus)
}

// A Ready probe or a background commit holds the module only briefly, so the view waits for it.
func TestValidateChainAndViewWaitsForTheModule(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	synctest.Test(t, func(t *testing.T) {
		module := &ExecModule{db: db, semaphore: semaphore.NewWeighted(1), forkValidator: &ForkValidator{}, blockReader: sideForkReader{forkHeader: &types.Header{}}, logger: log.New()}
		require.NoError(t, module.semaphore.Acquire(t.Context(), 1))
		var released atomic.Bool
		time.AfterFunc(10*time.Millisecond, func() {
			released.Store(true)
			module.semaphore.Release(1)
		})

		result, _, err := module.ValidateChainAndView(t.Context(), viewedBlock, time.Second, func(kv.TemporalTx, kv.TemporalGetter) error { return nil })
		require.NoError(t, err)
		require.True(t, released.Load())
		require.Equal(t, ExecutionStatusMissingSegment, result.ValidationStatus)
	})
}

// A forkchoice update is answered before its commit, which can land while the view waits for the module.
func TestValidateChainAndViewFindsABlockCommittedWhileItWaits(t *testing.T) {
	for _, tc := range []struct {
		name          string
		releaseModule bool
	}{
		{"the module stays busy", false},
		{"the module is released after the commit", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
			synctest.Test(t, func(t *testing.T) {
				module := &ExecModule{db: db, semaphore: semaphore.NewWeighted(1), forkValidator: &ForkValidator{}, blockReader: sideForkReader{canonicalHash: viewedBlock.Hash(), forkHeader: &types.Header{}}, logger: log.New()}
				require.NoError(t, module.semaphore.Acquire(t.Context(), 1))
				committed := make(chan error, 1)
				go func() {
					time.Sleep(10 * time.Millisecond)
					committed <- db.Update(t.Context(), func(tx kv.RwTx) error {
						return errors.Join(
							rawdb.WriteHeaderNumber(tx, viewedBlock.Hash(), 1),
							rawdb.WriteCanonicalHash(tx, viewedBlock.Hash(), 1),
							stages.SaveStageProgress(tx, stages.Execution, 1),
						)
					})
					if tc.releaseModule {
						module.semaphore.Release(1)
					}
				}()

				result, _, err := module.ValidateChainAndView(t.Context(), viewedBlock, time.Second, func(kv.TemporalTx, kv.TemporalGetter) error { return nil })
				require.NoError(t, err)
				require.NoError(t, <-committed)
				if !tc.releaseModule {
					module.semaphore.Release(1)
				}
				require.Equal(t, ExecutionStatusSuccess, result.ValidationStatus)
				require.Equal(t, viewedBlock.Hash(), result.LatestValidHash)
			})
		})
	}
}

// frozenBlockReader serves viewedBlock as a canonical block from snapshots, whose database entries are pruned. A
// lookup by hash alone panics: it would search every snapshot file.
type frozenBlockReader struct {
	dbservices.FullBlockReader
}

func (frozenBlockReader) IsCanonical(_ context.Context, _ kv.Getter, hash common.Hash, number uint64) (bool, error) {
	return hash == viewedBlock.Hash() && number == viewedBlock.NumberU64(), nil
}

// A committed block in snapshots is VALID without the module, so a payload witness falls back to commitment history.
func TestValidateChainAndViewFindsACommittedBlockInSnapshots(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Execution, 1000)
	}))
	module := &ExecModule{db: db, semaphore: semaphore.NewWeighted(1), blockReader: frozenBlockReader{}, logger: log.New()}
	require.NoError(t, module.semaphore.Acquire(t.Context(), 1))
	t.Cleanup(func() { module.semaphore.Release(1) })

	result, view, err := module.ValidateChainAndView(t.Context(), viewedBlock, 10*time.Millisecond, func(kv.TemporalTx, kv.TemporalGetter) error { return nil })
	require.NoError(t, err)
	require.Nil(t, view)
	require.Equal(t, ExecutionStatusSuccess, result.ValidationStatus)
	require.Equal(t, viewedBlock.Hash(), result.LatestValidHash)
}

func TestDrainWaitsForInFlightExecution(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		module := &ExecModule{semaphore: semaphore.NewWeighted(1)}
		require.NoError(t, module.semaphore.Acquire(t.Context(), 1))
		release := sync.OnceFunc(func() { module.semaphore.Release(1) })
		defer release()

		drained := make(chan struct{})
		go func() {
			module.Drain()
			close(drained)
		}()
		synctest.Wait()
		select {
		case <-drained:
			t.Fatal("drain returned while execution was still active")
		default:
		}

		release()
		<-drained
	})
}

func TestPruneWaitsForExecution(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		module := &ExecModule{semaphore: semaphore.NewWeighted(1)}
		require.NoError(t, module.semaphore.Acquire(t.Context(), 1))
		defer module.semaphore.Release(1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() {
			_, err := module.Prune(ctx)
			result <- err
		}()
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("prune returned while execution was still active: %v", err)
		default:
		}
		cancel()
		require.ErrorIs(t, <-result, context.Canceled)
	})
}

func (r sideForkReader) IsCanonical(_ context.Context, _ kv.Getter, hash common.Hash, _ uint64) (bool, error) {
	return hash == r.canonicalHash, nil
}

func (r sideForkReader) Header(_ context.Context, _ kv.Getter, hash common.Hash, _ uint64) (*types.Header, error) {
	if hash == r.forkHeader.Hash() {
		return r.forkHeader, nil
	}
	return nil, nil
}

func (r sideForkReader) BodyWithTransactions(_ context.Context, _ kv.Getter, hash common.Hash, _ uint64) (*types.Body, error) {
	if hash == r.forkHeader.Hash() {
		return r.forkBody, nil
	}
	return nil, nil
}

// The module is the one owner of the domain state cache: callers pass a byte
// budget, never a constructed cache, so a disabled cache cannot be built
// upstream and leak its memory-envelope reservation.
func TestNewDomainStateCacheRespectsUseStateCache(t *testing.T) {
	prev := dbg.UseStateCache
	t.Cleanup(func() { dbg.SetUseStateCache(prev) })

	dbg.SetUseStateCache(false)
	require.Nil(t, newDomainStateCache(0), "disabled mode must construct no cache")
	require.Nil(t, newDomainStateCache(16*datasize.MB), "a budget must not override the kill switch")

	dbg.SetUseStateCache(true)
	sc := newDomainStateCache(16 * datasize.MB)
	require.NotNil(t, sc)
	sc.Close()
	scDefault := newDomainStateCache(0)
	require.NotNil(t, scDefault, "zero budget means the production default, not no cache")
	scDefault.Close()
}

func TestCacheViewWithoutOverlayUsesSnapshotBoundedCache(t *testing.T) {
	previous := dbg.UseStateCache
	dbg.SetUseStateCache(true)
	t.Cleanup(func() { dbg.SetUseStateCache(previous) })

	ctx := t.Context()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	stateCache := newDomainStateCache(datasize.MB)
	t.Cleanup(stateCache.Close)
	key := make([]byte, 20)
	key[0] = 0xaa
	commitValue := func(txNum uint64, value, previous []byte) {
		t.Helper()
		tx, sd := temporaltest.NewTestTxSD(t, db)
		sd.BindStateCache(stateCache)
		sd.SetTxNum(txNum)
		sd.SetDisableInlineTouchKey(true)
		require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, key, value, txNum, previous))
		require.NoError(t, sd.Commit(ctx, tx))
	}
	commitValue(10, []byte{1}, nil)

	tx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	counting := &countingLatestTx{TemporalTx: tx}
	pinned := rpchelper.PinToOverlay(counting, nil)
	liveDomains, err := execctx.NewSharedDomains(ctx, tx, log.New())
	require.NoError(t, err)
	defer liveDomains.Close()
	liveDomains.SetTxNum(20)
	liveDomains.SetDisableInlineTouchKey(true)
	require.NoError(t, liveDomains.DomainPut(kv.AccountsDomain, tx, key, []byte{3}, 20, []byte{1}))
	rpcCache := &Cache{execModule: &ExecModule{stateCache: stateCache, currentContext: liveDomains}}
	rpcCache.SetPublishedSD(func() *execctx.SharedDomains {
		t.Fatal("an explicit no-overlay pin must not consult the published SD")
		return nil
	})
	view, err := rpcCache.View(ctx, pinned)
	require.NoError(t, err)
	value, err := view.Get(key)
	require.NoError(t, err)
	require.Equal(t, []byte{1}, value)
	require.Zero(t, counting.reads, "the explicit no-overlay view must retain valid shared-cache hits")

	commitValue(30, []byte{2}, []byte{1})
	cached, hit := stateCache.View(nil).Get(kv.AccountsDomain, key)
	require.True(t, hit)
	require.Equal(t, []byte{2}, cached)
	value, err = view.Get(key)
	require.NoError(t, err)
	require.Equal(t, []byte{1}, value, "a later cache publication must not change the pinned state")
	require.Equal(t, 1, counting.reads, "a newer cache entry must fall back to the original transaction")
	cached, hit = stateCache.View(nil).Get(kv.AccountsDomain, key)
	require.True(t, hit)
	require.Equal(t, []byte{2}, cached, "a stale read must not replace the newer cache entry")
}

func TestUnwindToCommonCanonicalReturnsCanonicalityError(t *testing.T) {
	expectedErr := errors.New("canonicality read failed")
	e := &ExecModule{
		backgroundCtx: t.Context(),
		blockReader:   headerNumberErrorReader{err: expectedErr},
	}
	header := &types.Header{Number: *uint256.NewInt(0)}

	err := e.unwindToCommonCanonical(nil, emptyStageProgressTx{}, header, func() error { return nil })

	require.ErrorIs(t, err, expectedErr)
}

func TestForkValidatorSuspendsReadAheadBeforeItsOwnUnwind(t *testing.T) {
	canonicalHash := common.HexToHash("0x01")
	forkHeader := &types.Header{ParentHash: canonicalHash, Number: *uint256.NewInt(2)}
	payloadHeader := &types.Header{ParentHash: forkHeader.Hash(), Number: *uint256.NewInt(3)}
	reader := sideForkReader{
		canonicalHash: canonicalHash,
		forkHeader:    forkHeader,
		forkBody:      &types.Body{},
	}
	fv := newForkValidator(t.Context(), 10, &PipelineExecutor{}, reader, 16, nil)

	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, sd := temporaltest.NewTestTxSD(t, db)
	require.NoError(t, sd.InitBlockOverlay(tx))

	suspendErr := errors.New("read-ahead suspension cancelled")
	_, _, _, criticalErr := fv.ValidatePayload(t.Context(), sd, sd.BlockOverlay(), payloadHeader, &types.Body{}, false, func() error {
		return suspendErr
	}, log.New())
	require.ErrorIs(t, criticalErr, suspendErr)
	require.Nil(t, sd.BlockOverlay(), "an unadopted validation must not leave its block overlay open")
	require.Nil(t, sd.GetCommitmentCtx(), "an unadopted validation must not leave its domains open")
}

func TestValidatePayloadClosesOnlyIncomingDomainsForKnownHash(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, retained := temporaltest.NewTestTxSD(t, db)
	incoming, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	t.Cleanup(incoming.Close)
	require.NoError(t, incoming.InitBlockOverlay(tx))

	header := &types.Header{Number: *uint256.NewInt(1)}
	fv := newForkValidator(t.Context(), 1, &PipelineExecutor{}, nil, 16, nil)
	fv.sharedDom = retained
	fv.validHashes.Add(header.Hash(), true)

	status, hash, validationErr, criticalErr := fv.ValidatePayload(t.Context(), incoming, incoming.BlockOverlay(), header, &types.Body{}, false, nil, log.New())
	require.NoError(t, criticalErr)
	require.NoError(t, validationErr)
	require.Equal(t, engine_types.ValidStatus, status)
	require.Equal(t, header.Hash(), hash)
	require.Nil(t, incoming.GetCommitmentCtx())
	require.Same(t, retained, fv.sharedDom)
	require.NotNil(t, retained.GetCommitmentCtx())
}

func TestForkValidatorBuildsBlockMetricsCacheOnlyWhenEnabled(t *testing.T) {
	reader := sideForkReader{canonicalHash: common.HexToHash("0x01")}

	off := newForkValidator(t.Context(), 10, &PipelineExecutor{}, reader, 16, nil)
	require.Nil(t, off.blockMetricsCache,
		"a disabled threshold must not build the cache: the nil check is what keeps newPayload from recording")
	require.Nil(t, off.TakeBlockMetrics(common.HexToHash("0x02")))

	every := time.Duration(0)
	on := newForkValidator(t.Context(), 10, &PipelineExecutor{}, reader, 16, &every)
	require.NotNil(t, on.blockMetricsCache)
}

func TestRecordBlockMetricsTakesCommitmentTimeFromSharedDomains(t *testing.T) {
	prevReadMetrics := dbg.KVReadLevelledMetrics
	t.Cleanup(func() { dbg.KVReadLevelledMetrics = prevReadMetrics })

	every := time.Duration(0)
	fv := newForkValidator(t.Context(), 10, &PipelineExecutor{}, sideForkReader{}, 16, &every)
	sd := &execctx.SharedDomains{}
	header := &types.Header{Number: *uint256.NewInt(7), GasUsed: 21_000}
	hash := header.Hash()

	sd.AddCommitmentTime(5 * time.Millisecond)
	fv.recordBlockMetrics(sd, header, &types.Body{}, hash, &blockmetrics.Sample{}, 1, 20*time.Millisecond, 12*time.Millisecond)

	rec := fv.TakeBlockMetrics(hash)
	require.NotNil(t, rec)
	require.Equal(t, 5*time.Millisecond, rec.StateHash)
	require.Equal(t, 7*time.Millisecond, rec.Execution)
	require.Equal(t, 20*time.Millisecond, rec.Validation)
	require.Zero(t, sd.TakeCommitmentTime(), "a commitment time left behind is reported again by the next block")
}

func (fv *ForkValidator) LastValidationExecStageTiming() time.Duration {
	return fv.executor.lastValidationExecStageTiming()
}

type overlayChangeDB struct {
	kv.TemporalRwDB
	beforeOpen func()
}

func (db overlayChangeDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	db.beforeOpen()
	return db.TemporalRwDB.BeginTemporalRo(ctx)
}

func TestBeginOverlayOrRoRechecksOverlayAfterOpen(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, sd := temporaltest.NewTestTxSD(t, db)
	require.NoError(t, sd.InitBlockOverlay(tx))
	next, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer next.Close()
	require.NoError(t, next.InitBlockOverlay(tx))
	want := common.Hash{1}
	require.NoError(t, rawdb.WriteHeadHeaderHash(next.BlockOverlay(), want))
	for _, tc := range []struct {
		name string
		next *execctx.SharedDomains
		head common.Hash
	}{
		{"removed", nil, common.Hash{}},
		{"replaced", next, want},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &ExecModule{currentContext: sd}
			opens := 0
			e.db = overlayChangeDB{db, func() {
				require.True(t, e.lock.TryLock(), "opening the database blocks overlay publication")
				defer e.lock.Unlock()
				opens++
				e.currentContext = tc.next
			}}
			view, cleanup, err := e.beginOverlayOrRo(t.Context())
			require.NoError(t, err)
			defer cleanup()
			require.Equal(t, 2, opens)
			require.Equal(t, tc.head, rawdb.ReadHeadHeaderHash(view))
		})
	}
}

func TestBeginOverlayOrRoPanicReleasesLock(t *testing.T) {
	e := &ExecModule{publishedSD: func() *execctx.SharedDomains { panic("boom") }}
	require.Panics(t, func() { _, _, _ = e.beginOverlayOrRo(context.Background()) })
	require.True(t, e.lock.TryLock(), "the read lock is still held after the panic")
	e.lock.Unlock()
}

func TestCacheCodeByHashIsNilWithoutStateCache(t *testing.T) {
	require.True(t, (&Cache{}).CodeByHash() == nil)
	require.True(t, (&Cache{execModule: &ExecModule{}}).CodeByHash() == nil, "a nil *StateCache must not become a non-nil CodeByHash")
}

func TestBeginPayloadStopsMempoolWarmupBetweenRounds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rounds int
		module := newMempoolWarmupTestModule(t.Context(), func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
			rounds++
			return nil, nil
		})
		defer module.stopMempoolWarmup()
		module.prepareMempoolWarmup()(&types.Header{})
		done := module.mempoolWarmup.done
		synctest.Wait()
		require.Equal(t, 1, rounds)
		select {
		case <-done:
			t.Fatal("the pass must remain alive between rounds")
		default:
		}
		start := time.Now()
		end := module.BeginPayload()
		defer end()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("BeginPayload must stop the pass between rounds")
		}
		require.Equal(t, start, time.Now(), "BeginPayload should wake the pass before the next timer tick")
		require.Equal(t, 1, rounds)
	})
}

func TestBeginPayloadDoesNotWaitForMempoolWarmup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		module := newMempoolWarmupTestModule(t.Context(), func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
			<-release
			return nil, nil
		})
		module.prepareMempoolWarmup()(&types.Header{})
		synctest.Wait()
		var returned atomic.Bool
		go func() {
			end := module.BeginPayload()
			returned.Store(true)
			end()
		}()
		synctest.Wait()
		require.True(t, returned.Load(), "a payload must not wait for a running warmup pass")
		close(release)
		done := module.mempoolWarmup.done
		module.resetMempoolWarmup()
		select {
		case <-done:
		default:
			t.Fatal("a head change must wait for the cancelled pass")
		}
	})
}

func TestMempoolWarmupSkipsACallbackPreparedBeforeANewerPayload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rounds int
		module := newMempoolWarmupTestModule(t.Context(), func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
			rounds++
			return nil, nil
		})
		defer module.stopMempoolWarmup()
		start := module.prepareMempoolWarmup()
		module.BeginPayload()()
		start(&types.Header{})
		synctest.Wait()
		require.Zero(t, rounds, "a callback prepared before a newer payload must not start a pass")
		require.Nil(t, module.mempoolWarmup.done)
	})
}

func TestMempoolWarmupStartsCommittedHeadAfterOverlappingPayload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rounds int
		module := newMempoolWarmupTestModule(t.Context(), func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
			rounds++
			return nil, nil
		})
		defer module.stopMempoolWarmup()
		end := module.BeginPayload()
		module.prepareMempoolWarmup()(&types.Header{})
		synctest.Wait()
		require.Zero(t, rounds, "a pass must not start while a payload is active")
		end()
		synctest.Wait()
		require.Equal(t, 1, rounds, "the last payload to return must start the committed head's pass")

		end = module.BeginPayload()
		start := module.prepareMempoolWarmup()
		module.BeginPayload()()
		start(&types.Header{})
		end()
		synctest.Wait()
		require.Equal(t, 1, rounds, "a payload that began after the forkchoice must supersede its head")
	})
}

func TestMempoolWarmupNewerForkchoiceDropsPendingHead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var heads []common.Hash
		module := newMempoolWarmupTestModule(t.Context(), func(_ context.Context, head common.Hash, _, _ uint64, _ int, _ mapset.Set[[32]byte]) (types.Transactions, error) {
			heads = append(heads, head)
			return nil, nil
		})
		defer module.stopMempoolWarmup()
		older := &types.Header{Number: *uint256.NewInt(1)}
		newer := &types.Header{Number: *uint256.NewInt(2), ParentHash: older.Hash()}

		endBuild := module.BeginPayload()
		module.prepareMempoolWarmup()(older)
		synctest.Wait()
		require.Empty(t, heads)

		startNewer := module.prepareMempoolWarmup()
		module.resetMempoolWarmup()
		endBuild()
		startNewer(newer)
		synctest.Wait()
		require.Equal(t, []common.Hash{newer.Hash()}, heads,
			"after a forkchoice stops the warmup, only its own committed head may start a pass")
	})
}

func TestMempoolWarmupConcurrentLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	var running atomic.Int32
	module := newMempoolWarmupTestModule(ctx, func(ctx context.Context, _ common.Hash, _, _ uint64, _ int, _ mapset.Set[[32]byte]) (types.Transactions, error) {
		running.Add(1)
		defer running.Add(-1)
		return nil, ctx.Err()
	})
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 300 {
				switch (g + i) % 3 {
				case 0:
					end := module.BeginPayload()
					end()
				case 1:
					module.prepareMempoolWarmup()(&types.Header{Number: *uint256.NewInt(uint64(i))})
				default:
					module.stopMempoolWarmup()
				}
			}
		})
	}
	wg.Wait()
	cancel()
	module.resetMempoolWarmup()
	module.prepareMempoolWarmup()(&types.Header{})
	module.BeginPayload()()
	require.Nil(t, module.mempoolWarmup.cancel, "no pass may start after the background context ends")
	require.Zero(t, running.Load())
	require.Zero(t, module.mempoolWarmup.active)
}

func TestMempoolWarmupBuilderHoldsPayloadGuard(t *testing.T) {
	previous := dbg.MempoolWarmup
	dbg.MempoolWarmup = true
	t.Cleanup(func() { dbg.MempoolWarmup = previous })
	var activeWhileBuilding int
	module := &ExecModule{readAheader: exec.NewBlockReadAheader()}
	module.builderFunc = func(context.Context, *builder.Parameters, *atomic.Bool) (*types.BlockWithReceipts, error) {
		activeWhileBuilding = module.mempoolWarmup.active
		return nil, nil
	}
	module.SetMempoolWarmup(func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
		return nil, nil
	})
	_, err := module.builderFunc(t.Context(), nil, nil)
	require.NoError(t, err)
	require.Equal(t, 1, activeWhileBuilding, "a block build must hold the payload guard")
	require.Zero(t, module.mempoolWarmup.active)
}

func TestMempoolWarmupDrainDropsPendingHead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rounds int
		module := newMempoolWarmupTestModule(t.Context(), func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
			rounds++
			return nil, nil
		})
		defer module.stopMempoolWarmup()
		endBuild := module.BeginPayload()
		module.prepareMempoolWarmup()(&types.Header{})
		module.Drain()
		endBuild()
		synctest.Wait()
		require.Zero(t, rounds, "a payload that returns after Drain must not start a pass")
		require.Nil(t, module.mempoolWarmup.cancel)
	})
}

func TestMempoolWarmupKeepsPendingHeadAcrossUncommittedForkchoice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rounds int
		module := newMempoolWarmupTestModule(t.Context(), func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
			rounds++
			return nil, nil
		})
		defer module.stopMempoolWarmup()
		endBuild := module.BeginPayload()
		module.prepareMempoolWarmup()(&types.Header{})
		module.prepareMempoolWarmup()
		endBuild()
		synctest.Wait()
		require.Equal(t, 1, rounds, "a forkchoice that does not change the head must keep the pending head")
	})
}

func newMempoolWarmupTestModule(ctx context.Context, provide exec.MempoolTransactions) *ExecModule {
	return &ExecModule{
		backgroundCtx: ctx,
		config:        chain.TestChainBerlinConfig,
		readAheader:   exec.NewBlockReadAheader(),
		logger:        log.New(),
		semaphore:     semaphore.NewWeighted(1),
		mempoolWarmup: &mempoolWarmup{provide: provide},
	}
}
