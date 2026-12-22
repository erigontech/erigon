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
	"context"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

// TestGetLogsSingleBlockRepeatedQueryReusesResult pins that a repeated query on the head block is
// answered from the cached logs, already encoded.
func TestGetLogsSingleBlockRepeatedQueryReusesResult(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	crit := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)}

	first, err := api.GetLogs(m.Ctx, crit)
	require.NoError(t, err)
	require.Len(t, first.Logs, 3)
	second, err := api.GetLogs(m.Ctx, crit)
	require.NoError(t, err)
	require.Same(t, first.Logs[0], second.Logs[0])
	requireEncodesAsLogs(t, second)
}

// TestGetLogsHeadBlockFiltersCachedLogs pins that different filters on the head block share the
// cached logs of the block and each gets only its matches.
func TestGetLogsHeadBlockFiltersCachedLogs(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	withTopics := func(topics ...common.Hash) filters.FilterCriteria {
		crit := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)}
		crit.Topics = [][]common.Hash{topics}
		return crit
	}

	middle, err := api.GetLogs(m.Ctx, withTopics(common.Hash{0x22}))
	require.NoError(t, err)
	require.Len(t, middle.Logs, 1)
	require.Equal(t, common.Hash{0x22}, middle.Logs[0].Topics[0])
	requireEncodesAsLogs(t, middle)

	outer, err := api.GetLogs(m.Ctx, withTopics(common.Hash{0x11}, common.Hash{0x33}))
	require.NoError(t, err)
	require.Len(t, outer.Logs, 2)
	require.Equal(t, common.Hash{0x11}, outer.Logs[0].Topics[0])
	require.Equal(t, common.Hash{0x33}, outer.Logs[1].Topics[0])
	require.NotNil(t, outer.encoded)
	requireEncodesAsLogs(t, outer)
}

// TestGetLogsHeadBlockMaxResultsCountsMatches pins that the result cap applies to the matching logs,
// not to all the logs of the cached block.
func TestGetLogsHeadBlockMaxResultsCountsMatches(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	base := newBaseApiForTest(m)
	base.getLogsMaxResults = 1
	api := newEthApiForTest(base, m.DB, nil, nil)
	crit := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)}

	one := crit
	one.Topics = [][]common.Hash{{{0x22}}}
	res, err := api.GetLogs(m.Ctx, one)
	require.NoError(t, err)
	require.Len(t, res.Logs, 1)
	marker := api.headLogs.Load()
	require.NotNil(t, marker, "a block with more logs than the cap must be marked once")
	require.True(t, marker.tooMany)
	require.Empty(t, marker.logs)

	_, err = api.GetLogs(m.Ctx, crit)
	require.ErrorContains(t, err, errExceedLogResults)
	require.Same(t, marker, api.headLogs.Load())
}

// TestGetLogsHeadBlockFillKeepsNewerHead pins that a query whose transaction still sees an older
// head does not replace the cached logs of a newer head.
func TestGetLogsHeadBlockFillKeepsNewerHead(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	newer := &headBlockLogs{hash: common.Hash{0xaa}, num: 2}
	api.headLogs.Store(newer)

	res, err := api.GetLogs(m.Ctx, filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)})
	require.NoError(t, err)
	require.Len(t, res.Logs, 3)
	require.Same(t, newer, api.headLogs.Load())
}

// TestGetLogsHeadBlockConcurrentQueriesShareOneFill pins that concurrent queries on a new head
// block wait for one fill of the cache instead of each reading the block.
func TestGetLogsHeadBlockConcurrentQueriesShareOneFill(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	crit := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)}

	const n = 16
	results := make([]LogsResult, n)
	var start, done sync.WaitGroup
	start.Add(1)
	for i := range n {
		done.Go(func() {
			start.Wait()
			res, err := api.GetLogs(m.Ctx, crit)
			assert.NoError(t, err)
			results[i] = res
		})
	}
	start.Done()
	done.Wait()

	for _, res := range results {
		require.Len(t, res.Logs, 3)
		require.Same(t, &results[0].encoded[0][0], &res.encoded[0][0])
	}
}

// TestGetLogsSingleBlockAfterReorg pins that a cached head result is not served for the block that
// a reorg replaced at the same height.
func TestGetLogsSingleBlockAfterReorg(t *testing.T) {
	t.Parallel()
	m := newLogsTestModule(t)
	orig, err := m.GenerateChain(2, logTopicAt(t, -1, common.Hash{0x11}))
	require.NoError(t, err)
	fork, err := m.GenerateChain(2, logTopicAt(t, -1, common.Hash{0x22}))
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(orig))

	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	crit := filters.FilterCriteria{FromBlock: big.NewInt(2), ToBlock: big.NewInt(2)}
	before, err := api.GetLogs(m.Ctx, crit)
	require.NoError(t, err)
	require.Len(t, before.Logs, 1)
	require.Equal(t, common.Hash{0x11}, before.Logs[0].Topics[0])
	require.NotNil(t, before.encoded)

	require.NoError(t, m.InsertChain(fork))

	after, err := api.GetLogs(m.Ctx, crit)
	require.NoError(t, err)
	require.Len(t, after.Logs, 1)
	require.Equal(t, common.Hash{0x22}, after.Logs[0].Topics[0])
	require.Equal(t, fork.Blocks[1].Hash(), after.Logs[0].BlockHash)
	require.NotNil(t, after.encoded)
}

// TestGetLogsSingleBlockBelowHeadIsNotCached pins that only the latest executed block is cached.
func TestGetLogsSingleBlockBelowHeadIsNotCached(t *testing.T) {
	t.Parallel()
	m := newLogsTestModule(t)
	c, err := m.GenerateChain(2, logTopicAt(t, -1, common.Hash{0x11}))
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(c))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	below := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)}
	first, err := api.GetLogs(m.Ctx, below)
	require.NoError(t, err)
	require.Len(t, first.Logs, 1)
	require.Nil(t, first.encoded)

	head := filters.FilterCriteria{FromBlock: big.NewInt(2), ToBlock: big.NewInt(2)}
	first, err = api.GetLogs(m.Ctx, head)
	require.NoError(t, err)
	require.Len(t, first.Logs, 1)
	require.NotNil(t, first.encoded)
}

// TestGetLogsSingleBlockEmptyResultEncodesAsArray pins that a cached empty result encodes as [].
func TestGetLogsSingleBlockEmptyResultEncodesAsArray(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	crit := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1), Addresses: []common.Address{{0xff}}}

	for range 2 {
		res, err := api.GetLogs(m.Ctx, crit)
		require.NoError(t, err)
		encoded, err := jsonstream.Marshal(res)
		require.NoError(t, err)
		require.Equal(t, "[]", string(encoded))
	}
}

func newLogsTestModule(t testing.TB) *execmoduletester.ExecModuleTester {
	return execmoduletester.New(t,
		execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{testAddr: {Balance: big.NewInt(1_000_000_000)}},
		}),
		execmoduletester.WithKey(testKey),
	)
}

// logTopicAt adds a transaction emitting one log with topic to block index i, or to every block when i is negative.
func logTopicAt(t testing.TB, i int, topic common.Hash) func(int, *blockgen.BlockGen) {
	signer := types.LatestSignerForChainID(nil)
	return func(j int, block *blockgen.BlockGen) {
		if i >= 0 && j != i {
			return
		}
		logOnCreate := append(append([]byte{0x7f}, topic[:]...), 0x60, 0x00, 0x60, 0x00, 0xa1, 0x00) // PUSH32 topic PUSH1 0 PUSH1 0 LOG1 STOP
		txn, err := types.SignTx(types.NewContractCreation(block.TxNonce(testAddr), uint256.NewInt(0), 100_000, uint256.NewInt(1), logOnCreate), *signer, testKey)
		require.NoError(t, err)
		block.AddTx(txn)
	}
}

func requireEncodesAsLogs(t *testing.T, res LogsResult) {
	t.Helper()
	want, err := jsonstream.Marshal(res.Logs)
	require.NoError(t, err)
	got, err := jsonstream.Marshal(res)
	require.NoError(t, err)
	require.JSONEq(t, string(want), string(got))
	std, err := res.MarshalJSON()
	require.NoError(t, err)
	require.JSONEq(t, string(want), string(std))
}

func TestGetLogsHeadBlockWaiterLeavesOnCancel(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	hash := chainBlock(t, m, 1).Hash()
	crit := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)}
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		go func() {
			_, _, _ = api.headLogsFill.Do(hash.String(), func() (any, error) {
				<-release
				return (*headBlockLogs)(nil), nil
			})
		}()
		synctest.Wait()

		ctx, cancel := context.WithCancel(m.Ctx)
		errc := make(chan error, 1)
		go func() {
			_, err := api.GetLogs(ctx, crit)
			errc <- err
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-errc:
			require.ErrorIs(t, err, context.Canceled)
		default:
			t.Error("a query waiting for the shared fill did not leave on cancellation")
		}
		close(release)
	})
}

func TestGetLogsHeadFillOutlivesCancelledRemoteCaller(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	hash := chainBlock(t, m, 1).Hash()
	db, _ := remoteHistoryDB(t, m.DB)
	api := newEthApiForTest(NewBaseApi(nil, m.StateCache, rpcdaemonBlockReader(t, m, true), m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs}), db, nil, nil)

	ctx, cancel := context.WithCancel(m.Ctx)
	cancel()
	_, _ = api.loadHeadLogs(ctx, 1, hash)

	require.Eventually(t, func() bool {
		head := api.headLogs.Load()
		return head != nil && head.hash == hash
	}, 10*time.Second, 10*time.Millisecond)
}

func latestToLatest() filters.FilterCriteria {
	latest := big.NewInt(int64(rpc.LatestBlockNumber))
	return filters.FilterCriteria{FromBlock: latest, ToBlock: new(big.Int).Set(latest)}
}

// TestGetLogsLatestFollowsNewHead pins that a latest-to-latest query answered without a read tx
// moves to the new head once a block is committed.
func TestGetLogsLatestFollowsNewHead(t *testing.T) {
	t.Parallel()
	m := newLogsTestModule(t)
	c, err := m.GenerateChain(2, func(j int, block *blockgen.BlockGen) {
		logTopicAt(t, j, common.Hash{byte(0x11 * (j + 1))})(j, block)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(c.Slice(0, 1)))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	for range 2 {
		res, err := api.GetLogs(m.Ctx, latestToLatest())
		require.NoError(t, err)
		require.Len(t, res.Logs, 1)
		require.Equal(t, common.Hash{0x11}, res.Logs[0].Topics[0])
	}
	slot, ok := latestToLatestSlot(latestToLatest())
	require.True(t, ok)
	cached := api.latestLogs[slot].Load()
	require.NotNil(t, cached, "the query keeps the head logs under the current key")
	empty, err := newHeadBlockLogs(cached.head.hash, cached.head.num, nil)
	require.NoError(t, err)
	api.latestLogs[slot].Store(&latestHeadLogs{viewID: cached.viewID, head: empty})
	res, err := api.GetLogs(m.Ctx, latestToLatest())
	require.NoError(t, err)
	require.Empty(t, res.Logs, "a query on the same head is answered from the cached value, without reading the block")

	require.NoError(t, m.InsertChain(c.Slice(1, 2)))

	res, err = api.GetLogs(m.Ctx, latestToLatest())
	require.NoError(t, err)
	require.Len(t, res.Logs, 1)
	require.Equal(t, common.Hash{0x22}, res.Logs[0].Topics[0])
	require.Equal(t, c.Blocks[1].Hash(), res.Logs[0].BlockHash)
}

// TestGetLogsLatestAfterReorg pins that a latest-to-latest query answered without a read tx is not
// served for the block that a reorg replaced at the same height.
func TestGetLogsLatestAfterReorg(t *testing.T) {
	t.Parallel()
	m := newLogsTestModule(t)
	orig, err := m.GenerateChain(2, logTopicAt(t, -1, common.Hash{0x11}))
	require.NoError(t, err)
	fork, err := m.GenerateChain(2, logTopicAt(t, -1, common.Hash{0x22}))
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(orig))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	for range 2 {
		res, err := api.GetLogs(m.Ctx, latestToLatest())
		require.NoError(t, err)
		require.Len(t, res.Logs, 1)
		require.Equal(t, common.Hash{0x11}, res.Logs[0].Topics[0])
	}

	require.NoError(t, m.InsertChain(fork))

	res, err := api.GetLogs(m.Ctx, latestToLatest())
	require.NoError(t, err)
	require.Len(t, res.Logs, 1)
	require.Equal(t, fork.Blocks[1].Hash(), res.Logs[0].BlockHash)
}

// countingDB counts the temporal read txs opened on it and refuses the refuse-th one, as a full
// read-tx semaphore does. It does not expose its database, as a remote one.
type countingDB struct {
	kv.TemporalRoDB
	begins atomic.Int64
	refuse int64
}

func (d *countingDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	if d.begins.Add(1) == d.refuse {
		return nil, kv.ErrReadTxLimitExceeded
	}
	return d.TemporalRoDB.BeginTemporalRo(ctx)
}

// localCountingDB is a countingDB that exposes its database, as a local one.
type localCountingDB struct {
	*countingDB
	local kv.RwDB
}

func (d localCountingDB) InternalDB() kv.RwDB { return d.local }

// TestGetLogsLatestRemoteOpensOneTx pins that a latest-to-latest query on a remote database opens
// one read tx, also when the head logs cannot answer it.
func TestGetLogsLatestRemoteOpensOneTx(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	db := &countingDB{TemporalRoDB: m.DB}
	api := newEthApiForTest(newBaseApiWithLimits(m, 0, 1, 0), db, nil, nil)
	crit := latestToLatest()
	crit.Topics = [][]common.Hash{{{0x22}}}

	_, err := api.GetLogs(m.Ctx, crit)
	require.NoError(t, err)
	before := db.begins.Load()
	res, err := api.GetLogs(m.Ctx, crit)
	require.NoError(t, err)
	require.Len(t, res.Logs, 1)
	require.Equal(t, int64(1), db.begins.Load()-before)
}

// TestGetLogsLatestRefusedFillKeepsFastPath pins that a head fill refused for want of a read-tx
// slot does not keep the next queries on the same head from being answered without a temporal
// read tx.
func TestGetLogsLatestRefusedFillKeepsFastPath(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	local, ok := m.DB.(interface{ InternalDB() kv.RwDB })
	require.True(t, ok)
	db := localCountingDB{countingDB: &countingDB{TemporalRoDB: m.DB, refuse: 2}, local: local.InternalDB()}
	api := newEthApiForTest(newBaseApiForTest(m), db, nil, nil)

	for range 2 {
		res, err := api.GetLogs(m.Ctx, latestToLatest())
		require.NoError(t, err)
		require.Len(t, res.Logs, 3)
	}
	before := db.begins.Load()
	res, err := api.GetLogs(m.Ctx, latestToLatest())
	require.NoError(t, err)
	require.Len(t, res.Logs, 3)
	require.Zero(t, db.begins.Load()-before, "the head is answered without a temporal read tx")
}

// TestGetLogsLatestSlotPerAvailabilityCheck pins that the queries that use the log index and those
// that do not keep their head logs apart, as they pass different availability checks.
func TestGetLogsLatestSlotPerAvailabilityCheck(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	byTopic := latestToLatest()
	byTopic.Topics = [][]common.Hash{{{0x22}}}
	plainSlot, _ := latestToLatestSlot(latestToLatest())
	topicSlot, _ := latestToLatestSlot(byTopic)
	empty := func(slot int) {
		kept := api.latestLogs[slot].Load()
		require.NotNil(t, kept)
		head, err := newHeadBlockLogs(kept.head.hash, kept.head.num, nil)
		require.NoError(t, err)
		api.latestLogs[slot].Store(&latestHeadLogs{viewID: kept.viewID, head: head})
	}

	_, err := api.GetLogs(m.Ctx, latestToLatest())
	require.NoError(t, err)
	empty(plainSlot)
	res, err := api.GetLogs(m.Ctx, byTopic)
	require.NoError(t, err)
	require.Len(t, res.Logs, 1, "a query that uses the log index is not answered from the other slot")

	empty(topicSlot)
	res, err = api.GetLogs(m.Ctx, byTopic)
	require.NoError(t, err)
	require.Empty(t, res.Logs, "a query that uses the log index is answered from its own slot")
}
