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
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/prune"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/aura"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// TestExecutionWitnessAuRa builds the witnesses of pre-merge AuRa blocks, across a validator set change, from several
// debug_executionWitness and eth_getWitness requests at once. Each request runs AuRa finalization on its own copy of
// the engine, so the engine serving them keeps its finality state and its epoch store, as on a node that only imported
// the same blocks, and an engine without epoch rows, as on a node that took the blocks from snapshots, gives the same
// witnesses as the one that executed them.
func TestExecutionWitnessAuRa(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	contract := common.Address{0xaa}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a)
	c.signal(t, b, contract)
	c.extend(t, a, b, a)
	blocks := c.head.Number.Uint64()
	imported := newAuRaChain(t, ab, contractSet{2, ab})
	imported.switchTo(t, c.blocks(t, 1, blocks))

	witnesses := func(engine *aura.AuRa, parallel bool) []byte {
		base := newBaseApiForTest(c.m)
		base._engine = merge.New(engine)
		debugAPI, ethAPI := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{}), newEthApiForTest(base, c.m.DB, nil, nil)
		results := make([]any, 2*blocks)
		var g errgroup.Group
		if !parallel {
			g.SetLimit(1)
		}
		for i := range results {
			block := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(uint64(i)/2 + 1))
			g.Go(func() (err error) {
				if i%2 == 0 {
					results[i], err = debugAPI.ExecutionWitness(t.Context(), block, nil)
				} else {
					results[i], err = ethAPI.GetWitness(t.Context(), block)
				}
				return err
			})
		}
		require.NoError(t, g.Wait())
		answer, err := json.Marshal(results)
		require.NoError(t, err)
		return answer
	}
	epochRows := func(db kv.RoDB) map[string]string {
		rows := map[string]string{}
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			for _, table := range []string{kv.Epoch, kv.PendingEpoch} {
				if err := tx.ForEach(table, nil, func(k, v []byte) error {
					rows[table+string(k)] = string(v)
					return nil
				}); err != nil {
					return err
				}
			}
			return nil
		}))
		return rows
	}

	want := witnesses(c.engine, false)
	require.Equal(t, string(want), string(witnesses(c.engine, true)), "parallel requests on the engine that executed the blocks")
	require.Equal(t, imported.engine.EpochManager, c.engine.EpochManager)
	require.NotEmpty(t, epochRows(c.epochs))
	require.Equal(t, epochRows(imported.epochs), epochRows(c.epochs))
	db := mdbxtest.NewTestDB(t, dbcfg.ConsensusDB)
	fresh, err := aura.NewAuRa(c.genesis.Config.Aura, db)
	require.NoError(t, err)
	require.Equal(t, string(want), string(witnesses(fresh, true)), "engine without epoch rows")
	require.Equal(t, aura.NewEpochManager(), fresh.EpochManager)
	require.Empty(t, epochRows(db))
}

// TestExecutionWitnessAuRaGenesis checks that genesis, which has no epochs before it, gets a witness of its own state.
func TestExecutionWitnessAuRaGenesis(t *testing.T) {
	a := common.Address{0x11}
	c := newAuRaChain(t, []common.Address{a}, contractSet{2, []common.Address{a}})
	base := newBaseApiForTest(c.m)
	base._engine = merge.New(c.newEngine(t))
	result, err := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{}).ExecutionWitness(t.Context(), rpc.BlockNumberOrHashWithNumber(0), nil)
	require.NoError(t, err)
	require.True(t, slices.ContainsFunc(result.State, func(node hexutil.Bytes) bool { return crypto.Keccak256Hash(node) == c.head.Root }))
}

// TestExecutionWitnessAuRaDuringReorg checks a request on the committed view while the blocks of another branch are
// published and not committed yet: the receipts it reads the validator set changes from are those of its own view.
func TestExecutionWitnessAuRaDuringReorg(t *testing.T) {
	a, b, contract := common.Address{0x11}, common.Address{0x22}, common.Address{0xaa}
	ab := []common.Address{a, b}
	published := func() {}
	c := newAuRaChainFromGenesis(t, newAuRaChain(t, ab, contractSet{2, ab}).genesis,
		execmoduletester.WithStateTransitionObserver(func(_ context.Context, point execmodule.StateTransitionPoint) {
			if point == execmodule.StateTransitionOverlayPublished {
				published()
			}
		}))
	c.extend(t, a, b, a)
	other := newAuRaChain(t, ab, contractSet{2, ab})
	other.switchTo(t, c.blocks(t, 1, 3))
	other.signal(t, a, common.Address{0x77}) // a transaction without an event
	other.extend(t, a, b, a, b)
	c.signal(t, b, contract)
	c.extend(t, a, b)
	want, err := c.witness(c.newEngine(t), 6)
	require.NoError(t, err)

	base := newBaseApiWithFiltersForTest(rpchelper.New(t.Context(), rpchelper.DefaultFiltersConfig, nil, nil, nil, func() {}, log.New(), c.m.Notifications.Events), c.m.StateCache, c.m)
	base._engine = merge.New(c.newEngine(t))
	var got string
	published = sync.OnceFunc(func() { got, err = c.witnessOn(base, 6) })
	c.switchTo(t, other.blocks(t, 4, 8))
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// witness returns the debug_executionWitness and eth_getWitness answers for a block as JSON, built on copies of engine.
func (c *auraChain) witness(engine *aura.AuRa, number uint64) (string, error) {
	base := newBaseApiForTest(c.m)
	base._engine = merge.New(engine)
	return c.witnessOn(base, number)
}

func (c *auraChain) witnessOn(base *BaseAPI, number uint64) (string, error) {
	block := rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(number))
	debugWitness, err := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{}).ExecutionWitness(context.Background(), block, nil)
	if err != nil {
		return "", err
	}
	ethWitness, err := newEthApiForTest(base, c.m.DB, nil, nil).GetWitness(context.Background(), block)
	if err != nil {
		return "", err
	}
	answer, err := json.Marshal([]any{debugWitness, ethWitness})
	return string(answer), err
}

// TestExecutionWitnessAuRaPrunedHistory checks that both witness methods return the pruning error on a node without the
// logs the epochs are rebuilt from, as eth_simulateV1 does, and that an engine whose copies rebuilt the epochs before
// answers there as on a node with the logs.
func TestExecutionWitnessAuRaPrunedHistory(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a, b)
	base := newBaseApiForTest(c.m)
	base._engine = merge.New(c.engine)
	base._pruneMode.Store(&prune.Mode{Initialised: true, History: prune.Distance(2), Blocks: prune.KeepAllBlocksPruneMode})
	block := rpc.BlockNumberOrHashWithNumber(4)
	_, err := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{}).ExecutionWitness(t.Context(), block, nil)
	require.ErrorIs(t, err, state.ErrPruned)
	_, err = newEthApiForTest(base, c.m.DB, nil, nil).GetWitness(t.Context(), block)
	require.ErrorIs(t, err, state.ErrPruned)

	warm := c.newEngine(t)
	want, err := c.witness(warm, 4)
	require.NoError(t, err)
	base._engine = merge.New(warm)
	got, err := c.witnessOn(base, 4)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// unreadCanonicalHash fails to read the canonical hash of one block.
type unreadCanonicalHash struct {
	dbservices.FullBlockReader
	number uint64
	err    error
}

func (r unreadCanonicalHash) CanonicalHash(ctx context.Context, tx kv.Getter, number uint64) (common.Hash, bool, error) {
	if number == r.number {
		return common.Hash{}, false, r.err
	}
	return r.FullBlockReader.CanonicalHash(ctx, tx, number)
}

// TestExecutionWitnessAuRaCanonicalHashError checks that a request fails when the canonical hash of the shared epochs'
// block is not read: it does not take them for epochs of another chain and rebuild from block 1.
func TestExecutionWitnessAuRaCanonicalHashError(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a, b)
	engine := c.newEngine(t)
	_, err := c.witness(engine, 2)
	require.NoError(t, err)
	base := newBaseApiForTest(c.m)
	base._engine = merge.New(engine)
	unread := errors.New("canonical hash not read")
	base._blockReader = unreadCanonicalHash{FullBlockReader: base._blockReader, number: 1, err: unread}
	_, err = c.witnessOn(base, 4)
	require.ErrorIs(t, err, unread)
}

// stopsRebuild stops the marked request in the first log query of its engine copy, which the copy makes while it
// rebuilds the epochs, and ends any other request once its copy has read the canonical hash of its block, which is
// right before the copy waits.
type stopsRebuild struct {
	*merge.Merge
	stop, end func()
}

type marked struct{}

func (e stopsRebuild) ForReplay(history aura.ChainHistory) rules.Engine {
	logs, canonicalHash := history.Logs, history.CanonicalHash
	if history.Ctx.Value(marked{}) != nil {
		history.Logs = func(contract common.Address, topic common.Hash, from, to uint64) (types.Logs, error) {
			e.stop()
			return logs(contract, topic, from, to)
		}
	} else {
		history.CanonicalHash = func(number uint64) (common.Hash, bool, error) {
			defer e.end()
			return canonicalHash(number)
		}
	}
	return e.Merge.ForReplay(history)
}

// TestExecutionWitnessAuRaWaitEndsWithRequest checks that a request which waits for another request's rebuild returns
// its own context error when it ends, while the other one is still rebuilding.
func TestExecutionWitnessAuRaWaitEndsWithRequest(t *testing.T) {
	a, b := common.Address{0x11}, common.Address{0x22}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a, b)
	stopped, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	base := newBaseApiForTest(c.m)
	base._engine = stopsRebuild{Merge: merge.New(c.newEngine(t)), stop: sync.OnceFunc(func() { close(stopped); <-release }), end: cancel}
	api := NewPrivateDebugAPI(base, c.m.DB, nil, &rpccfg.DebugApiConfig{})
	block := rpc.BlockNumberOrHashWithNumber(4)
	rebuilt, waited := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := api.ExecutionWitness(context.WithValue(t.Context(), marked{}, true), block, nil)
		rebuilt <- err
	}()
	free := sync.OnceFunc(func() { close(release) })
	defer free()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("the first request did not start to rebuild")
	}
	go func() {
		_, err := api.ExecutionWitness(ctx, block, nil)
		waited <- err
	}()
	select {
	case err := <-waited:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("the request still waits after its context ended")
	}
	free()
	require.NoError(t, <-rebuilt)
}

// TestAuRaReplayFromSharedEpochs checks, on chains with validator set changes, that requests in any order on one engine,
// whose copies start from the epochs an earlier copy rebuilt, answer as they do on a new engine: the witnesses of every
// block and a simulation on every block.
func TestAuRaReplayFromSharedEpochs(t *testing.T) {
	a, b := common.Address(chainspec.GnosisGenesisBlock().Config.Aura.Validators.Multi[0].List[0]), common.Address{0xbb}
	for _, tc := range auraEpochChains() {
		t.Run(tc.name, func(t *testing.T) {
			c := tc.build(t)
			head := c.head.Number.Uint64()
			db := mdbxtest.NewTestDB(t, dbcfg.ConsensusDB)
			witness := func(engine *aura.AuRa, number uint64) string {
				answer, err := c.witness(engine, number)
				require.NoError(t, err)
				return answer
			}
			// Three blocks by two signers, so that a pending epoch wrongly left at one of them is finalized.
			simulate := func(engine *aura.AuRa, base uint64) []common.Hash {
				result, err := c.simulate(t, engine, base, a, b, a)
				require.NoError(t, err)
				return []common.Hash{result[0].StateRoot, result[1].StateRoot, result[2].StateRoot}
			}
			witnesses, roots, ascending := make([]string, head+1), make([][]common.Hash, head+1), make([]uint64, head)
			for n := uint64(1); n <= head; n++ {
				witnesses[n], roots[n], ascending[n-1] = witness(c.engineOn(t, db), n), simulate(c.engineOn(t, db), n), n
			}
			descending, shuffled := slices.Clone(ascending), slices.Clone(ascending)
			slices.Reverse(descending)
			rand.New(rand.NewSource(1)).Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
			for _, order := range [][]uint64{ascending, descending, shuffled} {
				engine := c.engineOn(t, db)
				for _, n := range order {
					require.Equal(t, witnesses[n], witness(engine, n), "witness of block %d, in the order %v", n, order)
					require.Equal(t, roots[n], simulate(engine, n), "simulation on block %d, in the order %v", n, order)
				}
			}
		})
	}
}

// blocks returns the canonical blocks from through to.
func (c *auraChain) blocks(t *testing.T, from, to uint64) (blocks []*types.Block) {
	require.NoError(t, c.m.DB.View(t.Context(), func(tx kv.Tx) error {
		for n := from; n <= to; n++ {
			block, err := c.m.BlockReader.BlockByNumber(t.Context(), tx, n)
			if err != nil {
				return err
			}
			blocks = append(blocks, block)
		}
		return nil
	}))
	return blocks
}

// auraBranches returns a chain and the blocks of branches of it, each longer than the one before and with validator set
// changes at other blocks. Each branch is built on a chain of its own that imported the same first blocks: a block of a
// side branch cannot be built on the chain before the chain switches to it.
func auraBranches(t *testing.T) (*auraChain, [][]*types.Block) {
	a, b := common.Address{0x11}, common.Address{0x22}
	contract := common.Address{0xaa}
	ab := []common.Address{a, b}
	c := newAuRaChain(t, ab, contractSet{2, ab})
	c.extend(t, a, b, a)
	c.signal(t, b, contract)
	c.extend(t, a, b, a)
	fork := c.head.Number.Uint64()
	var branches [][]*types.Block
	for _, branch := range []func(c *auraChain){
		func(c *auraChain) { c.signal(t, b, contract); c.extend(t, a, b, a) },
		func(c *auraChain) { c.extend(t, b, a, b, a, b) },
		func(c *auraChain) { c.extend(t, a); c.signal(t, b, contract); c.extend(t, a, b, a, b) },
		func(c *auraChain) { c.extend(t, b, b, a, b, a, b, a) },
		func(c *auraChain) {
			c.signal(t, a, contract)
			c.signal(t, a, contract)
			c.extend(t, b, a)
			c.signal(t, b, contract)
			c.extend(t, a, b, a, b)
		},
	} {
		other := newAuRaChain(t, ab, contractSet{2, ab})
		other.switchTo(t, c.blocks(t, 1, fork))
		other.nonce = c.nonce
		branch(other)
		branches = append(branches, other.blocks(t, fork+1, other.head.Number.Uint64()))
	}
	return c, branches
}

// switchTo imports a branch and checks that the chain is on it.
func (c *auraChain) switchTo(t *testing.T, branch []*types.Block) {
	headers := make([]*types.Header, len(branch))
	for i, block := range branch {
		headers[i] = block.Header()
	}
	require.NoError(t, c.m.InsertChain(&blockgen.ChainPack{Headers: headers, Blocks: branch, Receipts: make([]types.Receipts, len(branch)), TopBlock: branch[len(branch)-1]}))
	require.NoError(t, c.m.DB.View(t.Context(), func(tx kv.Tx) error {
		for _, block := range branch {
			hash, ok, err := c.m.BlockReader.CanonicalHash(t.Context(), tx, block.NumberU64())
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, block.Hash(), hash, "block %d", block.NumberU64())
		}
		return nil
	}))
	c.head = headers[len(headers)-1]
}

// TestAuRaReplayAfterReorg checks that the epochs an engine's copies rebuilt on one branch are not used on another:
// after each branch switch, the engine that answered on the branch before answers for every block as a new engine does.
func TestAuRaReplayAfterReorg(t *testing.T) {
	c, branches := auraBranches(t)
	db := mdbxtest.NewTestDB(t, dbcfg.ConsensusDB)
	engine := c.engineOn(t, db)
	_, err := c.witness(engine, c.head.Number.Uint64())
	require.NoError(t, err)
	for i, branch := range branches {
		c.switchTo(t, branch)
		for n := c.head.Number.Uint64(); n >= 1; n-- {
			want, err := c.witness(c.engineOn(t, db), n)
			require.NoError(t, err)
			got, err := c.witness(engine, n)
			require.NoError(t, err)
			require.Equal(t, want, got, "block %d on branch %d", n, i)
		}
	}
}

// TestExecutionWitnessAuRaDuringImport builds witnesses on the node's engine while the node imports blocks and switches
// branches with it. The requests run AuRa finalization on their own copies, so they do not write the finality state the
// import writes, and the answers for the blocks below the fork stay the same.
func TestExecutionWitnessAuRaDuringImport(t *testing.T) {
	c, branches := auraBranches(t)
	fork := c.head.Number.Uint64()
	db := mdbxtest.NewTestDB(t, dbcfg.ConsensusDB)
	want := make([]string, fork+1)
	for n := uint64(1); n <= fork; n++ {
		var err error
		want[n], err = c.witness(c.engineOn(t, db), n)
		require.NoError(t, err)
	}
	var stop atomic.Bool
	var g errgroup.Group
	for worker := range uint64(4) {
		g.Go(func() error {
			for n := worker; !stop.Load(); n++ {
				// A block above the fork may be missing, or replaced during the request, so its answer is not checked.
				_, _ = c.witness(c.engine, fork+1+n%4)
				got, err := c.witness(c.engine, n%fork+1)
				if err != nil {
					return fmt.Errorf("block %d: %w", n%fork+1, err)
				}
				if got != want[n%fork+1] {
					return fmt.Errorf("block %d: another witness during import", n%fork+1)
				}
			}
			return nil
		})
	}
	defer func() { stop.Store(true); _ = g.Wait() }()
	for i, branch := range branches {
		c.switchTo(t, branch)
		for n := uint64(1); n <= c.head.Number.Uint64(); n++ {
			wantNow, err := c.witness(c.engineOn(t, db), n)
			require.NoError(t, err)
			got, err := c.witness(c.engine, n)
			require.NoError(t, err)
			require.Equal(t, wantNow, got, "block %d on branch %d", n, i)
		}
	}
	stop.Store(true)
	require.NoError(t, g.Wait())
}
