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

package engineapi_test

import (
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"math/big"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/testlog"
	"github.com/erigontech/erigon/db/kv"
	enginetypes "github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/engineapi/engineapitester"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/state/contracts"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

type reorgReference struct {
	payloads []*engineapitester.MockClPayload
	blocks   []*types.Block
	sums     []*big.Int
	states   map[common.Hash]crashRecoveryState
}

func generatedReorgSchedule(seed uint64) []byte {
	random := rand.New(rand.NewPCG(seed, 0))
	schedule := make([]byte, 128)
	for i := range schedule {
		schedule[i] = byte(random.Uint32N(256))
	}
	return schedule
}

// Each pair of bytes encodes an operation and its target. Reference branches
// are built by forward execution with snapshot production disabled. Replay a
// random case with ERIGON_REORG_SEED.
func TestEngineApiReorgSchedules(t *testing.T) {
	if testing.Short() {
		t.Skip("node restart and snapshot reorg integration test")
	}
	const (
		opExtend = iota
		opSelectBranch
		opBounce
		opRestart
		opPrune
		opInvalidPayload
		opCount
	)
	opNames := [opCount]string{
		opExtend:         "extend",
		opSelectBranch:   "select_branch",
		opBounce:         "bounce",
		opRestart:        "restart",
		opPrune:          "prune",
		opInvalidPayload: "invalid_payload",
	}
	type scheduleCase struct {
		name         string
		schedule     []byte
		incremental  bool
		wantRequeued []*engineapitester.MockClPayload
	}
	bounceRestart := []byte{
		opExtend, 23,
		opSelectBranch, 47,
		opBounce, 7,
		opRestart, 0,
		opPrune, 0,
		opInvalidPayload, 0,
		opSelectBranch, 0,
		opRestart, 0,
		opExtend, 19,
	}
	cases := []scheduleCase{
		{name: "bounce_restart", schedule: bounceRestart},
		{name: "incremental_bounce_restart", schedule: bounceRestart, incremental: true},
		{name: "prune_invalid", schedule: []byte{
			opPrune, 0,
			opSelectBranch, 71,
			opInvalidPayload, 0,
			opRestart, 0,
			opBounce, 0,
			opExtend, 23,
			opPrune, 0,
			opSelectBranch, 24,
		}},
		{name: "repeated_unwind", schedule: []byte{
			opSelectBranch, 98,
			opExtend, 89,
			opSelectBranch, 179,
			opBounce, 16,
		}},
		{name: "restored_versions", schedule: generatedReorgSchedule(3)},
		{name: "sparse_restores", schedule: []byte{
			opSelectBranch, 113,
			opExtend, 202,
			opSelectBranch, 197,
			opBounce, 114,
		}},
	}
	if value, ok := os.LookupEnv("ERIGON_REORG_SEED"); ok {
		seed, err := strconv.ParseUint(value, 10, 64)
		require.NoError(t, err)
		count := 1
		if value, ok := os.LookupEnv("ERIGON_REORG_CASES"); ok {
			count, err = strconv.Atoi(value)
			require.NoError(t, err)
			require.Positive(t, count)
		}
		for i := range count {
			caseSeed := seed + uint64(i)
			cases = append(cases, scheduleCase{name: fmt.Sprintf("seed_%d", caseSeed), schedule: generatedReorgSchedule(caseSeed)})
		}
	}

	const prefixPokes, suffixPokes = 48, 24
	const forkIndex = prefixPokes + 1 // payload index: block 1, deployment, then pokes
	genesis, key, err := engineapitester.DefaultEngineApiTesterGenesis()
	require.NoError(t, err)
	base := engineapitester.EngineApiTesterInitArgs{
		Genesis: genesis, CoinbaseKey: key, NoEmptyBlock1: true,
		EthConfigTweaker: configureCrashRecovery,
	}
	branches, address := buildReorgReferences(t, base, prefixPokes, suffixPokes)

	// Rewinding to the common ancestor leaves every discarded transaction eligible
	// for inclusion again because the new head has no competing transactions.
	cases = append(cases, scheduleCase{
		name:         "requeued_transactions",
		schedule:     []byte{opExtend, suffixPokes - 1, opSelectBranch, 2},
		wantRequeued: branches[0].payloads[forkIndex+1:],
	})
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if test.incremental {
				// Computing each root from its block access list bypasses cross-block batching.
				previous := dbg.BALDrivenCommitment
				dbg.BALDrivenCommitment = false
				t.Cleanup(func() { dbg.BALDrivenCommitment = previous })
			}
			schedule := test.schedule

			ctx := t.Context()
			args := base
			args.Logger, args.DataDir = testlog.Logger(t, log.LvlError), newSmallStepDataDir(t)
			args.EthConfigTweaker = func(config *ethconfig.Config) {
				configureSnapshotCrashRecovery(config)
				config.Sync.LoopBlockLimit = catchupCrashBlockLimit
			}
			var catchupCommits atomic.Uint64
			args.StateTransitionObserver = func(_ context.Context, point execmodule.StateTransitionPoint) {
				if point == execmodule.StateTransitionFCUCatchupCommitComplete {
					catchupCommits.Add(1)
				}
			}
			eat, err := engineapitester.InitialiseEngineApiTester(ctx, args)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, eat.Close()) })
			branch, headIndex := 0, forkIndex
			initialized := false
			selectHead := func(nextBranch, nextHeadIndex int) {
				ref := branches[nextBranch]
				payload := ref.payloads[nextHeadIndex]
				previousHash := branches[branch].payloads[headIndex].ExecutionPayload.BlockHash
				nextHash := payload.ExecutionPayload.BlockHash
				var stream remoteproto.KV_StateChangesClient
				if initialized && previousHash != nextHash {
					streamCtx, cancel := context.WithTimeout(ctx, time.Minute)
					defer cancel()
					stream, err = eat.StateChangesClient.StateChanges(streamCtx, &remoteproto.StateChangeRequest{WithStorage: true})
					require.NoError(t, err)
				}
				status, err := eat.ExecutionModule.InsertBlocks(ctx, ref.blocks[:nextHeadIndex+1])
				require.NoError(t, err)
				require.Equal(t, execmodule.ExecutionStatusSuccess, status)
				require.NoError(t, eat.MockCl.UpdateForkChoice(ctx, payload))
				eat.ExecutionModule.Drain()
				if stream != nil {
					unwound := nextHeadIndex < headIndex || (nextBranch != branch && headIndex > forkIndex)
					assertReorgStateChanges(t, stream, branches[branch].states[previousHash], ref.states[nextHash], nextHash, unwound)
				}
				if slot := payload.ExecutionPayload.SlotNumber; slot != nil {
					eat.MockCl.State().SlotNumber = max(eat.MockCl.State().SlotNumber, uint64(*slot)+1)
				}
				branch, headIndex = nextBranch, nextHeadIndex
				initialized = true
			}
			assertHeadMatchesReference := func() {
				t.Helper()
				ref := branches[branch]
				head := ref.payloads[headIndex]
				churn, err := contracts.NewStateChurn(address, eat.ContractBackend)
				require.NoError(t, err)
				assertChurnState(ctx, t, eat, churn, head, ref.sums[headIndex])
				require.NoError(t, eat.ChainDB.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
					assertEquivalentCrashRecoveryState(t, ref.states[head.ExecutionPayload.BlockHash], readCrashRecoveryTx(t, tx))
					return nil
				}))
			}
			batchedBefore := stagedsync.BatchedBlockCountForTest()
			selectHead(branch, headIndex)
			require.Positive(t, catchupCommits.Load(), "the mode matrix must exercise multi-block catch-up")
			if test.incremental {
				batched := stagedsync.BatchedBlockCountForTest() > batchedBefore
				require.Equal(t, dbg.BatchCommitments, batched, "cross-block commitment during initial catch-up")
			}
			assertHeadMatchesReference()
			for i := 0; i+1 < len(schedule); i += 2 {
				op, target := schedule[i]%opCount, int(schedule[i+1])
				t.Logf("step=%d op=%s target=%d branch=%d height=%d schedule=%x", i/2, opNames[op], target, branch, headIndex+1, schedule)
				switch op {
				case opExtend:
					blocks := 1 + target%suffixPokes
					tipIndex := len(branches[branch].payloads) - 1
					selectHead(branch, min(headIndex+blocks, tipIndex))
				case opSelectBranch:
					// Offsets wrap back to the common ancestor after the tip.
					nextBranch := target % len(branches)
					offset := (target / len(branches)) % (suffixPokes + 1)
					selectHead(nextBranch, forkIndex+offset)
				case opBounce:
					previousBranch, previousHeadIndex := branch, headIndex
					nextBranch := (branch + 1) % len(branches)
					offset := target % (suffixPokes + 1)
					selectHead(nextBranch, forkIndex+offset)
					assertHeadMatchesReference()
					selectHead(previousBranch, previousHeadIndex)
				case opRestart:
					// Let all domains finish the step. If the first receipt file is
					// missing, pruning after restart can delete the only copy of its rows.
					eat.StateAgg.WaitForFiles()
					args.MockClState = eat.MockCl.State()
					require.NoError(t, eat.Close())
					eat, err = engineapitester.InitialiseEngineApiTester(ctx, args)
					require.NoError(t, err)
				case opPrune:
					// A pass may build files; the next can prune their MDBX copies.
					for range 2 {
						finished, err := eat.ExecutionModule.Prune(ctx)
						require.NoError(t, err)
						select {
						case <-finished:
						case <-ctx.Done():
							t.Fatal(ctx.Err())
						}
						waitForDomainFilesSettled(ctx, t, eat.StateAgg)
					}
					require.NoError(t, eat.ChainDB.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
						require.Positive(t, tx.Debug().DomainFiles(kv.AccountsDomain).EndRootNum(), "pruning must exercise snapshot-backed state")
						return nil
					}))
				case opInvalidPayload:
					payload, err := eat.MockCl.BuildNewPayload(ctx)
					require.NoError(t, err)
					bad := engineapitester.TamperMockClPayloadStateRoot(payload, common.Hash{1})
					status, err := eat.MockCl.InsertNewPayload(ctx, bad)
					require.NoError(t, err)
					require.Equal(t, enginetypes.InvalidStatus, status.Status)
					require.Equal(t, &payload.ExecutionPayload.ParentHash, status.LatestValidHash, "the payload must reach execution validation")
					require.NoError(t, eat.MockCl.UpdateForkChoice(ctx, branches[branch].payloads[headIndex]))
					eat.ExecutionModule.Drain()
				}
				assertHeadMatchesReference()
			}
			churn, err := contracts.NewStateChurn(address, eat.ContractBackend)
			require.NoError(t, err)
			continuation, _ := churnAndAssert(ctx, t, eat, churn, 3, func(k int) int64 { return int64(9_000 + k) })
			if test.wantRequeued != nil {
				discarded := payloadTransactionHashes(t, test.wantRequeued)
				require.NotEmpty(t, discarded, "the discarded branch must contain transactions")
				require.Subset(t, payloadTransactionHashes(t, continuation), discarded, "every discarded transaction must be mined again")
			}
		})
	}
}

func buildReorgReferences(t *testing.T, base engineapitester.EngineApiTesterInitArgs, prefixPokes, suffixPokes int) ([]reorgReference, common.Address) {
	t.Helper()
	require.Greater(t, prefixPokes, snapshotCrashReorgDepth, "the shared prefix must be eligible for snapshots")
	require.Less(t, suffixPokes, snapshotCrashReorgDepth, "every generated reorg must fit inside the retained window")

	var branches []reorgReference
	var address common.Address
	var forkHash common.Hash
	for branch := range 3 {
		args := base
		args.Logger, args.DataDir = testlog.Logger(t, log.LvlError), newSmallStepDataDir(t)
		eat, err := engineapitester.InitialiseEngineApiTester(t.Context(), args)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, eat.Close()) })
		empty, err := eat.MockCl.BuildCanonicalBlock(t.Context())
		require.NoError(t, err)
		payloads, addr, churn, sums := buildChurnChain(t.Context(), t, eat, prefixPokes, func(k int) int64 { return int64(k) })
		prefixHash := payloads[len(payloads)-1].ExecutionPayload.BlockHash
		if branch == 0 {
			address, forkHash = addr, prefixHash
		} else {
			require.Equal(t, address, addr)
			require.Equal(t, forkHash, prefixHash)
		}
		ref := reorgReference{
			payloads: append([]*engineapitester.MockClPayload{empty}, payloads...),
			sums:     append([]*big.Int{nil}, sums...),
			states:   make(map[common.Hash]crashRecoveryState),
		}
		for k := 0; k <= suffixPokes; k++ {
			eat.ExecutionModule.Drain()
			head := ref.payloads[len(ref.payloads)-1]
			ref.states[head.ExecutionPayload.BlockHash] = readCrashRecoveryState(t, eat.ChainDB)
			if k == suffixPokes {
				break
			}
			next, nextSums := churnAndAssert(t.Context(), t, eat, churn, 1, func(int) int64 { return int64(branch*1_000 + prefixPokes + k) })
			ref.payloads = append(ref.payloads, next...)
			ref.sums = append(ref.sums, nextSums...)
		}
		ref.blocks, err = decodeCrashRecoveryBlocks(readCrashRecoveryBlocks(t, eat.ChainDB, ref.payloads))
		require.NoError(t, err)
		require.NoError(t, eat.Close())
		branches = append(branches, ref)
	}
	return branches, address
}

func payloadTransactionHashes(t *testing.T, payloads []*engineapitester.MockClPayload) []common.Hash {
	t.Helper()
	var hashes []common.Hash
	for _, payload := range payloads {
		for _, raw := range payload.ExecutionPayload.Transactions {
			hash, err := types.TransactionHashFromEncoding(raw)
			require.NoError(t, err)
			hashes = append(hashes, hash)
		}
	}
	return hashes
}

// Apply the stream without DB fallbacks, so a missing update cannot be hidden by
// a consumer reading the correct value from disk after a cache miss.
func assertReorgStateChanges(t *testing.T, stream remoteproto.KV_StateChangesClient, before, after crashRecoveryState, head common.Hash, wantUnwind bool) {
	t.Helper()
	accounts := maps.Clone(before.Domains[kv.AccountsDomain])
	storage := maps.Clone(before.Domains[kv.StorageDomain])
	set := func(values map[string]string, key string, value []byte) {
		if len(value) == 0 {
			delete(values, key)
		} else {
			values[key] = hex.EncodeToString(value)
		}
	}
	sawUnwind := false
	for {
		batch, err := stream.Recv()
		require.NoError(t, err, "waiting for state changes to head %s", head)
		require.NotEmpty(t, batch.ChangeBatch)
		for _, change := range batch.ChangeBatch {
			sawUnwind = sawUnwind || change.Direction == remoteproto.Direction_UNWIND
			for _, account := range change.Changes {
				address := gointerfaces.ConvertH160toAddress(account.Address)
				key := hex.EncodeToString(address[:])
				switch account.Action {
				case remoteproto.Action_REMOVE:
					delete(accounts, key)
					maps.DeleteFunc(storage, func(slot, _ string) bool { return strings.HasPrefix(slot, key) })
				case remoteproto.Action_UPSERT, remoteproto.Action_UPSERT_CODE:
					set(accounts, key, account.Data)
				}
				for _, slot := range account.StorageChanges {
					location := gointerfaces.ConvertH256ToHash(slot.Location)
					set(storage, key+hex.EncodeToString(location[:]), slot.Data)
				}
			}
		}
		if last := batch.ChangeBatch[len(batch.ChangeBatch)-1]; gointerfaces.ConvertH256ToHash(last.BlockHash) == head {
			break
		}
	}
	require.Equal(t, wantUnwind, sawUnwind, "the stream must include the canonical unwind")
	require.Equal(t, after.Domains[kv.AccountsDomain], accounts, "streamed accounts must match clean execution")
	require.Equal(t, after.Domains[kv.StorageDomain], storage, "streamed storage must match clean execution")
}
