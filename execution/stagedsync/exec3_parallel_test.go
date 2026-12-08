// these tests have cleanup issues for mdbx on windows
package stagedsync

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"math/big"
	"math/rand"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

type OpType int

const (
	readType  = 0
	writeType = 1
	otherType = 2
	greenTick = "✅"
	redCross  = "❌"
)

const threeRockets = "🚀🚀🚀"

type Op struct {
	key      opkey
	duration time.Duration
	opType   OpType
	val      int
}

// testExecTask is op-replay bookkeeping for one simulated transaction: the
// executor builds the real *exec.TxTask list itself, and the worker execute
// override (SetExecuteOverride) replays these recorded ops keyed by TxIndex.
type testExecTask struct {
	txIndex  int
	ctx      context.Context
	ops      []Op
	writeMap *state.WriteSet
	sender   accounts.Address
	nonce    int
	deps     []int
}

func (t *testExecTask) Version() state.Version { return state.Version{TxIndex: t.txIndex} }

type PathGenerator func(i int, j int, total int) opkey

type TaskRunner func(numTx int, numRead int, numWrite int, numNonIO int) (time.Duration, time.Duration)

type TaskRunnerWithMetadata func(numTx int, numRead int, numWrite int, numNonIO int) (time.Duration, time.Duration, time.Duration)

type Timer func(txIdx int, opIdx int) time.Duration

type Sender func(int) accounts.Address

func NewTestExecTask(txIdx int, ops []Op, sender accounts.Address, nonce int) *testExecTask {
	return &testExecTask{
		txIndex:  txIdx,
		ctx:      context.Background(),
		ops:      ops,
		writeMap: &state.WriteSet{},
		sender:   sender,
		nonce:    nonce,
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	time.Sleep(d)
	return nil
}

// replay re-runs the recorded ops against ts: reads probe the version map
// (recording dependencies) and writes model into the local writeMap. It is
// installed as the worker execute override; the real transition never runs.
func (t *testExecTask) replay(txTask *exec.TxTask, evm *vm.EVM, ts *state.TransactionState) *exec.TxResult {
	// Sleep for 50 microsecond to simulate setup time
	sleepWithContext(t.ctx, time.Microsecond*50) //nolint:errcheck

	version := txTask.Version()

	t.writeMap = &state.WriteSet{}

	dep := -1

	for i, op := range t.ops {
		k := op.key

		switch op.opType {
		case readType:
			if t.writeMap.Has(state.WriteHeader{Address: k.addr, Path: k.path, Key: k.key}) {
				sleepWithContext(t.ctx, op.duration) //nolint:errcheck
				continue
			}

			result := ts.ReadVersion(k.addr, k.path, k.key, version.TxIndex)

			// op[0] is always a NoncePath read; peek the versionMap value (no
			// extra recorded read) and abort on a nonce mismatch.
			if i == 0 {
				if nonce, _, ok := ts.VersionMap().ReadNonce(k.addr, version.TxIndex); ok && int(nonce) != t.nonce {
					return &exec.TxResult{Err: fmt.Errorf("invalid nonce: got: %d, expected: %d", nonce, t.nonce), Dep: ts.DepTxIndex()}
				}
			}

			if result.Status() == state.MVReadResultDependency {
				if result.DepIdx() > dep {
					dep = result.DepIdx()
				}
			}

			sleepWithContext(t.ctx, op.duration) //nolint:errcheck
		case writeType:
			testWriteSetInt(t.writeMap, k.addr, k.path, k.key, version, op.val)
		case otherType:
			sleepWithContext(t.ctx, op.duration) //nolint:errcheck
		default:
			panic(fmt.Sprintf("Unknown op type: %d", op.opType))
		}
	}

	if dep != -1 {
		return &exec.TxResult{Err: fmt.Errorf("dependency error"), Dep: ts.DepTxIndex()}
	}

	// The real deferred path carries the read-dependency verdict (UnknownDep when
	// settled); the old taskVersion wrapper set it after Execute returned. Without
	// it a bare result's Dep defaults to 0, which the self-loop reads as "depends on
	// tx 0" and reruns forever.
	return &exec.TxResult{Dep: ts.DepTxIndex()}
}

func logger(discardLogging bool) log.Logger {
	var handler log.Handler

	if discardLogging {
		handler = log.DiscardHandler()
	} else {
		handler = log.LvlFilterHandler(log.LvlDebug, log.StreamHandler(os.Stderr, log.TerminalFormat()))
	}

	log.Root().SetHandler(handler)

	return log.Root()
}

func randTimeGenerator(min time.Duration, max time.Duration) func(txIdx int, opIdx int) time.Duration {
	return func(txIdx int, opIdx int) time.Duration {
		return time.Duration(rand.Int63n(int64(max-min))) + min
	}
}

func longTailTimeGenerator(min time.Duration, max time.Duration, i int, j int) func(txIdx int, opIdx int) time.Duration {
	return func(txIdx int, opIdx int) time.Duration {
		if txIdx%i == 0 && opIdx == j {
			return max * 100
		} else {
			return time.Duration(rand.Int63n(int64(max-min))) + min
		}
	}
}

type opkey struct {
	addr accounts.Address
	key  accounts.StorageKey
	path state.AccountPath
}

var randomPathGenerator = func(i int, j int, total int) opkey {
	addr := accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i % 10))))
	hash := accounts.InternKey(common.BigToHash(big.NewInt(int64(total))))
	return opkey{addr, hash, state.StoragePath}
}

var dexPathGenerator = func(i int, j int, total int) opkey {
	if j == total-1 || j == 2 {
		addr := accounts.InternAddress(common.BigToAddress(big.NewInt(int64(0))))
		return opkey{addr: addr, path: state.BalancePath}
	} else {
		addr := accounts.InternAddress(common.BigToAddress(big.NewInt(int64(j))))
		return opkey{addr: addr, path: state.BalancePath}
	}
}

var (
	readTime  = randTimeGenerator(4*time.Microsecond, 12*time.Microsecond)
	writeTime = randTimeGenerator(2*time.Microsecond, 6*time.Microsecond)
	nonIOTime = randTimeGenerator(1*time.Microsecond, 2*time.Microsecond)
)

func taskFactory(numTask int, sender Sender, readsPerT int, writesPerT int, nonIOPerT int, pathGenerator PathGenerator, readTime Timer, writeTime Timer, nonIOTime Timer) ([]*testExecTask, time.Duration) {
	exec := make([]*testExecTask, 0, numTask)

	var serialDuration time.Duration

	senderNonces := make(map[accounts.Address]int)

	for i := range numTask {
		s := sender(i)

		// Set first two ops to always read and write nonce
		ops := make([]Op, 0, readsPerT+writesPerT+nonIOPerT)

		ops = append(ops, Op{opType: readType, key: opkey{addr: s, path: state.NoncePath}, duration: readTime(i, 0), val: senderNonces[s]})

		senderNonces[s]++

		ops = append(ops, Op{opType: writeType, key: opkey{addr: s, path: state.NoncePath}, duration: writeTime(i, 1), val: senderNonces[s]})

		for j := 0; j < readsPerT-1; j++ {
			ops = append(ops, Op{opType: readType})
		}

		for range nonIOPerT {
			ops = append(ops, Op{opType: otherType})
		}

		for j := 0; j < writesPerT-1; j++ {
			ops = append(ops, Op{opType: writeType})
		}

		// shuffle ops except for the first three (read nonce, write nonce, another read) ops and last write op.
		// This enables random path generator to generate deterministic paths for these "special" ops.
		for j := 3; j < len(ops)-1; j++ {
			k := rand.Intn(len(ops)-j-1) + j
			ops[j], ops[k] = ops[k], ops[j]
		}

		// Generate time and key path for each op except first two that are always read and write nonce
		for j := 2; j < len(ops); j++ {
			switch ops[j].opType {
			case readType:
				ops[j].key = pathGenerator(i, j, len(ops))
				ops[j].duration = readTime(i, j)
			case writeType:
				ops[j].key = pathGenerator(i, j, len(ops))
				ops[j].duration = writeTime(i, j)
			default:
				ops[j].duration = nonIOTime(i, j)
			}

			serialDuration += ops[j].duration
		}

		if ops[len(ops)-1].opType != writeType {
			panic("Last op must be a write")
		}

		t := NewTestExecTask(i, ops, s, senderNonces[s]-1)
		exec = append(exec, t)
	}

	return exec, serialDuration
}

func testExecutorComb(tb testing.TB, totalTxs []int, numReads []int, numWrites []int, numNonIO []int, taskRunner TaskRunner, logger log.Logger) {
	tb.Helper()

	improved := 0
	total := 0

	totalExecDuration := time.Duration(0)
	totalSerialDuration := time.Duration(0)

	fmt.Println("\n" + tb.Name())
	for _, numTx := range totalTxs {
		for _, numRead := range numReads {
			for _, numWrite := range numWrites {
				for _, numNonIO := range numNonIO {
					logger.Info("Executing block", "numTx", numTx, "numRead", numRead, "numWrite", numWrite, "numNonIO", numNonIO)
					execDuration, expectedSerialDuration := taskRunner(numTx, numRead, numWrite, numNonIO)

					if execDuration < expectedSerialDuration {
						improved++
					}
					total++

					performance := greenTick

					if execDuration >= expectedSerialDuration {
						performance = redCross
					}

					fmt.Printf("exec duration %v, serial duration %v, improved %v %.2fx, %v \n", execDuration, expectedSerialDuration, expectedSerialDuration-execDuration, float64(expectedSerialDuration)/float64(execDuration), performance)

					totalExecDuration += execDuration
					totalSerialDuration += expectedSerialDuration
				}
			}
		}
	}

	fmt.Printf("Improved: %v Total: %v success rate: %.2f%%\n", improved, total, float64(improved)/float64(total)*100)
	fmt.Printf("Total exec duration: %v, total serial duration: %v, time reduced: %v, improved: %.2fx\n", totalExecDuration, totalSerialDuration, totalSerialDuration-totalExecDuration, float64(totalSerialDuration)/float64(totalExecDuration))
}

// nolint: gocognit
func testExecutorCombWithMetadata(tb testing.TB, totalTxs []int, numReads []int, numWrites []int, numNonIOs []int, taskRunner TaskRunnerWithMetadata, logger log.Logger) {
	tb.Helper()

	improved := 0
	improvedMetadata := 0
	rocket := 0
	total := 0

	totalExecDuration := time.Duration(0)
	totalExecDurationMetadata := time.Duration(0)
	totalSerialDuration := time.Duration(0)
	fmt.Println("\n" + tb.Name())
	for _, numTx := range totalTxs {
		for _, numRead := range numReads {
			for _, numWrite := range numWrites {
				for _, numNonIO := range numNonIOs {
					logger.Info("Executing block", "numTx", numTx, "numRead", numRead, "numWrite", numWrite, "numNonIO", numNonIO)
					execDuration, execDurationMetadata, expectedSerialDuration := taskRunner(numTx, numRead, numWrite, numNonIO)

					if execDuration < expectedSerialDuration {
						improved++
					}
					total++

					performance := greenTick

					if execDuration >= expectedSerialDuration {
						performance = redCross

						if execDurationMetadata <= expectedSerialDuration {
							performance = threeRockets
							rocket++
						}
					}

					if execDuration >= execDurationMetadata {
						improvedMetadata++
					}

					fmt.Printf("WITHOUT METADATA: exec duration %v, serial duration             %v, improved %v %.2fx, %v \n", execDuration, expectedSerialDuration, expectedSerialDuration-execDuration, float64(expectedSerialDuration)/float64(execDuration), performance)
					fmt.Printf("WITH METADATA:    exec duration %v, exec duration with metadata %v, time reduced %v %.2fx\n", execDuration, execDurationMetadata, execDuration-execDurationMetadata, float64(expectedSerialDuration)/float64(execDurationMetadata))

					totalExecDuration += execDuration
					totalExecDurationMetadata += execDurationMetadata
					totalSerialDuration += expectedSerialDuration
				}
			}
		}
	}

	fmt.Println("\nImproved: ", improved, "Total: ", total, "success rate: ", float64(improved)/float64(total)*100)
	fmt.Println("Metadata Better: ", improvedMetadata, "out of: ", total, "success rate: ", float64(improvedMetadata)/float64(total)*100)
	fmt.Println("Rockets (Time of: metadata < serial < without metadata): ", rocket)
	fmt.Printf("\nWithout metadata <> serial:        Total exec duration:          %v, total serial duration       : %v, time reduced: %v, improved: %.2fx\n", totalExecDuration, totalSerialDuration, totalSerialDuration-totalExecDuration, float64(totalSerialDuration)/float64(totalExecDuration))
	fmt.Printf("With metadata    <> serial:        Total exec duration metadata: %v, total serial duration       : %v, time reduced: %v, improved: %.2fx\n", totalExecDurationMetadata, totalSerialDuration, totalSerialDuration-totalExecDurationMetadata, float64(totalSerialDuration)/float64(totalExecDurationMetadata))
	fmt.Printf("Without metadata <> with metadata: Total exec duration:          %v, total exec duration metadata: %v, time reduced: %v, improved: %.2fx\n", totalExecDuration, totalExecDurationMetadata, totalExecDuration-totalExecDurationMetadata, float64(totalExecDuration)/float64(totalExecDurationMetadata))
}

func composeValidations(checks []propertyCheck) propertyCheck {
	return func(pe *parallelExecutor) error {
		for _, check := range checks {
			err := check(pe)
			if err != nil {
				return err
			}
		}

		return nil
	}
}

func checkNoStatusOverlap(pe *parallelExecutor) error {
	seen := make(map[int]string)

	pe.RLock()
	defer pe.RUnlock()

	for blockNum, blockStatus := range pe.blockExecutors {
		for _, tx := range blockStatus.execTasks.completeList() {
			seen[tx] = "complete"
		}

		for _, tx := range blockStatus.execTasks.inProgressList() {
			if v, ok := seen[tx]; ok {
				return fmt.Errorf("blk %d, tx %v is in both %v and inProgress", blockNum, v, tx)
			}

			seen[tx] = "inProgress"
		}

		for _, tx := range blockStatus.execTasks.pending {
			if v, ok := seen[tx]; ok {
				return fmt.Errorf("blk %d, tx %v is in both %v complete and pending", blockNum, v, tx)
			}

			seen[tx] = "pending"
		}
	}

	return nil
}

func checkNoDroppedTx(pe *parallelExecutor) error {
	pe.RLock()
	defer pe.RUnlock()

	for blockNum, blockStatus := range pe.blockExecutors {
		for i := 0; i < len(blockStatus.tasks); i++ {
			if !blockStatus.execTasks.checkComplete(i) && !blockStatus.execTasks.checkInProgress(i) && !blockStatus.execTasks.checkPending(i) {
				if !blockStatus.execTasks.isBlocked(i) {
					return fmt.Errorf("blk %d, tx %v is not in any status and is not blocked by any other tx", blockNum, i)
				}
			}
		}
	}

	return nil
}

func runParallel(tb testing.TB, tasks []*testExecTask, validation propertyCheck, logger log.Logger) time.Duration {
	tb.Helper()
	ctx := tb.Context()

	dirs := datadir.New(tb.TempDir())
	db := temporaltest.NewTestDB(tb, dirs)

	tx, err := db.BeginTemporalRo(ctx) //nolint:gocritic
	assert.NoError(tb, err)
	defer tx.Rollback()

	domains, err := execctx.NewSharedDomains(ctx, tx, log.New())
	assert.NoError(tb, err)
	defer domains.Close()

	assert.NoError(tb, err)

	chainSpec, _ := chainspec.ChainSpecByName(networkname.Mainnet)

	pe := newSimExecutor(chainSpec.Config, db, domains, logger)
	// prevBlocks must exist before pe.run(): the per-task SetBlock reads it and a
	// nil registry panics (matches production setup in blockExecutor.execute).
	pe.prevBlocks = state.NewPrevBlockList()

	executorContext, executorCancel, err := pe.run(ctx)

	assert.NoError(tb, err, "error occur during parallel init")
	assert.NoError(tb, executorContext.Err(), "error occur during parallel init")

	defer executorCancel(nil)

	for _, task := range tasks {
		task.ctx = executorContext //nolint:fatcontext
	}

	start := time.Now()
	result, err := executeParallelWithCheck(tb, pe, tasks, false, validation)

	assert.NoError(tb, err, "error occur during parallel execution")
	if result != nil {
		assert.NoError(tb, result.Err, "block rejected")
	}

	// Need to apply the final write set to storage

	finalWriteSet := map[accounts.Address]map[state.AccountKey]time.Duration{}

	for _, task := range tasks {
		for _, op := range task.ops {
			if op.opType == writeType {
				writes, ok := finalWriteSet[op.key.addr]
				if !ok {
					writes = map[state.AccountKey]time.Duration{}
					finalWriteSet[op.key.addr] = writes
				}
				writes[state.AccountKey{Path: op.key.path, Key: op.key.key}] = op.duration
			}
		}
	}

	for _, writes := range finalWriteSet {
		for _, d := range writes {
			sleepWithContext(executorContext, d) //nolint:errcheck
		}
	}

	duration := time.Since(start)

	return duration
}

// discardConsumers builds a fan-out registry with a single buffered apply sink
// nobody drains — for tests that exercise blockExecutor internals without
// consuming the result stream.
func discardConsumers(buf int) *resultStream {
	s := newResultStream()
	s.register("applyResults", make(chan applyResult, buf))
	return s
}

type propertyCheck func(*parallelExecutor) error

// newSimExecutor wires the parallelExecutor the op-replay sim drives: a faker
// engine, vmConfig and block reader so the executor-built tasks flow through the
// real finalize/receipt path, with the worker transition replaced per-worker.
func newSimExecutor(config *chain.Config, db kv.TemporalRwDB, domains *execctx.SharedDomains, logger log.Logger) *parallelExecutor {
	br := freezeblocks.NewBlockReader(db.(freezeblocks.HasBlockFiles).DebugBlockFiles())
	return &parallelExecutor{
		txExecutor: txExecutor{
			cfg: ExecuteBlockCfg{
				chainConfig: config,
				db:          db,
				engine:      ethash.NewFaker(),
				blockReader: br,
				vmConfig:    &vm.Config{},
			},
			doms:   domains,
			rs:     state.NewStateV3Buffered(state.NewStateV3(domains, false, logger)),
			logger: logger,
		},
		workerCount: runtime.NumCPU() - 1,
	}
}

// simKeys lazily provides a distinct signing key per task position. Each sim task's
// tx therefore has a distinct sender, so the executor schedules the tasks in parallel
// (the conflicts the sim tests come from the replayed ops, not the tx senders). A
// shared sender would make processRequest serialise the block into a dependency chain
// and the Block-STM conflict/re-exec machinery would never fire.
var (
	simKeysMu sync.Mutex
	simKeys   []*ecdsa.PrivateKey
)

func simKey(i int) *ecdsa.PrivateKey {
	simKeysMu.Lock()
	defer simKeysMu.Unlock()
	for len(simKeys) <= i {
		k, err := crypto.GenerateKey()
		if err != nil {
			panic(err)
		}
		simKeys = append(simKeys, k)
	}
	return simKeys[i]
}

// simSelfSendTx builds a signed zero-value self-send tx with a distinct sender so the
// executor-built task carries a sender-recoverable transaction for the finalize/receipt
// path. The tx body is never executed — the worker execute override replays recorded ops.
func simSelfSendTx(tb testing.TB, config *chain.Config, keyIdx int) types.Transaction {
	tb.Helper()
	key := simKey(keyIdx)
	addr := crypto.PubkeyToAddress(key.PublicKey)
	signer := types.MakeSigner(config, 1, 0)
	tx := &types.LegacyTx{
		CommonTx: types.CommonTx{
			Nonce:    0,
			To:       &addr,
			Value:    *uint256.NewInt(0),
			GasLimit: 21000,
		},
		GasPrice: *uint256.NewInt(1),
	}
	signed, err := types.SignTx(tx, *signer, key)
	require.NoError(tb, err)
	return signed
}

// installReplay points every worker's execute strategy at the recorded ops for
// the task it is handed, keyed by TxIndex. The executor-built init (TxIndex -1)
// and block-end (TxIndex numTask) tasks carry no ops, so they return an empty
// result carrying only the read-dependency verdict.
func installReplay(pe *parallelExecutor, tasks []*testExecTask) {
	byTxIndex := make(map[int]*testExecTask, len(tasks))
	for _, t := range tasks {
		byTxIndex[t.txIndex] = t
	}
	replay := func(txTask *exec.TxTask, evm *vm.EVM, ts *state.TransactionState) *exec.TxResult {
		if t, ok := byTxIndex[txTask.TxIndex]; ok {
			return t.replay(txTask, evm, ts)
		}
		return &exec.TxResult{Dep: ts.DepTxIndex()}
	}
	for _, w := range pe.execWorkers {
		w.SetExecuteOverride(replay)
	}
}

func executeParallelWithCheck(tb testing.TB, pe *parallelExecutor, tasks []*testExecTask, profile bool, check propertyCheck) (result *blockResult, err error) {
	if len(tasks) == 0 {
		return nil, nil
	}

	numTask := len(tasks)
	txs := make(types.Transactions, numTask)
	for i := range txs {
		txs[i] = simSelfSendTx(tb, pe.cfg.chainConfig, i)
	}
	bc := &exec.BlockContext{
		Header: &types.Header{
			Number:   *uint256.NewInt(1),
			GasLimit: 30_000_000,
		},
		Txs:    txs,
		Config: pe.cfg.chainConfig,
		Engine: pe.cfg.engine,
		Logger: pe.logger,
	}

	installReplay(pe, tasks)

	applyResults := make(chan applyResult, 1000)
	consumers := newResultStream()
	consumers.register("applyResults", applyResults)

	// tx 0 is TxNum 1, so the block-init task (TxIndex -1) is TxNum 0: firstTxNum 0.
	pe.execRequests <- &execRequest{blockNum: 1, blockContext: bc, firstTxNum: 0, initialTxNum: 0, consumers: consumers, profile: profile}

	for applyResult := range applyResults {
		var ok bool
		if result, ok = applyResult.(*blockResult); ok {
			break
		}
	}

	// Mirror production shutdown (executorCancel then wait): cancel the exec loop
	// and harvest its verdict. The old throwaway-ctx wait dropped a real execLoop
	// error as nil, so a swallowed failure left this sweep green.
	if pe.cancelExecLoop != nil {
		pe.cancelExecLoop(nil)
	}
	err = pe.wait()

	if check != nil {
		if cerr := check(pe); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}

	return result, err
}

func TestParallelExecutorWorkerPoolSize(t *testing.T) {
	for _, tc := range []struct {
		workerCount int
		poolSize    int
	}{
		{workerCount: 1, poolSize: 1},
		{workerCount: 4, poolSize: 5},
	} {
		t.Run(fmt.Sprintf("workers=%d", tc.workerCount), func(t *testing.T) {
			db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
			tx, err := db.BeginTemporalRo(t.Context()) //nolint:gocritic
			require.NoError(t, err)
			defer tx.Rollback()
			domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
			require.NoError(t, err)
			defer domains.Close()

			chainSpec, _ := chainspec.ChainSpecByName(networkname.Mainnet)
			pe := &parallelExecutor{
				txExecutor: txExecutor{
					cfg:    ExecuteBlockCfg{chainConfig: chainSpec.Config, db: db},
					doms:   domains,
					rs:     state.NewStateV3Buffered(state.NewStateV3(domains, false, log.New())),
					logger: log.New(),
				},
				workerCount: tc.workerCount,
			}
			_, executorCancel, err := pe.run(t.Context())
			require.NoError(t, err)
			defer executorCancel(nil)

			require.Len(t, pe.execWorkers, tc.poolSize)
		})
	}
}

func TestDispatchWindow(t *testing.T) {
	for _, tc := range []struct {
		workers int
		want    int
	}{
		{workers: 0, want: 32},
		{workers: 1, want: 32},
		{workers: 4, want: 32},
		{workers: 6, want: 48},
		{workers: 8, want: 64},
		{workers: 16, want: 128},
		{workers: 48, want: 128},
		{workers: 128, want: 128},
	} {
		t.Run(fmt.Sprintf("workers=%d", tc.workers), func(t *testing.T) {
			require.Equal(t, tc.want, dispatchWindow(tc.workers))
		})
	}
}

func runParallelGetMetadata(tb testing.TB, tasks []*testExecTask, validation propertyCheck) map[int]map[int]bool {
	tb.Helper()
	ctx := tb.Context()

	logger := log.Root()

	dirs := datadir.New(tb.TempDir())
	db := temporaltest.NewTestDB(tb, dirs)

	tx, err := db.BeginTemporalRo(ctx) //nolint:gocritic
	assert.NoError(tb, err)
	defer tx.Rollback()

	domains, err := execctx.NewSharedDomains(ctx, tx, log.New())
	assert.NoError(tb, err)
	defer domains.Close()

	chainSpec, _ := chainspec.ChainSpecByName(networkname.Mainnet)

	pe := newSimExecutor(chainSpec.Config, db, domains, logger)
	pe.prevBlocks = state.NewPrevBlockList()

	executorContext, executorCancel, err := pe.run(ctx)
	defer executorCancel(nil)
	assert.NoError(tb, err, "error occur during parallel init")

	for _, task := range tasks {
		task.ctx = executorContext //nolint:fatcontext
	}

	res, err := executeParallelWithCheck(tb, pe, tasks, true, validation)

	assert.NoError(tb, err, "error occur during parallel execution")

	return res.AllDeps
}

// runProfileAndExecute profiles tasks to discover dependencies, then re-runs with that metadata.
// Uses a single DB stack for both passes, halving the MDBX/aggregator/temporal setup cost.
func runProfileAndExecute(tb testing.TB, tasks []*testExecTask, validation propertyCheck, logger log.Logger) time.Duration {
	tb.Helper()
	ctx := tb.Context()

	dirs := datadir.New(tb.TempDir())
	db := temporaltest.NewTestDB(tb, dirs)

	chainSpec, _ := chainspec.ChainSpecByName(networkname.Mainnet)

	// newExecutor creates a fresh domains/state/executor on the shared DB.
	newExecutor := func() (*parallelExecutor, context.Context, context.CancelCauseFunc, func()) {
		tx, err := db.BeginTemporalRo(ctx) //nolint:gocritic
		assert.NoError(tb, err)
		domains, err := execctx.NewSharedDomains(ctx, tx, log.New())
		assert.NoError(tb, err)

		pe := newSimExecutor(chainSpec.Config, db, domains, logger)
		pe.prevBlocks = state.NewPrevBlockList()

		executorCtx, executorCancel, err := pe.run(ctx)
		assert.NoError(tb, err, "error during parallel init")

		cleanup := func() {
			executorCancel(nil)
			domains.Close()
			tx.Rollback()
		}
		return pe, executorCtx, executorCancel, cleanup
	}

	// Pass 1: profile to discover dependency metadata
	var allDeps map[int]map[int]bool
	{
		pe, executorCtx, _, cleanup := newExecutor()
		defer cleanup()

		for _, task := range tasks {
			task.ctx = executorCtx //nolint:fatcontext
		}

		res, err := executeParallelWithCheck(tb, pe, tasks, true, validation)
		assert.NoError(tb, err, "error during profiling pass")
		cleanup() // cleanup eagerly so pass 2 gets a clean slate
		allDeps = res.AllDeps
	}

	// Apply dependency metadata
	tasks = applyDeps(tasks, allDeps)

	// Pass 2: execute with metadata
	pe, executorCtx, _, cleanup := newExecutor()
	defer cleanup()

	for _, task := range tasks {
		task.ctx = executorCtx //nolint:fatcontext
	}

	start := time.Now()
	_, err := executeParallelWithCheck(tb, pe, tasks, false, validation)
	assert.NoError(tb, err, "error during metadata execution pass")

	finalWriteSet := map[accounts.Address]map[state.AccountKey]time.Duration{}
	for _, task := range tasks {
		for _, op := range task.ops {
			if op.opType == writeType {
				writes, ok := finalWriteSet[op.key.addr]
				if !ok {
					writes = map[state.AccountKey]time.Duration{}
					finalWriteSet[op.key.addr] = writes
				}
				writes[state.AccountKey{Path: op.key.path, Key: op.key.key}] = op.duration
			}
		}
	}
	for _, writes := range finalWriteSet {
		for _, d := range writes {
			sleepWithContext(executorCtx, d) //nolint:errcheck
		}
	}

	return time.Since(start)
}

var discardLogging = true

// lessConflictsSender returns a sender function that distributes txs across many addresses (low contention).
func lessConflictsSender(rng *rand.Rand) Sender {
	return func(i int) accounts.Address {
		randomness := rng.Intn(10) + 10
		return accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i % randomness))))
	}
}

// moreConflictsSender returns a sender function that clusters txs onto fewer addresses (high contention).
func moreConflictsSender(rng *rand.Rand) Sender {
	return func(i int) accounts.Address {
		randomness := rng.Intn(10) + 10
		return accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i / randomness))))
	}
}

// randomSender returns a sender function that randomly assigns txs to one of 10 addresses.
func randomSender(rng *rand.Rand) Sender {
	return func(i int) accounts.Address {
		return accounts.InternAddress(common.BigToAddress(big.NewInt(int64(rng.Intn(10)))))
	}
}

// applyDeps enriches tasks with dependency metadata from a prior profiling run.
func applyDeps(tasks []*testExecTask, allDeps map[int]map[int]bool) []*testExecTask {
	newTasks := make([]*testExecTask, 0, len(tasks))
	for _, task := range tasks {
		keys := make([]int, 0, len(allDeps[task.Version().TxIndex]))
		for k := range allDeps[task.Version().TxIndex] {
			keys = append(keys, k)
		}
		task.deps = keys
		newTasks = append(newTasks, task)
	}
	return newTasks
}

var defaultChecks = composeValidations([]propertyCheck{checkNoStatusOverlap, checkNoDroppedTx})

// --- Simple correctness tests (single run, small params) ---

// TestZeroTx verifies the parallel executor handles an empty transaction list.
func TestZeroTx(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip()
	}
	sender := func(i int) accounts.Address { return accounts.InternAddress(common.BigToAddress(big.NewInt(1))) }
	tasks, _ := taskFactory(0, sender, 5, 5, 10, randomPathGenerator, readTime, writeTime, nonIOTime)
	runParallel(t, tasks, defaultChecks, log.New())
}

// TestLessConflicts verifies correctness with low-contention sender distribution.
// Use BenchmarkLessConflicts for the full parameter sweep.
func TestLessConflicts(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip()
	}
	rng := rand.New(rand.NewSource(0))
	tasks, _ := taskFactory(10, lessConflictsSender(rng), 5, 5, 10, randomPathGenerator, readTime, writeTime, nonIOTime)
	runParallel(t, tasks, defaultChecks, log.New())
}

// TestMoreConflicts verifies correctness with high-contention sender distribution.
// Use BenchmarkMoreConflicts for the full parameter sweep.
func TestMoreConflicts(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip()
	}
	rng := rand.New(rand.NewSource(0))
	tasks, _ := taskFactory(10, moreConflictsSender(rng), 5, 5, 10, randomPathGenerator, readTime, writeTime, nonIOTime)
	runParallel(t, tasks, defaultChecks, log.New())
}

// TestRandomTx verifies correctness with fully random sender assignment.
// Use BenchmarkRandomTx for the full parameter sweep.
func TestRandomTx(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip()
	}
	rng := rand.New(rand.NewSource(0))
	tasks, _ := taskFactory(10, randomSender(rng), 5, 5, 10, randomPathGenerator, readTime, writeTime, nonIOTime)
	runParallel(t, tasks, defaultChecks, log.New())
}

// TestAlternatingTx verifies correctness when txs alternate between two senders.
func TestAlternatingTx(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip()
	}
	sender := func(i int) accounts.Address {
		return accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i % 2))))
	}
	tasks, _ := taskFactory(10, sender, 5, 5, 10, randomPathGenerator, readTime, writeTime, nonIOTime)
	runParallel(t, tasks, defaultChecks, log.New())
}

// TestTxWithLongTailRead verifies correctness when occasional reads have 100x latency spikes.
// Use BenchmarkTxWithLongTailRead for the full parameter sweep.
func TestTxWithLongTailRead(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip()
	}
	rng := rand.New(rand.NewSource(0))
	longTailReadTimer := longTailTimeGenerator(4*time.Microsecond, 12*time.Microsecond, 7, 10)
	tasks, _ := taskFactory(10, moreConflictsSender(rng), 5, 5, 10, randomPathGenerator, longTailReadTimer, writeTime, nonIOTime)
	runParallel(t, tasks, defaultChecks, log.New())
}

// --- Simple correctness tests with metadata ---

// TestAlternatingTxWithMetadata verifies correctness with pre-computed dependency metadata
// when txs alternate between two senders.
func TestAlternatingTxWithMetadata(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip()
	}
	sender := func(i int) accounts.Address {
		return accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i % 2))))
	}
	tasks, _ := taskFactory(10, sender, 5, 5, 10, randomPathGenerator, readTime, writeTime, nonIOTime)
	runProfileAndExecute(t, tasks, defaultChecks, log.New())
}

// --- Benchmarks (full parameter sweeps, only run with -bench) ---

// BenchmarkLessConflicts runs the full low-contention parameter sweep.
// Run with: go test -run='^$' -bench=BenchmarkLessConflicts -benchtime=1x
func BenchmarkLessConflicts(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip()
	}
	logger := logger(discardLogging)
	totalTxs := []int{10, 50, 100, 200, 300}
	numReads := []int{20, 100, 200}
	numWrites := []int{20, 100, 200}
	numNonIO := []int{100, 500}
	if testing.Short() {
		totalTxs = totalTxs[:1]
		numReads = numReads[:1]
		numWrites = numWrites[:1]
		numNonIO = numNonIO[:1]
	}

	for _, numTx := range totalTxs {
		for _, numRead := range numReads {
			for _, numWrite := range numWrites {
				for _, numNonIO := range numNonIO {
					numTx, numRead, numWrite, numNonIO := numTx, numRead, numWrite, numNonIO
					name := fmt.Sprintf("txs=%d/reads=%d/writes=%d/nonIO=%d", numTx, numRead, numWrite, numNonIO)
					b.Run(name, func(b *testing.B) {
						rng := rand.New(rand.NewSource(0))
						tasks, serialDuration := taskFactory(numTx, lessConflictsSender(rng), numRead, numWrite, numNonIO, randomPathGenerator, readTime, writeTime, nonIOTime)
						b.ResetTimer()
						parallelDuration := runParallel(b, tasks, defaultChecks, logger)
						if parallelDuration > 0 {
							b.ReportMetric(float64(serialDuration)/float64(parallelDuration), "speedup")
						}
					})
				}
			}
		}
	}
}

// BenchmarkLessConflictsWithMetadata runs the low-contention parameter sweep with dependency metadata.
// Run with: go test -run='^$' -bench=BenchmarkLessConflictsWithMetadata -benchtime=1x
func BenchmarkLessConflictsWithMetadata(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip()
	}
	logger := logger(discardLogging)
	totalTxs := []int{300}
	numReads := []int{100, 200}
	numWrites := []int{100, 200}
	numNonIO := []int{100, 500}
	if testing.Short() {
		totalTxs = totalTxs[:1]
		numReads = numReads[:1]
		numWrites = numWrites[:1]
		numNonIO = numNonIO[:1]
	}

	taskRunner := func(numTx int, numRead int, numWrite int, numNonIO int) (time.Duration, time.Duration, time.Duration) {
		rng := rand.New(rand.NewSource(0))
		tasks, serialDuration := taskFactory(numTx, lessConflictsSender(rng), numRead, numWrite, numNonIO, randomPathGenerator, readTime, writeTime, nonIOTime)
		parallelDuration := runParallel(b, tasks, defaultChecks, logger)
		allDeps := runParallelGetMetadata(b, tasks, defaultChecks)
		return parallelDuration, runParallel(b, applyDeps(tasks, allDeps), defaultChecks, logger), serialDuration
	}

	testExecutorCombWithMetadata(b, totalTxs, numReads, numWrites, numNonIO, taskRunner, logger)
}

// BenchmarkMoreConflicts runs the full high-contention parameter sweep.
// Run with: go test -run='^$' -bench=BenchmarkMoreConflicts -benchtime=1x
func BenchmarkMoreConflicts(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip()
	}
	logger := logger(discardLogging)
	totalTxs := []int{10, 50, 100, 200, 300}
	numReads := []int{20, 100, 200}
	numWrites := []int{20, 100, 200}
	numNonIO := []int{100, 500}
	if testing.Short() {
		totalTxs = totalTxs[:1]
		numReads = numReads[:1]
		numWrites = numWrites[:1]
		numNonIO = numNonIO[:1]
	}

	for _, numTx := range totalTxs {
		for _, numRead := range numReads {
			for _, numWrite := range numWrites {
				for _, numNonIO := range numNonIO {
					numTx, numRead, numWrite, numNonIO := numTx, numRead, numWrite, numNonIO
					name := fmt.Sprintf("txs=%d/reads=%d/writes=%d/nonIO=%d", numTx, numRead, numWrite, numNonIO)
					b.Run(name, func(b *testing.B) {
						rng := rand.New(rand.NewSource(0))
						tasks, serialDuration := taskFactory(numTx, moreConflictsSender(rng), numRead, numWrite, numNonIO, randomPathGenerator, readTime, writeTime, nonIOTime)
						b.ResetTimer()
						parallelDuration := runParallel(b, tasks, defaultChecks, logger)
						if parallelDuration > 0 {
							b.ReportMetric(float64(serialDuration)/float64(parallelDuration), "speedup")
						}
					})
				}
			}
		}
	}
}

// BenchmarkMoreConflictsWithMetadata runs the high-contention parameter sweep with dependency metadata.
// Run with: go test -run='^$' -bench=BenchmarkMoreConflictsWithMetadata -benchtime=1x
func BenchmarkMoreConflictsWithMetadata(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip()
	}
	logger := logger(discardLogging)
	totalTxs := []int{300}
	numReads := []int{100, 200}
	numWrites := []int{100, 200}
	numNonIO := []int{100, 500}
	if testing.Short() {
		totalTxs = totalTxs[:1]
		numReads = numReads[:1]
		numWrites = numWrites[:1]
		numNonIO = numNonIO[:1]
	}

	taskRunner := func(numTx int, numRead int, numWrite int, numNonIO int) (time.Duration, time.Duration, time.Duration) {
		rng := rand.New(rand.NewSource(0))
		tasks, serialDuration := taskFactory(numTx, moreConflictsSender(rng), numRead, numWrite, numNonIO, randomPathGenerator, readTime, writeTime, nonIOTime)
		parallelDuration := runParallel(b, tasks, defaultChecks, logger)
		allDeps := runParallelGetMetadata(b, tasks, defaultChecks)
		return parallelDuration, runParallel(b, applyDeps(tasks, allDeps), defaultChecks, logger), serialDuration
	}

	testExecutorCombWithMetadata(b, totalTxs, numReads, numWrites, numNonIO, taskRunner, logger)
}

// BenchmarkRandomTx runs the full random-sender parameter sweep.
// Run with: go test -run='^$' -bench=BenchmarkRandomTx -benchtime=1x
func BenchmarkRandomTx(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip()
	}
	logger := logger(discardLogging)
	totalTxs := []int{10, 50, 100, 200, 300}
	numReads := []int{20, 100, 200}
	numWrites := []int{20, 100, 200}
	numNonIO := []int{100, 500}
	if testing.Short() {
		totalTxs = totalTxs[:1]
		numReads = numReads[:1]
		numWrites = numWrites[:1]
		numNonIO = numNonIO[:1]
	}

	for _, numTx := range totalTxs {
		for _, numRead := range numReads {
			for _, numWrite := range numWrites {
				for _, numNonIO := range numNonIO {
					numTx, numRead, numWrite, numNonIO := numTx, numRead, numWrite, numNonIO
					name := fmt.Sprintf("txs=%d/reads=%d/writes=%d/nonIO=%d", numTx, numRead, numWrite, numNonIO)
					b.Run(name, func(b *testing.B) {
						rng := rand.New(rand.NewSource(0))
						tasks, serialDuration := taskFactory(numTx, randomSender(rng), numRead, numWrite, numNonIO, randomPathGenerator, readTime, writeTime, nonIOTime)
						b.ResetTimer()
						parallelDuration := runParallel(b, tasks, defaultChecks, logger)
						if parallelDuration > 0 {
							b.ReportMetric(float64(serialDuration)/float64(parallelDuration), "speedup")
						}
					})
				}
			}
		}
	}
}

// BenchmarkRandomTxWithMetadata runs the random-sender parameter sweep with dependency metadata.
// Run with: go test -run='^$' -bench=BenchmarkRandomTxWithMetadata -benchtime=1x
func BenchmarkRandomTxWithMetadata(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip()
	}
	logger := logger(discardLogging)
	totalTxs := []int{300}
	numReads := []int{100, 200}
	numWrites := []int{100, 200}
	numNonIO := []int{100, 500}
	if testing.Short() {
		totalTxs = totalTxs[:1]
		numReads = numReads[:1]
		numWrites = numWrites[:1]
		numNonIO = numNonIO[:1]
	}

	taskRunner := func(numTx int, numRead int, numWrite int, numNonIO int) (time.Duration, time.Duration, time.Duration) {
		rng := rand.New(rand.NewSource(0))
		tasks, serialDuration := taskFactory(numTx, randomSender(rng), numRead, numWrite, numNonIO, randomPathGenerator, readTime, writeTime, nonIOTime)
		parallelDuration := runParallel(b, tasks, defaultChecks, logger)
		allDeps := runParallelGetMetadata(b, tasks, defaultChecks)
		return parallelDuration, runParallel(b, applyDeps(tasks, allDeps), defaultChecks, logger), serialDuration
	}

	testExecutorCombWithMetadata(b, totalTxs, numReads, numWrites, numNonIO, taskRunner, logger)
}

// BenchmarkTxWithLongTailRead runs the full parameter sweep with occasional 100x read latency spikes.
// Run with: go test -run='^$' -bench=BenchmarkTxWithLongTailRead -benchtime=1x
func BenchmarkTxWithLongTailRead(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip()
	}
	logger := logger(discardLogging)
	totalTxs := []int{10, 50, 100, 200, 300}
	numReads := []int{20, 100, 200}
	numWrites := []int{20, 100, 200}
	numNonIO := []int{100, 500}
	if testing.Short() {
		totalTxs = totalTxs[:1]
		numReads = numReads[:1]
		numWrites = numWrites[:1]
		numNonIO = numNonIO[:1]
	}

	for _, numTx := range totalTxs {
		for _, numRead := range numReads {
			for _, numWrite := range numWrites {
				for _, numNonIO := range numNonIO {
					numTx, numRead, numWrite, numNonIO := numTx, numRead, numWrite, numNonIO
					name := fmt.Sprintf("txs=%d/reads=%d/writes=%d/nonIO=%d", numTx, numRead, numWrite, numNonIO)
					b.Run(name, func(b *testing.B) {
						rng := rand.New(rand.NewSource(0))
						longTailReadTimer := longTailTimeGenerator(4*time.Microsecond, 12*time.Microsecond, 7, 10)
						tasks, serialDuration := taskFactory(numTx, moreConflictsSender(rng), numRead, numWrite, numNonIO, randomPathGenerator, longTailReadTimer, writeTime, nonIOTime)
						b.ResetTimer()
						parallelDuration := runParallel(b, tasks, defaultChecks, logger)
						if parallelDuration > 0 {
							b.ReportMetric(float64(serialDuration)/float64(parallelDuration), "speedup")
						}
					})
				}
			}
		}
	}
}

// BenchmarkTxWithLongTailReadWithMetadata runs the long-tail-read parameter sweep with dependency metadata.
// Run with: go test -run='^$' -bench=BenchmarkTxWithLongTailReadWithMetadata -benchtime=1x
func BenchmarkTxWithLongTailReadWithMetadata(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip()
	}
	logger := logger(discardLogging)
	totalTxs := []int{300}
	numReads := []int{100, 200}
	numWrites := []int{100, 200}
	numNonIO := []int{100, 500}

	taskRunner := func(numTx int, numRead int, numWrite int, numNonIO int) (time.Duration, time.Duration, time.Duration) {
		rng := rand.New(rand.NewSource(0))
		longTailReadTimer := longTailTimeGenerator(4*time.Microsecond, 12*time.Microsecond, 7, 10)
		tasks, serialDuration := taskFactory(numTx, moreConflictsSender(rng), numRead, numWrite, numNonIO, randomPathGenerator, longTailReadTimer, writeTime, nonIOTime)
		parallelDuration := runParallel(b, tasks, defaultChecks, logger)
		allDeps := runParallelGetMetadata(b, tasks, defaultChecks)
		return parallelDuration, runParallel(b, applyDeps(tasks, allDeps), defaultChecks, logger), serialDuration
	}

	testExecutorCombWithMetadata(b, totalTxs, numReads, numWrites, numNonIO, taskRunner, logger)
}

// BenchmarkAlternatingTx runs the alternating-sender parameter sweep.
// Run with: go test -run='^$' -bench=BenchmarkAlternatingTx -benchtime=1x
func BenchmarkAlternatingTx(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip()
	}
	logger := logger(discardLogging)
	totalTxs := []int{200}
	numReads := []int{20}
	numWrites := []int{20}
	numNonIO := []int{100}

	taskRunner := func(numTx int, numRead int, numWrite int, numNonIO int) (time.Duration, time.Duration) {
		sender := func(i int) accounts.Address {
			return accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i % 2))))
		}
		tasks, serialDuration := taskFactory(numTx, sender, numRead, numWrite, numNonIO, randomPathGenerator, readTime, writeTime, nonIOTime)
		return runParallel(b, tasks, defaultChecks, logger), serialDuration
	}

	testExecutorComb(b, totalTxs, numReads, numWrites, numNonIO, taskRunner, logger)
}

// BenchmarkAlternatingTxWithMetadata runs the alternating-sender parameter sweep with dependency metadata.
// Run with: go test -run='^$' -bench=BenchmarkAlternatingTxWithMetadata -benchtime=1x
func BenchmarkAlternatingTxWithMetadata(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip()
	}
	logger := logger(discardLogging)
	totalTxs := []int{200}
	numReads := []int{20}
	numWrites := []int{20}
	numNonIO := []int{100}

	taskRunner := func(numTx int, numRead int, numWrite int, numNonIO int) (time.Duration, time.Duration, time.Duration) {
		sender := func(i int) accounts.Address {
			return accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i % 2))))
		}
		tasks, serialDuration := taskFactory(numTx, sender, numRead, numWrite, numNonIO, randomPathGenerator, readTime, writeTime, nonIOTime)
		parallelDuration := runParallel(b, tasks, defaultChecks, logger)
		allDeps := runParallelGetMetadata(b, tasks, defaultChecks)
		return parallelDuration, runParallel(b, applyDeps(tasks, allDeps), defaultChecks, logger), serialDuration
	}

	testExecutorCombWithMetadata(b, totalTxs, numReads, numWrites, numNonIO, taskRunner, logger)
}

// dexPostValidation checks that each tx correctly depends on the immediately preceding writer.
func dexPostValidation(pe *parallelExecutor) error {
	pe.RLock()
	defer pe.RUnlock()
	for blockNum, blockStatus := range pe.blockExecutors {
		if blockStatus.validateTasks.maxComplete() == len(blockStatus.tasks) {
			for i, inputs := range blockStatus.result.TxIO.Inputs() {
				var err error
				for hdr := range inputs.AllHeaders() {
					if hdr.Version.TxIndex != i-1 {
						err = fmt.Errorf("Blk %d, Tx %d should depend on tx %d, but it actually depends on %d", blockNum, i, i-1, hdr.Version.TxIndex)
						break
					}
				}
				if err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// TestDexScenario verifies correctness of the parallel executor under a DEX-like access pattern
// (many transactions contending on a shared "hub" address).
// Use BenchmarkDexScenario for the full parameter sweep.
func TestDexScenario(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip()
	}
	sender := func(i int) accounts.Address { return accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i)))) }
	tasks, _ := taskFactory(10, sender, 5, 5, 10, dexPathGenerator, readTime, writeTime, nonIOTime)
	checks := composeValidations([]propertyCheck{checkNoStatusOverlap, dexPostValidation, checkNoDroppedTx})
	runParallel(t, tasks, checks, log.New())
}

// BenchmarkDexScenario runs the full DEX parameter sweep (5×3×3×2 = 90 combinations) and
// reports parallel speedup over expected serial duration.
// Run with: go test -run='^$' -bench=BenchmarkDexScenario -benchtime=1x
func BenchmarkDexScenario(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip()
	}
	logger := logger(discardLogging)

	totalTxs := []int{10, 50, 100, 200, 300}
	numReads := []int{20, 100, 200}
	numWrites := []int{20, 100, 200}
	numNonIO := []int{100, 500}

	checks := composeValidations([]propertyCheck{checkNoStatusOverlap, dexPostValidation, checkNoDroppedTx})

	for _, numTx := range totalTxs {
		for _, numRead := range numReads {
			for _, numWrite := range numWrites {
				for _, numNonIO := range numNonIO {
					numTx, numRead, numWrite, numNonIO := numTx, numRead, numWrite, numNonIO
					name := fmt.Sprintf("txs=%d/reads=%d/writes=%d/nonIO=%d", numTx, numRead, numWrite, numNonIO)
					b.Run(name, func(b *testing.B) {
						sender := func(i int) accounts.Address {
							return accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i))))
						}
						tasks, serialDuration := taskFactory(numTx, sender, numRead, numWrite, numNonIO, dexPathGenerator, readTime, writeTime, nonIOTime)
						b.ResetTimer()
						parallelDuration := runParallel(b, tasks, checks, logger)
						if parallelDuration > 0 {
							b.ReportMetric(float64(serialDuration)/float64(parallelDuration), "speedup")
						}
					})
				}
			}
		}
	}
}

// TestDexScenarioWithMetadata verifies correctness of the parallel executor with pre-computed
// dependency metadata under a DEX-like access pattern.
// Use BenchmarkDexScenarioWithMetadata for the full parameter sweep.
func TestDexScenarioWithMetadata(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip()
	}
	checks := composeValidations([]propertyCheck{checkNoStatusOverlap, dexPostValidation, checkNoDroppedTx})
	sender := func(i int) accounts.Address { return accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i)))) }
	tasks, _ := taskFactory(10, sender, 5, 5, 10, dexPathGenerator, readTime, writeTime, nonIOTime)
	runProfileAndExecute(t, tasks, checks, log.New())
}

// BenchmarkDexScenarioWithMetadata runs the full DEX+metadata parameter sweep and reports
// speedup with and without pre-computed dependency metadata.
// Run with: go test -run='^$' -bench=BenchmarkDexScenarioWithMetadata -benchtime=1x
func BenchmarkDexScenarioWithMetadata(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip()
	}
	logger := logger(discardLogging)

	totalTxs := []int{300}
	numReads := []int{100, 200}
	numWrites := []int{100, 200}
	numNonIO := []int{100, 500}

	checks := composeValidations([]propertyCheck{checkNoStatusOverlap, dexPostValidation, checkNoDroppedTx})

	taskRunner := func(numTx int, numRead int, numWrite int, numNonIO int) (time.Duration, time.Duration, time.Duration) {
		sender := func(i int) accounts.Address { return accounts.InternAddress(common.BigToAddress(big.NewInt(int64(i)))) }
		tasks, serialDuration := taskFactory(numTx, sender, numRead, numWrite, numNonIO, dexPathGenerator, readTime, writeTime, nonIOTime)

		parallelDuration := runParallel(b, tasks, checks, logger)

		allDeps := runParallelGetMetadata(b, tasks, checks)
		newTasks := applyDeps(tasks, allDeps)
		return parallelDuration, runParallel(b, newTasks, checks, logger), serialDuration
	}

	testExecutorCombWithMetadata(b, totalTxs, numReads, numWrites, numNonIO, taskRunner, logger)
}

func TestFailCandidate_Consider(t *testing.T) {
	commitErr := func(b uint64) error { return fmt.Errorf("wrong root block %d", b) }
	execErr := func(b uint64) error { return fmt.Errorf("invalid block %d", b) }

	hashOf := func(b uint64) common.Hash { return common.Hash{byte(b)} }

	t.Run("earliest block wins across streams regardless of arrival order", func(t *testing.T) {
		var fc failCandidate
		fc.consider(8, hashOf(8), true, execErr(8))    // exec-fail at 8 seen first
		fc.consider(5, hashOf(5), false, commitErr(5)) // earlier commit-fail at 5 seen later
		assert.True(t, fc.set)
		assert.Equal(t, uint64(5), fc.block)
		assert.False(t, fc.exec)
		// The winning candidate's hash rides along, so a !initialCycle wrong-root
		// unwind marks the implicated block, not whatever exec last applied.
		assert.Equal(t, hashOf(5), fc.blockHash)
	})

	t.Run("same block: exec verdict supersedes commit wrong-root", func(t *testing.T) {
		var fc failCandidate
		fc.consider(7, hashOf(7), false, commitErr(7))
		fc.consider(7, hashOf(7), true, execErr(7))
		assert.Equal(t, uint64(7), fc.block)
		assert.True(t, fc.exec)
	})

	t.Run("a later commit-fail does not override an earlier exec-fail", func(t *testing.T) {
		var fc failCandidate
		fc.consider(4, hashOf(4), true, execErr(4))
		fc.consider(9, hashOf(9), false, commitErr(9))
		assert.Equal(t, uint64(4), fc.block)
		assert.True(t, fc.exec)
	})

	t.Run("a later same-block commit-fail does not downgrade an exec-fail", func(t *testing.T) {
		var fc failCandidate
		fc.consider(6, hashOf(6), true, execErr(6))
		fc.consider(6, hashOf(6), false, commitErr(6))
		assert.Equal(t, uint64(6), fc.block)
		assert.True(t, fc.exec)
	})
}

// newResumeTestDB builds the temporal DB stack the resume tests run against.
func newResumeTestDB(t *testing.T) kv.TemporalRwDB {
	if runtime.GOOS == "windows" {
		t.Skip("mdbx InMem test databases are not supported on windows")
	}
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs, temporaltest.WithStepSize(16))
	return db
}

func seedResumeTestDB(t *testing.T, db kv.TemporalRwDB, seed func(putter kv.TemporalPutDel) error) {
	err := db.UpdateTemporal(context.Background(), func(rwTx kv.TemporalRwTx) error {
		domains, err := execctx.NewSharedDomains(context.Background(), rwTx, log.New())
		if err != nil {
			return err
		}
		defer domains.Close()
		domains.SetDisableInlineTouchKey(true)
		if err := seed(domains.AsPutDel(rwTx)); err != nil {
			return err
		}
		return domains.Flush(context.Background(), rwTx)
	})
	require.NoError(t, err)
}

// newResumeTestExec opens a read view over db (call after seeding) and wires a
// parallelExecutor around it.
func newResumeTestExec(t *testing.T, db kv.TemporalRwDB, config *chain.Config) (*parallelExecutor, kv.TemporalTx) {
	logger := log.New()
	roTx, err := db.BeginTemporalRo(context.Background())
	require.NoError(t, err)
	t.Cleanup(roTx.Rollback)

	domains, err := execctx.NewSharedDomains(context.Background(), roTx, logger)
	require.NoError(t, err)
	t.Cleanup(domains.Close)

	pe := &parallelExecutor{
		txExecutor: txExecutor{
			cfg: ExecuteBlockCfg{
				chainConfig: config,
				db:          db,
				engine:      ethash.NewFaker(),
			},
			doms:   domains,
			rs:     state.NewStateV3Buffered(state.NewStateV3(domains, false, logger)),
			logger: logger,
		},
	}
	pe.prevBlocks = state.NewPrevBlockList()
	return pe, roTx
}

func TestParallelResumeBoundaryOffsets(t *testing.T) {
	assert := assert.New(t)
	db := newResumeTestDB(t)

	// Write mock receipt for transaction 0 in the database at txNum = 1
	seedResumeTestDB(t, db, func(putter kv.TemporalPutDel) error {
		return rawtemporaldb.AppendReceiptMetadata(putter, 5, 21000, 12000, 1)
	})

	chainSpec, _ := chainspec.ChainSpecByName(networkname.Mainnet)

	signedTx := signSelfSendTx(t, 0, 0, 1, 21000, chainSpec.Config, 0)

	// Create a task list that resumes mid-block
	// First task has TxIndex = 1 (not -1/0), so isPartial will be true
	txTask := &exec.TxTask{
		BlockContext: &exec.BlockContext{
			Header: &types.Header{
				Number: *uint256.NewInt(1),
			},
			Config: chainSpec.Config,
			Txs: []types.Transaction{
				signedTx,
				signedTx,
			},
		},
		TxNum:   2,
		TxIndex: 1,
	}

	pe, roTx := newResumeTestExec(t, db, chainSpec.Config)

	gasPool := new(protocol.GasPool).AddGas(10_000_000)

	be := newBlockExec(0, common.Hash{}, gasPool, nil, discardConsumers(1), false, nil)
	txTask.Index = 0
	be.tasks = []*exec.TxTask{txTask}
	be.results = []*execResult{nil}
	be.execTasks.setInProgress(0)

	tVersion := *txTask
	bcVersion := *txTask.BlockContext
	bcVersion.Header = &types.Header{Number: uint256.Int{}}
	tVersion.BlockContext = &bcVersion
	tVersion.Incarnation = 1

	txResult := &exec.TxResult{
		TxTask: &tVersion,
		ExecutionResult: evmtypes.ExecutionResult{
			ReceiptGasUsed: 10000,
		},
	}

	res, err := be.nextResult(context.Background(), pe, txResult, roTx)
	assert.NoError(err)
	assert.NotNil(res)

	// Verify that the fallback database query ran and set the correct offset values:
	// cumulativeGasUsed should be cumGasUsed (21000) + current receipt gas used (10000) = 31000
	// firstLogIndex should be logIndexAfterTx from DB = 5
	assert.NotNil(txResult.Receipt)
	assert.Equal(uint64(31000), txResult.Receipt.CumulativeGasUsed)
	assert.Equal(uint32(5), txResult.Receipt.FirstLogIndexWithinBlock)
	assert.Equal(uint64(12000), be.blobGasUsed)

	// The resumed block is flagged partial; with no prefix reconstruction
	// (blockNum 0 skips it) its receipts stay incomplete, which is what gates
	// RecentReceipts.Add in the apply loop.
	assert.True(res.isPartial)
	assert.False(res.receiptsComplete)
}

// TestParallelResumeReconstructsPriorReceipts pins the block-end prefix
// reconstruction for resumed blocks: receipts of transactions executed in an
// earlier batch are re-derived so that engine.Finalize and the notification
// cache see the complete set.
func TestParallelResumeReconstructsPriorReceipts(t *testing.T) {
	assert := assert.New(t)
	db := newResumeTestDB(t)

	config := chain.TestChainBerlinConfig
	tx0 := signSelfSendTx(t, 0, 0, 1, 21000, config, 0)
	tx1 := signSelfSendTx(t, 1, 0, 1, 21000, config, 0)

	// Fund the sender at txNum 0 and store tx0's receipt values at txNum 1,
	// simulating a batch that committed mid-block after tx0.
	seedResumeTestDB(t, db, func(putter kv.TemporalPutDel) error {
		acc := accounts.NewAccount()
		acc.Balance = *uint256.NewInt(1_000_000_000)
		if err := putter.DomainPut(kv.AccountsDomain, senderIsCoinbaseKey.rawAddress[:], accounts.SerialiseV3(&acc), 0, nil); err != nil {
			return err
		}
		return rawtemporaldb.AppendReceiptMetadata(putter, 0, 21000, 0, 1)
	})

	bc := &exec.BlockContext{
		Header: &types.Header{
			Number:   *uint256.NewInt(1),
			GasLimit: 10_000_000,
		},
		Config: config,
		Txs:    []types.Transaction{tx0, tx1},
	}
	txTask := &exec.TxTask{
		BlockContext: bc,
		TxNum:        2,
		TxIndex:      1,
	}

	pe, roTx := newResumeTestExec(t, db, config)

	gasPool := new(protocol.GasPool).AddGas(10_000_000)

	be := newBlockExec(1, common.Hash{}, gasPool, nil, discardConsumers(4), false, nil)
	txTask.Index = 0
	// Block-end anchor task (TxIndex == len(Txs)). The finalize step anchors on
	// the last task, and a block-end task's versionMap index is exempt from the
	// per-tx seal, so the coinbase-reward flush lands on an unsealed cell.
	// Production's task generator always appends it (for txIndex := -1; txIndex <=
	// len(txs)); without it here, finalize reuses the sealed last-tx index.
	endTask := &exec.TxTask{
		BlockContext: bc,
		TxNum:        3,
		TxIndex:      2,
		Index:        1,
	}
	endVersion := *endTask
	endVersion.Incarnation = 1
	be.tasks = []*exec.TxTask{txTask, endTask}
	be.results = []*execResult{nil, {TxResult: &exec.TxResult{TxTask: &endVersion}}}
	be.finalizedResults[1] = &execResult{TxResult: &exec.TxResult{TxTask: &endVersion}}
	be.execTasks.setInProgress(0)
	be.execTasks.setComplete(1)
	be.validateTasks.setComplete(1)
	be.publishTasks.setComplete(1)

	tVersion := *txTask
	tVersion.Incarnation = 1

	txResult := &exec.TxResult{
		TxTask: &tVersion,
		ExecutionResult: evmtypes.ExecutionResult{
			ReceiptGasUsed: 10000,
		},
	}

	res, err := be.nextResult(context.Background(), pe, txResult, roTx)
	assert.NoError(err)
	assert.NotNil(res)

	assert.True(res.isPartial)
	assert.True(res.receiptsComplete)
	if assert.Len(res.Receipts, 2) {
		assert.Equal(uint(0), res.Receipts[0].TransactionIndex)
		assert.Equal(uint64(21000), res.Receipts[0].CumulativeGasUsed)
		assert.Equal(uint(1), res.Receipts[1].TransactionIndex)
		assert.Equal(uint64(31000), res.Receipts[1].CumulativeGasUsed)
	}
}

// TestParallelResumeReconstructionFailureIsNonFatal pins the failure policy when
// prior receipts cannot be reconstructed: reconstruction is best-effort, so the
// batch proceeds (prior receipts absent, block left not receipts-complete)
// rather than halting the node mid-step. See reconstructPriorReceipts.
func TestParallelResumeReconstructionFailureIsNonFatal(t *testing.T) {
	assert := assert.New(t)
	db := newResumeTestDB(t)

	config := chain.TestChainBerlinConfig
	tx0 := signSelfSendTx(t, 0, 0, 1, 21000, config, 0)
	tx1 := signSelfSendTx(t, 1, 0, 1, 21000, config, 0)

	// Store tx0's receipt values but leave the sender unfunded: the RCacheV2
	// probe misses and the prefix replay fails on insufficient funds.
	seedResumeTestDB(t, db, func(putter kv.TemporalPutDel) error {
		return rawtemporaldb.AppendReceiptMetadata(putter, 0, 21000, 0, 1)
	})

	bc := &exec.BlockContext{
		Header: &types.Header{
			Number:   *uint256.NewInt(1),
			GasLimit: 10_000_000,
		},
		Config: config,
		Txs:    []types.Transaction{tx0, tx1},
	}
	txTask := &exec.TxTask{
		BlockContext: bc,
		TxNum:        2,
		TxIndex:      1,
	}

	pe, roTx := newResumeTestExec(t, db, config)

	gasPool := new(protocol.GasPool).AddGas(10_000_000)

	be := newBlockExec(1, common.Hash{}, gasPool, nil, discardConsumers(4), false, nil)
	txTask.Index = 0
	// Block-end anchor task (TxIndex == len(Txs)). The finalize step anchors on
	// the last task, and a block-end task's versionMap index is exempt from the
	// per-tx seal, so the coinbase-reward flush lands on an unsealed cell.
	// Production's task generator always appends it (for txIndex := -1; txIndex <=
	// len(txs)); without it here, finalize reuses the sealed last-tx index.
	endTask := &exec.TxTask{
		BlockContext: bc,
		TxNum:        3,
		TxIndex:      2,
		Index:        1,
	}
	endVersion := *endTask
	endVersion.Incarnation = 1
	be.tasks = []*exec.TxTask{txTask, endTask}
	be.results = []*execResult{nil, {TxResult: &exec.TxResult{TxTask: &endVersion}}}
	be.finalizedResults[1] = &execResult{TxResult: &exec.TxResult{TxTask: &endVersion}}
	be.execTasks.setInProgress(0)
	be.execTasks.setComplete(1)
	be.validateTasks.setComplete(1)
	be.publishTasks.setComplete(1)

	tVersion := *txTask
	tVersion.Incarnation = 1

	txResult := &exec.TxResult{
		TxTask: &tVersion,
		ExecutionResult: evmtypes.ExecutionResult{
			ReceiptGasUsed: 10000,
		},
	}

	res, err := be.nextResult(context.Background(), pe, txResult, roTx)
	assert.NoError(err)
	if assert.NotNil(res) {
		assert.False(res.receiptsComplete)
	}
}

// TestParallelFinalizeMissingPrevReceiptErrors pins the failure mode when the
// in-order finalize invariant is broken: a missing previous receipt must fail
// loudly instead of silently writing zero-based offsets — the corruption class
// the resume-boundary fallback eliminates.
func TestParallelFinalizeMissingPrevReceiptErrors(t *testing.T) {
	assert := assert.New(t)
	db := newResumeTestDB(t)

	config := chain.TestChainBerlinConfig
	signedTx := signSelfSendTx(t, 0, 0, 1, 21000, config, 0)

	header := &types.Header{
		Number:   *uint256.NewInt(1),
		GasLimit: 10_000_000,
	}
	bc := &exec.BlockContext{
		Header: header,
		Config: config,
		Txs:    []types.Transaction{signedTx, signedTx, signedTx},
	}
	mkTask := func(index, txIndex int, txNum uint64) (*exec.TxTask, *exec.TxTask) {
		eTask := &exec.TxTask{
			BlockContext: bc,
			TxNum:        txNum,
			TxIndex:      txIndex,
			Index:        index,
		}
		tVersion := *eTask
		bcVersion := *bc
		bcVersion.Header = &types.Header{Number: uint256.Int{}}
		tVersion.BlockContext = &bcVersion
		tVersion.Incarnation = 1
		return eTask, &tVersion
	}
	eTask0, tVersion0 := mkTask(0, 1, 2)
	eTask1, tVersion1 := mkTask(1, 2, 3)

	pe, roTx := newResumeTestExec(t, db, config)

	gasPool := new(protocol.GasPool).AddGas(10_000_000)

	be := newBlockExec(0, common.Hash{}, gasPool, nil, discardConsumers(1), false, nil)
	be.tasks = []*exec.TxTask{eTask0, eTask1}
	be.results = []*execResult{nil, nil}
	// tx 0 was "finalized" without a receipt — the invariant nextResult
	// relies on for the in-memory prev-receipt lookup is broken.
	be.finalizedResults[0] = &execResult{TxResult: &exec.TxResult{TxTask: tVersion0}}
	be.execTasks.setComplete(0)
	be.execTasks.setInProgress(1)
	// Dependency-ordered validation finalizes over the contiguous validated
	// prefix: mark tx 0 validated and its coinbase tip flushed so tx 1 reaches
	// the same finalize tail (and the same prev-receipt check) the contiguous
	// path drives it to.
	be.validateTasks.setComplete(0)
	be.coinbaseFlushedUpTo = 0

	txResult1 := &exec.TxResult{
		TxTask: tVersion1,
		ExecutionResult: evmtypes.ExecutionResult{
			ReceiptGasUsed: 10000,
		},
	}

	res, err := be.nextResult(context.Background(), pe, txResult1, roTx)
	// The message must name the block-level tx index (prev tx = TxIndex 1),
	// not the batch-local task index (0).
	assert.ErrorContains(err, "missing finalized receipt for tx 1")
	assert.Nil(res)
}

// On a BAL block a net-zero storage write is never materialized in the
// versionMap, so a re-execution that drops it must not panic in nextResult.
func TestParallelNextResultDropsUnmaterializedNetZeroWrite(t *testing.T) {
	db := newResumeTestDB(t)
	config := chain.TestChainBerlinConfig
	signedTx := signSelfSendTx(t, 0, 0, 1, 21000, config, 0)
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 10_000_000}

	other := accounts.InternAddress([20]byte{0xaa})
	guard := accounts.InternAddress([20]byte{0xbb})
	slot := accounts.InternKey(common.Hash{0x01})
	bal := types.BlockAccessList{{
		Address:        other.Value(),
		BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(1)}},
	}}

	txs := []types.Transaction{signedTx, signedTx}
	bc := &exec.BlockContext{Header: header, Config: config, Txs: txs}
	eTask := &exec.TxTask{BlockContext: bc, TxNum: 2, TxIndex: 0}
	pending := &exec.TxTask{BlockContext: bc, TxNum: 3, TxIndex: 1, Index: 1}
	pe, roTx := newResumeTestExec(t, db, config)
	be := newBlockExec(1, common.Hash{}, new(protocol.GasPool).AddGas(10_000_000), bal, discardConsumers(1), false, nil)
	be.tasks = []*exec.TxTask{eTask, pending}
	be.results = []*execResult{nil, nil}
	be.execTasks.setInProgress(0)
	be.execTasks.setInProgress(1)

	netZero := &state.WriteSet{}
	netZero.SetStorage(guard, slot, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: guard, Path: state.StoragePath, Key: slot, Version: state.Version{BlockNum: 1, TxIndex: 0}},
		Val:         *uint256.NewInt(1),
	})
	be.blockIO.RecordWrites(state.Version{BlockNum: 1, TxIndex: 0}, netZero)

	rerunTask := *eTask
	rerunTask.Incarnation = 1
	rerun := &exec.TxResult{
		TxTask:   &rerunTask,
		TxOut:    &state.WriteSet{},
		Coinbase: accounts.ZeroAddress,
	}
	require.NotPanics(t, func() { _, _ = be.nextResult(context.Background(), pe, rerun, roTx) })
}

// nextResult, like selfLoopFlush, puts the seed of a dropped write back at the re-run's incarnation.
func TestParallelNextResultKeepsTheSeedOfADroppedWrite(t *testing.T) {
	db := newResumeTestDB(t)
	config := chain.TestChainBerlinConfig
	signedTx := signSelfSendTx(t, 0, 0, 1, 21000, config, 0)
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 10_000_000}

	addr := accounts.InternAddress([20]byte{0xaa})
	bal := types.BlockAccessList{{
		Address:        addr.Value(),
		BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(7)}},
	}}

	txs := []types.Transaction{signedTx, signedTx}
	bc := &exec.BlockContext{Header: header, Config: config, Txs: txs}
	eTask := &exec.TxTask{BlockContext: bc, TxNum: 2, TxIndex: 0}
	pending := &exec.TxTask{BlockContext: bc, TxNum: 3, TxIndex: 1, Index: 1}
	pe, roTx := newResumeTestExec(t, db, config)
	be := newBlockExec(1, common.Hash{}, new(protocol.GasPool).AddGas(10_000_000), bal, discardConsumers(1), false, nil)
	be.tasks = []*exec.TxTask{eTask, pending}
	be.results = []*execResult{nil, nil}
	be.execTasks.setInProgress(0)
	be.execTasks.setInProgress(1)

	earlier := state.Version{BlockNum: 1, TxIndex: 0}
	earlierWrites := newWS().bal(addr, earlier, *uint256.NewInt(8)).build()
	be.blockState.FlushWrites(earlierWrites, false)
	be.blockIO.RecordWrites(earlier, earlierWrites)

	rerunTask := *eTask
	rerunTask.Incarnation = 1
	rerun := &exec.TxResult{
		TxTask:   &rerunTask,
		TxOut:    &state.WriteSet{},
		Coinbase: accounts.ZeroAddress,
	}
	_, _ = be.nextResult(context.Background(), pe, rerun, roTx)

	bal7, res, ok := be.blockState.ReadBalance(addr, 1)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(7), bal7)
	require.Equal(t, state.MVReadResultDone, res.Status())
	require.Equal(t, state.Version{TxIndex: 0, Incarnation: 1}, res.Version())
}

// A re-run that drops a write and makes no new one changes the tx's writes: nextResult passes the
// earlier writes to the re-validation of committed dependents, so a validated reader of the
// dropped key runs again. Without an access list, the drop removes the cell the reader read.
func TestParallelNextResultRevalidatesTheReaderOfADroppedWrite(t *testing.T) {
	db := newResumeTestDB(t)
	config := chain.TestChainBerlinConfig
	signedTx := signSelfSendTx(t, 0, 0, 1, 21000, config, 0)
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 10_000_000}
	addr := accounts.InternAddress([20]byte{0xaa})

	txs := []types.Transaction{signedTx, signedTx}
	bc := &exec.BlockContext{Header: header, Config: config, Txs: txs}
	eTask := &exec.TxTask{BlockContext: bc, TxNum: 2, TxIndex: 0}
	readerTask := &exec.TxTask{BlockContext: bc, TxNum: 3, TxIndex: 1, Index: 1}
	pe, roTx := newResumeTestExec(t, db, config)
	be := newBlockExec(1, common.Hash{}, new(protocol.GasPool).AddGas(10_000_000), nil, discardConsumers(1), false, nil)
	be.tasks = []*exec.TxTask{eTask, readerTask}
	be.results = []*execResult{nil, nil}
	be.poolTasks = []*poolTask{{}, {}}
	be.execFailed = make([]int, 2)
	be.execTasks.setInProgress(0)

	earlier := state.Version{BlockNum: 1, TxIndex: 0}
	earlierWrites := newWS().bal(addr, earlier, *uint256.NewInt(8)).build()
	be.blockState.FlushWrites(earlierWrites, false)
	be.blockIO.RecordWrites(earlier, earlierWrites)

	reads := state.ReadSet{}
	reads.SetHeader(addr, state.BalancePath, accounts.NilKey, state.ReadHeader{Source: state.MapRead, Version: earlier})
	be.blockIO.RecordReads(state.Version{BlockNum: 1, TxIndex: 1}, reads)
	be.indexReads(1, reads)
	be.finalizedResults[1] = &execResult{TxResult: &exec.TxResult{TxTask: readerTask}}
	markValidated(be, 1)

	rerunTask := *eTask
	rerunTask.Incarnation = 1
	rerun := &exec.TxResult{
		TxTask:   &rerunTask,
		TxOut:    &state.WriteSet{},
		Coinbase: accounts.ZeroAddress,
	}
	_, _ = be.nextResult(context.Background(), pe, rerun, roTx)

	require.False(t, be.validateTasks.checkComplete(1), "tx 1 read the dropped write")
	require.Equal(t, 1, be.execFailed[1])
}

// A newPayload block lives only in the block overlay until commit; the tracer
// must still get its OnBlockStart.
func TestOnBlockStartSeesOverlayBlock(t *testing.T) {
	db := newResumeTestDB(t)
	br := freezeblocks.NewBlockReader(db.(freezeblocks.HasBlockFiles).DebugBlockFiles())
	logger := log.New()

	roTx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer roTx.Rollback()
	doms, err := execctx.NewSharedDomains(t.Context(), roTx, logger)
	require.NoError(t, err)
	defer doms.Close()
	require.NoError(t, doms.InitBlockOverlay(roTx))

	block := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(1)}, nil)
	require.NoError(t, rawdb.WriteBlock(doms.BlockOverlay(), block))

	var got *types.Block
	te := &txExecutor{
		cfg:     ExecuteBlockCfg{db: db, blockReader: br, chainConfig: chain.TestChainBerlinConfig},
		doms:    doms,
		applyTx: roTx,
		logger:  logger,
		hooks:   &tracing.Hooks{OnBlockStart: func(ev tracing.BlockEvent) { got = ev.Block }},
	}
	te.onBlockStart(t.Context(), 1, block.Hash())
	require.NotNil(t, got)
	require.Equal(t, block.Hash(), got.Hash())
}

// Each block is counted once, when its duration is recorded; counting it again
// at scheduling time halved the average block duration (bdur, exec_block_dur).
func TestBlockExecMetricsCountEachBlockOnce(t *testing.T) {
	t.Run("processRequest", func(t *testing.T) {
		config := chain.AllProtocolChanges
		pe, _ := newResumeTestExec(t, newResumeTestDB(t), config)
		pe.blockExecMetrics = newBlockExecMetrics()
		pe.workersCtx = t.Context()
		header := &types.Header{Number: *uint256.NewInt(1)}
		bc := &exec.BlockContext{Header: header, Config: config}
		require.NoError(t, pe.processRequest(&execRequest{blockNum: 1, blockContext: bc, firstTxNum: 0, initialTxNum: 0}, nil))
		be := pe.blockExecutors[1]
		require.False(t, be.execStarted.IsZero())
		pe.recordBlockExecMetrics(be)
		require.EqualValues(t, 1, pe.blockExecMetrics.BlockCount.Load())
	})
	t.Run("scheduleNextPending", func(t *testing.T) {
		be := newBlockExec(1, common.Hash{}, nil, nil, nil, false, nil)
		pe := &parallelExecutor{
			txExecutor:     txExecutor{blockExecMetrics: newBlockExecMetrics()},
			blockExecutors: map[uint64]*blockExecutor{1: be},
		}
		require.NoError(t, pe.scheduleNextPending())
		require.False(t, be.execStarted.IsZero())
		pe.recordBlockExecMetrics(be)
		require.EqualValues(t, 1, pe.blockExecMetrics.BlockCount.Load())
	})
}

func TestStartBlockSeedsRemovalsOnce(t *testing.T) {
	config := chain.AllProtocolChanges
	pe, roTx := newResumeTestExec(t, newResumeTestDB(t), config)
	pe.applyTx = roTx
	pe.blockExecMetrics = newBlockExecMetrics()
	pe.workersCtx = t.Context()
	addr := accounts.InternAddress(common.HexToAddress("0xd7a3"))
	bal := types.BlockAccessList{{Address: addr.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}}}}
	header := &types.Header{Number: *uint256.NewInt(1)}
	bc := &exec.BlockContext{Header: header, Config: config}
	require.NoError(t, pe.processRequest(&execRequest{blockNum: 1, accessList: bal, blockContext: bc, firstTxNum: 0, initialTxNum: 0}, roTx))
	be := pe.blockExecutors[1]
	lc, _, _, _ := be.blockState.AccountLifecycleAt(addr, 1)
	require.NotEqual(t, state.LifecycleLive, lc, "first start seeds the removal")

	be.blockState = state.NewBlockState(bal)
	require.NoError(t, pe.startBlock(be))
	lc, _, _, _ = be.blockState.AccountLifecycleAt(addr, 1)
	require.Equal(t, state.LifecycleLive, lc, "a restart must not seed again")
}

func TestStartBlockFailsOnSeedBaseReadError(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xd7a4"))
	av := addr.Value()
	db := newResumeTestDB(t)
	seedResumeTestDB(t, db, func(putter kv.TemporalPutDel) error {
		return putter.DomainPut(kv.AccountsDomain, av[:], []byte{0, 0, 0}, 0, nil)
	})
	config := chain.AllProtocolChanges
	pe, roTx := newResumeTestExec(t, db, config)
	pe.applyTx = roTx
	pe.blockExecMetrics = newBlockExecMetrics()
	pe.workersCtx = t.Context()
	bal := types.BlockAccessList{{Address: av, BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}}}}
	header := &types.Header{Number: *uint256.NewInt(1)}
	bc := &exec.BlockContext{Header: header, Config: config}
	err := pe.processRequest(&execRequest{blockNum: 1, accessList: bal, blockContext: bc, firstTxNum: 0, initialTxNum: 0}, roTx)
	require.ErrorContains(t, err, "seed EIP-161 removals of block 1")
}

func TestStartBlockSeedsHistoricBlockAgainstHistory(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xd7a5"))
	av := addr.Value()
	atBlock := accounts.NewAccount()
	atBlock.Balance = *uint256.NewInt(5)
	latest := atBlock
	latest.Nonce = 1
	db := newResumeTestDB(t)
	seedResumeTestDB(t, db, func(putter kv.TemporalPutDel) error {
		if err := putter.DomainPut(kv.AccountsDomain, av[:], accounts.SerialiseV3(&atBlock), 0, nil); err != nil {
			return err
		}
		return putter.DomainPut(kv.AccountsDomain, av[:], accounts.SerialiseV3(&latest), 100, nil)
	})
	config := chain.AllProtocolChanges
	pe, roTx := newResumeTestExec(t, db, config)
	pe.applyTx = roTx
	pe.blockExecMetrics = newBlockExecMetrics()
	pe.workersCtx = t.Context()
	bal := types.BlockAccessList{{Address: av, BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}}}}
	header := &types.Header{Number: *uint256.NewInt(1)}
	bc := &exec.BlockContext{Header: header, Config: config, HistoryExecution: true}
	require.NoError(t, pe.processRequest(&execRequest{blockNum: 1, accessList: bal, blockContext: bc, firstTxNum: 0, initialTxNum: 0}, roTx))
	lc, _, _, _ := pe.blockExecutors[1].blockState.AccountLifecycleAt(addr, 1)
	require.NotEqual(t, state.LifecycleLive, lc)
}

// An account created in a finished but uncommitted block, drained in the next block
// while keeping its nonce, stays present: the seed reads the prev-block layers.
func TestStartBlockSeedsAgainstUncommittedPrevBlock(t *testing.T) {
	config := chain.AllProtocolChanges
	pe, roTx := newResumeTestExec(t, newResumeTestDB(t), config)
	pe.applyTx = roTx
	pe.blockExecMetrics = newBlockExecMetrics()
	pe.workersCtx = t.Context()
	addr := accounts.InternAddress(common.HexToAddress("0xd7a7"))
	created := accounts.NewAccount()
	created.Nonce = 1
	created.Balance = *uint256.NewInt(5)
	prev := state.NewVersionMap(nil)
	prev.WriteAddressExists(addr, state.Version{TxIndex: 0}, &created)
	prev.WriteNonce(addr, state.Version{TxIndex: 0}, created.Nonce, true)
	prev.WriteBalance(addr, state.Version{TxIndex: 0}, created.Balance, true)
	prev.SealUpTo(0)
	pe.prevBlocks = state.NewPrevBlockList()
	pe.prevBlocks.PushHead(1, 3, prev)
	acc, err := pe.prevBlockBase(state.NewReaderV3(pe.domainsRead().AsGetter(roTx)), 2).ReadAccountData(addr)
	require.NoError(t, err)
	require.NotNil(t, acc, "precondition: the prev-block layer holds the account")
	require.Equal(t, uint64(1), acc.Nonce)

	bal := types.BlockAccessList{{Address: addr.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}}}}
	header := &types.Header{Number: *uint256.NewInt(2)}
	bc := &exec.BlockContext{Header: header, Config: config}
	require.NoError(t, pe.processRequest(&execRequest{blockNum: 2, accessList: bal, blockContext: bc, firstTxNum: 3, initialTxNum: 0}, roTx))
	lc, _, _, _ := pe.blockExecutors[2].blockState.AccountLifecycleAt(addr, 1)
	require.Equal(t, state.LifecycleLive, lc)
}

func TestStartBlockSeedsAdoptedCodeForLaterTransactions(t *testing.T) {
	source, deposit, first, second := common.Address{1}, common.Address{2}, common.Address{3}, common.Address{4}
	preBlock := accounts.NewCode([]byte{0x60, 1})
	inBlock := accounts.NewCode([]byte{0x60, 2})
	account := accounts.NewAccount()
	account.CodeHash = preBlock.Hash
	db := newResumeTestDB(t)
	seedResumeTestDB(t, db, func(putter kv.TemporalPutDel) error {
		if err := putter.DomainPut(kv.AccountsDomain, source[:], accounts.SerialiseV3(&account), 0, nil); err != nil {
			return err
		}
		return putter.DomainPut(kv.CodeDomain, source[:], preBlock.Bytes, 0, nil)
	})
	config := chain.AllProtocolChanges
	pe, roTx := newResumeTestExec(t, db, config)
	pe.applyTx = roTx
	list := types.BlockAccessList{
		{Address: source},
		{Address: deposit, CodeChanges: []*types.CodeChange{{Index: 1, Bytecode: inBlock.Bytes}}},
		{Address: first, CodeChanges: []*types.CodeChange{{Index: 2, CodeHash: preBlock.Hash}}},
		{Address: second, CodeChanges: []*types.CodeChange{{Index: 2, CodeHash: inBlock.Hash}}},
	}
	header := &types.Header{Number: *uint256.NewInt(1)}
	bc := &exec.BlockContext{Header: header, Config: config}
	block := newBlockExec(1, common.Hash{}, nil, list, nil, false, nil)
	block.tasks = []*exec.TxTask{{BlockContext: bc, TxIndex: -1, TxNum: 1}}
	require.NoError(t, pe.startBlock(block))

	// The later transaction can read both adoptions before any worker executes the writes.
	for addr, want := range map[common.Address]accounts.Code{first: preBlock, second: inBlock} {
		got, _, ok := block.blockState.ReadCode(accounts.InternAddress(addr), 2)
		require.True(t, ok)
		require.Equal(t, want, got)
	}
}

func TestStartBlockKeepsAdoptedCodeReadErrorOperational(t *testing.T) {
	source, adopter := common.Address{1}, common.Address{2}
	adopted := accounts.NewCode([]byte{0x60, 1})
	account := accounts.NewAccount()
	account.CodeHash = adopted.Hash
	malformed := []byte{0, 0, 0}
	decodeErr := accounts.DeserialiseV3(new(accounts.Account), malformed)
	require.Error(t, decodeErr)
	for _, tc := range []struct {
		name    string
		record  []byte
		wantErr string
	}{
		{"undecodable account", malformed, decodeErr.Error()},
		{"mismatched bytecode", accounts.SerialiseV3(&account), "pre-block code does not match"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newResumeTestDB(t)
			seedResumeTestDB(t, db, func(putter kv.TemporalPutDel) error {
				if err := putter.DomainPut(kv.AccountsDomain, source[:], tc.record, 0, nil); err != nil {
					return err
				}
				return putter.DomainPut(kv.CodeDomain, source[:], []byte{0x60, 2}, 0, nil)
			})
			config := chain.AllProtocolChanges
			pe, roTx := newResumeTestExec(t, db, config)
			pe.applyTx = roTx
			list := types.BlockAccessList{
				{Address: source},
				{Address: adopter, CodeChanges: []*types.CodeChange{{Index: 1, CodeHash: adopted.Hash}}},
			}
			header := &types.Header{Number: *uint256.NewInt(1)}
			bc := &exec.BlockContext{Header: header, Config: config}
			block := newBlockExec(1, common.Hash{}, nil, list, nil, false, nil)
			block.tasks = []*exec.TxTask{{BlockContext: bc, TxIndex: -1, TxNum: 1}}
			err := pe.startBlock(block)
			require.ErrorContains(t, err, tc.wantErr)
			require.ErrorContains(t, err, "block 1")
			require.ErrorContains(t, err, source.Hex())
			require.NotErrorIs(t, err, rules.ErrInvalidBlock)
			require.NotErrorIs(t, err, types.ErrInvalidBlockAccessList)
		})
	}
}

func TestStartBlockSeedsRemovalsAgainstBlockStart(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xd7a5"))
	av := addr.Value()
	atBlock := accounts.NewAccount()
	atBlock.Balance = *uint256.NewInt(5)
	revived := accounts.NewAccount()
	revived.Nonce = 1
	db := newResumeTestDB(t)
	seedResumeTestDB(t, db, func(putter kv.TemporalPutDel) error {
		if err := putter.DomainPut(kv.AccountsDomain, av[:], accounts.SerialiseV3(&atBlock), 0, nil); err != nil {
			return err
		}
		if err := putter.DomainDel(kv.AccountsDomain, av[:], 101, nil); err != nil {
			return err
		}
		return putter.DomainPut(kv.AccountsDomain, av[:], accounts.SerialiseV3(&revived), 102, nil)
	})
	config := chain.AllProtocolChanges
	pe, roTx := newResumeTestExec(t, db, config)
	pe.applyTx = roTx
	pe.blockExecMetrics = newBlockExecMetrics()
	pe.workersCtx = t.Context()
	bal := types.BlockAccessList{{
		Address:        av,
		BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}},
		NonceChanges:   []*types.NonceChange{{Index: 2, Value: 1}},
	}}
	header := &types.Header{Number: *uint256.NewInt(1)}
	for name, task := range map[string]*exec.TxTask{
		"historical block": {BlockContext: &exec.BlockContext{Header: header, Config: config, HistoryExecution: true}, TxNum: 100, TxIndex: -1},
		"after revival":    {BlockContext: &exec.BlockContext{Header: header, Config: config}, TxNum: 103, TxIndex: 2},
	} {
		t.Run(name, func(t *testing.T) {
			block := newBlockExec(1, common.Hash{}, nil, bal, nil, false, nil)
			block.tasks = []*exec.TxTask{task}
			require.NoError(t, pe.startBlock(block))
			lc, _, _, _ := block.blockState.AccountLifecycleAt(addr, 1)
			require.NotEqual(t, state.LifecycleLive, lc, "the account was empty before its nonce increased")
		})
	}
}

func TestStartBlockRequiresHistoryBeforeSeedingRemovals(t *testing.T) {
	config := chain.AllProtocolChanges
	pe, roTx := newResumeTestExec(t, newResumeTestDB(t), config)
	pe.applyTx = roTx
	bal := types.BlockAccessList{{Address: common.Address{1}, BalanceChanges: []*types.BalanceChange{{Index: 1}}}}
	block := newBlockExec(1, common.Hash{}, nil, bal, nil, false, nil)
	header := &types.Header{Number: *uint256.NewInt(1)}
	block.tasks = []*exec.TxTask{{BlockContext: &exec.BlockContext{Header: header, Config: config}, TxNum: 103, TxIndex: 2}}
	require.ErrorIs(t, pe.startBlock(block), state.ErrPruned)
}

// processRequest must map a mid-block step edge to the right TxIndex: a view at the edge excludes the later write.
func TestProcessRequestSetsVersionMapBase(t *testing.T) {
	config := chain.AllProtocolChanges
	pe, roTx := newResumeTestExec(t, newResumeTestDB(t), config)
	pe.applyTx = roTx
	pe.blockExecMetrics = newBlockExecMetrics()
	pe.workersCtx = t.Context()
	addr := accounts.InternAddress(common.HexToAddress("0xd7a6"))
	bal := types.BlockAccessList{{Address: addr.Value(), BalanceChanges: []*types.BalanceChange{
		{Index: 1, Value: *uint256.NewInt(100)},
		{Index: 6, Value: *uint256.NewInt(600)},
	}}}
	header := &types.Header{Number: *uint256.NewInt(1)}
	bc := &exec.BlockContext{Header: header, Config: config}
	require.NoError(t, pe.processRequest(&execRequest{blockNum: 1, accessList: bal, blockContext: bc, firstTxNum: 10, initialTxNum: 0}, roTx))

	const edgeTxNum = 15
	view := pe.blockExecutors[1].blockState.View(edgeTxNum, state.NewNoopReader())
	acc, ok, _ := view.GetAccount(addr)
	require.NoError(t, view.Err())
	require.True(t, ok)
	require.Equal(t, uint64(100), acc.Balance.Uint64(), "view at the step edge must not include the write at txNum 16")
	acc, ok, _ = pe.blockExecutors[1].blockState.View(edgeTxNum+1, state.NewNoopReader()).GetAccount(addr)
	require.True(t, ok)
	require.Equal(t, uint64(600), acc.Balance.Uint64(), "view past txNum 16 includes its write")
}

// A block dispatches at most the window of tasks past the commit frontier, whether or not it
// carries a block access list: speculative work past the frontier stays bounded.
func TestDispatchLimitBoundsEveryBlock(t *testing.T) {
	addr := common.HexToAddress("0xd15a")
	for _, tc := range []struct {
		name string
		bal  types.BlockAccessList
	}{
		{"no access list", nil},
		{"empty access list", types.BlockAccessList{}},
		{"access list", types.BlockAccessList{{Address: addr, BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(1)}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			be := &blockExecutor{blockState: state.NewBlockState(tc.bal), tasks: make([]*exec.TxTask, 100)}
			be.committedFrontier.Store(-1)
			require.Equal(t, dispatchWindow(4)-1, be.dispatchLimit(4))
			be.committedFrontier.Store(90)
			require.Equal(t, 99, be.dispatchLimit(4))
		})
	}
}

func TestResumedLoglessReceiptUsesLegacyPrefixLogCount(t *testing.T) {
	assert := assert.New(t)
	saved := statecfg.Schema
	statecfg.Schema.ReceiptDomain.FileVersion.DataKV = version.V1_0_standart
	statecfg.EnableHistoricalRCache()
	t.Cleanup(func() { statecfg.Schema = saved })
	db := newResumeTestDB(t)

	config := chain.TestChainBerlinConfig
	tx0 := signSelfSendTx(t, 0, 0, 1, 21000, config, 0)
	tx1 := signSelfSendTx(t, 1, 0, 1, 21000, config, 0)

	// Fund the sender at txNum 0 and store tx0's receipt values at txNum 1,
	// simulating a batch that committed mid-block after tx0.
	seedResumeTestDB(t, db, func(putter kv.TemporalPutDel) error {
		acc := accounts.NewAccount()
		acc.Balance = *uint256.NewInt(1_000_000_000)
		if err := putter.DomainPut(kv.AccountsDomain, senderIsCoinbaseKey.rawAddress[:], accounts.SerialiseV3(&acc), 0, nil); err != nil {
			return err
		}
		if err := rawtemporaldb.AppendReceiptMetadata(putter, 0, 21000, 0, 1); err != nil {
			return err
		}
		var writer rawtemporaldb.ReceiptWriter
		if err := writer.Append(putter, &types.Receipt{Status: 1, CumulativeGasUsed: 21000, Logs: types.Logs{{Address: common.Address{1}}}}, 1); err != nil {
			return err
		}
		return writer.Append(putter, nil, 2)
	})

	bc := &exec.BlockContext{
		Header: &types.Header{
			Number:   *uint256.NewInt(1),
			GasLimit: 10_000_000,
		},
		Config: config,
		Txs:    []types.Transaction{tx0, tx1},
	}
	txTask := &exec.TxTask{
		BlockContext: bc,
		TxNum:        2,
		TxIndex:      1,
	}

	pe, roTx := newResumeTestExec(t, db, config)
	require.True(t, rawtemporaldb.ReceiptStoresFirstLogIdx(roTx))

	gasPool := new(protocol.GasPool).AddGas(10_000_000)

	be := newBlockExec(1, common.Hash{}, gasPool, nil, discardConsumers(4), false, nil)
	txTask.Index = 0
	// Block-end anchor task (TxIndex == len(Txs)). The finalize step anchors on
	// the last task, and a block-end task's versionMap index is exempt from the
	// per-tx seal, so the coinbase-reward flush lands on an unsealed cell.
	// Production's task generator always appends it (for txIndex := -1; txIndex <=
	// len(txs)); without it here, finalize reuses the sealed last-tx index.
	endTask := &exec.TxTask{
		BlockContext: bc,
		TxNum:        3,
		TxIndex:      2,
		Index:        1,
	}
	endVersion := *endTask
	endVersion.Incarnation = 1
	be.tasks = []*exec.TxTask{txTask, endTask}
	be.results = []*execResult{nil, {TxResult: &exec.TxResult{TxTask: &endVersion}}}
	be.finalizedResults[1] = &execResult{TxResult: &exec.TxResult{TxTask: &endVersion}}
	be.execTasks.setInProgress(0)
	be.execTasks.setComplete(1)
	be.validateTasks.setComplete(1)
	be.publishTasks.setComplete(1)

	tVersion := *txTask
	tVersion.Incarnation = 1

	txResult := &exec.TxResult{
		TxTask: &tVersion,
		ExecutionResult: evmtypes.ExecutionResult{
			ReceiptGasUsed: 10000,
		},
	}

	res, err := be.nextResult(context.Background(), pe, txResult, roTx)
	assert.NoError(err)
	assert.NotNil(res)

	assert.True(res.isPartial)
	assert.True(res.receiptsComplete)
	if assert.Len(res.Receipts, 2) {
		assert.Equal(uint(0), res.Receipts[0].TransactionIndex)
		assert.Equal(uint64(21000), res.Receipts[0].CumulativeGasUsed)
		assert.Equal(uint(1), res.Receipts[1].TransactionIndex)
		assert.Equal(uint64(31000), res.Receipts[1].CumulativeGasUsed)
		require.Len(t, res.Receipts[0].Logs, 1)
		assert.Equal(uint32(1), res.Receipts[1].FirstLogIndexWithinBlock)
	}
}
