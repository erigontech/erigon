package stagedsync

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func mkDetTask(txIndex int) *exec.TxTask {
	return &exec.TxTask{
		BlockContext: &exec.BlockContext{
			Header: &types.Header{Number: *uint256.NewInt(1)},
		},
		TxNum:   uint64(txIndex + 1),
		TxIndex: txIndex,
	}
}

func newDetExecutor(t *testing.T, n int) *blockExecutor {
	t.Helper()
	tasks := make([]*exec.TxTask, n)
	poolTasks := make([]*poolTask, n)
	for i := range tasks {
		tasks[i] = mkDetTask(i)
		poolTasks[i] = &poolTask{}
	}
	return &blockExecutor{
		tasks:               tasks,
		slots:               make([]taskSlot, n),
		blockState:          state.NewBlockState(nil),
		readerByAddr:        map[accounts.Address][]addrReader{},
		coinbaseFlushedUpTo: -1,
		execFailed:          make([]int, n),
		poolTasks:           poolTasks,
		writeChangedPrev:    map[int]*state.WriteSet{},
	}
}

// markValidated drives a task through pending -> in-progress -> complete, the
// state a tx reaches when it has been early-validated (trusting the worker
// verdict) but not yet finalized/sealed.
func markValidated(be *blockExecutor, tx int) {
	be.validateTasks.pushPending(tx)
	be.validateTasks.takeNextPending()
	be.validateTasks.markComplete(tx)
}

// TestValidated_ReaderReExecutedWhenWriterChangesAfterReaderCommits pins the
// detection when the reader is already committed at the moment the writer
// changes: revalidateCommittedDependents must un-commit and re-execute it.
func TestValidated_ReaderReExecutedWhenWriterChangesAfterReaderCommits(t *testing.T) {
	be := newDetExecutor(t, 2)
	addr := accounts.InternAddress(common.HexToAddress("0x00000000000000000000000000000000000000aa"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	v1 := *uint256.NewInt(0x1111)
	v2 := *uint256.NewInt(0x2222)

	// W (tx0) writes key=v1, Validated at (0,0).
	wWrites := newWS().stor(addr, key, state.Version{TxIndex: 0, Incarnation: 0}, v1).build()
	be.recordWrites(state.Version{TxIndex: 0, Incarnation: 0}, wWrites)
	be.blockState.FlushWrites(wWrites, false)
	be.blockState.MarkWritesValidated(wWrites, nil)

	// R (tx1) early-broke on W's Validated value, recorded the dep at (0,0), and
	// is validated (committed) early.
	rReads := state.ReadSet{}
	rReads.SetHeader(addr, state.StoragePath, key, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 0, Incarnation: 0}})
	be.recordReads(state.Version{TxIndex: 1, Incarnation: 0}, &rReads)
	be.indexReads(1, rReads)
	be.slots[1].finalized = &execResult{TxResult: &exec.TxResult{TxTask: be.tasks[1]}}
	markValidated(be, 1)
	require.True(t, be.validateTasks.checkComplete(1))

	// W re-executes (the minority): key -> v2 at a new incarnation.
	newW := newWS().stor(addr, key, state.Version{TxIndex: 0, Incarnation: 1}, v2).build()
	be.recordWrites(state.Version{TxIndex: 0, Incarnation: 1}, newW)
	be.blockState.WriteStorage(addr, key, state.Version{TxIndex: 0, Incarnation: 1}, v2, false)

	be.revalidateCommittedDependents(0, wWrites)

	require.False(t, be.validateTasks.checkComplete(1),
		"R was committed against W's in-flight value; W changed -> R must be un-committed")
	require.True(t, be.poolTasks[1].pending, "R must be signalled for re-execution")
}

// A committed reader re-validated stale against an estimate writer parks on that
// writer, so only the writer's own commit (not an earlier one) queues it for re-exec.
func TestEstimateReexecWaitsForWriterCommit(t *testing.T) {
	pe, be := newPoolUnit(t, 4)
	be.slots = make([]taskSlot, 4)
	be.execFailed = make([]int, 4)
	addr := accounts.InternAddress(common.HexToAddress("0xaa"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	reads := state.ReadSet{}
	reads.SetHeader(addr, state.StoragePath, key, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 0}})
	be.recordReads(state.Version{TxIndex: 3}, &reads)
	be.indexReads(3, reads)
	be.slots[3].finalized = &execResult{TxResult: &exec.TxResult{TxTask: be.tasks[3]}}
	markValidated(be, 3)
	pt := newPoolUnitTask(be, 3)
	pt.parked = true
	writes := newWS().stor(addr, key, state.Version{TxIndex: 1}, *uint256.NewInt(7)).build()
	be.recordWrites(state.Version{TxIndex: 1}, writes)
	be.blockState.FlushWrites(writes, false)

	be.revalidateCommittedDependents(1, nil)
	require.False(t, be.validateTasks.checkComplete(3))
	be.signalCommitted(0)
	require.Zero(t, pe.pool.queue.Len())
	be.signalCommitted(1)
	require.Equal(t, 1, pe.pool.queue.Len(), "the commit of the estimate writer must queue the stale reader")
	require.Same(t, pt, pe.pool.pop())
}

// Same as above with the writer already validated: the stale reader still waits for
// the writer's commit, not an earlier task's.
func TestValidatedReexecWaitsForStaleWriterCommit(t *testing.T) {
	pe, be := newPoolUnit(t, 4)
	be.slots = make([]taskSlot, 4)
	be.execFailed = make([]int, 4)
	addr := accounts.InternAddress(common.HexToAddress("0xaa"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	reads := state.ReadSet{}
	reads.SetHeader(addr, state.StoragePath, key, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 0}})
	be.recordReads(state.Version{TxIndex: 3}, &reads)
	be.indexReads(3, reads)
	be.slots[3].finalized = &execResult{TxResult: &exec.TxResult{TxTask: be.tasks[3]}}
	markValidated(be, 3)
	pt := newPoolUnitTask(be, 3)
	pt.parked = true
	writes := newWS().stor(addr, key, state.Version{TxIndex: 1}, *uint256.NewInt(7)).build()
	be.recordWrites(state.Version{TxIndex: 1}, writes)
	be.blockState.FlushWrites(writes, false)
	be.blockState.MarkWritesValidated(writes, nil)

	be.revalidateCommittedDependents(1, nil)
	require.False(t, be.validateTasks.checkComplete(3))
	be.signalCommitted(0)
	require.Zero(t, pe.pool.queue.Len())
	be.signalCommitted(1)
	require.Equal(t, 1, pe.pool.queue.Len(), "the writer's commit must queue the stale reader")
	require.Same(t, pt, pe.pool.pop())
}

// TestValidated_CrossPathLifecycleWriteReExecutesReader pins item 2 at the executor
// level: a reader committed against a live account must be un-committed when a lower-
// index tx self-destructs that account, even though the reader read a DIFFERENT field
// (balance) than the destruct writes (SelfDestruct). The revalidation index must select
// the reader by address for a whole-account lifecycle write, not only by the exact
// written cell — otherwise R keeps a stale live balance and the block root is wrong.
func TestValidated_CrossPathLifecycleWriteReExecutesReader(t *testing.T) {
	be := newDetExecutor(t, 3)
	addr := accounts.InternAddress(common.HexToAddress("0x00000000000000000000000000000000000000aa"))
	baseBal := *uint256.NewInt(1_000)

	// Base: addr live with a balance at (0,0), Validated.
	baseW := newWS().bal(addr, state.Version{TxIndex: 0, Incarnation: 0}, baseBal).build()
	be.recordWrites(state.Version{TxIndex: 0, Incarnation: 0}, baseW)
	be.blockState.FlushWrites(baseW, false)
	be.blockState.MarkWritesValidated(baseW, nil)

	// R (tx2) read addr.BALANCE at (0,0) while live, recorded the dep, committed early.
	rReads := state.ReadSet{}
	rReads.SetHeader(addr, state.BalancePath, accounts.NilKey, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 0, Incarnation: 0}})
	be.recordReads(state.Version{TxIndex: 2, Incarnation: 0}, &rReads)
	be.indexReads(2, rReads)
	be.slots[2].finalized = &execResult{TxResult: &exec.TxResult{TxTask: be.tasks[2]}}
	markValidated(be, 2)
	require.True(t, be.validateTasks.checkComplete(2))

	// W1 (tx1) self-destructs addr — writes SelfDestructPath only, never BalancePath.
	sdW := newWS().selfDestruct(addr, state.Version{TxIndex: 1, Incarnation: 0}, true).build()
	be.recordWrites(state.Version{TxIndex: 1, Incarnation: 0}, sdW)
	be.blockState.FlushWrites(sdW, false)
	be.blockState.MarkWritesValidated(sdW, nil)

	be.revalidateCommittedDependents(1, nil)

	require.False(t, be.validateTasks.checkComplete(2),
		"R read a live balance; a later self-destruct of that account must un-commit R (cross-path lifecycle dep)")
	require.True(t, be.poolTasks[2].pending, "R must be signalled for re-execution")
}

// TestValidated_ReaderCommittingAfterWriterChange pins the OTHER ordering: the
// writer changes BEFORE the reader commits, so revalidateCommittedDependents(W)
// fires while R is not yet a committed dependent and never re-checks it. This
// probes whether the early-validated reader (which recorded the stale value) is
// left committed-stale — the "why re-execution is not forced" case.
func TestValidated_ReaderCommittingAfterWriterChange(t *testing.T) {
	be := newDetExecutor(t, 2)
	addr := accounts.InternAddress(common.HexToAddress("0x00000000000000000000000000000000000000aa"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	v1 := *uint256.NewInt(0x1111)
	v2 := *uint256.NewInt(0x2222)

	// W (tx0) Validated at (0,0)=v1.
	wWrites := newWS().stor(addr, key, state.Version{TxIndex: 0, Incarnation: 0}, v1).build()
	be.recordWrites(state.Version{TxIndex: 0, Incarnation: 0}, wWrites)
	be.blockState.FlushWrites(wWrites, false)
	be.blockState.MarkWritesValidated(wWrites, nil)

	// R executed against v1 and recorded the dep at (0,0) — but hasn't committed yet.
	rReads := state.ReadSet{}
	rReads.SetHeader(addr, state.StoragePath, key, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 0, Incarnation: 0}})
	be.recordReads(state.Version{TxIndex: 1, Incarnation: 0}, &rReads)
	be.indexReads(1, rReads)
	be.slots[1].finalized = &execResult{TxResult: &exec.TxResult{TxTask: be.tasks[1]}}

	// W re-executes to v2 BEFORE R commits; revalidate fires now (R not committed).
	newW := newWS().stor(addr, key, state.Version{TxIndex: 0, Incarnation: 1}, v2).build()
	be.recordWrites(state.Version{TxIndex: 0, Incarnation: 1}, newW)
	be.blockState.WriteStorage(addr, key, state.Version{TxIndex: 0, Incarnation: 1}, v2, false)
	be.revalidateCommittedDependents(0, wWrites) // R is not complete yet -> not re-checked

	// R now commits early, trusting a worker verdict computed against the stale v1.
	markValidated(be, 1)

	// Is R's stale read noticed? Validate R against the current versionMap.
	got := be.blockState.ValidateReadSet(1, *be.slotReads(1),
		func(rv, wv state.Version) state.VersionValidity {
			if rv != wv {
				return state.VersionInvalid
			}
			return state.VersionValid
		}, false, "")
	require.Equal(t, state.VersionInvalid, got,
		"R recorded v1@(0,0) but W is now v2@(0,1): R's read is stale and must be seen as invalid at any re-check")
	require.True(t, be.validateTasks.checkComplete(1),
		"R was committed early trusting the worker verdict; nothing re-checked it after the change")
}

// TestFinalizeRevalidatesStaleCommittedReader pins R12a: the finalize boundary
// re-validates every committed tx, un-committing a stale reader even when nothing
// flagged it dirty. W (tx0) commits v1; R (tx1) reads it and commits early, outside
// any dirty list; W's final value is v2. With the incarnation frontier replacing
// DropWrite's per-cell delete, no dirty-tracking re-flags R — only the unconditional
// re-validation in advanceCoinbaseAndFinalize catches it.
func TestFinalizeRevalidatesStaleCommittedReader(t *testing.T) {
	be := newDetExecutor(t, 2)
	addr := accounts.InternAddress(common.HexToAddress("0x00000000000000000000000000000000000000aa"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	v1 := *uint256.NewInt(0x1111)
	v2 := *uint256.NewInt(0x2222)

	// W (tx0) writes key=v1 at (0,0), validated, and is finalized up to tx0.
	wWrites := newWS().stor(addr, key, state.Version{TxIndex: 0, Incarnation: 0}, v1).build()
	be.recordWrites(state.Version{TxIndex: 0, Incarnation: 0}, wWrites)
	be.blockState.FlushWrites(wWrites, false)
	be.blockState.MarkWritesValidated(wWrites, nil)
	markValidated(be, 0)
	be.coinbaseFlushedUpTo = 0

	// R (tx1) read W's value at (0,0) and committed early, trusting the worker verdict.
	rReads := state.ReadSet{}
	rReads.SetHeader(addr, state.StoragePath, key, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 0, Incarnation: 0}})
	be.recordReads(state.Version{TxIndex: 1, Incarnation: 0}, &rReads)
	be.indexReads(1, rReads)
	be.slots[1].finalized = &execResult{TxResult: &exec.TxResult{TxTask: be.tasks[1]}}
	markValidated(be, 1)
	require.True(t, be.validateTasks.checkComplete(1))
	require.False(t, be.poolTasks[1].pending, "R is committed and on no dirty list")

	// W's final value is v2 at (0,1): the incarnation frontier hides v1, but no
	// dirty-tracking re-flags R.
	newW := newWS().stor(addr, key, state.Version{TxIndex: 0, Incarnation: 1}, v2).build()
	be.recordWrites(state.Version{TxIndex: 0, Incarnation: 1}, newW)
	be.blockState.WriteStorage(addr, key, state.Version{TxIndex: 0, Incarnation: 1}, v2, false)

	r, err := be.advanceCoinbaseAndFinalize(nil, nil, new(state.StateReader))
	require.NoError(t, err)
	require.Nil(t, r)

	require.False(t, be.validateTasks.checkComplete(1),
		"finalize re-validation must un-commit R: its recorded (0,0) no longer matches W's final (0,1)")
	require.True(t, be.poolTasks[1].pending, "R must be signalled for re-execution")
}

// A write that a writer's new incarnation drops may not be in the BAL, so the BAL
// skip must not hide the readers of that dropped cell.
func TestRevalCandidates_BALKeepsReadersOfDroppedWrite(t *testing.T) {
	be := newDetExecutor(t, 2)
	be.blockState.HasBAL = true
	addr := accounts.InternAddress(common.HexToAddress("0x00000000000000000000000000000000000000aa"))
	key := accounts.InternKey(common.HexToHash("0x01"))

	oldW := newWS().stor(addr, key, state.Version{TxIndex: 0, Incarnation: 0}, *uint256.NewInt(0x1111)).build()
	rReads := state.ReadSet{}
	rReads.SetHeader(addr, state.StoragePath, key, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 0, Incarnation: 0}})
	be.indexReads(1, rReads)

	require.Equal(t, []int{1}, be.revalCandidates(0, newWS().build(), oldW))
}

// A re-run that abandons a write raises the tx's incarnation frontier, hiding the prior run's cell
// without mutating the map (R12/R16). A value the access list seeds *at* the tx is an immutable seed
// (R16) the dropped write never displaced, so a later tx keeps reading it at the seed's own version.
// A value seeded only *below* the tx is a separate lower cell: the dropped write above it is hidden
// by the frontier, so the read falls through to that lower seed.
func TestSelfLoopFlushKeepsTheSeedOfADroppedWrite(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0x00000000000000000000000000000000000000aa"))
	slot := accounts.InternKey(common.HexToHash("0x01"))
	earlier := state.Version{TxIndex: 1}
	seedCode, otherCode := accounts.NewCode([]byte{0x60, 0x01}), accounts.NewCode([]byte{0x60, 0x02})
	cases := []struct {
		name    string
		seed    func(index uint32) types.AccountChanges
		earlier *state.WriteSet
		paths   []state.AccountPath
		value   func(*state.VersionMap) any
		want    any
	}{
		{
			"balance",
			func(index uint32) types.AccountChanges {
				return types.AccountChanges{BalanceChanges: []*types.BalanceChange{{Index: index, Value: *uint256.NewInt(7)}}}
			},
			newWS().bal(addr, earlier, *uint256.NewInt(8)).build(),
			[]state.AccountPath{state.BalancePath},
			func(vm *state.VersionMap) any { v, _, _ := vm.ReadBalance(addr, 2); return v }, *uint256.NewInt(7),
		},
		{
			"balance of a removed account",
			func(index uint32) types.AccountChanges {
				return types.AccountChanges{BalanceChanges: []*types.BalanceChange{{Index: index, Value: *uint256.NewInt(7)}}}
			},
			newWS().emptyRemoval(addr, earlier).build(),
			[]state.AccountPath{state.BalancePath},
			func(vm *state.VersionMap) any { v, _, _ := vm.ReadBalance(addr, 2); return v }, *uint256.NewInt(7),
		},
		{
			"nonce",
			func(index uint32) types.AccountChanges {
				return types.AccountChanges{NonceChanges: []*types.NonceChange{{Index: index, Value: 7}}}
			},
			newWS().nonce(addr, earlier, 8).build(),
			[]state.AccountPath{state.NoncePath},
			func(vm *state.VersionMap) any { v, _, _ := vm.ReadNonce(addr, 2); return v }, uint64(7),
		},
		{
			"code",
			func(index uint32) types.AccountChanges {
				return types.AccountChanges{CodeChanges: []*types.CodeChange{{Index: index, Bytecode: seedCode.Bytes}}}
			},
			newWS().code(addr, earlier, otherCode).codeHash(addr, earlier, otherCode.Hash).codeSize(addr, earlier, otherCode.Len()+1).build(),
			[]state.AccountPath{state.CodePath, state.CodeHashPath, state.CodeSizePath},
			func(vm *state.VersionMap) any {
				code, _, _ := vm.ReadCode(addr, 2)
				hash, _, _ := vm.ReadCodeHash(addr, 2)
				size, _, _ := vm.ReadCodeSize(addr, 2)
				return []any{code.Bytes, hash, size}
			},
			[]any{seedCode.Bytes, seedCode.Hash, seedCode.Len()},
		},
		{
			"storage",
			func(index uint32) types.AccountChanges {
				return types.AccountChanges{StorageChanges: []types.SlotChanges{{Slot: slot, Changes: []*types.StorageChange{{Index: index, Value: *uint256.NewInt(7)}}}}}
			},
			newWS().stor(addr, slot, earlier, *uint256.NewInt(8)).build(),
			[]state.AccountPath{state.StoragePath},
			func(vm *state.VersionMap) any { v, _, _ := vm.ReadStorage(addr, slot, 2); return v }, *uint256.NewInt(7),
		},
	}
	dropping := state.Version{TxIndex: 1, Incarnation: 1}
	for _, c := range cases {
		for _, at := range []struct {
			name  string
			index uint32
			want  state.Version
		}{
			{"seeded at the tx", 2, earlier},
			{"seeded below the tx", 1, state.Version{TxIndex: 0}},
		} {
			t.Run(c.name+" "+at.name, func(t *testing.T) {
				be := newDetExecutor(t, 3)
				seed := c.seed(at.index)
				seed.Address = addr.Value()
				be.blockState.VersionMap = state.NewVersionMap(types.BlockAccessList{seed})
				be.blockState.VersionMap.InitStamps(2)
				be.selfLoopFlush(&exec.TxResult{TxTask: be.tasks[1], TxOut: c.earlier})
				dropTask := mkDetTask(1)
				dropTask.Incarnation = dropping.Incarnation
				be.selfLoopFlush(&exec.TxResult{TxTask: dropTask, TxOut: &state.WriteSet{}})

				key := accounts.NilKey
				if c.paths[0] == state.StoragePath {
					key = slot
				}
				for _, path := range c.paths {
					res := be.blockState.ReadStatus(addr, path, key, 2)
					require.Equal(t, state.MVReadResultDone, res.Status(), path)
					require.Equal(t, at.want, res.Version(), path)
					require.NotEqual(t, state.ValueDeleted, res.ValStatus(), path)
				}
				require.Equal(t, c.want, c.value(be.blockState.VersionMap))
			})
		}
	}
}

// The named-writer tests below pin WHICH writer validateWithBlocker / selfLoopEvaluate name a
// stale reader to wait for. Naming the highest stale writer (not merely tx-1) is what lets a
// re-run wait on its actual dependency and re-run as soon as that writer validates, out of order.

// TestValidateNowNamesHighestWriterPastAnEstimate: a reader stale against two writers must wait
// for the higher one, not the first the scan meets.
func TestValidateNowNamesHighestWriterPastAnEstimate(t *testing.T) {
	// Reader at tx5 so the tx-1 fallback (4) differs from the highest stale
	// writer (2): a blocker of 2 can only come from naming the writer.
	be := newDetExecutor(t, 6)
	estAddr := accounts.InternAddress(common.HexToAddress("0xaa"))
	slotAddr := accounts.InternAddress(common.HexToAddress("0xbb"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	reads := state.ReadSet{}
	reads.SetHeader(estAddr, state.BalancePath, accounts.NilKey, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 0}})
	reads.SetHeader(slotAddr, state.StoragePath, key, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 0}})
	be.recordReads(state.Version{TxIndex: 5}, &reads)
	estimate := newWS().bal(estAddr, state.Version{TxIndex: 1}, *uint256.NewInt(5)).build()
	be.blockState.FlushWrites(estimate, false)
	stale := newWS().stor(slotAddr, key, state.Version{TxIndex: 2}, *uint256.NewInt(7)).build()
	be.blockState.FlushWrites(stale, false)
	be.blockState.MarkWritesValidated(stale, nil)

	valid, blocker := be.validateWithBlocker(5)
	require.False(t, valid)
	require.Equal(t, 2, blocker, "the blocker must be the highest stale writer, not the first one the scan meets")
}

// TestValidateNowNamesTheReadsOwnEstimateWriter: a read whose own writer is re-running must wait
// for that writer.
func TestValidateNowNamesTheReadsOwnEstimateWriter(t *testing.T) {
	be := newDetExecutor(t, 4)
	addrA := accounts.InternAddress(common.HexToAddress("0xaa"))
	addrB := accounts.InternAddress(common.HexToAddress("0xbb"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	reads := state.ReadSet{}
	reads.SetHeader(addrA, state.BalancePath, accounts.NilKey, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: -1}})
	reads.SetHeader(addrB, state.StoragePath, key, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 1}})
	be.recordReads(state.Version{TxIndex: 3}, &reads)
	validated := newWS().bal(addrA, state.Version{TxIndex: 0}, *uint256.NewInt(5)).build()
	be.blockState.FlushWrites(validated, false)
	be.blockState.MarkWritesValidated(validated, nil)
	rerun := newWS().stor(addrB, key, state.Version{TxIndex: 1, Incarnation: 1}, *uint256.NewInt(7)).build()
	be.blockState.FlushWrites(rerun, false)

	valid, blocker := be.validateWithBlocker(3)
	require.False(t, valid)
	require.Equal(t, 1, blocker, "a read whose own writer is re-running must wait for that writer")
}

// TestSelfLoopEvaluateNamesHighestEstimateWriter: a run that read two in-flight estimates must
// wait for the higher writer.
func TestSelfLoopEvaluateNamesHighestEstimateWriter(t *testing.T) {
	be := newDetExecutor(t, 4)
	addrA := accounts.InternAddress(common.HexToAddress("0xaa"))
	addrB := accounts.InternAddress(common.HexToAddress("0xbb"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	reads := state.ReadSet{}
	reads.SetHeader(addrA, state.BalancePath, accounts.NilKey, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 0}})
	reads.SetHeader(addrB, state.StoragePath, key, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 0}})
	low := newWS().bal(addrA, state.Version{TxIndex: 1}, *uint256.NewInt(5)).build()
	be.blockState.FlushWrites(low, false)
	high := newWS().stor(addrB, key, state.Version{TxIndex: 2}, *uint256.NewInt(7)).build()
	be.blockState.FlushWrites(high, false)
	tv := &exec.TxTask{BlockContext: &exec.BlockContext{Header: &types.Header{Number: *uint256.NewInt(1)}}, TxIndex: 3, Index: 3}

	valid, _, blocker, _ := be.selfLoopEvaluate(tv, &exec.TxResult{TxIn: &reads})
	require.False(t, valid)
	require.Equal(t, 2, blocker, "a run that read two estimates must wait for the higher writer")
}

// TestValidateNowWaitsForPredecessorWhenAnUnnamedCheckFails: a scan stopped by a check that names
// no writer must fall back to tx-1.
func TestValidateNowWaitsForPredecessorWhenAnUnnamedCheckFails(t *testing.T) {
	be := newDetExecutor(t, 4)
	addrA := accounts.InternAddress(common.HexToAddress("0xaa"))
	addrB := accounts.InternAddress(common.HexToAddress("0xbb"))
	reads := state.ReadSet{}
	reads.SetHeader(addrA, state.BalancePath, accounts.NilKey, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: -1}})
	reads.SetHeader(addrB, state.NoncePath, accounts.NilKey, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 2}})
	be.recordReads(state.Version{TxIndex: 3}, &reads)
	validated := newWS().bal(addrA, state.Version{TxIndex: 0}, *uint256.NewInt(5)).build()
	be.blockState.FlushWrites(validated, false)
	be.blockState.MarkWritesValidated(validated, nil)

	valid, blocker := be.validateWithBlocker(3)
	require.False(t, valid)
	require.Equal(t, 2, blocker, "a scan stopped by a check that names no writer must fall back to tx-1")
}

// TestValidateNowWaitsForTheWriterThatDroppedTheRead: a read whose writer dropped the write on a
// re-run must wait for that writer, not the whole lower prefix.
func TestValidateNowWaitsForTheWriterThatDroppedTheRead(t *testing.T) {
	// Reader at tx5 so the tx-1 fallback (4) differs from the read's own writer
	// (2): a blocker of 2 can only come from naming the writer that dropped it.
	be := newDetExecutor(t, 6)
	addrB := accounts.InternAddress(common.HexToAddress("0xbb"))
	key := accounts.InternKey(common.HexToHash("0x01"))
	reads := state.ReadSet{}
	reads.SetHeader(addrB, state.StoragePath, key, state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 2}})
	be.recordReads(state.Version{TxIndex: 5}, &reads)
	low := newWS().stor(addrB, key, state.Version{TxIndex: 0}, *uint256.NewInt(5)).build()
	be.blockState.FlushWrites(low, false)
	be.blockState.MarkWritesValidated(low, nil)

	valid, blocker := be.validateWithBlocker(5)
	require.False(t, valid)
	require.Equal(t, 2, blocker, "a read whose writer dropped the write must wait for that writer")
}

// TestWipedReadTracksRepublishedWriter: a wiped read republished by the same writer names no new
// blocker, but a later unrelated writer of the same path is named.
func TestWipedReadTracksRepublishedWriter(t *testing.T) {
	be := newDetExecutor(t, 4)
	addr := accounts.InternAddress(common.HexToAddress("0xaa"))
	writer := state.Version{TxIndex: 0}
	be.blockState.WriteSelfDestruct(addr, writer, true, true)
	reader := state.NewWithVersionMap(state.NewNoopReader(), be.blockState.VersionMap)
	defer reader.Close()
	reader.WithTxContext(1, 3)
	balance, err := reader.GetBalance(addr)
	require.NoError(t, err)
	require.True(t, balance.IsZero())
	be.recordReads(state.Version{TxIndex: 3}, reader.Reads())
	require.True(t, be.validateNow(3))

	writer.Incarnation++
	be.blockState.WriteSelfDestruct(addr, writer, true, true)
	require.False(t, be.validateNow(3))
	stale, blocker, scanned := be.staleReadSet(3, *be.slotReads(3))
	require.True(t, stale)
	require.True(t, scanned)
	require.Equal(t, -1, blocker, "same writer already republished")

	be.blockState.WriteSelfDestruct(addr, state.Version{TxIndex: 1}, true, true)
	valid, blocker := be.validateWithBlocker(3)
	require.False(t, valid)
	require.Equal(t, 1, blocker, "wait for the new writer, not the unrelated predecessor")
}
