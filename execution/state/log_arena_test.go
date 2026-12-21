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

package state

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
)

func TestLogsRlpHash(t *testing.T) {
	t.Parallel()

	t.Run("no logs", func(t *testing.T) {
		ts := New(nil)
		require.Equal(t, types.RlpHash(ts.Logs()), ts.LogsRlpHash())
	})

	t.Run("logs across transactions", func(t *testing.T) {
		ts := New(nil)
		ts.WithTxContext(1, 0)
		ts.AddLog(&types.Log{Address: common.HexToAddress("0x1")})
		ts.AddLog(&types.Log{
			Address: common.HexToAddress("0x2"),
			Topics:  []common.Hash{common.HexToHash("0xaa"), common.HexToHash("0xbb")},
			Data:    bytes.Repeat([]byte{0x11}, 100),
		})
		ts.WithTxContext(1, 2)
		ts.AddLog(&types.Log{
			Address: common.HexToAddress("0x3"),
			Topics:  []common.Hash{common.HexToHash("0xcc")},
			Data:    []byte{0x01},
		})

		require.Equal(t, types.RlpHash(ts.Logs()), ts.LogsRlpHash())
	})
}

// A reused entry must not carry any field of the block that used it before.
// Address is the sharpest one: it is a consensus field with no length the
// caller has to honour, so AllocLog takes it rather than trusting the caller.
func TestAllocLogClearsReusedEntry(t *testing.T) {
	t.Parallel()

	ts := New(nil)
	ts.WithTxContext(1, 0)
	lp := ts.AllocLog(common.HexToAddress("0xaa"), 2, 4)
	lp.Topics[0], lp.Topics[1] = common.HexToHash("0x11"), common.HexToHash("0x22")
	copy(lp.Data, []byte{1, 2, 3, 4})
	lp.TxHash, lp.BlockHash = common.HexToHash("0xde"), common.HexToHash("0xad")
	lp.BlockNumber, lp.Removed = 7, true
	ts.NotifyLog(lp)

	ts.Reset()
	ts.WithTxContext(2, 0)
	reused := ts.AllocLog(common.HexToAddress("0xbb"), 1, 1)
	require.Same(t, lp, reused, "entry is reused")
	require.Equal(t, common.HexToAddress("0xbb"), reused.Address)
	require.Equal(t, common.Hash{}, reused.TxHash)
	require.Equal(t, common.Hash{}, reused.BlockHash)
	require.Zero(t, reused.BlockNumber)
	require.False(t, reused.Removed)
}

// Growing the run past its capacity must keep what earlier transactions wrote:
// Logs and LogsRlpHash read the whole block.
func TestAllocLogKeepsEarlierTxsAcrossGrowth(t *testing.T) {
	t.Parallel()

	var rs ReceiptState
	for txIndex := range 64 {
		rs.CommitLogs(types.Logs{{
			Address: common.BytesToAddress([]byte{byte(txIndex)}),
			TxIndex: hexutil.Uint(txIndex),
		}})
	}
	logs := rs.Logs()
	require.Len(t, logs, 64)
	for txIndex := range 64 {
		require.Equal(t, common.BytesToAddress([]byte{byte(txIndex)}), logs[txIndex].Address, "tx %d", txIndex)
		require.Equal(t, hexutil.Uint(txIndex), logs[txIndex].TxIndex)
		require.Equal(t, hexutil.Uint(txIndex), logs[txIndex].Index, "block-wide index tracks the aggregate")
	}
}

func TestLogsIsNilWhenEmpty(t *testing.T) {
	t.Parallel()

	ts := New(nil)
	require.Nil(t, ts.Logs())

	ts.WithTxContext(1, 0)
	ts.AddLog(&types.Log{Address: common.HexToAddress("0x1")})
	ts.Reset()
	require.Nil(t, ts.Logs(), "the reused buffer must not surface as an empty slice")
}

func TestAddLogKeepsCallerTxAndBlockHash(t *testing.T) {
	t.Parallel()

	ts := New(nil)
	ts.WithTxContext(1, 0)
	ts.AddLog(&types.Log{
		Address:   common.HexToAddress("0x1"),
		TxHash:    common.HexToHash("0xde"),
		BlockHash: common.HexToHash("0xad"),
	})

	logs := ts.GetRawLogs(0)
	require.Len(t, logs, 1)
	require.Equal(t, common.HexToHash("0xde"), logs[0].TxHash)
	require.Equal(t, common.HexToHash("0xad"), logs[0].BlockHash)
}

// Entries survive Reset for reuse, so retention belongs to the TransactionState
// and not to one block: a burst of logs at a fresh tx index every block would
// otherwise add a high-water mark per block.
func TestResetBoundsRetainedLogMemory(t *testing.T) {
	t.Parallel()

	const blocks, burst = 32, 1024
	ts := New(nil)
	for blockNum := range blocks {
		ts.WithTxContext(uint64(blockNum+1), blockNum)
		for range burst {
			ts.AddLog(&types.Log{Address: common.HexToAddress("0x1"), Data: make([]byte, 256)})
		}
		ts.Reset()
	}

	require.Empty(t, ts.logs.entries)
	require.Len(t, releasedLogs(ts), burst, "one block's burst, not one per block")
}

// A transaction that fits the arena costs no entry the next time round.
func TestResetKeepsLogsWithinBudget(t *testing.T) {
	t.Parallel()

	const burst = 512
	ts := New(nil)
	ts.WithTxContext(1, 0)
	for range burst {
		ts.AddLog(&types.Log{Address: common.HexToAddress("0x1"), Data: make([]byte, 64)})
	}
	before := make(map[*types.Log]struct{}, burst)
	for _, lp := range ts.logs.entries {
		before[lp] = struct{}{}
	}

	ts.Reset()
	ts.WithTxContext(2, 0)
	for i := range burst {
		require.Contains(t, before, ts.AllocLog(common.HexToAddress("0x2"), 0, 64), "entry %d", i)
	}
}

// bufferBytes is what reset weighs against maxKeptLogBytes, so it has to match
// the Topics and Data the entries actually hold, through emit, revert and reset.
func TestLogBufferBytesMatchEntries(t *testing.T) {
	t.Parallel()

	ts := New(nil)
	for blockNum := range 4 {
		for txIndex := range 8 {
			ts.WithTxContext(uint64(blockNum+1), txIndex)
			snap := ts.PushSnapshot()
			for i := range txIndex%3 + 1 {
				ts.AddLog(&types.Log{
					Address: common.HexToAddress("0x1"),
					Topics:  make([]common.Hash, (txIndex+i)%5),
					Data:    make([]byte, 32*(i+1)),
				})
			}
			if txIndex%2 == 1 {
				ts.RevertToSnapshot(snap, nil)
			}
			ts.Reset()

			held := 0
			for _, lp := range releasedLogs(ts) {
				held += cap(lp.Topics)*length.Hash + cap(lp.Data)
			}
			require.Equal(t, held, ts.logs.bufferBytes, "block %d tx %d", blockNum, txIndex)
		}
	}
}

// The LOG opcode allocates no data and appends it, so the growth an entry gets while
// live must count, after reset and after truncate.
func TestLogBufferBytesCountDataAppendedAfterAlloc(t *testing.T) {
	t.Parallel()

	ts := New(nil)
	ts.WithTxContext(1, 0)
	snap := ts.PushSnapshot()
	for range 2 {
		lp := ts.AllocLog(common.HexToAddress("0x1"), 0, 0)
		lp.Data = append(lp.Data, make([]byte, 64*1024)...)
	}
	ts.RevertToSnapshot(snap, nil)
	lp := ts.AllocLog(common.HexToAddress("0x1"), 0, 0)
	lp.Data = append(lp.Data[:0], make([]byte, 128*1024)...)
	ts.Reset()

	held := 0
	for _, lp := range releasedLogs(ts) {
		held += cap(lp.Topics)*length.Hash + cap(lp.Data)
	}
	require.GreaterOrEqual(t, held, (64+128)*1024)
	require.Equal(t, held, ts.logs.bufferBytes)
}

// A block of large logs is what reuse is for: the transactions run one after
// another, so one buffer serves them all instead of one per transaction.
func TestLogPoolReusesLargeDataAcrossTxs(t *testing.T) {
	t.Parallel()

	const dataSize = maxLogBytesPerTxn / 4
	ts := New(nil)
	ts.WithTxContext(1, 0)
	first := ts.AllocLog(common.HexToAddress("0x1"), 0, dataSize)
	firstData := &first.Data[0]
	ts.Reset()

	for txIndex := 1; txIndex < 64; txIndex++ {
		ts.WithTxContext(1, txIndex)
		lp := ts.AllocLog(common.HexToAddress("0x2"), 0, dataSize)
		require.Same(t, first, lp, "tx %d", txIndex)
		require.Same(t, firstData, &lp.Data[0], "tx %d reallocated the buffer", txIndex)
		ts.Reset()
	}
	require.Len(t, releasedLogs(ts), 1)
}

// A transaction that spends its whole gas on log data leaves buffers the next
// one reuses, so a block of such transactions maps fresh memory only once.
func TestLogPoolReusesTxMaxLogDataAcrossTxs(t *testing.T) {
	t.Parallel()

	const dataSize = maxLogBytesPerTxn / 2
	ts := New(nil)
	ts.WithTxContext(1, 0)
	first := [2]*byte{&ts.AllocLog(common.HexToAddress("0x1"), 0, dataSize).Data[0], &ts.AllocLog(common.HexToAddress("0x1"), 0, dataSize).Data[0]}
	ts.Reset()

	ts.WithTxContext(1, 1)
	for i := range 2 {
		lp := ts.AllocLog(common.HexToAddress("0x2"), 0, dataSize)
		p := &lp.Data[0]
		require.True(t, p == first[0] || p == first[1], "log %d reallocated its buffer", i)
	}
}

// A run holding more than maxKeptLogBytes, in entries or in buffers, is dropped
// whole at reset, so one outlier does not pin its memory for every later
// transaction.
func TestResetDropsARunPastTheCap(t *testing.T) {
	t.Parallel()

	for name, emit := range map[string]func(*TransactionState){
		"entries": func(ts *TransactionState) {
			for range int(maxKeptLogBytes)/logEntryBytes + 1 {
				ts.AllocLog(common.HexToAddress("0x1"), 0, 0)
			}
		},
		"data": func(ts *TransactionState) { ts.AllocLog(common.HexToAddress("0x1"), 0, int(maxKeptLogBytes)) },
	} {
		ts := New(nil)
		ts.WithTxContext(1, 0)
		emit(ts)
		ts.Reset()
		require.Zero(t, cap(ts.logs.entries), name)
		require.Zero(t, ts.logs.bufferBytes, name)
	}
}

// releasedLogs is what the arena keeps for reuse: the entries past the run.
// What one transaction's gas can buy, under the EIP-7825 cap.
const (
	maxLogsPerTxn     = int(params.MaxTxnGasLimit / params.LogGas)     // 44739
	maxLogBytesPerTxn = int(params.MaxTxnGasLimit / params.LogDataGas) // 2MB
)

// EndTransaction folds the logs into the block's receipts; OnLog still gets block-wide indices.
func TestOnLogIndexAcrossEndTransaction(t *testing.T) {
	t.Parallel()

	ibs := New(NewNoopReader())
	var indices []uint
	ibs.SetHooks(&tracing.Hooks{OnLog: func(l *types.Log) { indices = append(indices, uint(l.Index)) }})

	ibs.WithTxContext(1, 0)
	ibs.AddLog(&types.Log{Address: common.Address{0x11}})
	ibs.AddLog(&types.Log{Address: common.Address{0x12}})
	ibs.EndTransaction()
	ibs.WithTxContext(1, 1)
	ibs.AddLog(&types.Log{Address: common.Address{0x22}})

	require.Equal(t, []uint{0, 1, 2}, indices)
}

func releasedLogs(ts *TransactionState) types.Logs {
	var released types.Logs
	run := ts.logs.entries
	for _, lp := range run[len(run):cap(run)] {
		if lp != nil {
			released = append(released, lp)
		}
	}
	return released
}

func TestRevertKeepsNormalLogBufferForReuse(t *testing.T) {
	t.Parallel()

	ts := New(nil)
	ts.WithTxContext(1, 0)

	snap := ts.PushSnapshot()
	ts.AddLog(&types.Log{
		Address: common.HexToAddress("0x1"),
		Data:    []byte{1, 2, 3},
	})
	first := ts.logs.entries[0]
	ts.RevertToSnapshot(snap, nil)

	lp := ts.AllocLog(common.HexToAddress("0x2"), 0, 2)
	require.Same(t, first, lp)
}

// The OnLog hook is exported, so a tracer outside this repo may retain the
// pointer it is handed. The value must stay valid after the emit buffer is
// reused by a later block.
func TestOnLogValueSurvivesBufferReuse(t *testing.T) {
	t.Parallel()

	var retained *types.Log
	ts := New(nil)
	ts.SetHooks(&tracing.Hooks{OnLog: func(l *types.Log) {
		if retained == nil {
			retained = l
		}
	}})

	first := common.HexToAddress("0x1")
	firstTopic := common.HexToHash("0xaa")
	ts.WithTxContext(1, 0)
	ts.AddLog(&types.Log{Address: first, Topics: []common.Hash{firstTopic}, Data: []byte{1, 2, 3}})
	require.NotNil(t, retained)

	ts.Reset()
	ts.WithTxContext(2, 0)
	ts.AddLog(&types.Log{
		Address: common.HexToAddress("0x2"),
		Topics:  []common.Hash{common.HexToHash("0xbb")},
		Data:    []byte{9, 9, 9},
	})

	require.Equal(t, first, retained.Address)
	require.Equal(t, []common.Hash{firstTopic}, retained.Topics)
	require.Equal(t, hexutil.Bytes{1, 2, 3}, retained.Data)
}

// TestAddLogOnLogHookCopyContract pins the OnLog contract on the AddLog path:
// the hook sees the emitted contents during the callback, and a copy taken then
// stays intact after the buffer entry is reused by later blocks.
func TestAddLogOnLogHookCopyContract(t *testing.T) {
	t.Parallel()

	ts := New(NewNoopReader())
	var copied []*types.Log
	ts.SetHooks(&tracing.Hooks{
		OnLog: func(l *types.Log) { copied = append(copied, l.Copy()) },
	})

	ts.WithTxContext(1, 0)
	ts.AddLog(&types.Log{Address: common.Address{0x11}, Topics: []common.Hash{{0x01}}, Data: []byte{0x01}})
	require.Len(t, copied, 1)

	for i := range 1000 {
		ts.AddLog(&types.Log{Address: common.Address{0x22}, Data: []byte{byte(i)}})
	}
	ts.Reset()
	ts.WithTxContext(2, 0)
	ts.AddLog(&types.Log{Address: common.Address{0x33}, Data: []byte{0x99}})

	require.Equal(t, common.Address{0x11}, copied[0].Address)
	require.Equal(t, []common.Hash{{0x01}}, copied[0].Topics)
	require.Equal(t, []byte{0x01}, []byte(copied[0].Data))
}

// TestNotifyLogHookGetsStableCopy pins the OnLog contract on the AllocLog path
// the EVM's makeLog uses: the hook owns what it receives, so retaining it is
// safe even though the buffer entry behind it is reused by a later block.
func TestNotifyLogHookGetsStableCopy(t *testing.T) {
	t.Parallel()

	ts := New(NewNoopReader())
	var handed []*types.Log
	ts.SetHooks(&tracing.Hooks{
		OnLog: func(l *types.Log) { handed = append(handed, l) },
	})

	emit := func(addr common.Address, topic common.Hash, data []byte) *types.Log {
		lp := ts.AllocLog(addr, 1, len(data))
		lp.Topics[0] = topic
		copy(lp.Data, data)
		ts.NotifyLog(lp)
		return lp
	}

	ts.WithTxContext(1, 0)
	lp := emit(common.Address{0xaa}, common.Hash{0x01}, []byte{0x11, 0x22})
	require.NotSame(t, lp, handed[0])

	ts.Reset()
	ts.WithTxContext(2, 0)
	require.Same(t, lp, emit(common.Address{0xbb}, common.Hash{0x99}, []byte{0xde, 0xad}))

	require.Equal(t, common.Hash{0x01}, handed[0].Topics[0])
	require.Equal(t, []byte{0x11, 0x22}, []byte(handed[0].Data))
	require.Equal(t, common.Hash{0x99}, handed[1].Topics[0])
	require.Equal(t, []byte{0xde, 0xad}, []byte(handed[1].Data))
}

// TestAddLogKeepsCallerBlockNumber pins that BlockNumber stays a caller-assigned
// field: execution/state does not know the block number, so a reused entry must
// not carry the previous caller's value either.
func TestAddLogKeepsCallerBlockNumber(t *testing.T) {
	t.Parallel()

	ts := New(NewNoopReader())
	ts.WithTxContext(7, 0)
	ts.AddLog(&types.Log{Address: common.Address{0x01}, BlockNumber: 42})
	ts.AddLog(&types.Log{Address: common.Address{0x02}})

	logs := ts.GetRawLogs(0)
	require.Len(t, logs, 2)
	require.Equal(t, hexutil.Uint64(42), logs[0].BlockNumber)
	require.Zero(t, logs[1].BlockNumber, "an unset BlockNumber must not inherit the previous log's")
}

// TestAllocLogPreservesCapacityAcrossRevert pins that fully reverting a tx's
// logs (which truncates the outer buffer) and then logging again reuses the
// inner buffer's capacity instead of dropping it — the same capacity Reset
// preserves.
func TestAllocLogPreservesCapacityAcrossRevert(t *testing.T) {
	t.Parallel()

	ts := New(NewNoopReader())
	ts.WithTxContext(1, 0)
	snap := ts.PushSnapshot()
	for i := range 8 {
		ts.AddLog(&types.Log{Address: common.Address{byte(i)}})
	}
	capBefore := cap(ts.logs.entries)
	require.GreaterOrEqual(t, capBefore, 8)

	ts.RevertToSnapshot(snap, nil)
	require.Empty(t, ts.logs.entries, "the reverted logs are gone")

	ts.AddLog(&types.Log{Address: common.Address{0xff}})
	require.Len(t, ts.logs.entries, 1)
	require.Equal(t, capBefore, cap(ts.logs.entries), "the array survives revert+relog")
}

func TestLogTakesNoJournalEntry(t *testing.T) {
	t.Parallel()

	ts := New(NewNoopReader())
	ts.WithTxContext(1, 0)
	ts.AddLog(&types.Log{Address: common.Address{0x01}})
	require.Zero(t, ts.journal.length())
}

// TestLogIndexIsBlockWide pins that AddLog stamps a block-wide log index:
// The block-wide log index runs across transactions: ReceiptState.CommitLogs numbers
// each transaction's logs from the running block count (receipts.DeriveFields later
// derives FirstLogIndexWithinBlock from Logs[0].Index), and Reset restarts at zero.
func TestLogIndexIsBlockWide(t *testing.T) {
	t.Parallel()

	var rs ReceiptState
	require.Equal(t, uint32(0), rs.CommitLogs(types.Logs{
		{Address: common.Address{0x01}, TxIndex: 0},
		{Address: common.Address{0x02}, TxIndex: 0},
	}), "the first transaction's logs start at zero")
	require.Equal(t, uint32(2), rs.CommitLogs(types.Logs{
		{Address: common.Address{0x04}, TxIndex: 1},
	}), "the next transaction continues the block count")

	block := rs.Logs()
	require.Len(t, block, 3)
	require.Equal(t, hexutil.Uint(0), block[0].Index)
	require.Equal(t, hexutil.Uint(1), block[1].Index)
	require.Equal(t, hexutil.Uint(2), block[2].Index, "the index continues across transactions")
	require.Equal(t, common.Address{0x04}, block[2].Address)
	require.Equal(t, uint32(3), rs.LogIndex())

	rs.Reset()
	require.Equal(t, uint32(0), rs.LogIndex(), "a new block restarts at zero")
	require.Empty(t, rs.Logs())
}

// A traced transaction resumes the block's log numbering on a new ReceiptState.
func TestResumedLogIndexSurvivesTheFirstLog(t *testing.T) {
	t.Parallel()

	var rs ReceiptState
	rs.ResumeLogIndexAt(7)
	rs.CommitLogs(types.Logs{{Address: common.Address{0x01}}})
	require.Equal(t, hexutil.Uint(7), rs.Logs()[0].Index)
}

// Reading a transaction the run has moved past would answer empty, which a
// receipt records as "emitted no logs" - so it panics instead. A transaction that
// simply emitted nothing is newer than the tail, not older, so it stays legal.
func TestGetLogsOfPastTxPanics(t *testing.T) {
	t.Parallel()

	ts := New(nil)
	ts.WithTxContext(1, 0)
	ts.AddLog(&types.Log{Address: common.HexToAddress("0x1")})
	ts.WithTxContext(1, 5)
	ts.AddLog(&types.Log{Address: common.HexToAddress("0x2")})

	require.Len(t, ts.GetRawLogs(5), 1, "the tail")
	require.Nil(t, ts.GetRawLogs(9), "a later transaction emitted nothing")
	require.Panics(t, func() { ts.GetRawLogs(0) }, "the run has moved past tx 0")
}

// The past-transaction check guards production, not just assert builds: a caller
// that reads what the run has left must not be handed the tail's logs as if they
// were its own. Not parallel - it writes the global assert flag.
func TestGetLogsOfPastTxPanicsWithoutAsserts(t *testing.T) {
	defer func(prev bool) { dbg.AssertEnabled = prev }(dbg.AssertEnabled)
	dbg.AssertEnabled = false

	ts := New(nil)
	ts.WithTxContext(1, 3)
	ts.AddLog(&types.Log{Address: common.HexToAddress("0x1")})

	require.Panics(t, func() { ts.GetRawLogs(2) }, "tx 2 is older than the tail")
}

// Whatever the traffic looks like, one arena keeps at most maxKeptLogBytes
// between resets.
func TestArenaRetentionStaysBounded(t *testing.T) {
	t.Parallel()

	shapes := []struct{ txs, logsPerTx, dataSize int }{
		{200, 3, 96},                    // ordinary
		{1500, 1, 32},                   // wide: many tx indexes
		{2, maxLogsPerTxn + 1000, 8},    // deep: one transaction past its gas
		{20, 2, maxLogBytesPerTxn},      // large Data
		{8, 40, maxLogBytesPerTxn / 32}, // Data that adds up
		{800, 2, 256},
	}
	ts := New(nil)
	for blockNum := range 200 {
		s := shapes[blockNum%len(shapes)]
		for txIndex := range s.txs {
			ts.WithTxContext(uint64(blockNum+1), txIndex)
			for range s.logsPerTx {
				ts.AllocLog(common.HexToAddress("0x1"), 2, s.dataSize)
			}
			ts.Reset()
			require.LessOrEqual(t, ts.logs.keptBytes(), int(maxKeptLogBytes))
		}
	}
}

func emitMaxLogs(ts *TransactionState, txIndex int) {
	ts.WithTxContext(1, txIndex)
	for range maxLogsPerTxn {
		ts.AllocLog(common.Address{0x01}, 0, 0)
	}
}

// A transaction that fills its log budget and then reverts is how a log-heavy
// transaction runs out of gas, so the next one must reuse the entries rather than
// allocate them again. Not parallel: it counts the process's allocations.
func TestRevertedMaxLogTxReusesItsEntries(t *testing.T) {
	ts := New(nil)
	txIndex := 0
	emitAndRevert := func() {
		ts.ResetLogs()
		snap := ts.PushSnapshot()
		emitMaxLogs(ts, txIndex)
		ts.RevertToSnapshot(snap, nil)
		txIndex++
	}
	emitAndRevert()
	require.LessOrEqual(t, ts.logs.keptBytes(), int(maxKeptLogBytes), "a full transaction fits the cap")
	require.Zero(t, testing.AllocsPerRun(10, emitAndRevert))
}

// Released entries are reused in place with their old contents, so neither a
// later transaction nor the next TransactionState may see a reverted log.
func TestRevertedLogsDoNotReachALaterTx(t *testing.T) {
	t.Parallel()

	ts := New(nil)
	ts.WithTxContext(1, 0)
	snap := ts.PushSnapshot()
	for i := range 100 {
		ts.AddLog(&types.Log{Address: common.Address{0x01}, Topics: []common.Hash{{byte(i)}}, Data: []byte{byte(i), 1, 2}})
	}
	ts.RevertToSnapshot(snap, nil)
	require.Empty(t, ts.GetRawLogs(0))
	require.Nil(t, ts.Logs())

	ts.WithTxContext(1, 1)
	ts.AddLog(&types.Log{Address: common.Address{0x02}})
	only := func(logs types.Logs, addr common.Address, txIndex uint) {
		t.Helper()
		require.Len(t, logs, 1)
		require.Equal(t, addr, logs[0].Address)
		require.Empty(t, logs[0].Topics)
		require.Empty(t, logs[0].Data)
		require.Equal(t, hexutil.Uint(txIndex), logs[0].TxIndex)
		require.Zero(t, logs[0].Index)
	}
	only(ts.Logs(), common.Address{0x02}, 1)

	snap = ts.PushSnapshot()
	ts.AddLog(&types.Log{Address: common.Address{0x03}, Topics: []common.Hash{{0xff}}, Data: []byte{0xff}})
	ts.RevertToSnapshot(snap, nil)
	ts.Close()

	next := New(nil)
	require.Nil(t, next.Logs())
	next.WithTxContext(2, 0)
	next.AddLog(&types.Log{Address: common.Address{0x04}})
	only(next.Logs(), common.Address{0x04}, 0)
}

// Logs handed to a caller stay as they were while the entry behind them is
// reused by a later transaction and by the next TransactionState.
func TestReceiptLogsOutliveEntryReuse(t *testing.T) {
	t.Parallel()

	ts := New(nil)
	ts.WithTxContext(1, 0)
	ts.AddLog(&types.Log{Address: common.Address{0x01}, Topics: []common.Hash{{0xaa}}, Data: []byte{1, 2, 3}})
	receipt := ts.GetLogs(0, common.Hash{0xde}, 1, common.Hash{0xad})
	held := map[string]types.Logs{"GetLogs": receipt, "GetRawLogs": ts.GetRawLogs(0), "LogsSince": ts.LogsSince(0)}
	entry := ts.logs.entries[0]

	overwrite := func(ts *TransactionState) *types.Log {
		ts.WithTxContext(2, 0)
		lp := ts.AllocLog(common.Address{0x02}, 1, 3)
		lp.Topics[0] = common.Hash{0xbb}
		copy(lp.Data, []byte{9, 9, 9})
		return lp
	}
	ts.Reset()
	require.Same(t, entry, overwrite(ts))
	ts.Close()
	overwrite(New(nil))

	for name, logs := range held {
		require.Equal(t, common.Address{0x01}, logs[0].Address, name)
		require.Equal(t, []common.Hash{{0xaa}}, logs[0].Topics, name)
		require.Equal(t, hexutil.Bytes{1, 2, 3}, logs[0].Data, name)
	}
	require.Equal(t, common.Hash{0xde}, receipt[0].TxHash)
}
