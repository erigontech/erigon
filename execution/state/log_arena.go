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
	"fmt"
	"slices"
	"unsafe"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types"
)

// reset is the ownership boundary: everything handed out since the last one is
// live, and reset takes it back. What the arena holds is therefore one caller's
// unit of work — a transaction for the executor and the trace workers, a block
// for the assembler and the tooling, which reset once it is built.
const (
	// What one transaction's gas can buy, under the EIP-7825 cap.
	maxLogsPerTxn     = int(params.MaxTxnGasLimit / params.LogGas)     // 44739
	maxLogBytesPerTxn = int(params.MaxTxnGasLimit / params.LogDataGas) // 2MB

	// What reset keeps for the next unit of work: room for a transaction that
	// emits all the logs its gas buys. A run holding more is dropped whole.
	maxKeptLogBytes = 16 * datasize.MB
	logEntryBytes   = int(unsafe.Sizeof(types.Log{}) + unsafe.Sizeof(&types.Log{}))
)

// logArena owns a block's log entries and reuses them in place after reset or
// truncate, so what it holds follows the largest transaction.
type logArena struct {
	entries      types.Logs // the block so far, in order; past len, released entries alloc reuses
	bufferBytes  int        // Topics and Data the released entries hold; live ones are summed on release, as callers may grow Data
	indexInBlock uint
	folded       int // entries[:folded] are already in the block aggregate
}

// alloc returns txIndex's next entry sized for numTopics/dataSize. The caller must write every topic and data
// byte; what it leaves unwritten is the previous transaction's. The arena owns
// the entry; callers must copy it before retaining it across a reset or truncate.
func (a *logArena) alloc(addr common.Address, txIndex, numTopics, dataSize int) *types.Log {
	n := len(a.entries)
	a.entries = slices.Grow(a.entries, 1)[:n+1]
	lp := a.entries[n]
	if lp == nil {
		lp = new(types.Log)
		a.entries[n] = lp
	}
	a.bufferBytes -= entryBytes(lp)
	topics := slices.Grow(lp.Topics[:0], numTopics)
	data := slices.Grow(lp.Data[:0], dataSize)
	*lp = types.Log{
		Address: addr,
		Topics:  topics[:numTopics],
		Data:    data[:dataSize],
		TxIndex: hexutil.Uint(txIndex),
		// Block-wide, not per-tx: receipts.DeriveFields reads Logs[0].Index to
		// recover FirstLogIndexWithinBlock.
		Index: hexutil.Uint(a.indexInBlock),
	}
	a.indexInBlock++
	return lp
}

// reset takes back what was written and keeps it for reuse, unless it holds
// more than maxKeptLogBytes.
func (a *logArena) reset() {
	if a.keptBytes() > int(maxKeptLogBytes) {
		*a = logArena{}
		return
	}
	a.bufferBytes += runBytes(a.entries)
	a.indexInBlock = 0
	a.folded = 0
	a.entries = a.entries[:0]
}

// truncate releases the entries past the first n for reuse.
func (a *logArena) truncate(n int) {
	if n < len(a.entries) {
		a.bufferBytes += runBytes(a.entries[n:])
		a.indexInBlock -= uint(len(a.entries) - n)
		a.entries = a.entries[:n]
		a.folded = min(a.folded, n)
	}
}

func (a *logArena) keptBytes() int {
	return cap(a.entries)*logEntryBytes + a.bufferBytes + runBytes(a.entries)
}

func entryBytes(lp *types.Log) int { return cap(lp.Topics)*length.Hash + cap(lp.Data) }

func runBytes(run types.Logs) (n int) {
	for _, lp := range run {
		n += entryBytes(lp)
	}
	return n
}

// forTx returns the entries txIndex emitted, owned by the arena. They are held
// in one run rather than grouped, and a transaction's own are the tail of it, so
// a transaction newer than the tail reads as empty and an older one panics.
func (a *logArena) forTx(txIndex int) types.Logs {
	entries := a.entries
	i := len(entries)
	if i > 0 && txIndex < int(entries[i-1].TxIndex) {
		// Newer than the tail is a transaction that emitted nothing, which is
		// how most of them end. Older is a caller reading what it has left:
		// answering empty would read as "emitted no logs", so say so instead.
		panic(fmt.Sprintf("logs of tx %d asked for, the run has reached tx %d",
			txIndex, int(entries[i-1].TxIndex)))
	}
	for i > 0 && int(entries[i-1].TxIndex) == txIndex {
		i--
	}
	if i == len(entries) {
		return nil
	}
	return entries[i:]
}

func (a *logArena) release() { *a = logArena{} }
