package stagedsync

import (
	"bufio"
	"fmt"
	"os"
	"sync/atomic"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// Probe only: NP_RERUNKEYS=<file> appends one line per re-run with the key that caused it.
// Per block: "B blk coinbase tasks events", then per re-run
// "R blk tx inc cause path addr slot writer from wfrom wto"; tx and writer are block TxIndex,
// "-" marks an unknown field; path is the AccountPath name, "err" for a failed run, or
// "charge" for a sender charge rejected at validation.
var rkFile = dbg.EnvString("NP_RERUNKEYS", "")

type rkEvent struct {
	blk        uint64
	tx, inc    int32
	writer     int32
	cause      int8
	path       int8
	addr, from accounts.Address
	key        accounts.StorageKey
	wfrom, wto accounts.Address
}

const (
	rkPathErr    state.AccountPath = -1
	rkPathCharge state.AccountPath = -2
)

var (
	rkBuf = make([]rkEvent, 1<<16)
	rkN   atomic.Int64
	rkOut *bufio.Writer
)

func rkTxAddrs(tv *exec.TxTask, i int) (from, to accounts.Address) {
	if i < 0 || i >= len(tv.Txs) {
		return accounts.NilAddress, accounts.NilAddress
	}
	txn := tv.Txs[i]
	from, _ = txn.GetSender()
	if t := txn.GetTo(); t != nil {
		to = accounts.InternAddress(*t)
	}
	return from, to
}

func rkEv(be *blockExecutor, tv *exec.TxTask, cause int, addr accounts.Address, path int, key accounts.StorageKey, writer int) {
	i := rkN.Add(1) - 1
	if i >= int64(len(rkBuf)) {
		return
	}
	from, _ := rkTxAddrs(tv, tv.TxIndex)
	wfrom, wto := rkTxAddrs(tv, writer)
	rkBuf[i] = rkEvent{be.blockNum, int32(tv.TxIndex), int32(tv.Incarnation), int32(writer), int8(cause), int8(path), addr, from, key, wfrom, wto}
}

// rkStale returns the first stale key of rs and the TxIndex of its writer (-1 when no writer is named).
func rkStale(be *blockExecutor, txIdx int, rs state.ReadSet) (addr accounts.Address, path state.AccountPath, key accounts.StorageKey, writer int) {
	path, writer = -1, -1
	cand := -1
	be.blockState.ValidateReadSetKeyed(txIdx, rs, func(rv, wv state.Version) state.VersionValidity {
		if rv == wv {
			return state.VersionValid
		}
		cand = max(rv.TxIndex, wv.TxIndex)
		return state.VersionStale
	}, false, "", func(a accounts.Address, p state.AccountPath, k accounts.StorageKey) {
		if path < 0 {
			addr, path, key, writer = a, p, k, cand
		}
		cand = -1
	})
	return addr, path, key, writer
}

func rkStaleEv(be *blockExecutor, tv *exec.TxTask, cause int, rs state.ReadSet) {
	a, p, k, w := rkStale(be, tv.TxIndex, rs)
	rkEv(be, tv, cause, a, int(p), k, w)
}

// rkSenderPath is the sender path a deferred-charge run touched: balance before nonce, err for a failed run.
func rkSenderPath(tv *exec.TxTask, result *exec.TxResult) state.AccountPath {
	if result.Err != nil {
		return rkPathErr
	}
	sender, _ := tv.TxSender()
	_, rb := result.TxIn.GetBalance(sender)
	_, wb := result.TxOut.GetBalance(sender)
	if rb || wb {
		return state.BalancePath
	}
	return state.NoncePath
}

// rkSenderEv logs a re-run on the sender account; the writer is the latest lower writer of that
// path, or of balance and nonce when the path is not one of them.
func rkSenderEv(be *blockExecutor, tv *exec.TxTask, cause int, path state.AccountPath) {
	sender, _ := tv.TxSender()
	w := -1
	for _, p := range [...]state.AccountPath{state.BalancePath, state.NoncePath} {
		if path != p && (path == state.BalancePath || path == state.NoncePath) {
			continue
		}
		if rr := be.blockState.ReadStatus(sender, p, accounts.NilKey, tv.TxIndex); rr.DepIdx() >= 0 {
			w = max(w, rr.DepIdx())
		}
	}
	rkEv(be, tv, cause, sender, int(path), accounts.NilKey, w)
}

// rkInvalidEv logs an exec-loop invalidation: the first stale read, else the sender charge that
// failed at validation.
func rkInvalidEv(be *blockExecutor, tv *exec.TxTask, rs state.ReadSet) {
	a, p, k, w := rkStale(be, tv.TxIndex, rs)
	if p < 0 {
		rkSenderEv(be, tv, rerunInvalid, rkPathCharge)
		return
	}
	rkEv(be, tv, rerunInvalid, a, int(p), k, w)
}

func rkHex(a accounts.Address) string {
	if a.IsNil() {
		return "-"
	}
	return fmt.Sprintf("%x", a.Value())
}

func rkPathName(p int8) string {
	switch state.AccountPath(p) {
	case rkPathErr:
		return "err"
	case rkPathCharge:
		return "charge"
	case state.AddressPath:
		return "address"
	case state.BalancePath:
		return "balance"
	case state.NoncePath:
		return "nonce"
	case state.IncarnationPath:
		return "incarnation"
	case state.CodePath:
		return "code"
	case state.CodeHashPath:
		return "codehash"
	case state.CodeSizePath:
		return "codesize"
	case state.SelfDestructPath:
		return "destruct"
	case state.StoragePath:
		return "storage"
	case state.CreateContractPath:
		return "create"
	}
	return "-"
}

// rkFlush runs on the exec loop after a block's last result.
func rkFlush(blk uint64, coinbase accounts.Address, tasks int) {
	if rkFile == "" {
		return
	}
	if rkOut == nil {
		f, err := os.OpenFile(rkFile, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			panic(err)
		}
		rkOut = bufio.NewWriterSize(f, 1<<20)
	}
	n := min(rkN.Load(), int64(len(rkBuf)))
	fmt.Fprintf(rkOut, "B %d %s %d %d\n", blk, rkHex(coinbase), tasks, n)
	for _, e := range rkBuf[:n] {
		slot := "-"
		if state.AccountPath(e.path) == state.StoragePath {
			slot = fmt.Sprintf("%x", e.key.Value())
		}
		writer := "-"
		if e.writer >= 0 {
			writer = fmt.Sprint(e.writer)
		}
		fmt.Fprintf(rkOut, "R %d %d %d %s %s %s %s %s %s %s %s\n", e.blk, e.tx, e.inc, rerunReasons[e.cause],
			rkPathName(e.path), rkHex(e.addr), slot, writer, rkHex(e.from), rkHex(e.wfrom), rkHex(e.wto))
	}
	rkOut.Flush()
	rkN.Store(0)
}
