package exec

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
)

// Probe only: NP_READMISS=<file> appends per block "B blk tasks", then one line per
// (class, hit, warm, bucket, final): "R class hit warm bucket final count ns".
// hit is 1 when the read reached no backing tx read (served by the mem batch or the caches),
// warm is 1 when the read-ahead or mempool warmup touched the key before, final is 1 for
// the tx's last run (the accepted one). Only parallel workers record.
var readMissFile = dbg.EnvString("NP_READMISS", "")

const (
	rmSender = iota
	rmTo
	rmToCode
	rmToSlot
	rmAcct
	rmCode
	rmSlot
	rmCoinbase
	rmOther
	rmClasses
)

var rmClassNames = [rmClasses]string{"sender", "to", "to_code", "to_slot", "acct", "code", "slot", "coinbase", "other"}
var rmBucketNames = [...]string{"0-9", "10-49", "50-199", "200+"}

type rmCell struct{ n, ns uint64 }

type rmCells [rmClasses][2][2]rmCell

type missRun struct {
	blk                  uint64
	tx, inc              int32
	sender, to, coinbase common.Address
	hasSender, hasTo     bool
	cells                rmCells
}

type missRec struct {
	blk     uint64
	tx, inc int32
	cells   rmCells
}

var (
	rmMu   sync.Mutex
	rmRecs []missRec
	rmOut  *bufio.Writer

	rmWarmMu sync.RWMutex
	rmWarm   = map[string]struct{}{}
)

func rmWarmKey(buf *[1 + 20 + 32]byte, d kv.Domain, k []byte) []byte {
	return append(append(buf[:0], byte(d)), k...)
}

func rmMarkWarm(d kv.Domain, k []byte) {
	var buf [1 + 20 + 32]byte
	key := rmWarmKey(&buf, d, k)
	rmWarmMu.RLock()
	_, ok := rmWarm[string(key)]
	rmWarmMu.RUnlock()
	if ok {
		return
	}
	rmWarmMu.Lock()
	if len(rmWarm) >= 1<<21 {
		clear(rmWarm)
	}
	rmWarm[string(key)] = struct{}{}
	rmWarmMu.Unlock()
}

func rmIsWarm(d kv.Domain, k []byte) bool {
	var buf [1 + 20 + 32]byte
	key := rmWarmKey(&buf, d, k)
	rmWarmMu.RLock()
	_, ok := rmWarm[string(key)]
	rmWarmMu.RUnlock()
	return ok
}

func (r *missRun) begin(t *TxTask) {
	*r = missRun{blk: t.BlockNumber(), tx: int32(t.TxIndex), inc: int32(t.Incarnation)}
	if t.Header != nil {
		r.coinbase = t.Header.Coinbase
	}
	if txn := t.Tx(); txn != nil {
		if s, ok := txn.GetSender(); ok && !s.IsNil() {
			r.sender, r.hasSender = s.Value(), true
		}
		if to := txn.GetTo(); to != nil {
			r.to, r.hasTo = *to, true
		}
	}
}

func (r *missRun) end() {
	rmMu.Lock()
	rmRecs = append(rmRecs, missRec{blk: r.blk, tx: r.tx, inc: r.inc, cells: r.cells})
	rmMu.Unlock()
}

func (r *missRun) class(d kv.Domain, k []byte) int {
	if len(k) < 20 {
		return rmOther
	}
	a := k[:20]
	isTo := r.hasTo && bytes.Equal(a, r.to[:])
	switch d {
	case kv.AccountsDomain:
		switch {
		case r.hasSender && bytes.Equal(a, r.sender[:]):
			return rmSender
		case isTo:
			return rmTo
		case bytes.Equal(a, r.coinbase[:]):
			return rmCoinbase
		}
		return rmAcct
	case kv.CodeDomain:
		if isTo {
			return rmToCode
		}
		return rmCode
	case kv.StorageDomain:
		if isTo {
			return rmToSlot
		}
		return rmSlot
	}
	return rmOther
}

func (r *missRun) add(d kv.Domain, k []byte, hit bool, dur time.Duration) {
	h, w := 0, 0
	if hit {
		h = 1
	}
	if rmIsWarm(d, k) {
		w = 1
	}
	c := &r.cells[r.class(d, k)][h][w]
	c.n++
	c.ns += uint64(dur)
}

// missTx counts the reads that reach the backing tx.
type missTx struct {
	kv.TemporalTx
	reads uint64
}

func (tx *missTx) UnderlyingTx() kv.TemporalTx { return tx.TemporalTx }

func (tx *missTx) GetLatest(name kv.Domain, k []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	tx.reads++
	return tx.TemporalTx.GetLatest(name, k, opts)
}

func (tx *missTx) GetLatestValSize(name kv.Domain, k []byte) (int, bool, error) {
	tx.reads++
	return tx.TemporalTx.GetLatestValSize(name, k)
}

type missGetter struct {
	execctxapi.StateGetter
	tx  *missTx
	run *missRun
}

func (rw *WorkerContext) missGetter(tx kv.TemporalTx, opts execctxapi.StateGetterOptions) execctxapi.StateGetter {
	if rw.miss == nil {
		rw.miss = &missRun{}
	}
	mtx := &missTx{TemporalTx: tx}
	return &missGetter{StateGetter: rw.rs.Domains().AsStateGetter(mtx, opts), tx: mtx, run: rw.miss}
}

func (g *missGetter) GetLatest(name kv.Domain, k []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	start, n := time.Now(), g.tx.reads
	v, step, err := g.StateGetter.GetLatest(name, k, opts)
	g.run.add(name, k, g.tx.reads == n, time.Since(start))
	return v, step, err
}

func (g *missGetter) GetCode(addr []byte, txNum uint64) ([]byte, bool, error) {
	start, n := time.Now(), g.tx.reads
	code, ok, err := g.StateGetter.GetCode(addr, txNum)
	g.run.add(kv.CodeDomain, addr, g.tx.reads == n, time.Since(start))
	return code, ok, err
}

func (g *missGetter) GetCodeSize(addr []byte, txNum uint64) (int, bool, error) {
	start, n := time.Now(), g.tx.reads
	size, ok, err := g.StateGetter.GetCodeSize(addr, txNum)
	g.run.add(kv.CodeDomain, addr, g.tx.reads == n, time.Since(start))
	return size, ok, err
}

func (g *missGetter) ReadCodeSegmentTo(addr []byte, txNum, from uint64, dst []byte) (bool, error) {
	seg, ok := g.StateGetter.(execctxapi.CodeSegmentGetter)
	if !ok {
		return false, nil
	}
	start, n := time.Now(), g.tx.reads
	copied, err := seg.ReadCodeSegmentTo(addr, txNum, from, dst)
	g.run.add(kv.CodeDomain, addr, g.tx.reads == n, time.Since(start))
	return copied, err
}

func rmBucket(tx int32) int {
	switch {
	case tx < 10:
		return 0
	case tx < 50:
		return 1
	case tx < 200:
		return 2
	}
	return 3
}

// rmTake removes blk's runs (and runs of older blocks) from the shared buffer.
func rmTake(blk uint64) []missRec {
	rmMu.Lock()
	defer rmMu.Unlock()
	var mine []missRec
	keep := rmRecs[:0]
	for _, r := range rmRecs {
		switch {
		case r.blk == blk:
			mine = append(mine, r)
		case r.blk > blk:
			keep = append(keep, r)
		}
	}
	rmRecs = keep
	return mine
}

func rmWrite(w io.Writer, blk uint64, tasks int, recs []missRec) {
	lastInc := map[int32]int32{}
	for _, r := range recs {
		if inc, ok := lastInc[r.tx]; !ok || r.inc > inc {
			lastInc[r.tx] = r.inc
		}
	}
	var agg [rmClasses][2][2][len(rmBucketNames)][2]rmCell
	for _, r := range recs {
		b, f := rmBucket(r.tx), 0
		if r.inc == lastInc[r.tx] {
			f = 1
		}
		for c := range r.cells {
			for h := range 2 {
				for wm := range 2 {
					a, x := &agg[c][h][wm][b][f], r.cells[c][h][wm]
					a.n += x.n
					a.ns += x.ns
				}
			}
		}
	}
	fmt.Fprintf(w, "B %d %d\n", blk, tasks)
	for c := range agg {
		for h := range 2 {
			for wm := range 2 {
				for b := range rmBucketNames {
					for f := range 2 {
						if x := agg[c][h][wm][b][f]; x.n > 0 {
							fmt.Fprintf(w, "R %s %d %d %s %d %d %d\n", rmClassNames[c], h, wm, rmBucketNames[b], f, x.n, x.ns)
						}
					}
				}
			}
		}
	}
}

// ReadMissFlush runs on the exec loop after a block's last result.
func ReadMissFlush(blk uint64, tasks int) {
	if readMissFile == "" {
		return
	}
	if rmOut == nil {
		f, err := os.OpenFile(readMissFile, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			panic(err)
		}
		rmOut = bufio.NewWriterSize(f, 1<<16)
	}
	rmWrite(rmOut, blk, tasks, rmTake(blk))
	rmOut.Flush()
}

var readAheadSender = dbg.EnvBool("READ_AHEAD_SENDER", false)
