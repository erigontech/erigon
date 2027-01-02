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

package state_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/backup"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/types/accounts"
)

const (
	modelStepSize = 8
	modelKeys     = 3
)

var modelDomains = [...]kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.ReceiptDomain}

// modelKey is the key of the k-th key of the d-th model domain.
func modelKey(d, k int) []byte {
	addr := mkAddrs(0x10, modelKeys)[k]
	switch modelDomains[d] {
	case kv.StorageDomain: // other accounts: an account delete also deletes its storage
		return composite(mkAddrs(0x20, modelKeys)[k], bytes.Repeat([]byte{byte(k + 1)}, 32))
	case kv.ReceiptDomain:
		return []byte{byte(k)}
	}
	return addr
}

type modelWrite struct {
	txNum uint64
	value []byte // empty: deleted
}

// aggModel is what a reader of the database must see.
type aggModel struct {
	writes [len(modelDomains)][modelKeys][]modelWrite
	head   uint64 // first txNum not written
	block  uint64 // first block not written
}

func (m *aggModel) clone() aggModel {
	c := *m
	for d := range c.writes {
		for k := range c.writes[d] {
			c.writes[d][k] = slices.Clone(c.writes[d][k])
		}
	}
	return c
}

// asOf is the value before txNum ts.
func (m *aggModel) asOf(d, k int, ts uint64) []byte {
	ws := m.writes[d][k]
	i, _ := slices.BinarySearchFunc(ws, ts, func(w modelWrite, ts uint64) int { return cmp.Compare(w.txNum, ts) })
	if i == 0 {
		return nil
	}
	return ws[i-1].value
}

func (m *aggModel) latest(d, k int) []byte { return m.asOf(d, k, math.MaxUint64) }

func (m *aggModel) unwind(txNum uint64) {
	for d := range m.writes {
		for k, ws := range m.writes[d] {
			m.writes[d][k] = slices.DeleteFunc(ws, func(w modelWrite) bool { return w.txNum >= txNum })
		}
	}
	m.head = txNum
}

type modelBlock struct {
	num       uint64
	fromTxNum uint64
	diffs     [kv.DomainLen][]kv.DomainEntryDiff
}

// aggModelRun drives a real Aggregator and an aggModel with the same operations.
type aggModelRun struct {
	t      *testing.T
	dirs   datadir.Dirs
	ctx    context.Context
	cancel context.CancelFunc
	db     kv.TemporalRwDB
	agg    *state.Aggregator

	// Batch not committed yet, as during execution.
	tx        kv.TemporalRwTx
	sd        *execctx.SharedDomains
	model     aggModel
	blocks    []modelBlock // blocks above final with their changesets
	final     uint64       // unwind never goes below final
	committed struct {
		model  aggModel
		blocks []modelBlock
	}
	log []string
}

func newAggModelRun(t *testing.T) *aggModelRun {
	r := &aggModelRun{t: t, dirs: datadir.New(t.TempDir())}
	r.open()
	t.Cleanup(r.close)
	return r
}

func (r *aggModelRun) open() {
	logger := log.New()
	r.ctx, r.cancel = context.WithCancel(r.t.Context())
	db := r.openDB()
	r.agg = state.NewTest(r.dirs).StepSize(modelStepSize).Logger(logger).MustOpen(r.ctx)
	require.NoError(r.t, r.agg.OpenFolder(db))
	tdb, err := temporal.New(db, r.agg, nil)
	require.NoError(r.t, err)
	r.db = tdb
}

func (r *aggModelRun) openDB() kv.RwDB {
	return mdbx.New(dbcfg.ChainDB, log.New()).Path(r.dirs.Chaindata).GrowthStep(2 * datasize.MB).MapSize(1 * datasize.GB).MustOpen()
}

func (r *aggModelRun) close() {
	r.rollback()
	r.db.Close()
	r.cancel()
}

func (r *aggModelRun) fail(format string, args ...any) {
	r.t.Helper()
	r.t.Fatalf("%s\noperations:\n%v", fmt.Sprintf(format, args...), r.log)
}

func (r *aggModelRun) noErr(err error) {
	r.t.Helper()
	if err != nil {
		r.fail("%v", err)
	}
}

func (r *aggModelRun) begin() {
	if r.tx != nil {
		return
	}
	tx, err := r.db.BeginTemporalRw(r.ctx) //nolint:gocritic // the tx stays open on r until commit or a restart
	r.noErr(err)
	sd, err := execctx.NewSharedDomains(r.ctx, tx, log.New(), execctx.WithoutSharedBranchCache())
	if err != nil {
		tx.Rollback()
		r.fail("%v", err)
	}
	r.tx, r.sd = tx, sd
}

func (r *aggModelRun) commit() {
	if r.tx == nil {
		return
	}
	r.noErr(r.sd.Flush(r.ctx, r.tx))
	r.noErr(r.tx.Commit())
	r.sd.Close()
	r.tx, r.sd = nil, nil
	r.committed.model, r.committed.blocks = r.model.clone(), slices.Clone(r.blocks)
}

// rollback drops the batch, as a stop before its commit does.
func (r *aggModelRun) rollback() {
	if r.tx == nil {
		return
	}
	r.sd.Close()
	r.tx.Rollback()
	r.tx, r.sd = nil, nil
	r.model, r.blocks = r.committed.model.clone(), slices.Clone(r.committed.blocks)
}

func (r *aggModelRun) restart() {
	r.close()
	r.open()
}

// writeBlock writes a block of 1-3 txNums: a receipt at every txNum, an account and a storage write or delete.
func (r *aggModelRun) writeBlock(in *opInput) {
	r.begin()
	cs := &changeset.StateChangeSet{}
	r.sd.SetChangesetAccumulator(cs)
	from := r.model.head
	for range 1 + in.next()%3 {
		txNum := r.model.head
		r.sd.SetTxNum(txNum)
		c := in.next()
		r.put(0, int(c%modelKeys), txNum, c&0x08 != 0)
		r.put(1, int(c>>4%modelKeys), txNum, c&0x80 != 0)
		r.put(2, int(txNum%modelKeys), txNum, false)
		r.model.head++
	}
	_, err := r.sd.ComputeCommitment(r.ctx, r.tx, true, r.model.block, r.model.head-1, "", nil)
	r.noErr(err)
	r.sd.SetChangesetAccumulator(nil)
	r.noErr(rawdbv3.TxNums.Append(r.tx, r.model.block, r.model.head-1))
	b := modelBlock{num: r.model.block, fromTxNum: from}
	r.model.block++
	for d := range cs.Diffs {
		b.diffs[d] = changeset.DeserializeDiffSet(changeset.SerializeDiffSet(cs.Diffs[d].GetDiffSet(), nil))
	}
	r.blocks = append(r.blocks, b)
}

func (r *aggModelRun) put(d, k int, txNum uint64, del bool) {
	prev := r.model.latest(d, k)
	if del && len(prev) == 0 {
		return
	}
	var value []byte
	switch {
	case del:
	case modelDomains[d] == kv.AccountsDomain:
		value = accounts.SerialiseV3(&accounts.Account{Nonce: txNum, Balance: *uint256.NewInt(uint64(k)), CodeHash: accounts.EmptyCodeHash})
	default:
		value = binary.BigEndian.AppendUint64([]byte{byte(d), byte(k)}, txNum)
	}
	domain, key := modelDomains[d], modelKey(d, k)
	if del {
		r.noErr(r.sd.DomainDel(domain, r.tx, key, txNum, prev))
	} else {
		r.noErr(r.sd.DomainPut(domain, r.tx, key, value, txNum, prev))
	}
	r.model.writes[d][k] = append(r.model.writes[d][k], modelWrite{txNum: txNum, value: value})
}

// unwindTo unwinds the batch to the start of a block above final, merging the changesets of the unwound blocks,
// and commits it.
func (r *aggModelRun) unwindTo(in *opInput) {
	if len(r.blocks) == 0 {
		return
	}
	i := int(in.next()) % len(r.blocks)
	txNum := r.blocks[i].fromTxNum
	var diffs [kv.DomainLen][]kv.DomainEntryDiff
	for j := len(r.blocks) - 1; j >= i; j-- {
		b := &r.blocks[j]
		for d := range diffs {
			if diffs[d] == nil {
				diffs[d] = b.diffs[d]
			} else {
				diffs[d] = changeset.MergeDiffSets(diffs[d], b.diffs[d])
			}
		}
	}
	r.begin()
	r.sd.Unwind(txNum, &diffs)
	r.sd.SetTxNum(txNum)
	r.noErr(rawdbv3.TxNums.Truncate(r.tx, r.blocks[i].num))
	r.model.unwind(txNum)
	r.model.block = r.blocks[i].num
	r.blocks = r.blocks[:i]
	r.commit()
}

// finalize moves final to the start of a later committed block: its changesets go.
func (r *aggModelRun) finalize(in *opInput) {
	var starts []uint64
	for j := range r.committed.blocks {
		if from := r.committed.blocks[j].fromTxNum; from > r.final {
			starts = append(starts, from)
		}
	}
	if r.committed.model.head > r.final {
		starts = append(starts, r.committed.model.head)
	}
	if len(starts) == 0 {
		return
	}
	r.final = starts[int(in.next())%len(starts)]
	drop := func(bs []modelBlock) []modelBlock {
		return slices.DeleteFunc(bs, func(b modelBlock) bool { return b.fromTxNum < r.final })
	}
	r.blocks, r.committed.blocks = drop(r.blocks), drop(r.committed.blocks)
}

func (r *aggModelRun) buildFiles() {
	if r.final == 0 {
		return
	}
	r.noErr(r.agg.BuildFiles(r.db, r.committed.model.head, r.final-1))
}

// prune runs a full prune or one small batch of 1-4 rows per table, and checks that it removes DB rows below the files.
func (r *aggModelRun) prune(in *opInput) {
	r.commit()
	c := in.next()
	r.noErr(r.db.UpdateTemporal(r.ctx, func(tx kv.TemporalRwTx) error {
		before := r.prunable(tx)
		if c%2 == 0 {
			prunedNothing, err := state.PruneForTest(r.ctx, tx, uint64(1+c/2%4))
			if err == nil && prunedNothing && len(before) > 0 {
				r.fail("small prune batch removed nothing, DB rows below files: %v", before)
			}
			return err
		}
		if _, err := tx.PruneSmallBatches(r.ctx, time.Hour); err != nil {
			return err
		}
		if left := r.prunable(tx); len(left) > 0 {
			r.fail("full prune left DB rows below files: %v", left)
		}
		return nil
	}))
}

// prunable lists the model domains whose DB history has rows below the end of the state files.
func (r *aggModelRun) prunable(tx kv.TemporalTx) (domains []kv.Domain) {
	stateFilesEnd := tx.Debug().TxNumsInFiles(kv.StateDomains...)
	for _, domain := range modelDomains {
		has, err := tx.Debug().HistoryRecordedInDB(domain, 0, min(stateFilesEnd, tx.Debug().TxNumsInFiles(domain)))
		r.noErr(err)
		if has {
			domains = append(domains, domain)
		}
	}
	return domains
}

// interruptBuild stops a build at one of its maintenance points, then restarts.
func (r *aggModelRun) interruptBuild(in *opInput) {
	if r.final == 0 {
		return
	}
	c := in.next()
	point, after := state.MaintenancePoint(c%3), int32(c/3%3)
	var seen atomic.Int32
	r.agg.SetMaintenanceObserver(func(_ context.Context, e state.MaintenanceEvent) {
		if e.Point == point && seen.Add(1) > after {
			r.cancel()
		}
	})
	<-r.agg.BuildFilesInBackground(r.db, r.committed.model.head, r.final-1)
	r.restart()
}

// interruptMerge stops a merge after some merged files, then restarts.
func (r *aggModelRun) interruptMerge(in *opInput) {
	after := int32(in.next() % 3)
	var seen atomic.Int32
	r.agg.OnFilesChange(func([]string) {
		if seen.Add(1) > after {
			r.cancel()
		}
	}, func([]string) {})
	if err := r.agg.MergeLoop(r.ctx); err != nil && !errors.Is(err, context.Canceled) {
		r.fail("merge: %v", err)
	}
	r.restart()
}

// refillReceipts removes the receipt files and writes all receipts again from txNum 0, then builds their
// files to the end, as `snapshots rm-state-snapshots --domain=receipt`, `stage_custom_trace --reset` and
// `stage_custom_trace` run to the end. A backfill stopped before the end is refused at start.
func (r *aggModelRun) refillReceipts() {
	r.commit()
	tables := r.db.Debug().DomainTables(kv.ReceiptDomain)
	r.db.Close()
	r.cancel()
	for _, d := range []string{r.dirs.SnapDomain, r.dirs.SnapHistory, r.dirs.SnapIdx, r.dirs.SnapAccessors} {
		files, err := filepath.Glob(filepath.Join(d, "*-receipt.*"))
		r.noErr(err)
		for _, f := range files {
			r.noErr(dir.RemoveFile(f))
		}
	}
	db := r.openDB()
	r.noErr(db.Update(r.t.Context(), func(tx kv.RwTx) error {
		if err := backup.ClearTables(r.t.Context(), db, tx, tables...); err != nil {
			return err
		}
		for _, table := range tables {
			if err := state.InvalidatePruneProgress(tx, table); err != nil {
				return err
			}
		}
		return nil
	}))
	db.Close()
	r.open()
	r.begin()
	for txNum := range r.model.head {
		k := int(txNum % modelKeys) // as writeBlock writes them
		r.sd.SetTxNum(txNum)
		r.noErr(r.sd.DomainPut(kv.ReceiptDomain, r.tx, modelKey(2, k), r.model.asOf(2, k, txNum+1), txNum, r.model.asOf(2, k, txNum)))
	}
	r.commit()
	if r.final == 0 {
		return
	}
	realign := r.agg.Unalign(kv.ReceiptDomain)
	r.noErr(r.agg.BuildFiles2(r.ctx, r.db, 0, kv.Step(r.committed.model.head/r.agg.StepSize()), r.final-1, false))
	r.agg.WaitBackgroundForTest()
	realign()
}

// reads returns every latest read and every as-of read up to head.
func (r *aggModelRun) reads(tx kv.TemporalTx) string {
	var b bytes.Buffer
	for d, domain := range modelDomains {
		for k := range modelKeys {
			v, _, err := tx.GetLatest(domain, modelKey(d, k), kv.GetLatestOptions{})
			r.noErr(err)
			fmt.Fprintf(&b, "%s %d latest %x\n", domain, k, v)
			for ts := range r.model.head + 1 {
				v, _, err := tx.GetAsOf(domain, modelKey(d, k), ts)
				r.noErr(err)
				fmt.Fprintf(&b, "%s %d %d %x\n", domain, k, ts, v)
			}
		}
	}
	return b.String()
}

// check compares what the batch and a new reader see with the model: the reader sees only committed data.
func (r *aggModelRun) check() {
	r.t.Helper()
	r.noErr(state.CheckVisibleFilesForTest(r.agg))
	if r.tx == nil {
		r.checkReader(&r.model)
		return
	}
	for d, domain := range modelDomains {
		for k := range modelKeys {
			v, _, err := r.sd.GetLatest(domain, r.tx, modelKey(d, k))
			r.noErr(err)
			if want := r.model.latest(d, k); !bytes.Equal(v, want) {
				r.fail("%s key %d in the batch: latest %x, want %x", domain, k, v, want)
			}
		}
	}
	r.checkReader(&r.committed.model)
}

func (r *aggModelRun) checkReader(m *aggModel) {
	r.t.Helper()
	tx, err := r.db.BeginTemporalRo(r.ctx)
	r.noErr(err)
	defer tx.Rollback()
	for d, domain := range modelDomains {
		ends := map[string]uint64{} // by file extension: values, history, index
		for _, f := range tx.Debug().DomainFiles(domain) {
			ext := filepath.Ext(f.Fullpath())
			if f.StartRootNum() != ends[ext] {
				r.fail("%s: gap in %s files at %d-%d", domain, ext, ends[ext], f.StartRootNum())
			}
			ends[ext] = f.EndRootNum()
		}
		filesEnd := ends[".kv"]
		if filesEnd > r.final {
			r.fail("%s: files end %d, above final %d", domain, filesEnd, r.final)
		}
		for k := range modelKeys {
			for _, w := range m.writes[d][k] {
				if w.txNum < filesEnd {
					continue
				}
				inDB, err := tx.Debug().HistoryRecordedInDB(domain, w.txNum, w.txNum+1)
				r.noErr(err)
				if !inDB {
					r.fail("%s: txNum %d is neither in files (end %d) nor in the DB", domain, w.txNum, filesEnd)
				}
			}
		}
		above, err := tx.Debug().HistoryRecordedInDB(domain, m.head, math.MaxUint64)
		r.noErr(err)
		if above {
			r.fail("%s: data above head %d", domain, m.head)
		}
		for k := range modelKeys {
			key := modelKey(d, k)
			v, _, err := tx.GetLatest(domain, key, kv.GetLatestOptions{})
			r.noErr(err)
			if want := m.latest(d, k); !bytes.Equal(v, want) {
				r.fail("%s key %d: latest %x, want %x", domain, k, v, want)
			}
			// As-of reads change only after a write, so these txNums check them all.
			points := []uint64{0, filesEnd - 1, filesEnd, r.final, m.head}
			for _, w := range m.writes[d][k] {
				points = append(points, w.txNum, w.txNum+1)
			}
			for _, ts := range points {
				if ts > m.head {
					continue
				}
				v, _, err := tx.GetAsOf(domain, key, ts)
				r.noErr(err)
				if want := m.asOf(d, k, ts); !bytes.Equal(v, want) {
					r.fail("%s key %d: as of %d %x, want %x", domain, k, ts, v, want)
				}
			}
		}
	}
}

// holdReader opens a reader before an operation that changes files; the returned func checks that its
// files are still open and its reads unchanged, then closes it (Readers in spec/visiblefiles).
func (r *aggModelRun) holdReader() func() {
	tx, err := r.db.BeginTemporalRo(r.ctx) //nolint:gocritic // the reader stays open across the operation
	r.noErr(err)
	r.t.Cleanup(tx.Rollback) // a failed check must not leave the tx open: closing the DB would wait for it
	before := r.reads(tx)
	return func() {
		defer tx.Rollback()
		r.noErr(state.CheckReaderFilesOpenForTest(tx))
		if after := r.reads(tx); after != before {
			r.fail("a reader's reads changed under it:\nbefore:\n%s\nafter:\n%s", before, after)
		}
	}
}

// checkRestart checks that a restart changes no read.
func (r *aggModelRun) checkRestart() {
	r.t.Helper()
	read := func() string {
		tx, err := r.db.BeginTemporalRo(r.ctx)
		r.noErr(err)
		defer tx.Rollback()
		return r.reads(tx)
	}
	r.rollback()
	before := read()
	r.restart()
	if after := read(); after != before {
		r.fail("reads changed after restart:\nbefore:\n%s\nafter:\n%s", before, after)
	}
}

type opInput struct{ data []byte }

func (in *opInput) next() byte {
	if len(in.data) == 0 {
		return 0
	}
	b := in.data[0]
	in.data = in.data[1:]
	return b
}

// aggModelOpsBytes bounds an operation stream: each check reads every write, so time grows with its square.
const aggModelOpsBytes = 300

var aggModelOps = [...]string{"write", "write", "write", "write", "commit", "unwind", "finalize", "finalize", "build", "build", "merge", "prune", "interrupt build", "interrupt merge", "restart", "refill receipts"}

// checkAggregatorModel runs the operations encoded in data and checks reads against the model after each one.
func checkAggregatorModel(t *testing.T, data []byte) {
	r := newAggModelRun(t)
	in := &opInput{data: data}
	for len(in.data) > 0 {
		op := aggModelOps[in.next()%byte(len(aggModelOps))]
		r.log = append(r.log, op)
		var reader func()
		if op == "build" || op == "merge" || op == "prune" {
			reader = r.holdReader()
		}
		switch op {
		case "write":
			r.writeBlock(in)
		case "commit":
			r.commit()
		case "unwind":
			r.unwindTo(in)
		case "finalize":
			r.finalize(in)
		case "build":
			r.buildFiles()
		case "merge":
			r.noErr(r.agg.MergeLoop(r.ctx))
		case "prune":
			r.prune(in)
		case "interrupt build":
			r.interruptBuild(in)
		case "interrupt merge":
			r.interruptMerge(in)
		case "restart":
			r.checkRestart()
		case "refill receipts":
			r.refillReceipts()
		}
		if reader != nil {
			reader()
		}
		r.check()
	}
	r.commit()
	r.check()
	r.checkRestart()
	r.check()
}

func randomModelOps(seed uint64) []byte {
	rnd := rand.New(rand.NewPCG(seed, seed))
	data := make([]byte, aggModelOpsBytes)
	for i := range data {
		data[i] = byte(rnd.Uint32())
	}
	return data
}

func FuzzAggregatorModel(f *testing.F) {
	for seed := range uint64(3) {
		f.Add(randomModelOps(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		checkAggregatorModel(t, data[:min(len(data), aggModelOpsBytes)])
	})
}
