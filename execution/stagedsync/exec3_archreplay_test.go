package stagedsync

import (
	"bufio"
	"compress/gzip"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// Trace replay (probe only, alex/archtrace_39_dbg): the per-tx read/write traces that ARCHTRACE_FILE wrote on a real
// node drive the real parallel executor with synthetic tasks. Each task spins for the recorded gaps between its reads,
// reads its keys through the version map at the recorded offsets (a read of an in-flight write voids the run, as on a
// node), and writes its recorded keys at the end. ARCHREPLAY_READNS adds a spin per storage read to mimic disk latency.

type archRec struct {
	op     uint8 // TraceOp
	off    time.Duration
	path   state.AccountPath
	src    byte
	writer int
	addr   accounts.Address
	key    accounts.StorageKey
}

type archWrite struct {
	path state.AccountPath
	addr accounts.Address
	key  accounts.StorageKey
}

type archTx struct {
	task, txIndex int
	dur           time.Duration
	gas           uint64
	from, to      accounts.Address
	reads         []archRec
	writes        []archWrite
}

type archBlock struct {
	num      uint64
	txs      []*archTx // user txs only
	wall     time.Duration
	workers  int
	coinbase accounts.Address
	execs    int
	valFail  int
}

func parseHexAddr(s string) accounts.Address {
	if s == "" {
		return accounts.NilAddress
	}
	b, _ := hex.DecodeString(s)
	return accounts.InternAddress(common.BytesToAddress(b))
}

func parseHexKey(s string) accounts.StorageKey {
	if s == "" {
		return accounts.NilKey
	}
	b, _ := hex.DecodeString(s)
	return accounts.InternKey(common.BytesToHash(b))
}

func readArchTrace(path string, want map[uint64]bool) ([]*archBlock, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var r io.Reader = f
	if strings.HasSuffix(path, ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			return nil, err
		}
		defer gz.Close()
		r = gz
	}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	var blocks []*archBlock
	var cur []*archTx
	var tx *archTx
	atoi := func(s string) int { n, _ := strconv.Atoi(s); return n }
	for sc.Scan() {
		f := strings.Split(sc.Text(), " ")
		switch f[0] {
		case "T":
			tx = &archTx{task: atoi(f[1]), txIndex: atoi(f[2]), dur: time.Duration(atoi(f[4]))}
			tx.gas, _ = strconv.ParseUint(f[5], 10, 64)
			tx.from, tx.to = parseHexAddr(f[6]), parseHexAddr(f[7])
			if !tx.from.IsNil() {
				cur = append(cur, tx)
			}
		case "R":
			tx.reads = append(tx.reads, archRec{off: time.Duration(atoi(f[1])), path: state.AccountPath(atoi(f[2])), op: uint8(atoi(f[3])),
				src: f[4][0], writer: atoi(f[5]), addr: parseHexAddr(f[6]), key: parseHexKey(f[7])})
		case "W":
			tx.writes = append(tx.writes, archWrite{path: state.AccountPath(atoi(f[1])), addr: parseHexAddr(f[2]), key: parseHexKey(f[3])})
		case "B":
			n, _ := strconv.ParseUint(f[1], 10, 64)
			if len(want) == 0 || want[n] {
				blocks = append(blocks, &archBlock{num: n, txs: cur, wall: time.Duration(atoi(f[3])), execs: atoi(f[4]), valFail: atoi(f[5]),
					workers: atoi(f[6]), coinbase: parseHexAddr(f[7])})
			}
			cur, tx = nil, nil
		}
	}
	return blocks, sc.Err()
}

type archKind uint8

const (
	archRead archKind = iota
	archSpin
)

type archOp struct {
	kind   archKind
	d      time.Duration
	addr   accounts.Address
	key    accounts.StorageKey
	path   state.AccountPath
	writer int // in-block writer from the trace, -1 for none
}

type archTask struct {
	*exec.TxTask
	ops    []archOp
	writes []archWrite
	deps   []int
	runs   *atomic.Int64
	// waitDep: a read with a known in-block writer waits at the read until that writer's write is visible and
	// not an Estimate (block at the data dependency with the dependency known), up to archWaitCap.
	waitDep  bool
	timeouts *atomic.Int64
	// depAbort: a read with a known in-block writer whose write is not visible yet voids the run at that read and
	// names the writer (perfect dependency detection; the worker is released).
	depAbort bool
	// resume: a run voided at a read skips the spins before that read on its next run (the goroutine parks at the
	// read and keeps its prefix).
	resume       bool
	resumeOp     int
	kept         []state.ReadHeader // versions the parked run's prefix read; validation still checks them
	depAbortedOp int                // the last op depAbort voided a run at; each known dependency voids at most one run
	// park: a read of an in-flight (Estimate) write waits on this worker up to park for the writer's verdict, then
	// re-reads and continues; on timeout it voids the run as today.
	park       time.Duration
	coinbase   accounts.Address
	cbTimeouts *atomic.Int64
}

const archWaitCap = 50 * time.Millisecond

var archCbTimeouts atomic.Int64

func archSpinFor(d time.Duration) {
	if d <= 0 {
		return
	}
	for end := time.Now().Add(d); time.Now().Before(end); {
	}
}

func (t *archTask) TxSender() (accounts.Address, error) { return accounts.NilAddress, nil }
func (t *archTask) Dependencies() []int                 { return t.deps }

func (t *archTask) Execute(evm *vm.EVM, engine rules.Engine, genesis *types.Genesis, ibs *state.IntraBlockState,
	chainConfig *chain.Config, chainReader rules.ChainReader, dirs datadir.Dirs, calcFees bool) *exec.TxResult {
	t.runs.Add(1)
	version := t.Version()
	var rs state.ReadSet
	ws := &state.WriteSet{}
	resumeOp := 0
	if t.resume {
		resumeOp = t.resumeOp
		if t.kept == nil {
			t.kept = make([]state.ReadHeader, len(t.ops))
		}
	}
	t.resumeOp = 0 // only a run that parks at a read hands its prefix over
	for i, op := range t.ops {
		if i < resumeOp {
			if op.kind == archRead {
				rs.SetHeader(op.addr, op.path, op.key, t.kept[i])
			}
			continue
		}
		if op.kind == archSpin {
			archSpinFor(op.d)
			continue
		}
		res := ibs.ReadVersion(op.addr, op.path, op.key, version.TxIndex)
		if t.waitDep && op.writer >= 0 {
			for end := time.Now().Add(archWaitCap); res.Status() == state.MVReadResultDependency || res.DepIdx() < op.writer; {
				if time.Now().After(end) {
					t.timeouts.Add(1)
					break
				}
				runtime.Gosched()
				res = ibs.ReadVersion(op.addr, op.path, op.key, version.TxIndex)
			}
		}
		if t.depAbort && op.writer >= 0 && i > t.depAbortedOp && (res.Status() == state.MVReadResultDependency || res.DepIdx() < op.writer) {
			t.depAbortedOp = i
			t.resumeOp = i
			ibs.RecordDep(op.writer)
			return &exec.TxResult{}
		}
		if t.park > 0 && res.Status() == state.MVReadResultDependency {
			// park in place: the writer has run and flushed; wait for its verdict on this worker, up to t.park
			for end, n := time.Now().Add(t.park), 0; res.Status() == state.MVReadResultDependency && time.Now().Before(end); n++ {
				if n < 64 {
					runtime.Gosched()
				} else {
					time.Sleep(10 * time.Microsecond)
				}
				res = ibs.ReadVersion(op.addr, op.path, op.key, version.TxIndex)
			}
			if res.Status() == state.MVReadResultDependency {
				t.timeouts.Add(1)
				if op.addr == t.coinbase {
					t.cbTimeouts.Add(1)
				}
			}
		}
		var h state.ReadHeader
		switch res.Status() {
		case state.MVReadResultDependency:
			t.resumeOp = i
			ibs.RecordDep(res.DepIdx())
			return &exec.TxResult{}
		case state.MVReadResultDone, state.MVReadResultValidated:
			h = state.ReadHeader{Source: state.MapRead, Version: res.Version()}
		default:
			h = state.ReadHeader{Source: state.StorageRead, Version: state.UnknownVersion}
		}
		rs.SetHeader(op.addr, op.path, op.key, h)
		if t.resume {
			t.kept[i] = h
		}
		archSpinFor(op.d)
	}
	for _, w := range t.writes {
		h := state.WriteHeader{Address: w.addr, Path: w.path, Key: w.key, Version: version}
		switch w.path {
		case state.AddressPath:
			ws.SetAddress(w.addr, &state.VersionedWrite[*accounts.Account]{WriteHeader: h, Val: &accounts.Account{}})
		case state.BalancePath:
			ws.SetBalance(w.addr, &state.VersionedWrite[uint256.Int]{WriteHeader: h, Val: *uint256.NewInt(uint64(version.Incarnation) + 1)})
		case state.NoncePath:
			ws.SetNonce(w.addr, &state.VersionedWrite[uint64]{WriteHeader: h, Val: uint64(version.TxIndex)})
		case state.StoragePath:
			ws.SetStorage(w.addr, w.key, &state.VersionedWrite[uint256.Int]{WriteHeader: h, Val: *uint256.NewInt(uint64(version.TxIndex))})
		}
	}
	return &exec.TxResult{TxIn: rs, TxOut: ws}
}

// archStubs are trace transforms, each the upper bound of an architecture change that removes a class of conflicts.
type archStubs struct {
	credit   bool // a credit to an account the tx does nothing else with (no code, storage, get or debit) is a commutative delta
	coinbase bool // the same for credits to the block's coinbase
	nodeps   bool // no dispatch dependencies
	noread   bool // every read is free and conflict-free (exec time only): the parallelism of the work itself
	waitDep  bool // see archTask.waitDep
	depAbort bool // see archTask.depAbort
	resume   bool // see archTask.resume
	park     time.Duration
	readNs   time.Duration
}

func parseArchStubs() archStubs {
	var s archStubs
	for _, v := range strings.Split(os.Getenv("ARCHREPLAY_STUB"), ",") {
		switch v {
		case "credit":
			s.credit = true
		case "coinbase":
			s.coinbase = true
		case "nodeps":
			s.nodeps = true
		case "noread":
			s.noread = true
		case "waitdep":
			s.waitDep = true
		case "depabort":
			s.depAbort = true
		case "resume":
			s.resume = true
		}
	}
	if n, err := strconv.Atoi(os.Getenv("ARCHREPLAY_PARKUS")); err == nil {
		s.park = time.Duration(n) * time.Microsecond
	}
	if n, err := strconv.Atoi(os.Getenv("ARCHREPLAY_READNS")); err == nil {
		s.readNs = time.Duration(n)
	}
	return s
}

type archKeyRef struct {
	addr accounts.Address
	key  accounts.StorageKey
	path state.AccountPath
}

// creditOnly lists the accounts tx touches only by crediting them.
func creditOnly(tx *archTx) map[accounts.Address]bool {
	m := map[accounts.Address]bool{}
	other := map[accounts.Address]bool{}
	for _, r := range tx.reads {
		switch {
		case r.op == state.TraceOpCredit:
			m[r.addr] = true
		case r.op == state.TraceOpDebit || r.op == state.TraceOpGet:
			other[r.addr] = true
		case r.path == state.CodePath || r.path == state.StoragePath || r.path == state.NoncePath:
			other[r.addr] = true
		}
	}
	for a := range other {
		delete(m, a)
	}
	return m
}

func buildArchTasks(b *archBlock, s archStubs, runs, timeouts *atomic.Int64, cfg *chain.Config) []exec.Task {
	n := len(b.txs)
	txs := make([]types.Transaction, n)
	tasks := make([]exec.Task, 0, n+1)
	prevAcc := map[accounts.Address]int{}
	wrote := map[int]map[archKeyRef]bool{}
	for _, tx := range b.txs {
		m := map[archKeyRef]bool{}
		for _, w := range tx.writes {
			m[archKeyRef{w.addr, w.key, w.path}] = true
		}
		wrote[tx.txIndex] = m
	}
	for i, tx := range b.txs {
		drop := map[accounts.Address]bool{}
		credits := creditOnly(tx)
		for a := range credits {
			if s.credit && a != b.coinbase || s.coinbase && a == b.coinbase {
				drop[a] = true
			}
		}
		seen := map[archKeyRef]bool{}
		var ops []archOp
		var last time.Duration
		for _, r := range tx.reads {
			if r.op != state.TraceOpRead || drop[r.addr] {
				continue
			}
			k := archKeyRef{r.addr, r.key, r.path}
			if seen[k] {
				continue
			}
			seen[k] = true
			if s.noread {
				continue
			}
			ops = append(ops, archOp{kind: archSpin, d: r.off - last})
			last = r.off
			d := time.Duration(0)
			if r.src == 's' {
				d = s.readNs
			}
			writer := r.writer
			if !wrote[writer][k] {
				writer = -1 // the replay does not make that write (e.g. a fee credit, spine work)
			}
			ops = append(ops, archOp{kind: archRead, addr: r.addr, key: r.key, path: r.path, d: d, writer: writer})
		}
		ops = append(ops, archOp{kind: archSpin, d: tx.dur - last})
		var writes []archWrite
		_, creditsCoinbase := credits[b.coinbase]
		for _, w := range tx.writes {
			// The fee credit to the coinbase is finalize work on the spine, not the run's.
			if w.addr == b.coinbase && !creditsCoinbase && !tx.touches(b.coinbase) {
				continue
			}
			if drop[w.addr] && (w.path == state.BalancePath || w.path == state.AddressPath) {
				continue
			}
			writes = append(writes, w)
		}
		var deps []int
		if !s.nodeps {
			// Dispatch as on pre-Amsterdam blocks with the sender charged at validation: a value transfer waits for the
			// recipient's previous tx; every tx becomes the last user of its sender and recipient.
			if credits[tx.to] && !drop[tx.to] {
				if p, ok := prevAcc[tx.to]; ok {
					deps = append(deps, p)
				}
			}
			prevAcc[tx.to], prevAcc[tx.from] = i, i
		}
		tasks = append(tasks, &archTask{TxTask: archTxTask(i, txs, cfg), ops: ops, writes: writes, deps: deps, runs: runs, depAbortedOp: -1, waitDep: s.waitDep, timeouts: timeouts, depAbort: s.depAbort, resume: s.resume, park: s.park, coinbase: b.coinbase, cbTimeouts: &archCbTimeouts})
	}
	tasks = append(tasks, &archTask{TxTask: archTxTask(n, txs, cfg), runs: runs})
	return tasks
}

func (tx *archTx) touches(a accounts.Address) bool {
	for _, r := range tx.reads {
		if r.addr == a {
			return true
		}
	}
	return false
}

func archTxTask(i int, txs []types.Transaction, cfg *chain.Config) *exec.TxTask {
	return &exec.TxTask{Header: &types.Header{Number: *uint256.NewInt(1)}, TxNum: 1 + uint64(i), TxIndex: i, Txs: txs, Config: cfg}
}

func runArchBlock(tb testing.TB, tasks []exec.Task, workers int) time.Duration {
	ctx := tb.Context()
	dirs := datadir.New(tb.TempDir())
	db := temporaltest.NewTestDB(tb, dirs)
	tx, err := db.BeginTemporalRo(ctx) //nolint:gocritic
	require.NoError(tb, err)
	defer tx.Rollback()
	domains, err := execctx.NewSharedDomains(ctx, tx, log.New())
	require.NoError(tb, err)
	defer domains.Close()
	chainSpec, _ := chainspec.ChainSpecByName(networkname.Mainnet)
	logger := log.New()
	pe := &parallelExecutor{
		txExecutor: txExecutor{
			cfg:    ExecuteBlockCfg{chainConfig: chainSpec.Config, db: db},
			doms:   domains,
			rs:     state.NewStateV3Buffered(state.NewStateV3(domains, false, logger)),
			logger: logger,
		},
		workerCount: workers,
	}
	pe.prevBlocks = state.NewPrevBlockList()
	_, executorCancel, err := pe.run(ctx)
	require.NoError(tb, err)
	defer executorCancel(nil)
	start := time.Now()
	result, err := executeParallelWithCheck(pe, tasks, false, nil)
	d := time.Since(start)
	require.NoError(tb, err)
	if result != nil {
		require.NoError(tb, result.Err)
	}
	return d
}

// TestArchTraceReplay: ARCHREPLAY_FILE=<archtrace.txt[.gz]> [ARCHREPLAY_BLOCKS=n,..] [ARCHREPLAY_ROUNDS=5]
// [ARCHREPLAY_READNS=1000] [ARCHREPLAY_STUB=credit,coinbase,nodeps,noread] [ARCHREPLAY_WORKERS=n] go test -run TestArchTraceReplay -v
func TestArchTraceReplay(t *testing.T) {
	path := os.Getenv("ARCHREPLAY_FILE")
	if path == "" {
		t.Skip("probe tool: set ARCHREPLAY_FILE")
	}
	want := map[uint64]bool{}
	for _, v := range strings.Split(os.Getenv("ARCHREPLAY_BLOCKS"), ",") {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			want[n] = true
		}
	}
	blocks, err := readArchTrace(path, want)
	require.NoError(t, err)
	rounds := 5
	if n, err := strconv.Atoi(os.Getenv("ARCHREPLAY_ROUNDS")); err == nil {
		rounds = n
	}
	stubs := parseArchStubs()
	cfg := chainspec.Mainnet.Config
	for _, b := range blocks {
		workers := b.workers
		if n, err := strconv.Atoi(os.Getenv("ARCHREPLAY_WORKERS")); err == nil {
			workers = n
		}
		workers = min(max(workers, 1), runtime.NumCPU())
		var serial time.Duration
		for _, tx := range b.txs {
			serial += tx.dur
		}
		walls := make([]time.Duration, 0, rounds)
		var runs, timeouts atomic.Int64
		st, av := &archRunStats, &archVerdict
		v0 := [7]int64{av.n.Load(), av.settleNs.Load(), av.spineNs.Load(), av.b[0].Load(), av.b[1].Load(), av.b[2].Load(), av.b[3].Load()}
		c0 := [8]int64{st.dep.Load(), st.stale.Load(), st.recheck.Load(), st.pred.Load(), st.depNs.Load(), st.staleNs.Load(), st.recheckNs.Load(), st.predNs.Load()}
		for range rounds {
			walls = append(walls, runArchBlock(t, buildArchTasks(b, stubs, &runs, &timeouts, cfg), workers))
		}
		slices.Sort(walls)
		med := walls[len(walls)/2]
		fmt.Printf("REPLAY blk=%d stub=%q readns=%d txs=%d workers=%d wall_ms=%.2f min_ms=%.2f serial_ms=%.2f par=%.2f runs_per_tx=%.2f node_wall_ms=%.2f node_execs=%d node_valfail=%d wait_timeouts=%d void_dep=%d void_stale=%d void_recheck=%d void_pred=%d void_dep_ms=%.2f void_stale_ms=%.2f void_recheck_ms=%.2f void_pred_ms=%.2f verdicts=%d settle_ms=%.2f spine_ms=%.2f vb=%d/%d/%d/%d cb_timeouts=%d\n",
			b.num, os.Getenv("ARCHREPLAY_STUB"), stubs.readNs, len(b.txs), workers, ms(med), ms(walls[0]), ms(serial),
			float64(serial)/float64(med), float64(runs.Load())/float64(rounds*(len(b.txs)+1)), ms(b.wall), b.execs, b.valFail, timeouts.Load(),
			st.dep.Load()-c0[0], st.stale.Load()-c0[1], st.recheck.Load()-c0[2], st.pred.Load()-c0[3],
			ms(time.Duration(st.depNs.Load()-c0[4]))/float64(rounds), ms(time.Duration(st.staleNs.Load()-c0[5]))/float64(rounds),
			ms(time.Duration(st.recheckNs.Load()-c0[6]))/float64(rounds), ms(time.Duration(st.predNs.Load()-c0[7]))/float64(rounds),
			av.n.Load()-v0[0], ms(time.Duration(av.settleNs.Load()-v0[1]))/float64(rounds), ms(time.Duration(av.spineNs.Load()-v0[2]))/float64(rounds),
			av.b[0].Load()-v0[3], av.b[1].Load()-v0[4], av.b[2].Load()-v0[5], av.b[3].Load()-v0[6], archCbTimeouts.Swap(0))
	}
}

func ms(d time.Duration) float64 { return float64(d) / 1e6 }
