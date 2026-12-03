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
	kind archKind
	d    time.Duration
	addr accounts.Address
	key  accounts.StorageKey
	path state.AccountPath
}

type archTask struct {
	*exec.TxTask
	ops    []archOp
	writes []archWrite
	deps   []int
	runs   *atomic.Int64
}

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
	for _, op := range t.ops {
		if op.kind == archSpin {
			archSpinFor(op.d)
			continue
		}
		res := ibs.ReadVersion(op.addr, op.path, op.key, version.TxIndex)
		switch res.Status() {
		case state.MVReadResultDependency:
			ibs.RecordDep(res.DepIdx())
			return &exec.TxResult{}
		case state.MVReadResultDone, state.MVReadResultValidated:
			rs.SetHeader(op.addr, op.path, op.key, state.ReadHeader{Source: state.MapRead, Version: res.Version()})
		default:
			rs.SetHeader(op.addr, op.path, op.key, state.ReadHeader{Source: state.StorageRead, Version: state.UnknownVersion})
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
		}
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

func buildArchTasks(b *archBlock, s archStubs, runs *atomic.Int64, cfg *chain.Config) []exec.Task {
	n := len(b.txs)
	txs := make([]types.Transaction, n)
	tasks := make([]exec.Task, 0, n+1)
	prevAcc := map[accounts.Address]int{}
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
			ops = append(ops, archOp{kind: archRead, addr: r.addr, key: r.key, path: r.path, d: d})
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
		tasks = append(tasks, &archTask{TxTask: archTxTask(i, txs, cfg), ops: ops, writes: writes, deps: deps, runs: runs})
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
		var runs atomic.Int64
		for range rounds {
			walls = append(walls, runArchBlock(t, buildArchTasks(b, stubs, &runs, cfg), workers))
		}
		slices.Sort(walls)
		med := walls[len(walls)/2]
		fmt.Printf("REPLAY blk=%d stub=%q readns=%d txs=%d workers=%d wall_ms=%.2f min_ms=%.2f serial_ms=%.2f par=%.2f runs_per_tx=%.2f node_wall_ms=%.2f node_execs=%d node_valfail=%d\n",
			b.num, os.Getenv("ARCHREPLAY_STUB"), stubs.readNs, len(b.txs), workers, ms(med), ms(walls[0]), ms(serial),
			float64(serial)/float64(med), float64(runs.Load())/float64(rounds*(len(b.txs)+1)), ms(b.wall), b.execs, b.valFail)
	}
}

func ms(d time.Duration) float64 { return float64(d) / 1e6 }
