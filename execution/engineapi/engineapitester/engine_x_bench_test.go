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

package engineapitester_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/engineapi/engineapitester"
)

type benchFixture struct {
	name string
	def  engineapitester.EngineXTestDefinition
	txs  int
	gas  uint64
}

var benchFixtures struct {
	once sync.Once
	list []benchFixture
	err  error
}

// loadBenchFixtures reads the engine-x tests under dir whose full name matches re, in file then name order.
func loadBenchFixtures(dir string, re *regexp.Regexp) ([]benchFixture, error) {
	var list []benchFixture
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || filepath.Ext(path) != ".json" || strings.Contains(path, "pre_alloc") {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(b, &raw); err != nil {
			return err
		}
		names := make([]string, 0, len(raw))
		for name := range raw {
			if re.MatchString(name) {
				names = append(names, name)
			}
		}
		slices.Sort(names)
		for _, name := range names {
			f := benchFixture{name: name}
			if err := json.Unmarshal(raw[name], &f.def); err != nil {
				return err
			}
			if n := len(f.def.NewPayloads); n > 0 {
				var p struct {
					Transactions []json.RawMessage `json:"transactions"`
					GasUsed      string            `json:"gasUsed"`
				}
				if err := json.Unmarshal(f.def.NewPayloads[n-1].Params[0], &p); err != nil {
					return err
				}
				f.txs = len(p.Transactions)
				f.gas, _ = strconv.ParseUint(strings.TrimPrefix(p.GasUsed, "0x"), 16, 64)
			}
			list = append(list, f)
		}
		return nil
	})
	return list, err
}

var (
	benchNameCut  = regexp.MustCompile(`^.*::test_|fork_[A-Za-z]+-|blockchain_test_engine_x-|-benchmark-gas-value_[0-9]+M|\]$`)
	benchNameZero = regexp.MustCompile(`0x0{30,}`)
)

func benchShortName(name string) string {
	return strings.ReplaceAll(benchNameZero.ReplaceAllString(benchNameCut.ReplaceAllString(name, ""), "0x"), "[", "/")
}

// npSplitCapture keeps the last [np-split]/[np-phase] record per tag, so a newPayload's stage split can be read
// when the probe timers are built in (NEWPAYLOAD_PHASES=true).
type npSplitCapture struct {
	mu   sync.Mutex
	recs map[string]map[string]float64
	next log.Handler
}

func (c *npSplitCapture) Enabled(ctx context.Context, lvl log.Lvl) bool { return true }

func (c *npSplitCapture) Log(r *log.Record) error {
	tag, ok := strings.CutPrefix(r.Msg, "[np-split] ")
	if !ok {
		tag, ok = strings.CutPrefix(r.Msg, "[np-phase] ")
	}
	if !ok {
		return c.next.Log(r)
	}
	m := make(map[string]float64, len(r.Ctx)/2)
	for i := 0; i+1 < len(r.Ctx); i += 2 {
		k, _ := r.Ctx[i].(string)
		switch v := r.Ctx[i+1].(type) {
		case time.Duration:
			m[k] = float64(v) / 1e6
		case int:
			m[k] = float64(v)
		case int64:
			m[k] = float64(v)
		case uint64:
			m[k] = float64(v)
		}
	}
	c.mu.Lock()
	c.recs[tag] = m
	c.mu.Unlock()
	return nil
}

func (c *npSplitCapture) reset() map[string]map[string]float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.recs
	c.recs = map[string]map[string]float64{}
	return old
}

// npStages turns one newPayload's records into ms per stage, as the Benchmarkoor et split table does.
func npStages(r map[string]map[string]float64) map[string]float64 {
	np, vc, ex, stg, trig := r["np"], r["vc"], r["execloop"], r["stage"], r["trig"]
	if np == nil || vc == nil || ex == nil || stg == nil || trig == nil {
		return nil
	}
	vstart := np["endUs"] - vc["total"]*1e3
	execStart := trig["atUs"] - stg["exec"]*1e3
	s := map[string]float64{
		"setup_ms":    (vstart - np["entryUs"]) / 1e3,
		"txroot_ms":   np["hash"],
		"insert_ms":   r["hnp"]["insert"],
		"sendwait_ms": (execStart-vstart)/1e3 - vc["view"] - vc["doms"] - vc["unwind"],
		"exec_ms":     (trig["atUs"] - execStart) / 1e3,
		"spine_ms":    ex["process"],
		"wkwait_ms":   ex["wait"],
		"tail_ms":     (np["endUs"] - trig["atUs"]) / 1e3,
		"commit_ms":   r["cc"]["total"],
		"accum_ms":    r["apply"]["pre+acc"],
		"rcptroot_ms": r["post"]["rootAndBloom"],
	}
	if a := r["apply"]; a != nil {
		s["applylag_ms"] = (a["recvUs"] - trig["atUs"]) / 1e3
	}
	return s
}

// BenchmarkEngineXFixtures runs Benchmarkoor engine-x fixtures through the in-process engine API, one fresh node per
// pre-alloc group per iteration, and times each test's last newPayload. ns/op is that newPayload; run with -benchtime=1x.
// Tests run back to back as in Benchmarkoor; FASTLOOP_GENESIS_RESET=true moves the head to genesis before each test.
//
//	FASTLOOP_DIR=<...>/blockchain_tests_engine_x/for_osaka_at_0150M FASTLOOP_RUN='test_ether_transfers\[' \
//	NEWPAYLOAD_PHASES=true go test -run '^$' -bench BenchmarkEngineXFixtures -benchtime=1x ./execution/engineapi/engineapitester/
func BenchmarkEngineXFixtures(b *testing.B) {
	dir := os.Getenv("FASTLOOP_DIR")
	if dir == "" {
		b.Skip("set FASTLOOP_DIR to an engine-x fixture directory, e.g. .../blockchain_tests_engine_x/for_osaka_at_0150M")
	}
	preAllocDir := os.Getenv("FASTLOOP_PREALLOC")
	if preAllocDir == "" {
		preAllocDir = filepath.Join(filepath.Dir(dir), "pre_alloc")
	}
	benchFixtures.once.Do(func() {
		re, err := regexp.Compile(os.Getenv("FASTLOOP_RUN"))
		if err != nil {
			benchFixtures.err = err
			return
		}
		benchFixtures.list, benchFixtures.err = loadBenchFixtures(dir, re)
	})
	require.NoError(b, benchFixtures.err)
	require.NotEmpty(b, benchFixtures.list, "FASTLOOP_RUN matched no test")

	capture := &npSplitCapture{recs: map[string]map[string]float64{}, next: log.LvlFilterHandler(log.LvlError, log.StderrHandler)}
	log.Root().SetHandler(capture)
	defer log.Root().SetHandler(capture.next)

	var cur struct {
		sb       *testing.B
		left     int
		started  time.Time
		npDur    time.Duration
		ms0, ms1 runtime.MemStats
		recs     map[string]map[string]float64
	}
	hook := func(kind, id string) func() {
		if kind != "newpayload" {
			return func() {}
		}
		cur.left--
		if cur.left != 0 {
			return func() {}
		}
		capture.reset()
		runtime.ReadMemStats(&cur.ms0)
		cur.sb.StartTimer()
		cur.started = time.Now()
		return func() {
			cur.npDur = time.Since(cur.started)
			cur.sb.StopTimer()
			runtime.ReadMemStats(&cur.ms1)
			cur.recs = capture.reset()
		}
	}
	ctx := b.Context()
	opts := []engineapitester.EngineXTestRunnerOption{engineapitester.WithWarmupKzgCtxOnInit(true), engineapitester.WithRequestProfileHook(hook)}
	if os.Getenv("FASTLOOP_GENESIS_RESET") != "true" {
		opts = append(opts, engineapitester.WithoutGenesisReset())
	}
	runner, err := engineapitester.NewEngineXTestRunner(ctx, log.Root(), preAllocDir, opts...)
	require.NoError(b, err)
	defer func() { require.NoError(b, runner.Close()) }()

	fixtures := slices.Clone(benchFixtures.list)
	slices.SortStableFunc(fixtures, func(x, y benchFixture) int {
		return strings.Compare(string(x.def.PreAllocHash), string(y.def.PreAllocHash))
	})
	for i := range fixtures {
		f := &fixtures[i]
		require.NoError(b, runner.EnsureTester(f.def))
		b.Run(benchShortName(f.name), func(sb *testing.B) {
			sb.StopTimer()
			cur.sb, cur.left, cur.recs = sb, len(f.def.NewPayloads), nil
			require.NoError(sb, runner.Run(engineapitester.ContextWithTestName(ctx, f.name), f.def))
			txs := float64(max(f.txs, 1))
			sb.ReportMetric(float64(f.gas)/cur.npDur.Seconds()/1e6, "mgas/s")
			sb.ReportMetric(float64(cur.npDur.Nanoseconds())/txs, "ns/tx")
			sb.ReportMetric(float64(cur.ms1.Mallocs-cur.ms0.Mallocs)/txs, "allocs/tx")
			sb.ReportMetric(float64(cur.ms1.TotalAlloc-cur.ms0.TotalAlloc)/txs, "B/tx")
			for k, v := range npStages(cur.recs) {
				sb.ReportMetric(v, k)
			}
		})
		if i+1 == len(fixtures) || fixtures[i+1].def.PreAllocHash != f.def.PreAllocHash {
			require.NoError(b, runner.Evict(f.def.Fork, f.def.PreAllocHash))
		}
	}
}
