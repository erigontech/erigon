// Copyright 2023 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/tests/testutil"
	"github.com/erigontech/erigon/node/ethconfig"
)

var blockTestCommand = cli.Command{
	Action:    blockTestCmd,
	Name:      "blocktest",
	Usage:     "Executes the given blockchain tests. Paths (files or directories) are given as arguments, or filenames fed via standard input (batch mode).",
	ArgsUsage: "<path>...",
	Flags: []cli.Flag{
		&BALReportFlag,
		&BALSequentialFlag,
		&BALWithholdFlag,
		&DumpFlag,
		&JSONOutputFlag,
		&RunFlag,
		&ExcludeFlag,
		&VerbosityFlag,
		&WorkersFlag,
	},
}

func blockTestCmd(_ context.Context, ctx *cli.Command) error {
	// dbg: BT_CPUPROFILE / BT_HEAPPROFILE write pprof profiles of the whole run.
	if p := os.Getenv("BT_CPUPROFILE"); p != "" {
		f, err := os.Create(p)
		if err != nil {
			return err
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			return err
		}
		defer func() { pprof.StopCPUProfile(); f.Close() }()
	}
	if p := os.Getenv("BT_HEAPPROFILE"); p != "" {
		defer func() {
			runtime.GC()
			if f, err := os.Create(p); err == nil {
				_ = pprof.Lookup("heap").WriteTo(f, 0)
				f.Close()
			}
		}()
	}
	// Set up logging
	if ctx.Int(VerbosityFlag.Name) > 0 {
		log.Root().SetHandler(log.LvlFilterHandler(log.Lvl(ctx.Int(VerbosityFlag.Name)), log.StderrHandler))
	} else {
		log.Root().SetHandler(log.LvlFilterHandler(log.LvlError, log.StderrHandler))
	}

	workers := ctx.Uint64(WorkersFlag.Name)
	if workers == 0 {
		return exitIncomplete(fmt.Errorf("--%s must be >= 1", WorkersFlag.Name))
	}
	filter, err := compileTestFilter(ctx.String(RunFlag.Name), ctx.StringSlice(ExcludeFlag.Name))
	if err != nil {
		return exitIncomplete(err)
	}

	if ctx.Bool(BALWithholdFlag.Name) {
		dbg.SetIgnoreBAL(true)
	}
	reportPath := runnerExecutionPathReporter(ctx)
	var incomplete incompleteRun
	if ctx.Args().Present() {
		files, err := collectArgFiles(ctx, filter)
		if err != nil {
			return exitIncomplete(err)
		}
		results := incomplete.run(files, workers, func(path string) ([]testResult, error) {
			return runBlockTest(ctx, path, filter, reportPath)
		})
		report(ctx, results)
		return incomplete.status(anyFailed(results))
	}
	// Otherwise, read filenames from stdin and execute back-to-back.
	runFile := incomplete.wrap(func(path string) ([]testResult, error) {
		return runBlockTest(ctx, path, filter, reportPath)
	})
	failed := false
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		fname := scanner.Text()
		if len(fname) == 0 {
			break
		}
		// A file that cannot be read or decoded has no results to report.
		if results, _ := runFile(fname); results != nil {
			report(ctx, results)
			failed = failed || anyFailed(results)
		}
	}
	if err := scanner.Err(); err != nil {
		return exitIncomplete(fmt.Errorf("read test filenames: %w", err))
	}
	return incomplete.status(failed)
}

// fileResult holds the results from processing a single fixture file.
type fileResult struct {
	index   int
	results []testResult
	err     error
}

func runTestFilesParallel(files []string, workers uint64, runner func(string) ([]testResult, error)) ([]testResult, error) {
	if workers == 1 {
		results := make([]testResult, 0, len(files))
		for _, path := range files {
			r, err := runner(path)
			if err != nil {
				return nil, err
			}
			results = append(results, r...)
		}
		return results, nil
	}
	var (
		wg     sync.WaitGroup
		fileCh = make(chan struct {
			index int
			path  string
		}, len(files))
		resultCh = make(chan fileResult, len(files))
	)
	for i, path := range files {
		fileCh <- struct {
			index int
			path  string
		}{i, path}
	}
	close(fileCh)

	for range workers {
		wg.Go(func() {
			for item := range fileCh {
				r, err := runner(item.path)
				resultCh <- fileResult{index: item.index, results: r, err: err}
			}
		})
	}
	go func() {
		wg.Wait()
		close(resultCh)
	}()

	ordered := make([]fileResult, len(files))
	for fr := range resultCh {
		if fr.err != nil {
			return nil, fr.err
		}
		ordered[fr.index] = fr
	}
	// Pre-estimate total results
	total := 0
	for _, fr := range ordered {
		total += len(fr.results)
	}
	results := make([]testResult, 0, total)
	for _, fr := range ordered {
		results = append(results, fr.results...)
	}
	return results, nil
}

// The exit statuses of a blocktest or enginetest run in which a fixture
// failed, and of one that could not run all of its input.
const (
	exitFailedRun     = 1
	exitIncompleteRun = 2
)

// incompleteRun records the fixture files and fixtures a run could not decode.
type incompleteRun struct {
	seen atomic.Bool
}

// wrap reports a file or fixture that runner cannot decode on stderr and
// keeps the run going with the results it has.
func (r *incompleteRun) wrap(runner func(string) ([]testResult, error)) func(string) ([]testResult, error) {
	return func(path string) ([]testResult, error) {
		results, err := runner(path)
		if err != nil {
			r.seen.Store(true)
			fmt.Fprintf(os.Stderr, "%s: %v\n", path, err)
		}
		return results, nil
	}
}

// run runs runner over files on workers, recording any file it cannot run.
func (r *incompleteRun) run(files []string, workers uint64, runner func(string) ([]testResult, error)) []testResult {
	// wrap never returns an error, so neither does the parallel run.
	results, _ := runTestFilesParallel(files, workers, r.wrap(runner))
	return results
}

// status returns the error that sets the run's exit status: exitIncompleteRun
// when it could not run all of its input, else exitFailedRun when a fixture
// failed, else nil.
func (r *incompleteRun) status(failed bool) error {
	if r.seen.Load() {
		return exitIncomplete(errors.New("could not run all of the input"))
	}
	if failed {
		return cli.Exit("", exitFailedRun)
	}
	return nil
}

func anyFailed(results []testResult) bool {
	for _, r := range results {
		if !r.Pass {
			return true
		}
	}
	return false
}

// exitIncomplete reports err on stderr and returns the error that exits with
// exitIncompleteRun; erigon's exit handler prints nothing for an exit code.
func exitIncomplete(err error) error {
	fmt.Fprintf(os.Stderr, "Error: %v\n", err)
	return cli.Exit("", exitIncompleteRun)
}

// collectArgFiles returns the fixture files under every path argument that
// filter includes.
func collectArgFiles(ctx *cli.Command, filter testFilter) ([]string, error) {
	files := make([]string, 0, ctx.Args().Len())
	for _, path := range ctx.Args().Slice() {
		found, err := collectFiles(path)
		if err != nil {
			return nil, err
		}
		files = append(files, found...)
	}
	return filter.filterFiles(files), nil
}

// collectFiles returns path if it is a file, else every JSON file under it. It
// follows a path that is a symlink to a directory, which WalkDir does not
// descend into.
func collectFiles(path string) ([]string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return []string{path}, nil
	}
	// only a directory walk needs the resolved path: a piped /dev/stdin on Linux links to "pipe:[N]"
	root, err := filepath.EvalSymlinks(path)
	if err != nil {
		return nil, err
	}
	var out []string
	err = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && filepath.Ext(p) == ".json" {
			rel, err := filepath.Rel(root, p)
			if err != nil {
				return err
			}
			out = append(out, filepath.Join(path, rel))
		}
		return nil
	})
	return out, err
}

// runBlockTest runs the blockchain test fixtures in fname.
func runBlockTest(ctx *cli.Command, fname string, filter testFilter, reportPath func(ethconfig.BlockExecutionPath)) ([]testResult, error) {
	return runFixtures(ctx, fname, filter, reportPath, func() (fixture, *testutil.BlockTest) {
		test := new(testutil.BlockTest)
		return test, test
	})
}

// A fixture decodes from JSON and runs on the BlockTest newTest returns with it.
type fixture interface {
	RunCLI() error
}

// runFixtures runs the fixtures in fname, each decoded into a new fixture from
// newTest. Its error names a fixture that cannot be decoded, which also gets a
// failed result, or the file itself.
func runFixtures(ctx *cli.Command, fname string, filter testFilter, reportPath func(ethconfig.BlockExecutionPath), newTest func() (fixture, *testutil.BlockTest)) ([]testResult, error) {
	results := []testResult{}
	var unreadable []error
	err := decodeFixtures(fname, func(name string, dec *json.Decoder) error {
		if !filter.includeCase(fname, name) {
			var skipped json.RawMessage
			return dec.Decode(&skipped)
		}
		test, bt := newTest()
		start := dec.InputOffset()
		if err := dec.Decode(test); err != nil {
			if dec.InputOffset() == start {
				return err // a syntax error: the decoder cannot move on to the next fixture
			}
			results = append(results, unreadableFixture(name, err))
			unreadable = append(unreadable, fmt.Errorf("fixture %s: %w", name, err))
			return nil
		}
		if ctx.Bool(BALSequentialFlag.Name) {
			bt.ExecWorkers = 1
		}
		bt.ExecutionPathReporter = reportPath
		bt.Rejections = []testutil.Rejection{}
		result := testResult{Name: name, Pass: true}
		if err := test.RunCLI(); err != nil {
			result.Pass = false
			result.Error = err.Error()
		}
		result.Rejections = bt.Rejections
		results = append(results, result)
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(results, func(a, b testResult) int { return strings.Compare(a.Name, b.Name) })
	return results, errors.Join(unreadable...)
}

func unreadableFixture(name string, err error) testResult {
	return testResult{Name: name, Error: err.Error(), Rejections: []testutil.Rejection{}}
}
