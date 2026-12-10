package spectest

import (
	"io/fs"
	"os"
	"os/exec"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"
)

func TestRunCasesFailsOnUnregisteredRunnerOrHandler(t *testing.T) {
	if os.Getenv("ERIGON_SPECTEST_UNREGISTERED_RUNNER_OR_HANDLER_CHILD") == "1" {
		fsys := fstest.MapFS{
			"mainnet/gloas/networking/gossip_unregistered/pyspec_tests/case/pre.ssz_snappy": {},
			"mainnet/gloas/unregistered_runner/handler/pyspec_tests/case/pre.ssz_snappy":    {},
			"mainnet/pq/fork/fork/pyspec_tests/first/pre.ssz_snappy":                        {},
			"mainnet/pq/fork/fork/pyspec_tests/second/pre.ssz_snappy":                       {},
		}
		cases, err := ReadTestCases(fsys, ".")
		require.NoError(t, err)
		RunCases(t, Appendix{"networking": NewFormat()}, nil, fsys, cases)
		return
	}

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRunCasesFailsOnUnregisteredRunnerOrHandler$", "-test.v")
	cmd.Env = append(os.Environ(), "ERIGON_SPECTEST_UNREGISTERED_RUNNER_OR_HANDLER_CHILD=1")
	output, err := cmd.CombinedOutput()
	require.Error(t, err)
	require.Contains(t, string(output), "handler not found: networking/gossip_unregistered")
	require.Contains(t, string(output), "runner not found: unregistered_runner")
	require.Equal(t, 1, strings.Count(string(output), "pq handler not implemented"))
	require.Equal(t, 1, strings.Count(string(output), "--- SKIP: "+t.Name()+"/mainnet/pq/fork/fork/pyspec_tests ("))
	require.NotContains(t, string(output), "/mainnet/pq/fork/fork/pyspec_tests/")
}

func TestReadTestCasesFailsOnMissingDir(t *testing.T) {
	fsys := fstest.MapFS{
		"mainnet/gloas/networking/gossip/pyspec_tests/case/pre.ssz_snappy": {},
	}
	cases, err := ReadTestCases(fsys, "mainnet/pq")
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.Empty(t, cases)
}

func TestReadTestCasesSkipsHiddenDirs(t *testing.T) {
	fsys := fstest.MapFS{
		"mainnet/pq/fork/fork/pyspec_tests/case/pre.ssz_snappy":         {},
		".hidden/pq/fork/fork/pyspec_tests/case/pre.ssz_snappy":         {},
		"mainnet/.hidden/fork/fork/pyspec_tests/case/pre.ssz_snappy":    {},
		"mainnet/pq/fork/fork/pyspec_tests/.hidden/case/pre.ssz_snappy": {},
		"mainnet/pq/fork/fork/pyspec_tests/.hidden":                     {},
	}
	cases, err := ReadTestCases(fsys, ".")
	require.NoError(t, err)
	require.Equal(t, []TestCase{{
		ConfigName:    "mainnet",
		ForkPhaseName: "pq",
		RunnerName:    "fork",
		HandlerName:   "fork",
		SuiteName:     "pyspec_tests",
		CaseName:      "case",
	}}, cases)
}
