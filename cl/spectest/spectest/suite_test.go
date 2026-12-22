package spectest

import (
	"io/fs"
	"os"
	"os/exec"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"
)

func TestRunCasesFailsOnUnregisteredRunnerOrHandler(t *testing.T) {
	if os.Getenv("ERIGON_SPECTEST_UNREGISTERED_RUNNER_OR_HANDLER_CHILD") == "1" {
		fsys := fstest.MapFS{
			"mainnet/gloas/networking/gossip_unregistered/pyspec_tests/case/pre.ssz_snappy": {},
			"mainnet/gloas/unregistered_runner/handler/pyspec_tests/case/pre.ssz_snappy":    {},
		}
		RunCases(t, Appendix{"networking": NewFormat()}, nil, fsys)
		return
	}

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRunCasesFailsOnUnregisteredRunnerOrHandler$")
	cmd.Env = append(os.Environ(), "ERIGON_SPECTEST_UNREGISTERED_RUNNER_OR_HANDLER_CHILD=1")
	output, err := cmd.CombinedOutput()
	require.Error(t, err)
	require.Contains(t, string(output), "handler not found: networking/gossip_unregistered")
	require.Contains(t, string(output), "runner not found: unregistered_runner")
}

func TestReadTestCasesFailsOnMissingDir(t *testing.T) {
	root, err := fs.Sub(fstest.MapFS{}, "missing")
	require.NoError(t, err)
	cases, err := ReadTestCases(root)
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.Empty(t, cases)
}

func TestReadTestCasesSkipsHiddenDirs(t *testing.T) {
	fsys := fstest.MapFS{
		"mainnet/gloas/fork/fork/pyspec_tests/README":                      {},
		"mainnet/gloas/fork/fork/pyspec_tests/case/pre.ssz_snappy":         {},
		".hidden/gloas/fork/fork/pyspec_tests/case/pre.ssz_snappy":         {},
		"mainnet/.hidden/fork/fork/pyspec_tests/case/pre.ssz_snappy":       {},
		"mainnet/gloas/fork/fork/pyspec_tests/.hidden/case/pre.ssz_snappy": {},
	}
	cases, err := ReadTestCases(fsys)
	require.NoError(t, err)
	require.Equal(t, []TestCase{{
		ConfigName:    "mainnet",
		ForkPhaseName: "gloas",
		RunnerName:    "fork",
		HandlerName:   "fork",
		SuiteName:     "pyspec_tests",
		CaseName:      "case",
	}}, cases)
}
