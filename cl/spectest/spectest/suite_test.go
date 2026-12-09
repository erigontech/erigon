package spectest

import (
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
			"mainnet/pq/fork/fork/pyspec_tests/empty/manifest.yaml":                         {},
			"mainnet/pq/fork/fork/pyspec_tests/first/manifest.yaml":                         {Data: []byte("case: first\n")},
			"mainnet/pq/fork/fork/pyspec_tests/missing":                                     {Mode: os.ModeDir},
			"mainnet/pq/fork/fork/pyspec_tests/second/manifest.yaml":                        {Data: []byte("case: second\n")},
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
	require.Contains(t, string(output), "invalid manifest.yaml")
	require.Contains(t, string(output), "open manifest.yaml: file does not exist")
	for _, name := range []string{"empty", "missing"} {
		require.Contains(t, string(output), "--- FAIL: "+t.Name()+"/mainnet/pq/fork/fork/pyspec_tests/"+name)
	}
	require.Equal(t, 2, strings.Count(string(output), "pq handler not implemented"))
	for _, name := range []string{"first", "second"} {
		require.Contains(t, string(output), "--- SKIP: "+t.Name()+"/mainnet/pq/fork/fork/pyspec_tests/"+name)
	}
}
