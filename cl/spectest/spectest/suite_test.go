package spectest

import (
	"io/fs"
	"os"
	"os/exec"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"
)

func TestRunCasesReadsFixture(t *testing.T) {
	root := fstest.MapFS{
		"mainnet/gloas/fork/fork/pyspec_tests/case/meta.yaml": {Data: []byte("value: 42")},
	}
	app := Appendix{}
	app.Add("fork").WithFn("fork", func(t *testing.T, root fs.FS, c TestCase) error {
		require.Equal(t, "case", c.CaseName)
		data, err := fs.ReadFile(root, "meta.yaml")
		require.NoError(t, err)
		require.Equal(t, "value: 42", string(data))
		return nil
	})
	RunCases(t, app, nil, root)
}

func TestReadTestCasesRejectsEmptySuite(t *testing.T) {
	_, err := ReadTestCases(fstest.MapFS{})
	require.ErrorContains(t, err, "no spec test cases found")
}

func TestReadTestCasesIgnoresFilesAndHiddenDirs(t *testing.T) {
	root := fstest.MapFS{
		"mainnet/gloas/fork/fork/pyspec_tests/README":           {},
		"mainnet/gloas/fork/fork/pyspec_tests/case/meta.yaml":   {},
		"mainnet/gloas/fork/fork/pyspec_tests/.case/meta.yaml":  {},
		"mainnet/.hidden/fork/fork/pyspec_tests/case/meta.yaml": {},
	}
	cases, err := ReadTestCases(root)
	require.NoError(t, err)
	require.Len(t, cases, 1)
	require.Equal(t, "case", cases[0].CaseName)
}

func TestReadTestCasesMissingRoot(t *testing.T) {
	root, err := fs.Sub(fstest.MapFS{}, "missing")
	require.NoError(t, err)
	_, err = ReadTestCases(root)
	require.ErrorIs(t, err, fs.ErrNotExist)
}

func TestRunCasesFailsOnUnregisteredRunnerOrHandler(t *testing.T) {
	if os.Getenv("ERIGON_SPECTEST_UNREGISTERED_RUNNER_OR_HANDLER_CHILD") == "1" {
		fsys := fstest.MapFS{
			"mainnet/gloas/networking/gossip_unregistered/pyspec_tests/case/meta.yaml": {},
			"mainnet/gloas/unregistered_runner/handler/pyspec_tests/case/meta.yaml":    {},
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
