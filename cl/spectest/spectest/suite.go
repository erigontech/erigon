package spectest

import (
	"io/fs"
	"path"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/transition/machine"
)

func RunCases(t *testing.T, app Appendix, machineImpl machine.Interface, root fs.FS, cases []TestCase) {
	runLevel(t, cases, 0, func(t *testing.T, value TestCase) {
		if value.ForkPhaseName == "whisk" || value.ForkPhaseName == "eip7594" || value.ForkPhaseName == "heze" {
			t.Skipf("skipping %s", value.ForkPhaseName)
		}
		t.Run(value.CaseName, func(t *testing.T) {
			require.NotPanics(t, func() {
				t.Parallel()
				parts := value.path()
				subfs, err := fs.Sub(root, path.Join(parts[:]...))
				require.NoError(t, err)
				if value.Version() == clparams.PQVersion {
					manifest, err := fs.Stat(subfs, "manifest.yaml")
					require.NoError(t, err)
					require.True(t, manifest.Mode().IsRegular() && manifest.Size() > 0, "invalid manifest.yaml")
					t.Skip("pq handler not implemented")
				}
				runner, ok := app[value.RunnerName]
				if !ok {
					t.Fatalf("runner not found: %s", value.RunnerName)
				}
				handler, err := runner.GetHandler(value.HandlerName)
				if err != nil {
					t.Fatalf("handler not found: %s/%s", value.RunnerName, value.HandlerName)
				}
				value.Machine = machineImpl
				err = handler.Run(t, subfs, value)
				require.NoError(t, err)
			})
		})
	})
}

// cases must be grouped by path, as fs.WalkDir returns them.
func runLevel(t *testing.T, cases []TestCase, depth int, runCase func(*testing.T, TestCase)) {
	if depth == 5 {
		for _, c := range cases {
			runCase(t, c)
		}
		return
	}
	for len(cases) > 0 {
		name := cases[0].path()[depth]
		n := 1
		for n < len(cases) && cases[n].path()[depth] == name {
			n++
		}
		group := cases[:n]
		cases = cases[n:]
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			runLevel(t, group, depth+1, runCase)
		})
	}
}
