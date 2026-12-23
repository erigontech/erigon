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

package consensus_tests

import (
	"compress/gzip"
	"encoding/hex"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/utils"
)

// runIzarCases runs every case under fsys and requires that each one is an Izar case and reaches its handler.
func runIzarCases(t *testing.T, fsys fs.FS) {
	if clparams.GetBeaconConfig() == nil {
		clparams.InitGlobalStaticConfig(&clparams.MainnetBeaconConfig)
	}
	cases, err := spectest.ReadTestCases(fsys)
	require.NoError(t, err)
	require.NotEmpty(t, cases)
	var ran atomic.Int64
	app := spectest.Appendix{}
	for _, c := range cases {
		require.Equal(t, clparams.IzarVersion, c.Version(), c.ForkPhaseName)
		require.Contains(t, TestFormats, c.RunnerName)
		handler, err := TestFormats[c.RunnerName].GetHandler(c.HandlerName)
		require.NoError(t, err)
		format, ok := app[c.RunnerName]
		if !ok {
			format = app.Add(c.RunnerName)
		}
		format.WithFn(c.HandlerName, func(t *testing.T, root fs.FS, c spectest.TestCase) error {
			ran.Add(1)
			return handler.Run(t, root, c)
		})
	}
	t.Run("cases", func(t *testing.T) { spectest.RunCases(t, app, nil, fsys) })
	require.Equal(t, int64(len(cases)), ran.Load())
}

func readGzip(t *testing.T, path string) []byte {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	r, err := gzip.NewReader(f)
	require.NoError(t, err)
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	return data
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

// The SSZ values and roots come from pyspec. The fork case is a Heze state and the state that pyspec
// upgrade_to_izar makes from it.
func TestIzarFixtureTree(t *testing.T) {
	dir := t.TempDir()
	write := func(caseDir, name string, data []byte) {
		path := filepath.Join(dir, "mainnet", "izar", caseDir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, data, 0o644))
	}
	write("fork/fork/pyspec_tests/upgrade_to_izar", "pre.ssz_snappy", utils.CompressSnappy(readGzip(t, "testdata/izar_upgrade_pre.ssz.gz")))
	write("fork/fork/pyspec_tests/upgrade_to_izar", "post.ssz_snappy", utils.CompressSnappy(readGzip(t, "testdata/izar_upgrade_post.ssz.gz")))
	for _, c := range []struct{ handler, ssz, root string }{
		{"Validator", "44adb9d2718fe2a6bde9a6ff1304ff0238e2ea7384366d8c5aad677416275699a7f25a21bf3d358d5060db8d21e4aca60fc224adf6ff1244fb89e5f77f77fecde7dbd408b78da0f1ae98861352b16a24b1e59ee2cfe36f185e26e5c4b408b17e0a49130f5deade7877a07c439acfee2bbafcc8ccc600bbc1a9c1423470e0e1a159c4b827467f5dad5e56f9376d6d001f5d43b48aedcc", "0x4598c4bc9b579b268984b16c656a79a98929b94679afc0a831a6d8c8b09c7896"},
		{"VoluntaryExitRequest", "9eb29cea193044216cf3914f0d13aef7b930db9f252bc8f20dc02965f0c2f3a7381b5856d26435d1", "0xa583a5ca016c0aed173b2e802adbd120fb8e33d228a8c49bf753c66dcf88b68c"},
	} {
		caseDir := filepath.Join("ssz_static", c.handler, "ssz_random", "case_0")
		write(caseDir, "serialized.ssz_snappy", utils.CompressSnappy(mustHex(t, c.ssz)))
		write(caseDir, "roots.yaml", []byte("root: '"+c.root+"'\n"))
	}
	runIzarCases(t, os.DirFS(dir))
}
