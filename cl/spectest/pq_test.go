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

//go:build spectest && spectest_pq

package spectest

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/spectest/consensus_tests"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/transition"
)

func TestPQCaseCounts(t *testing.T) {
	dir, ok := os.LookupEnv("CL_PQ_SPECTEST_DIR")
	if !ok {
		dir = filepath.Join("..", "..", "test-fixtures-cache", "cl_pq_mainnet")
	}
	require.NotEmpty(t, dir, "CL_PQ_SPECTEST_DIR is empty")
	root := os.DirFS(filepath.Join(dir, "tests"))
	cases, err := spectest.ReadTestCases(root, "mainnet/pq")
	require.NoError(t, err, "reading PQ fixtures in %s", dir)
	byRunner := make(map[string]int)
	for _, c := range cases {
		byRunner[c.RunnerName]++
	}
	require.Equal(t, map[string]int{
		"epoch_processing": 154,
		"finality":         5,
		"fork":             15,
		"fork_choice":      54,
		"networking":       285,
		"operations":       389,
		"random":           16,
		"rewards":          46,
		"sanity":           70,
		"ssz_static":       300,
	}, byRunner)
	require.Len(t, cases, 1334)
	checkPQFileInventory(t, root)
	t.Logf("%d PQ cases by runner: %v", len(cases), byRunner)
	spectest.RunCases(t, consensus_tests.TestFormats, transition.ValidatingMachine, root, cases)
}

func checkPQFileInventory(t *testing.T, root fs.FS) {
	t.Helper()
	var files int
	var bytes int64
	err := fs.WalkDir(root, "mainnet/pq", func(_ string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		files++
		bytes += info.Size()
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 14115, files, "PQ fixture file count")
	require.Equal(t, int64(548309616), bytes, "PQ fixture bytes")
}
