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

//go:build spectest_pq

package spectest

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/spectest/consensus_tests"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common/dbg"
)

func TestPQCaseCounts(t *testing.T) {
	dir := dbg.EnvString("CL_PQ_SPECTEST_DIR", filepath.Join("..", "..", "test-fixtures-cache", "cl_pq_mainnet"))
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
	spectest.RunCases(t, consensus_tests.TestFormats, transition.ValidatingMachine, root, cases)
}
