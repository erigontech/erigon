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

package pq

import (
	"go/build"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBuildConstraints(t *testing.T) {
	native := []string{"aggregate.go", "vrf.go", "xmss.go"}
	nativeTests := []string{"aggregate_test.go", "vrf_test.go", "xmss_test.go"}

	for _, tc := range []struct {
		goos, goarch string
		cgo          bool
		tags         []string
		leanvm       bool
	}{
		{"linux", "amd64", true, []string{"leanvm"}, true},
		{"linux", "arm64", true, []string{"leanvm"}, true},
		{"darwin", "amd64", true, []string{"leanvm"}, true},
		{"darwin", "arm64", true, []string{"leanvm"}, true},
		{"windows", "amd64", true, []string{"leanvm"}, true},
		{"linux", "riscv64", true, []string{"leanvm"}, false},
		{"linux", "386", true, []string{"leanvm"}, false},
		{"linux", "arm", true, []string{"leanvm"}, false},
		{"freebsd", "amd64", true, []string{"leanvm"}, false},
		{"windows", "arm64", true, []string{"leanvm"}, false},
		{"windows", "386", true, []string{"leanvm"}, false},
		{"android", "arm64", true, []string{"leanvm"}, false},
		{"android", "amd64", true, []string{"leanvm"}, false},
		{"ios", "arm64", true, []string{"leanvm"}, false},
		{"ios", "amd64", true, []string{"leanvm"}, false},
		{"linux", "amd64", true, nil, false},
		{"linux", "amd64", false, []string{"leanvm"}, false},
	} {
		name := tc.goos + "/" + tc.goarch
		if !slices.Contains(tc.tags, "leanvm") {
			name += "/untagged"
		}
		if !tc.cgo {
			name += "/nocgo"
		}
		t.Run(name, func(t *testing.T) {
			ctxt := build.Default
			ctxt.GOOS, ctxt.GOARCH, ctxt.CgoEnabled, ctxt.BuildTags = tc.goos, tc.goarch, tc.cgo, tc.tags
			pkg, err := ctxt.ImportDir(".", 0)
			require.NoError(t, err)

			require.Contains(t, pkg.GoFiles, "pq.go")
			for _, file := range native {
				require.Equal(t, tc.leanvm, slices.Contains(pkg.GoFiles, file), file)
			}
			require.Equal(t, !tc.leanvm, slices.Contains(pkg.GoFiles, "unavailable.go"))
			for _, file := range nativeTests {
				require.Equal(t, tc.leanvm, slices.Contains(pkg.TestGoFiles, file), file)
			}
			require.Equal(t, !tc.leanvm, slices.Contains(pkg.TestGoFiles, "unavailable_test.go"))
		})
	}
}
