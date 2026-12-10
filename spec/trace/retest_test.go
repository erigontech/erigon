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

package trace

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

const oneBlock = "mode: set\nx/good.go:3.20,5.2 1 1\n"

// A claim whose code changed is re-checked by running the tests, not by asking
// a human whether a test exists.
func TestRetestRunsThePackagesOfTheClaimsGiven(t *testing.T) {
	t.Parallel()

	var ran []string
	run := func(pkg string) (string, string, error) {
		ran = append(ran, pkg)
		return oneBlock, "ok", nil
	}
	cov, findings, err := Retest([]Claim{
		{File: "x/good.go", Decl: "Good"},
		{File: "x/other.go", Decl: "Other"},
		{File: "y/thing.go", Decl: "Thing"},
	}, run)

	require.NoError(t, err)
	require.Empty(t, findings)
	require.Equal(t, []string{"./x", "./y"}, ran)
	require.NotEmpty(t, cov)
}

func TestRetestReportsAFailingTestRun(t *testing.T) {
	t.Parallel()

	run := func(string) (string, string, error) {
		return "", "--- FAIL: TestThing\n    thing_test.go:9: want 2 got 3\nFAIL", errors.New("exit status 1")
	}
	_, findings, err := Retest([]Claim{{File: "x/good.go", Decl: "Good"}}, run)

	require.NoError(t, err)
	require.Len(t, findings, 1)
	require.Contains(t, findings[0], "./x")
	require.Contains(t, findings[0], "tests fail")
	require.Contains(t, findings[0], "want 2 got 3")
}

// A run that fails still yields whatever profile it wrote, and the claims it
// did reach should be read from it rather than discarded with the failure.
func TestRetestKeepsTheProfileOfAFailingRun(t *testing.T) {
	t.Parallel()

	run := func(string) (string, string, error) {
		return oneBlock, "FAIL", errors.New("exit status 1")
	}
	cov, findings, err := Retest([]Claim{{File: "x/good.go", Decl: "Good"}}, run)

	require.NoError(t, err)
	require.Len(t, findings, 1)
	require.NotEmpty(t, cov)
}
