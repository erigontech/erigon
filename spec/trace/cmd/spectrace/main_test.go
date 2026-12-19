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

package main

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/spec/trace"
)

// A claim nothing exercises is a claim nothing checks, so the finding the
// ledger raises for it has to fail the run rather than be reported and passed
// over - otherwise the finest measurement taken is the one nothing acts on.
func TestCheck_AnUnexercisedClaimFailsTheRun(t *testing.T) {
	untested := "db/x.go: resolveReads carries Lookup.readWith and no test runs it"
	require.NotEmpty(t, check([]string{untested}, nil, trace.CallSites{}),
		"an unexercised claim must fail the run")
}

func TestCheck_CarriesTheLedgerFindings(t *testing.T) {
	require.Len(t, check([]string{"s"}, []string{"x"}, trace.CallSites{}), 2)
}

// An exercise check that did not run is silence, and silence must not read as a
// pass: the run that measures nothing is the one everybody makes.
func TestRequireMeasurement_RefusesARunThatMeasuresNothing(t *testing.T) {
	require.Error(t, requireMeasurement("", false), "neither a profile nor a retest measures anything")
	require.NoError(t, requireMeasurement("cover.out", false))
	require.NoError(t, requireMeasurement("", true))
}

// Claims that did not drift are the ones whose evidence is oldest, so a retest
// that only runs on drift leaves exactly the quiet packages unmeasured.
func TestShouldRetest_DoesNotWaitForDrift(t *testing.T) {
	require.True(t, shouldRetest(true, 0), "a retest measures whether or not a claim drifted")
	require.True(t, shouldRetest(true, 3))
	require.False(t, shouldRetest(false, 3))
}

// A rule translated into code nothing calls has no effect on the running node,
// so the translation is not a finished one however well it is tested. Test
// wiring reads differently from no wiring, but it fails the run just the same.
func TestCheck_AnUncalledClaimFailsTheRun(t *testing.T) {
	require.NotEmpty(t, check(nil, nil, trace.CallSites{
		Unreached: []string{"pkg/x.go: Stranded carries M.r and nothing calls it"},
	}))
	require.NotEmpty(t, check(nil, nil, trace.CallSites{
		TestOnly: []string{"pkg/x.go: Verified carries M.r and only tests call it"},
	}))
}
