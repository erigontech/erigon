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

// Exercise answers per rule, which is the only per-rule evidence the ledger
// has: Claim.Evidence speaks for a whole declaration, however many rules a row
// hangs on it. So a claimed implementation no test reaches has to fail the
// run, or the finest measurement taken is the one nothing acts on.
func TestCheck_AnUnexercisedImplementationFailsTheRun(t *testing.T) {
	rep := trace.Report{
		Unexercised: []string{"Lookup.lean:12: Lookup.readWith is implemented by resolveReads, which no test reaches"},
	}
	require.NotEmpty(t, rep.Violations(), "the report already calls this a violation")
	require.NotEmpty(t, check(nil, nil, rep), "an unexercised implementation must fail the run")
}

// A rule the spec declares and no code claims is a TODO: the spec is allowed to
// run ahead of the code, so the backlog must not fail the run.
func TestCheck_AnUntaggedRuleDoesNotFailTheRun(t *testing.T) {
	rep := trace.Report{Untagged: []string{"Coordinates.step_window"}}
	require.Empty(t, check(nil, nil, rep))
}

func TestCheck_CarriesTheLedgerFindings(t *testing.T) {
	rep := trace.Report{Dangling: []string{"d"}, Unresolved: []string{"u"}}
	require.Len(t, check([]string{"s"}, []string{"x"}, rep), 4)
}
