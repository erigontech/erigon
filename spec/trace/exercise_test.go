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
	"testing"

	"github.com/stretchr/testify/require"
)

// A table row says code implements a rule. Coverage is what says the code ran:
// an implementation no test reaches is a claim nothing checks.
func TestEvidenceSeparatesCodeThatRanFromCodeThatDidNot(t *testing.T) {
	t.Parallel()

	cov, err := ParseCoverage(`mode: set
github.com/x/p/run.go:5.30,7.2 1 1
github.com/x/p/skip.go:5.30,7.2 1 0
`)
	require.NoError(t, err)

	ran := Decl{Name: "Ran", StartLine: 5, EndLine: 7, IsFunc: true}
	require.Equal(t, EvidenceExercised, cov.Evidence("p/run.go", ran))

	never := Decl{Name: "NeverRan", StartLine: 5, EndLine: 7, IsFunc: true}
	require.Equal(t, EvidenceUntested, cov.Evidence("p/skip.go", never))
}

// A profile covering a different part of the same file says nothing about this
// declaration. That is unmeasured, not untested: a profile read by line and
// taken from another state of the file must not be reported as a missing test.
func TestAProfileDescribingAnotherPartOfTheFileIsUnmeasured(t *testing.T) {
	t.Parallel()

	cov, err := ParseCoverage("mode: set\ngithub.com/x/p/run.go:40.1,42.2 1 1\n")
	require.NoError(t, err)

	d := Decl{Name: "Ran", StartLine: 5, EndLine: 7, IsFunc: true}
	require.Equal(t, EvidenceUnmeasured, cov.Evidence("p/run.go", d))
}

// A file the profile never mentions is outside its -coverpkg scope, so the
// profile is silent about it rather than damning. Reading that silence as
// failure is how a narrow profile makes correct code look untested.
func TestAFileOutsideTheProfileIsUnmeasuredNotUntested(t *testing.T) {
	t.Parallel()

	cov, err := ParseCoverage("mode: set\ngithub.com/x/p/other.go:1.1,2.2 1 1\n")
	require.NoError(t, err)

	d := Decl{Name: "Ran", StartLine: 5, EndLine: 7, IsFunc: true}
	require.Equal(t, EvidenceUnmeasured, cov.Evidence("p/run.go", d))
}

// Coverage counts statements, so a constant carrying a rule can never be
// reached by it. That is unmeasurable, not untested.
func TestADeclarationWithoutStatementsIsUnmeasured(t *testing.T) {
	t.Parallel()

	cov, err := ParseCoverage("mode: set\ngithub.com/x/p/caps.go:1.1,2.2 1 1\n")
	require.NoError(t, err)

	d := Decl{Name: "CapAdmit", StartLine: 9, EndLine: 9}
	require.Equal(t, EvidenceUnmeasured, cov.Evidence("p/caps.go", d))
}

// A run that measured nothing is not a run that found nothing: without a
// profile every claim is unknown, so the ratchet has no grounds to move.
func TestWithoutAProfileTheEvidenceIsUnknown(t *testing.T) {
	t.Parallel()

	var cov Coverage
	d := Decl{Name: "Ran", StartLine: 5, EndLine: 7, IsFunc: true}
	require.Equal(t, EvidenceUnknown, cov.Evidence("p/run.go", d))
}

func TestParseCoverageRejectsAMalformedProfile(t *testing.T) {
	t.Parallel()

	_, err := ParseCoverage("mode: set\nnot-a-block\n")
	require.Error(t, err)
}
