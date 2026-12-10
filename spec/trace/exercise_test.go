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

// A tag says code implements a rule. Coverage is what says the code ran: an
// implementation no test reaches is a claim nothing checks, which is the same
// hole as a tag naming a rule that does not exist.
func TestUnexercisedFindsTaggedCodeNoTestRuns(t *testing.T) {
	t.Parallel()

	profile := `mode: set
github.com/x/p/run.go:5.30,7.2 1 1
github.com/x/p/skip.go:5.30,7.2 1 0
`
	cov, err := ParseCoverage(profile)
	require.NoError(t, err)

	impls := map[string][]Impl{
		"p/run.go": {{
			Rule: Tag{File: "p/run.go", Line: 4, Module: "Quorum", Decl: "hasQuorum"},
			Decl: "Ran", Code: Decl{Name: "Ran", StartLine: 5, EndLine: 7, IsFunc: true},
		}},
		"p/skip.go": {{
			Rule: Tag{File: "p/skip.go", Line: 4, Module: "Quorum", Decl: "learn"},
			Decl: "NeverRan", Code: Decl{Name: "NeverRan", StartLine: 5, EndLine: 7, IsFunc: true},
		}},
	}

	unexercised, unmeasured := Exercise(impls, cov)
	require.Empty(t, unmeasured)
	require.Len(t, unexercised, 1)
	require.Contains(t, unexercised[0], "Quorum.learn")
	require.Contains(t, unexercised[0], "NeverRan")
}

// A profile covering a different part of the same file says nothing about this
// declaration. That is unmeasured, not untested: a profile read by line and
// taken from another state of the file must not be reported as a missing test.
func TestAProfileDescribingAnotherPartOfTheFileIsUnmeasured(t *testing.T) {
	t.Parallel()

	cov, err := ParseCoverage(`mode: set
github.com/x/p/run.go:40.1,42.2 1 1
`)
	require.NoError(t, err)

	impls := map[string][]Impl{"p/run.go": {{
		Rule: Tag{File: "p/run.go", Module: "Quorum", Decl: "hasQuorum"},
		Decl: "Ran", Code: Decl{Name: "Ran", StartLine: 5, EndLine: 7, IsFunc: true},
	}}}
	unexercised, unmeasured := Exercise(impls, cov)
	require.Empty(t, unexercised)
	require.Len(t, unmeasured, 1)
	require.Contains(t, unmeasured[0], "does not describe")
}

// A rule whose implementation could not be located cannot be reported as
// unexercised on coverage grounds - the resolver already reports it, and
// saying it twice in different words would read as two defects.
func TestUnexercisedIgnoresUnresolvedTags(t *testing.T) {
	t.Parallel()

	cov, err := ParseCoverage("mode: set\n")
	require.NoError(t, err)
	impls := map[string][]Impl{"p/run.go": {{
		Rule: Tag{File: "p/run.go", Module: "Quorum", Decl: "hasQuorum"},
	}}}
	unexercised, unmeasured := Exercise(impls, cov)
	require.Empty(t, unexercised)
	require.Empty(t, unmeasured)
}

// A file the profile never mentions is outside its -coverpkg scope, so the
// profile is silent about it rather than damning. Reading that silence as
// failure is how a narrow profile makes correct code look untested - which it
// did, against node/components/storage, on this check's first real run.
func TestAFileOutsideTheProfileIsUnmeasuredNotUnexercised(t *testing.T) {
	t.Parallel()

	cov, err := ParseCoverage("mode: set\ngithub.com/x/p/other.go:1.1,2.2 1 1\n")
	require.NoError(t, err)
	impls := map[string][]Impl{"p/run.go": {{
		Rule: Tag{File: "p/run.go", Module: "Quorum", Decl: "hasQuorum"},
		Decl: "Ran", Code: Decl{Name: "Ran", StartLine: 5, EndLine: 7, IsFunc: true},
	}}}
	unexercised, unmeasured := Exercise(impls, cov)
	require.Empty(t, unexercised)
	require.Len(t, unmeasured, 1)
	require.Contains(t, unmeasured[0], "does not cover")
}

// Coverage counts statements, so a constant carrying a rule can never be
// reached by it. That is unmeasurable, not untested.
func TestADeclarationWithoutStatementsIsUnmeasured(t *testing.T) {
	t.Parallel()

	cov, err := ParseCoverage("mode: set\ngithub.com/x/p/caps.go:1.1,2.2 1 1\n")
	require.NoError(t, err)
	impls := map[string][]Impl{"p/caps.go": {{
		Rule: Tag{File: "p/caps.go", Module: "Admission", Decl: "Grant"},
		Decl: "CapAdmit", Code: Decl{Name: "CapAdmit", StartLine: 9, EndLine: 9},
	}}}
	unexercised, unmeasured := Exercise(impls, cov)
	require.Empty(t, unexercised)
	require.Len(t, unmeasured, 1)
	require.Contains(t, unmeasured[0], "no statements to count")
}

func TestParseCoverageRejectsAMalformedProfile(t *testing.T) {
	t.Parallel()

	_, err := ParseCoverage("mode: set\nnot-a-block\n")
	require.Error(t, err)
}
