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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func indexOf(haystack, needle string) int { return strings.Index(haystack, needle) }

// A rule ID is a Lean name, which Go cannot spell. The identifier is derived
// from it so that the same rule always names the same constant.
func TestARuleIdentIsGoLegalAndDerivedFromTheRule(t *testing.T) {
	t.Parallel()

	require.Equal(t, "Coordinates_stepOf", RuleIdent("Coordinates.stepOf"))
	require.Equal(t, "Coordinates_a_mid_step_end_straddles_its_step",
		RuleIdent("Coordinates.a_mid_step_end_straddles_its_step"))
	require.Equal(t, "Ownership_owner_unique", RuleIdent("Ownership.owner_unique"))

	// Case carries meaning in Lean: a capitalised declaration is a type, a
	// lowercase one a definition, and the two can differ only by that.
	require.NotEqual(t, RuleIdent("Availability.Outcome"), RuleIdent("Availability.outcome"))
}

// Typing the rule is the point of the file, so two rules collapsing onto one
// constant would silently merge them.
func TestANameWithNoGoSpellingIsRefused(t *testing.T) {
	t.Parallel()

	_, err := MarshalRules([]string{"Demo.a_rule'"})
	require.ErrorContains(t, err, "no Go spelling")

	_, err = MarshalRules([]string{"demo.lowercase_module"})
	require.ErrorContains(t, err, "no Go spelling")
}

// The constants are what makes a rule referable from code: a log line, an
// error or an assertion can name the rule it is about, and a rule the spec no
// longer declares stops compiling at every use.
func TestTheRulesFileDeclaresATypeAndEveryRule(t *testing.T) {
	t.Parallel()

	body, err := MarshalRules([]string{"Demo.second_rule", "Demo.first_rule"})
	require.NoError(t, err)

	rendered := string(body)
	require.Contains(t, rendered, "type Rule string")
	require.Regexp(t, `Demo_first_rule\s+Rule = "Demo.first_rule"`, rendered)
	require.Regexp(t, `Demo_second_rule\s+Rule = "Demo.second_rule"`, rendered)
	require.Less(t, indexOf(rendered, "Demo_first_rule"), indexOf(rendered, "Demo_second_rule"),
		"the file is generated, so its order must not depend on the input's")
}

// The repository's own rules, as the check that the checked-in file is current.
func TestTheCheckedInRulesFileIsCurrent(t *testing.T) {
	root := repoRoot(t)

	rep, err := Audit(root, nil)
	require.NoError(t, err)
	body, err := MarshalRules(rep.Declared)
	require.NoError(t, err)

	checkedIn, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(RulesPath)))
	require.NoErrorf(t, err, "%s is missing; regenerate with: go run ./spec/trace/cmd/spectrace -godoc", RulesPath)
	require.Equal(t, string(body), string(checkedIn),
		"%s is stale; regenerate with: go run ./spec/trace/cmd/spectrace -godoc", RulesPath)
}
