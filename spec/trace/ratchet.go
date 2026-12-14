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
	"fmt"
	"sort"
)

// rulesClaimed is the set of rules some declaration in claims carries. The unit
// is the rule, not the declaration: which code carries a rule is allowed to
// change, whether any code carries it is not.
func rulesClaimed(claims []Claim) map[string]struct{} {
	out := map[string]struct{}{}
	for _, c := range claims {
		for _, rule := range c.Rules {
			out[rule] = struct{}{}
		}
	}
	return out
}

// Retractions names the rules the ledger records as claimed that nothing in the
// tree claims now.
//
// This is the asymmetry the table is for. A rule no code has ever claimed is a
// TODO and costs nothing to carry, so the spec is free to run ahead. A rule that
// had an implementation and no longer does is the opposite: someone read the
// rule against code once, and that reading is now gone with nothing recording
// its absence.
func Retractions(recorded, current []Claim) []string {
	was, now := rulesClaimed(recorded), rulesClaimed(current)
	var out []string
	for rule := range was {
		if _, ok := now[rule]; !ok {
			out = append(out, rule)
		}
	}
	sort.Strings(out)
	return out
}

// RetractionError reads the retracted rules back as the finding they are.
func RetractionError(retracted []string) error {
	if len(retracted) == 0 {
		return nil
	}
	return fmt.Errorf("the tree retracts %d rule(s) the ledger holds: %v. "+
		"Restore the claim, or retract it deliberately by removing the rule from the spec",
		len(retracted), retracted)
}

// unclaimed are the rules of one departed claim that no surviving claim holds.
func unclaimed(rules []string, claimed map[string]struct{}) []string {
	var out []string
	for _, rule := range rules {
		if _, ok := claimed[rule]; !ok {
			out = append(out, rule)
		}
	}
	return out
}

// Outstanding are the rules claimed by neither structure: no row in the
// traceability table, and no `// spec:` comment. This is the backlog, and the
// one number that is allowed to stay large.
func Outstanding(rep Report, claims []Claim) []string {
	claimed := rulesClaimed(claims)
	out := make([]string, 0, len(rep.Untagged))
	for _, id := range rep.Untagged {
		if _, ok := claimed[id]; !ok {
			out = append(out, id)
		}
	}
	return out
}
