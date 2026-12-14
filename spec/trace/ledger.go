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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// What coverage was able to say about a claim's code.
const (
	EvidenceUnknown    = ""
	EvidenceExercised  = "exercised"
	EvidenceUntested   = "untested"
	EvidenceUnmeasured = "unmeasured"
)

// Claim is one recorded translation of the spec into code: the declaration the
// traceability table names, the rules it says that declaration carries, the
// hash of its code and what a test run could say about it.
//
// The hash is the part that expires. Code can be rewritten under a claim
// without anyone re-reading the rule, and from then on the row is folklore -
// so a changed hash voids the evidence recorded with it until someone affirms
// the translation again.
type Claim struct {
	File     string   `json:"file"`
	Decl     string   `json:"decl"`
	Rules    []string `json:"rules"`
	Hash     string   `json:"hash"`
	Evidence string   `json:"evidence"`
	// Tags are the `// spec:` comments found on the declaration. They are
	// advisory - a note to the next reader - so a difference here is reported
	// apart from the structural findings and does not fail a build.
	Tags []string `json:"tags,omitempty"`
}

func (c Claim) key() string { return c.File + "\x00" + c.Decl }

// Resolve reads the declarations the table asserts and records what is true of
// them now: their code hash, the tags beside them, and the coverage evidence.
// A row naming code that does not exist is a finding, not a silent omission.
func Resolve(root string, assertions []Assertion, cov Coverage) ([]Claim, []string, error) {
	byFile := map[string][]Assertion{}
	for _, a := range assertions {
		byFile[a.File] = append(byFile[a.File], a)
	}

	claims := map[string]*Claim{}
	var findings []string
	for file, forFile := range byFile {
		body, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(file)))
		if err != nil {
			findings = append(findings, fmt.Sprintf("TRACEABILITY.md:%d: %s cannot be read: %v",
				forFile[0].Line, file, err))
			continue
		}
		decls, err := Declarations(file, string(body))
		if err != nil {
			return nil, nil, err
		}
		tags, err := Implementations(file, string(body))
		if err != nil {
			return nil, nil, err
		}
		for _, a := range forFile {
			decl, ok := decls[a.Decl]
			if !ok {
				findings = append(findings, fmt.Sprintf("TRACEABILITY.md:%d: %s declares no %s",
					a.Line, file, a.Decl))
				continue
			}
			claim, seen := claims[a.File+"\x00"+a.Decl]
			if !seen {
				claim = &Claim{
					File:     file,
					Decl:     a.Decl,
					Hash:     decl.Hash,
					Evidence: cov.Evidence(file, decl),
					Tags:     tagsOn(tags, a.Decl),
				}
				claims[claim.key()] = claim
			}
			claim.Rules = append(claim.Rules, a.Rules...)
		}
	}

	out := make([]Claim, 0, len(claims))
	for _, claim := range claims {
		claim.Rules = unique(claim.Rules)
		out = append(out, *claim)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].File != out[j].File {
			return out[i].File < out[j].File
		}
		return out[i].Decl < out[j].Decl
	})
	sort.Strings(findings)
	return out, findings, nil
}

func tagsOn(impls []Impl, decl string) []string {
	var out []string
	for i := range impls {
		impl := &impls[i]
		if impl.Decl == decl {
			out = append(out, impl.Rule.Module+"."+impl.Rule.Decl)
		}
	}
	return unique(out)
}

func unique(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	sort.Strings(in)
	out := in[:1]
	for _, s := range in[1:] {
		if s != out[len(out)-1] {
			out = append(out, s)
		}
	}
	return out
}

// CanRecord reports whether the ledger may be rewritten from the tree.
//
// Recording says the translations still hold, and the evidence beside each hash
// is most of what that means; writing the ledger with nothing measured replaces
// every recorded verdict with silence, which afterwards cannot be told from a
// claim no test has ever reached.
//
// It is also the only step that can move the ratchet backwards, since the
// ledger is what a retraction would be measured against. So a tree that drops a
// rule the ledger holds is refused here rather than recorded as the new truth.
func CanRecord(cov Coverage, recorded, current []Claim) error {
	if len(cov) == 0 {
		return errors.New("nothing was measured, so there is nothing to affirm: pass -cover with a profile, or -retest to run the tests")
	}
	return RetractionError(Retractions(recorded, current))
}

func MarshalLedger(claims []Claim) ([]byte, error) {
	body, err := json.MarshalIndent(claims, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(body, '\n'), nil
}

func ParseLedger(body []byte) ([]Claim, error) {
	var claims []Claim
	if err := json.Unmarshal(body, &claims); err != nil {
		return nil, fmt.Errorf("ledger: %w", err)
	}
	return claims, nil
}

// TableClaims reads the traceability table as the structure it is - the
// mapping lives there - and records what is true of the code it names.
func TableClaims(root string, cov Coverage) ([]Claim, []string, error) {
	known, err := leanDeclarations(root, ParseDecls)
	if err != nil {
		return nil, nil, err
	}
	table, err := os.ReadFile(filepath.Join(root, "spec", "lean", "TRACEABILITY.md"))
	if err != nil {
		return nil, nil, err
	}
	return Resolve(root, Assertions(string(table), known), cov)
}

// Drift compares the recorded claims with the tree as it stands now.
//
// findings are the reasons the recorded translation can no longer be trusted
// without someone reading the rule against the code again. advisory are the
// `// spec:` comments having moved or gone: the comment is a courtesy to the
// next reader, so its loss is worth reporting and not worth failing over.
func Drift(recorded, current []Claim) (findings, advisory []string) {
	index := func(claims []Claim) map[string]Claim {
		out := make(map[string]Claim, len(claims))
		for _, c := range claims {
			out[c.key()] = c
		}
		return out
	}
	was, now := index(recorded), index(current)

	for key, c := range now {
		old, ok := was[key]
		where := fmt.Sprintf("%s: %s", c.File, c.Decl)
		switch {
		case !ok:
			findings = append(findings, fmt.Sprintf("%s carries %s and is not recorded in the ledger",
				where, strings.Join(c.Rules, ", ")))
			continue
		case old.Hash != c.Hash:
			findings = append(findings, fmt.Sprintf(
				"%s changed since the claim was recorded (%s -> %s); the %s evidence for %s no longer applies%s",
				where, old.Hash, c.Hash, evidenceWord(old.Evidence), strings.Join(c.Rules, ", "),
				nowReads(c.Evidence)))
		case !sameSet(old.Rules, c.Rules):
			findings = append(findings, fmt.Sprintf("%s now carries %s where the ledger records %s",
				where, strings.Join(c.Rules, ", "), strings.Join(old.Rules, ", ")))
		case c.Evidence == EvidenceUntested:
			findings = append(findings, fmt.Sprintf(
				"%s carries %s and no test runs it; if the profile predates the code, re-run with -retest",
				where, strings.Join(c.Rules, ", ")))
		}
		if !sameSet(old.Tags, c.Tags) {
			advisory = append(advisory, fmt.Sprintf("%s: the spec comments read %s where the ledger records %s",
				where, listOrNone(c.Tags), listOrNone(old.Tags)))
		}
	}
	claimedNow := rulesClaimed(current)
	for key, c := range was {
		if _, ok := now[key]; ok {
			continue
		}
		// Which declaration carries a rule may change; whether any carries it
		// may not. A departure that leaves every rule claimed elsewhere is the
		// implementation moving, so it is read, not failed over.
		if orphaned := unclaimed(c.Rules, claimedNow); len(orphaned) > 0 {
			findings = append(findings, fmt.Sprintf("%s: the ledger records %s as carrying %s, which nothing claims now",
				c.File, c.Decl, strings.Join(orphaned, ", ")))
			continue
		}
		advisory = append(advisory, fmt.Sprintf("%s: %s no longer carries %s, which is claimed elsewhere",
			c.File, c.Decl, strings.Join(c.Rules, ", ")))
	}
	sort.Strings(findings)
	sort.Strings(advisory)
	return findings, advisory
}

func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func listOrNone(in []string) string {
	if len(in) == 0 {
		return "nothing"
	}
	return strings.Join(in, ", ")
}

// nowReads says what a fresh measurement found, so the reader knows whether
// affirming the claim is all that is left or a test has to be written first.
func nowReads(evidence string) string {
	if evidence == EvidenceUnknown {
		return ""
	}
	return ", now " + evidence
}

func evidenceWord(evidence string) string {
	if evidence == EvidenceUnknown {
		return "recorded"
	}
	return evidence
}
