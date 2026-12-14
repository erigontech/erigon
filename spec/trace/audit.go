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
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
)

// Report is what one audit of the tree found. Each field is a way the claim
// "this rule is implemented and checked" can fail, kept separate because the
// remedies differ: a dangling tag is a rename, an unresolved tag is a
// misplaced comment, an unexercised implementation is a missing test, and an
// untagged rule is work not started.
type Report struct {
	Rules  []string
	Tagged map[string][]Impl
	// Implementations is every tag resolved, keyed by file, including the ones
	// reported as broken below: the exercise and drift checks work from it.
	Implementations map[string][]Impl
	Dangling        []string
	Unresolved      []string
	Unexercised     []string
	Unmeasured      []string
	Untagged        []string
	// Declared is every name the spec makes, rules and the vocabulary they are
	// written in. A row may cite either, so this is the set a reference can
	// name, while Rules is the narrower set an implementation is owed for.
	Declared []string
}

// Violations are the findings that should fail a build. An untagged rule is
// not one: it is a TODO, and a spec is allowed to run ahead of its code.
func (r Report) Violations() []string {
	out := make([]string, 0, len(r.Dangling)+len(r.Unresolved)+len(r.Unexercised))
	out = append(out, r.Dangling...)
	out = append(out, r.Unresolved...)
	out = append(out, r.Unexercised...)
	return out
}

var skipDirs = map[string]struct{}{
	".git": {}, "build": {}, ".lake": {}, "node_modules": {}, "tests": {}, "testdata": {},
}

// Audit walks the tree, resolves every tag to a declaration, and reports the
// ways traceability can be broken. cov may be nil, in which case the
// exercise check is skipped rather than reported as universally failing - a
// missing profile is the caller's omission, not the code's.
func Audit(root string, cov Coverage) (Report, error) {
	decls, err := leanDeclarations(root, ParseDecls)
	if err != nil {
		return Report{}, err
	}
	theorems, err := leanDeclarations(root, ParseTheorems)
	if err != nil {
		return Report{}, err
	}

	rep := Report{Tagged: map[string][]Impl{}}
	for module, named := range decls {
		for decl := range named {
			rep.Declared = append(rep.Declared, module+"."+decl)
		}
	}
	sort.Strings(rep.Declared)
	for module, named := range theorems {
		for decl := range named {
			rep.Rules = append(rep.Rules, module+"."+decl)
		}
	}
	sort.Strings(rep.Rules)

	impls := map[string][]Impl{}
	err = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if _, skip := skipDirs[d.Name()]; skip {
				return filepath.SkipDir
			}
			return nil
		}
		// A tag belongs on production code; in a test file the text is
		// fixture material, and reading it as a claim makes a test's own
		// strings into findings.
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		body, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		if !strings.Contains(string(body), "spec:") {
			return nil
		}
		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return relErr
		}
		rel = filepath.ToSlash(rel)
		found, implErr := Implementations(rel, string(body))
		if implErr != nil {
			return implErr
		}
		if len(found) > 0 {
			impls[rel] = found
		}
		return nil
	})
	if err != nil {
		return Report{}, err
	}

	for _, forFile := range impls {
		for i := range forFile {
			impl := forFile[i]
			id := impl.Rule.Module + "." + impl.Rule.Decl
			if known, ok := decls[impl.Rule.Module]; !ok {
				rep.Dangling = append(rep.Dangling, fmt.Sprintf("%s:%d: no Lean module %q",
					impl.Rule.File, impl.Rule.Line, impl.Rule.Module))
				continue
			} else if _, ok := known[impl.Rule.Decl]; !ok {
				rep.Dangling = append(rep.Dangling, fmt.Sprintf("%s:%d: %s declares no %q",
					impl.Rule.File, impl.Rule.Line, impl.Rule.Module, impl.Rule.Decl))
				continue
			}
			if impl.Decl == "" {
				rep.Unresolved = append(rep.Unresolved, fmt.Sprintf("%s:%d: %s marks no declaration",
					impl.Rule.File, impl.Rule.Line, id))
				continue
			}
			rep.Tagged[id] = append(rep.Tagged[id], impl)
		}
	}
	sort.Strings(rep.Dangling)
	sort.Strings(rep.Unresolved)

	rep.Implementations = impls
	if cov != nil {
		rep.Unexercised, rep.Unmeasured = Exercise(impls, cov)
	}

	for _, id := range rep.Rules {
		if _, ok := rep.Tagged[id]; !ok {
			rep.Untagged = append(rep.Untagged, id)
		}
	}
	return rep, nil
}

// LeanModuleDirs maps each module name to the library directory that declares
// it, relative to the repository root, so a rule ID can be rendered as the
// file it is spelled in.
func LeanModuleDirs(root string) (map[string]string, error) {
	leanDir := filepath.Join(root, "spec", "lean")
	libs, err := os.ReadDir(leanDir)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, lib := range libs {
		if !lib.IsDir() {
			continue
		}
		modules, err := os.ReadDir(filepath.Join(leanDir, lib.Name()))
		if err != nil {
			return nil, err
		}
		for _, m := range modules {
			if m.IsDir() || !strings.HasSuffix(m.Name(), ".lean") {
				continue
			}
			module := strings.TrimSuffix(m.Name(), ".lean")
			if other, dup := out[module]; dup {
				return nil, fmt.Errorf("spec/lean: %s and %s both declare module %q",
					other, path.Join("spec", "lean", lib.Name()), module)
			}
			out[module] = path.Join("spec", "lean", lib.Name())
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: no Lean modules", leanDir)
	}
	return out, nil
}

// leanDeclarations reads every module of every library through one of the Lean
// parsers, so the same walk serves both the rules a report is about and the
// wider set of names a tag may legitimately resolve to.
func leanDeclarations(root string, parse func(string) map[string]struct{}) (map[string]map[string]struct{}, error) {
	dirs, err := LeanModuleDirs(root)
	if err != nil {
		return nil, err
	}
	out := make(map[string]map[string]struct{}, len(dirs))
	for module, dir := range dirs {
		body, readErr := os.ReadFile(filepath.Join(root, filepath.FromSlash(dir), module+".lean"))
		if readErr != nil {
			return nil, readErr
		}
		out[module] = parse(string(body))
	}
	return out, nil
}

// TodoList renders the rules no code claims yet, as a document rather than a
// build failure: a proven rule with no implementation is work queued, and the
// list is worth keeping where it can be read rather than only printed.
//
// Outstanding means claimed by neither structure: a row in the traceability
// table, which is the claim, or a `// spec:` comment, which is the note beside
// the code. Counting the comments alone listed rules that were already done.
func TodoList(rep Report, claims []Claim) string {
	outstanding := Outstanding(rep, claims)

	var b strings.Builder
	b.WriteString("# Rules no code claims yet\n\n")
	b.WriteString("Generated by `spec/trace/cmd/spectrace -todo`. Do not edit by hand.\n\n")
	b.WriteString(fmt.Sprintf("%d of %d rules are claimed by a table row or a `// spec:` tag; the %d below are not.\n\n",
		len(rep.Rules)-len(outstanding), len(rep.Rules), len(outstanding)))
	b.WriteString("This is a backlog, not a failure: full coverage is expected to take" +
		" about a year. The check is a forward ratchet rather than a gate - nothing" +
		" here has to be claimed on any schedule, and what it refuses is a rule" +
		" losing its last claim. A rule holds as intended behaviour whether or not" +
		" code satisfies it, so an entry below can be given to another track as its" +
		" requirement.\n\n")
	byModule := map[string][]string{}
	for _, id := range outstanding {
		parts := strings.SplitN(id, ".", 2)
		byModule[parts[0]] = append(byModule[parts[0]], parts[1])
	}
	modules := make([]string, 0, len(byModule))
	for m := range byModule {
		modules = append(modules, m)
	}
	sort.Strings(modules)
	for _, m := range modules {
		b.WriteString(fmt.Sprintf("## %s\n\n", m))
		for _, decl := range byModule[m] {
			b.WriteString(fmt.Sprintf("- [ ] `%s.%s`\n", m, decl))
		}
		b.WriteString("\n")
	}
	return b.String()
}
