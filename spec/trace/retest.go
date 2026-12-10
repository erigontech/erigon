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
	"context"
	"fmt"
	"os"
	"os/exec"
	"path"
	"sort"
	"strings"

	"github.com/erigontech/erigon/common/dir"
)

// Runner runs one package's tests and returns its coverage profile, the
// output, and whether the run failed.
type Runner func(pkg string) (profile, output string, err error)

// Retest runs the tests of the packages holding these claims and reports what
// the fresh run says. A changed implementation raises one question - does a
// test still run this code, and does it pass - and that question is cheaper to
// answer than to ask.
//
// A failing run is a finding, and its profile is still read: the claims the
// run did reach are measured, rather than thrown away with the failure.
func Retest(claims []Claim, run Runner) (Coverage, []string, error) {
	seen := map[string]struct{}{}
	var pkgs []string
	for _, c := range claims {
		pkg := "./" + path.Dir(c.File)
		if _, dup := seen[pkg]; dup {
			continue
		}
		seen[pkg] = struct{}{}
		pkgs = append(pkgs, pkg)
	}
	sort.Strings(pkgs)

	merged := Coverage{}
	var findings []string
	for _, pkg := range pkgs {
		profile, output, err := run(pkg)
		if err != nil {
			findings = append(findings, fmt.Sprintf("%s: tests fail: %s", pkg, lastLines(output, 3)))
		}
		if profile == "" {
			continue
		}
		cov, parseErr := ParseCoverage(profile)
		if parseErr != nil {
			return nil, nil, fmt.Errorf("%s: %w", pkg, parseErr)
		}
		for file, blocks := range cov {
			merged[file] = append(merged[file], blocks...)
		}
	}
	return merged, findings, nil
}

// GoTest runs a package's own tests with coverage scoped to that package. A
// claim exercised only from somewhere else reads as untested here, which is
// the honest answer to the question asked: nothing in its own package runs it.
func GoTest(ctx context.Context, root string) Runner {
	return func(pkg string) (string, string, error) {
		profile, err := os.CreateTemp("", "spectrace-*.out")
		if err != nil {
			return "", "", err
		}
		defer func() { _ = dir.RemoveFile(profile.Name()) }()
		if err := profile.Close(); err != nil {
			return "", "", err
		}

		cmd := exec.CommandContext(ctx, "go", "test", "-count=1",
			"-coverpkg="+pkg, "-coverprofile="+profile.Name(), pkg)
		cmd.Dir = root
		output, runErr := cmd.CombinedOutput()
		body, readErr := os.ReadFile(profile.Name())
		if readErr != nil {
			body = nil
		}
		return string(body), string(output), runErr
	}
}

func lastLines(output string, n int) string {
	var kept []string
	for line := range strings.SplitSeq(output, "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			kept = append(kept, trimmed)
		}
	}
	if len(kept) > n {
		kept = kept[len(kept)-n:]
	}
	return strings.Join(kept, "; ")
}
