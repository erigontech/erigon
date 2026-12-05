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

package scid

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
)

// ErrSuiteNotAccepted marks a key or envelope whose suite this binary knows
// and this chain has not adopted.
var ErrSuiteNotAccepted = errors.New("not a signature suite this chain accepts")

// accepted is the chain's policy, not the binary's: nil means every suite the
// binary registered. It is read on every verification and written once at
// startup, so it is swapped whole rather than locked.
var accepted atomic.Pointer[map[*Suite]struct{}]

// AcceptOnly narrows verification to these suites.
//
// The registry says which suites this binary can verify at all. A chain says
// which of them it has adopted, and that is a different question: without it,
// introducing a suite would need no agreement from anyone, and a chain that
// moved to post-quantum keys would still accept a classical identity — which
// is the whole of what the move was for.
//
// Called once at startup, before anything is verified. No argument restores
// the binary's full set.
func AcceptOnly(suites ...*Suite) {
	if len(suites) == 0 {
		accepted.Store(nil)
		return
	}
	set := make(map[*Suite]struct{}, len(suites))
	for _, s := range suites {
		if s != nil {
			set[s] = struct{}{}
		}
	}
	accepted.Store(&set)
}

// Accepted reports whether this chain admits the suite.
func (s *Suite) Accepted() bool {
	set := accepted.Load()
	if set == nil {
		return true
	}
	_, ok := (*set)[s]
	return ok
}

func (s *Suite) acceptedOrError() (*Suite, error) {
	if !s.Accepted() {
		return nil, fmt.Errorf("scid: %s is %w (it accepts %s)", s.name, ErrSuiteNotAccepted, acceptedNames())
	}
	return s, nil
}

func acceptedNames() string {
	set := accepted.Load()
	if set == nil {
		return "every suite this binary knows"
	}
	names := make([]string, 0, len(*set))
	for s := range *set {
		names = append(names, s.name)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

// SuiteByName finds a suite by the name a configuration spells it with.
func SuiteByName(name string) (*Suite, error) {
	want := strings.TrimSpace(name)
	for _, s := range suitesByKeySize {
		if s.name == want {
			return s, nil
		}
	}
	return nil, fmt.Errorf("scid: no signature suite is called %q", name)
}

// RegisteredSuites is every suite this binary can verify, whatever the chain
// has adopted.
func RegisteredSuites() []*Suite {
	out := make([]*Suite, 0, len(suitesByKeySize))
	for _, s := range suitesByKeySize {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

// SuitesByName resolves the names a configuration spells into suites.
func SuitesByName(names []string) ([]*Suite, error) {
	out := make([]*Suite, 0, len(names))
	for _, name := range names {
		s, err := SuiteByName(name)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out, nil
}
