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

// Package scenario enumerates the cases a rule in spec/lean leaves open, so a
// test framework configures itself from the spec rather than from whoever
// wrote the test. Every combination the rules admit appears here with the
// outcome the rules give it; a combination with no outcome is a spec fault,
// not a case to leave untested.
package scenario

import "fmt"

// Grant is how the admitting identity came to hold the role.
type Grant int

const (
	// NotGranted: the anchor never granted. An identity nobody granted is in
	// no denominator however much it advertises.
	NotGranted Grant = iota
	// RootHeld: the default binding - the role sits on the trust root id.
	RootHeld
	// Delegated: a UCAN delegation from the anchor.
	Delegated
)

// Window places the admission against the grant's NotBefore/Expires.
type Window int

const (
	BeforeWindow Window = iota
	InsideWindow
	// OneShotWindow is NotBefore == Expires: a key minted to admit once.
	OneShotWindow
	AfterWindow
)

// Format is whether the grant covers the packaging being admitted.
type Format int

const (
	GrantedFormat Format = iota
	OtherFormat
)

// Override is the key id the grant pins, against the id presented.
type Override int

const (
	// NoOverride is the identity default: any key the identity attests.
	NoOverride Override = iota
	MatchingKeyID
	MismatchedKeyID
)

// Provenance is why the coordinate's denominator is pinned where it is.
type Provenance int

const (
	Original Provenance = iota
	Replacement
)

// GrantStart places the grant's start against the coordinate's era window.
type GrantStart int

const (
	WithinEra GrantStart = iota
	// WithinGraceOnly starts after the era but inside the grace window, which
	// only a replacement has.
	WithinGraceOnly
	AfterGrace
)

// Revote is the population's explicit retraction - the only thing that undoes
// an admission.
type Revote int

const (
	NoRevote Revote = iota
	Revoted
)

// Exercise is whether the admission may be made at all.
type Exercise int

const (
	UnknownExercise Exercise = iota
	Admits
	RefusedNotGranted
	RefusedOutsideWindow
	RefusedFormat
	RefusedOverride
	RefusedRevoted
)

// Counts is whether the admitting identity enters this coordinate's
// denominator, which is a different question from whether it may admit.
type Counts int

const (
	UnknownCounts Counts = iota
	InDenominator
	NotGrantedForDenominator
	OutsideEra
	WrongFormatForDenominator
)

// Case is one configuration and the outcome the rules give it.
type Case struct {
	Grant      Grant
	Window     Window
	Format     Format
	Override   Override
	Provenance Provenance
	GrantStart GrantStart
	Revote     Revote

	Exercise Exercise
	Counts   Counts

	// NeedsSwarm marks a case whose outcome cannot be observed in one
	// process, because it turns on a second identity existing or on which
	// era a grant began. A single-publisher swarm (quorum 1 over the dev
	// root) covers the rest.
	NeedsSwarm bool
}

func (c Case) String() string {
	return fmt.Sprintf("grant=%d window=%d format=%d override=%d prov=%d start=%d revote=%d",
		c.Grant, c.Window, c.Format, c.Override, c.Provenance, c.GrantStart, c.Revote)
}

// AdmissionCases is how many combinations the admission rules admit: the
// product of the seven dimensions below.
const AdmissionCases = 3 * 4 * 2 * 3 * 2 * 3 * 2

// Admission enumerates every combination the admission rules admit.
func Admission() []Case {
	out := make([]Case, 0, AdmissionCases)
	for _, g := range []Grant{NotGranted, RootHeld, Delegated} {
		for _, w := range []Window{BeforeWindow, InsideWindow, OneShotWindow, AfterWindow} {
			for _, f := range []Format{GrantedFormat, OtherFormat} {
				for _, o := range []Override{NoOverride, MatchingKeyID, MismatchedKeyID} {
					for _, p := range []Provenance{Original, Replacement} {
						for _, s := range []GrantStart{WithinEra, WithinGraceOnly, AfterGrace} {
							for _, r := range []Revote{NoRevote, Revoted} {
								c := Case{
									Grant: g, Window: w, Format: f, Override: o,
									Provenance: p, GrantStart: s, Revote: r,
								}
								c.Exercise = exerciseOf(c)
								c.Counts = countsOf(c)
								c.NeedsSwarm = g == Delegated || s != WithinEra
								out = append(out, c)
							}
						}
					}
				}
			}
		}
	}
	return out
}

// exerciseOf applies the rules in the order they constrain: the role is
// granted or it is not (ungranted_issuer_never_counts), the grant stood or it
// did not (a_one_shot_grant_still_admits puts OneShot inside), the format is
// covered (wrong_format_does_not_count), the override narrows
// (an_override_never_widens), and a revote retracts
// (only_a_revote_retracts_an_admission).
func exerciseOf(c Case) Exercise {
	if c.Grant == NotGranted {
		return RefusedNotGranted
	}
	if c.Window == BeforeWindow || c.Window == AfterWindow {
		return RefusedOutsideWindow
	}
	if c.Format == OtherFormat {
		return RefusedFormat
	}
	if c.Override == MismatchedKeyID {
		return RefusedOverride
	}
	if c.Revote == Revoted {
		return RefusedRevoted
	}
	return Admits
}

// countsOf is era pinning, and deliberately does not consult Window or
// Revote: an admission does not lapse, so whether an identity belongs to a
// coordinate's denominator is settled by when its grant began, not by when
// anyone asks (a_later_grant_does_not_count, grace_admits_a_late_adopter).
func countsOf(c Case) Counts {
	if c.Grant == NotGranted {
		return NotGrantedForDenominator
	}
	if c.Format == OtherFormat {
		return WrongFormatForDenominator
	}
	switch c.GrantStart {
	case WithinEra:
		return InDenominator
	case WithinGraceOnly:
		if c.Provenance == Replacement {
			return InDenominator
		}
		return OutsideEra
	default:
		return OutsideEra
	}
}
