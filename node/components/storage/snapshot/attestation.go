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

package snapshot

import "fmt"

// spec:Lookup.Attestation
//
// Attestation is what an offer declares about the type-specific content check.
// TrustLevel answers whether the bytes are the ones the name binds; this
// answers whether anyone checked that they mean what the type says. Unlike
// TrustLevel it is not a ladder, so it is never compared with >=.
type Attestation int

const (
	// AttestationUndeclared is the state of an offer that is silent about the
	// content check, and is the zero value so that a manifest predating the
	// field declares nothing rather than a vouching.
	AttestationUndeclared Attestation = iota
	AttestationUnvouched
	AttestationVouched
)

func (a Attestation) String() string {
	switch a {
	case AttestationUndeclared:
		return "undeclared"
	case AttestationUnvouched:
		return "unvouched"
	case AttestationVouched:
		return "vouched"
	}
	return fmt.Sprintf("unknown(%d)", int(a))
}

// ParseAttestation reads the attestation a manifest entry declares. An absent
// declaration is undeclared; an unrecognised one is an error rather than a
// default, so a word this build does not know is never read as a vouching.
func ParseAttestation(s string) (Attestation, error) {
	switch s {
	case "", "undeclared":
		return AttestationUndeclared, nil
	case "unvouched":
		return AttestationUnvouched, nil
	case "vouched":
		return AttestationVouched, nil
	}
	return AttestationUndeclared, fmt.Errorf("unknown attestation: %q (expected vouched, unvouched, or undeclared)", s)
}

// spec:Lookup.isVouched
//
// IsVouched reports whether the offer declares a vouching. Only a declared one
// counts.
func (a Attestation) IsVouched() bool { return a == AttestationVouched }

// spec:Lookup.ContentOffer
//
// ContentOffer is what a supplier offers about one file. Integrity is the
// consumer's own finding - the bytes match the name's binding - while
// Attestation is the supplier's declaration.
type ContentOffer struct {
	Integrity   bool
	Attestation Attestation
}

// spec:Lookup.usable
// spec:Lookup.an_unvouched_offer_serves_a_consumer_that_did_not_ask
// spec:Lookup.requiring_a_vouching_refuses_an_unvouched_offer
// spec:Lookup.an_undeclared_attestation_is_refused_like_an_unvouched_one
// spec:Lookup.no_policy_accepts_broken_integrity
//
// Accepts reports whether this node may use an offer for the type. Requiring a
// vouching is the whole of the policy: what a consumer does when it does not
// require one is its own business.
func (d TypeDisposition) Accepts(o ContentOffer) bool {
	return o.Integrity && d.VouchingSatisfied(o.Attestation)
}

// VouchingSatisfied reports whether a declaration meets the type's
// requirement. Integrity is the consumer's own finding rather than anything the
// offer says, so a planner deciding whether to fetch at all asks only this.
func (d TypeDisposition) VouchingSatisfied(a Attestation) bool {
	return !d.RequireAttested || a.IsVouched()
}

// Attestation returns what the named entry declares, and false when no entry
// has that name.
func (inv *Inventory) Attestation(name string) (Attestation, bool) {
	inv.mu.RLock()
	defer inv.mu.RUnlock()
	e := inv.findByNameLocked(name)
	if e == nil {
		return AttestationUndeclared, false
	}
	return e.Attestation, true
}

// RecordAttestation stores what a validation pass declared about the named
// entry, and reports whether it changed.
func (inv *Inventory) RecordAttestation(name string, a Attestation) bool {
	inv.mu.Lock()
	e := inv.findByNameLocked(name)
	if e == nil || e.Attestation == a {
		inv.mu.Unlock()
		return false
	}
	e.Attestation = a
	inv.mu.Unlock()

	inv.notify(ChangeSet{Files: []string{name}})
	return true
}
