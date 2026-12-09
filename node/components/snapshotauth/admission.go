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

package snapshotauth

import (
	"errors"
	"fmt"
	"strings"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// An admission grant is addressed to an identity, and which of that identity's
// keys may exercise it is an override: absent, the identity's own default
// applies - whatever keys its log attests at the time; present, only the named
// key id qualifies.
//
// The override names a key **id**, not key material. The material behind an id
// is rolled by a DID document update, so a grant naming the id survives the
// roll without being re-issued; what the override excludes is a key of the same
// identity presenting under some other id. Whether a roll must pre-declare its
// successor is the identity log's rule - it already requires that of its own
// authorities - and not this layer's.
//
// The override cannot ride in the audience. UCAN principal alignment "MUST NOT
// take into account DID fragments", so an `aud` fragment is inert: a conformant
// verifier honours a grant addressed to did#k1 when did#k2 of the same identity
// presents it. It rides instead where the envelope already carries constraints
// on how a grant is used - the delegation's policy over the invocation's
// arguments.
const (
	admitKeyArg      = "key"
	admitKeySelector = "." + admitKeyArg
)

// errPolicyUnmet separates a policy that was read and not satisfied from one
// that could not be read at all. Only the first may be weighed against an
// alternative; the second refuses outright.
var errPolicyUnmet = errors.New("policy not satisfied")

// AdmitArgs are the arguments an exercise of an admission grant presents.
//
// spec:Admission.KeyRef
func AdmitArgs(keyID string) map[string]any {
	return map[string]any{admitKeyArg: keyID}
}

// AdmitKeyPolicy returns the policy pinning an admission grant to one key of
// its audience. A grant minted without it is the identity default.
//
// spec:Admission.exercises
func AdmitKeyPolicy(keyID string) ([]any, error) {
	if !scid.ValidKeyID(keyID) {
		return nil, fmt.Errorf("admit key policy: %q is not a key id", keyID)
	}
	return []any{[]any{"==", admitKeySelector, keyID}}, nil
}

// AdmitPermitsKey reports whether a grant carrying this policy may be
// exercised under keyID. No policy is the identity default, so any key the
// identity attests qualifies and the caller's own signature check is what
// bounds it.
//
// Resolving keyID to the material that signed is the DID document's job, and
// the caller's: this answers only whether the grant names that id.
//
// spec:Admission.exercises
func AdmitPermitsKey(policy []any, keyID string) bool {
	return EvaluatePolicy(policy, AdmitArgs(keyID)) == nil
}

// EvaluatePolicy reports whether args satisfy every predicate in policy.
//
// Only equality against a named argument is understood. A policy only ever
// narrows a grant, so one this cannot read must refuse rather than read as the
// grant without it - which is why an unrecognised operator is an error and not
// a false.
func EvaluatePolicy(policy []any, args map[string]any) error {
	for _, predicate := range policy {
		if err := evaluatePredicate(predicate, args); err != nil {
			return err
		}
	}
	return nil
}

func evaluatePredicate(predicate any, args map[string]any) error {
	parts, ok := predicate.([]any)
	if !ok || len(parts) == 0 {
		return fmt.Errorf("policy: %v is not a predicate", predicate)
	}
	operator, ok := parts[0].(string)
	if !ok {
		return fmt.Errorf("policy: operator %v is not a string", parts[0])
	}
	if operator != "==" {
		return fmt.Errorf("policy: operator %q is not understood", operator)
	}
	if len(parts) != 3 {
		return fmt.Errorf("policy: %q takes two operands, got %d", operator, len(parts)-1)
	}
	selector, ok := parts[1].(string)
	if !ok || !strings.HasPrefix(selector, ".") || selector == "." {
		return fmt.Errorf("policy: %v does not select an argument", parts[1])
	}
	want, ok := parts[2].(string)
	if !ok {
		return fmt.Errorf("policy: operand %v is not a string", parts[2])
	}
	got, ok := args[strings.TrimPrefix(selector, ".")].(string)
	if !ok {
		return fmt.Errorf("%w: %s is absent", errPolicyUnmet, selector)
	}
	if got != want {
		return fmt.Errorf("%w: %s is %q, not %q", errPolicyUnmet, selector, got, want)
	}
	return nil
}
