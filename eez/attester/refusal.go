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

package attester

import (
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"

	"github.com/erigontech/erigon/eez/prove/provepb"
)

// refusal is a request the attester does not attest, with the status code
// it answers with (proof-signer SPEC §14) and, when the refusal names one
// effect the composer can drop, its ProveFailure (§14.1).
type refusal struct {
	code   codes.Code
	err    error
	detail *provepb.ProveFailure
	// gate names the settlement gate that refused, empty outside them.
	gate string
}

func (r *refusal) Error() string { return fmt.Sprintf("%s: %v", r.code, r.err) }
func (r *refusal) Unwrap() error { return r.err }

func refuse(code codes.Code, format string, args ...any) error {
	return &refusal{code: code, err: fmt.Errorf(format, args...)}
}

// at names the gate that returned err, nil included.
func at(gate string, err error) error {
	if r := (*refusal)(nil); errors.As(err, &r) {
		r.gate = gate
	}
	return err
}

// gateOf returns the gate that refused with err, if one did.
func gateOf(err error) string {
	if r := (*refusal)(nil); errors.As(err, &r) {
		return r.gate
	}
	return ""
}

// codeOf returns the status code err answers with: INTERNAL for any error
// no gate classified, since only a failed invariant reaches there.
func codeOf(err error) codes.Code {
	if r := (*refusal)(nil); errors.As(err, &r) {
		return r.code
	}
	return codes.Internal
}
