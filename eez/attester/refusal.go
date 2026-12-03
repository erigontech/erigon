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
	// expected marks an answer of normal operation, neither logged as a
	// warning nor counted.
	expected bool
	// malformed marks a request no composer sends, whatever the window.
	malformed bool
}

func (r *refusal) Error() string { return fmt.Sprintf("%s: %v", r.code, r.err) }
func (r *refusal) Unwrap() error { return r.err }

func refuse(code codes.Code, format string, args ...any) error {
	return &refusal{code: code, err: fmt.Errorf(format, args...)}
}

// expect is refuse for an answer of normal operation.
func expect(code codes.Code, format string, args ...any) error {
	return &refusal{code: code, err: fmt.Errorf(format, args...), expected: true}
}

// unsupported refuses a session control a baseline prover lacks, which
// composers fall back from.
func unsupported(what string) error { return expect(codes.Unimplemented, "%s", what) }

// malformed refuses a request no composer sends, with INVALID_ARGUMENT.
func malformed(format string, args ...any) error {
	return &refusal{code: codes.InvalidArgument, err: fmt.Errorf(format, args...), malformed: true}
}

// refusalOf returns the refusal err is: INTERNAL for any error no gate
// classified, since only a failed invariant reaches there.
func refusalOf(err error) *refusal {
	if r, ok := errors.AsType[*refusal](err); ok {
		return r
	}
	return &refusal{code: codes.Internal, err: err}
}

// at names the gate that returned err, nil included.
func at(gate string, err error) error {
	if err == nil {
		return nil
	}
	if r, ok := errors.AsType[*refusal](err); ok {
		r.gate = gate
		return err
	}
	return &refusal{code: codes.Internal, err: err, gate: gate}
}
