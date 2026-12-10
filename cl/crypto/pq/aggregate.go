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

//go:build leanvm && cgo && (((linux || darwin) && (amd64 || arm64)) || (windows && amd64))

package pq

import (
	"fmt"

	leanpq "leanvm.org/go"
)

func AggregateVerify(statements []Claim, proof []byte) error {
	if len(proof) > MaxSTARKProofSize {
		return fmt.Errorf("pq: aggregate proof length is %d, max %d", len(proof), MaxSTARKProofSize)
	}

	xmssClaims := make([]leanpq.Claim, len(statements))
	for i, statement := range statements {
		xmssClaims[i] = leanpq.Claim{PublicKey: statement.PublicKey, Message: statement.Message}
	}
	aggregate, err := leanpq.AggregateFromBytes(proof, xmssClaims, nil)
	if err != nil {
		return err
	}
	aggregate.Close()
	return nil
}
