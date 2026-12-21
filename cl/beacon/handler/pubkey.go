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

package handler

import (
	"fmt"

	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
)

// validatorPubkey is a validator public key as the registry keeps it: a BLS key, or from PQ 8 zero bytes then the
// XMSS key. The API shows and takes the 40-byte XMSS key.
type validatorPubkey common.Bytes48

func (p validatorPubkey) MarshalText() ([]byte, error) {
	if state.IsLegacyPubkey(common.Bytes48(p)) {
		return hexutil.Bytes(p[:]).MarshalText()
	}
	return hexutil.Bytes(p[length.Bytes48-length.Bytes40:]).MarshalText()
}

func (p *validatorPubkey) UnmarshalText(text []byte) error {
	var key hexutil.Bytes
	if err := key.UnmarshalText(text); err != nil {
		return err
	}
	switch len(key) {
	case length.Bytes48:
		*p = validatorPubkey(key)
	case length.Bytes40:
		*p = validatorPubkey(state.PadXMSSPubkey(common.Bytes40(key)))
	default:
		return fmt.Errorf("public key of %d bytes, want %d or %d", len(key), length.Bytes40, length.Bytes48)
	}
	return nil
}
