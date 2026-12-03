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

package txpool

import (
	"slices"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

const (
	frameSignerCanonicalLimit = 64
	frameSignerOtherLimit     = 16
)

type frameSignerShare struct {
	address   common.Address
	canonical bool
	paymaster bool
}

func (s frameSignerShare) matches(signer protocol.FrameSignerDependency) bool {
	return s.address == signer.Address && s.canonical == signer.Canonical && s.paymaster == signer.Paymaster
}

func (p *TxPool) checkFrameSignerLimits(v *protocol.FrameValidation, previous *metaTxn) txpoolcfg.DiscardReason {
	for _, signer := range v.Signers {
		share := frameSignerShare{
			address:   signer.Address,
			canonical: signer.Canonical,
			paymaster: signer.Paymaster,
		}
		count := p.frameSignerReservations[share]
		if previous != nil && previous.TxnSlot.frameValidation != nil {
			if slices.ContainsFunc(previous.TxnSlot.frameValidation.Signers, share.matches) {
				count--
			}
		}
		limit := frameSignerOtherLimit
		if signer.Canonical {
			limit = frameSignerCanonicalLimit
		}
		if count >= limit {
			return txpoolcfg.FrameSignerLimit
		}
	}
	return txpoolcfg.NotSet
}

// The pool admits at most one frame transaction per sender and per coded paymaster.
// Counting transactions once per signer share therefore also counts distinct senders
// or paymasters.
func (p *TxPool) reserveFrameSigners(v *protocol.FrameValidation) {
	if len(v.Signers) == 0 {
		return
	}
	if p.frameSignerReservations == nil {
		p.frameSignerReservations = make(map[frameSignerShare]int)
	}
	for i, signer := range v.Signers {
		share := frameSignerShare{
			address:   signer.Address,
			canonical: signer.Canonical,
			paymaster: signer.Paymaster,
		}
		if slices.ContainsFunc(v.Signers[:i], share.matches) {
			continue
		}
		p.frameSignerReservations[share]++
	}
}

func (p *TxPool) releaseFrameSigners(v *protocol.FrameValidation) {
	for i, signer := range v.Signers {
		share := frameSignerShare{
			address:   signer.Address,
			canonical: signer.Canonical,
			paymaster: signer.Paymaster,
		}
		if slices.ContainsFunc(v.Signers[:i], share.matches) {
			continue
		}
		if p.frameSignerReservations[share] <= 1 {
			delete(p.frameSignerReservations, share)
		} else {
			p.frameSignerReservations[share]--
		}
	}
}
