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
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/types"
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

// Sender and coded-paymaster admission limits allow only one transaction per owner.
func (s frameSignerShare) owner(txn *TxnSlot, v *protocol.FrameValidation) common.Address {
	if s.paymaster {
		return v.Payer
	}
	return txn.Txn.(*types.FrameTransaction).SenderAddress
}

func (p *TxPool) checkFrameSignerLimits(txn *TxnSlot, v *protocol.FrameValidation, previous *metaTxn) txpoolcfg.DiscardReason {
	for _, signer := range v.Signers {
		share := frameSignerShare{signer.Address, signer.Canonical, signer.Paymaster}
		owners := p.frameSignerReservations[share]
		if _, exists := owners[share.owner(txn, v)]; exists {
			continue
		}
		count := len(owners)
		if previous != nil && previous.TxnSlot.frameValidation != nil {
			old := previous.TxnSlot.frameValidation
			for _, dependency := range old.Signers {
				if (frameSignerShare{dependency.Address, dependency.Canonical, dependency.Paymaster}) == share {
					count--
					break
				}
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

func (p *TxPool) reserveFrameSigners(txn *TxnSlot, v *protocol.FrameValidation) {
	if len(v.Signers) == 0 {
		return
	}
	if p.frameSignerReservations == nil {
		p.frameSignerReservations = make(map[frameSignerShare]map[common.Address]struct{})
	}
	for _, signer := range v.Signers {
		share := frameSignerShare{signer.Address, signer.Canonical, signer.Paymaster}
		owners := p.frameSignerReservations[share]
		if owners == nil {
			owners = make(map[common.Address]struct{})
			p.frameSignerReservations[share] = owners
		}
		owners[share.owner(txn, v)] = struct{}{}
	}
}

func (p *TxPool) releaseFrameSigners(txn *TxnSlot, v *protocol.FrameValidation) {
	for _, signer := range v.Signers {
		share := frameSignerShare{signer.Address, signer.Canonical, signer.Paymaster}
		owners := p.frameSignerReservations[share]
		delete(owners, share.owner(txn, v))
		if len(owners) == 0 {
			delete(p.frameSignerReservations, share)
		}
	}
}
