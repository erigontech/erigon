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

package types

import (
	"encoding/binary"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/secp256k1"
)

const senderCacheSize = 131_072

// SenderCache maps a tx hash to the sender recovered from that tx's signature.
// A nil *SenderCache recovers every sender.
type SenderCache struct {
	senders *common.DirectMapped[common.Hash, accounts.Address]
}

func NewSenderCache() *SenderCache {
	return &SenderCache{senders: common.NewDirectMapped[common.Hash, accounts.Address](senderCacheSize)}
}

// Sender is Signer.SenderWithContext that skips ecrecover for a tx whose sender Recover already recovered.
func (c *SenderCache) Sender(context *secp256k1.Context, signer *Signer, txn Transaction) (accounts.Address, error) {
	return signer.senderWithCache(context, txn, c, false)
}

// Recover is Signer.Sender that keeps the recovered sender for later Sender calls.
func (c *SenderCache) Recover(signer *Signer, txn Transaction) (accounts.Address, error) {
	return signer.senderWithCache(secp256k1.DefaultContext, txn, c, true)
}

func (c *SenderCache) recoverPlain(context *secp256k1.Context, txn Transaction, chainID, r, s, v *uint256.Int, homestead, fill bool) (accounts.Address, error) {
	if c == nil {
		return recoverPlain(context, txn.SigningHash(chainID), r, s, v, homestead)
	}
	if _, err := plainSignatureV(r, s, v, homestead); err != nil {
		return accounts.NilAddress, err
	}
	// The tx hash covers the signature, so a hit means the same signature and the same sender.
	hash := txn.Hash()
	slot := binary.BigEndian.Uint64(hash[:8])
	if sender, ok := c.senders.Get(slot, hash); ok {
		return sender, nil
	}
	sender, err := recoverPlain(context, txn.SigningHash(chainID), r, s, v, homestead)
	if err == nil && fill {
		c.senders.Put(slot, hash, sender)
	}
	return sender, err
}
