// Copyright 2024 The Erigon Authors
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
	"crypto/sha256"

	"github.com/erigontech/erigon/common"
)

const (
	DepositRequestType           byte = 0x00
	WithdrawalRequestType        byte = 0x01
	ConsolidationRequestType     byte = 0x02
	BuilderDepositRequestType    byte = 0x03
	BuilderExitRequestType       byte = 0x04
	DepositRequestDataLen             = 192 // BLSPubKeyLen + WithdrawalCredentialsLen + 8 + BLSSigLen + 8
	WithdrawalRequestDataLen          = 76  // addr + pubkey + amt
	ConsolidationRequestDataLen       = 116 // addr + sourcePubkey + targetPubkey
	BuilderDepositRequestDataLen      = 184
	BuilderExitRequestDataLen         = 68
)

var KnownRequestTypes = []byte{DepositRequestType, WithdrawalRequestType, ConsolidationRequestType, BuilderDepositRequestType, BuilderExitRequestType}

// FlatRequest carries serialized (flat) request data from any known Request type
// The RequestData slice can contain collated data for more than one request of the same type
type FlatRequest struct {
	Type        byte
	RequestData []byte
}

// Returns the request type of the underlying request
func (f *FlatRequest) RequestType() byte { return f.Type }

// Encodes flat encoding of request the way it should be serialized
func (f *FlatRequest) Encode() []byte {
	buf := make([]byte, 1+len(f.RequestData))
	buf[0] = f.Type
	copy(buf[1:], f.RequestData)
	return buf
}

type FlatRequests []FlatRequest

func (r FlatRequests) Hash() *common.Hash {
	if r == nil {
		return nil
	}
	outer := sha256.New()
	var digest common.Hash
	for _, req := range r {
		if len(req.RequestData) == 0 {
			continue
		}
		inner := sha256.New()
		inner.Write([]byte{req.Type})
		inner.Write(req.RequestData)
		outer.Write(inner.Sum(digest[:0]))
	}
	outer.Sum(digest[:0])
	return &digest
}

func (r FlatRequests) Len() int { return len(r) }
