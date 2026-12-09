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

package state

import (
	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

const (
	legacyXMSSPubkeyDomain = 0x00
	legacyVRFRootDomain    = 0x01
)

// IsLegacyPubkey reports whether a request pubkey is a BLS key rather than 16 zero bytes followed by an XMSS key.
func IsLegacyPubkey(pubkey common.Bytes48) bool {
	return [16]byte(pubkey[:16]) != [16]byte{}
}

// ComputeDepositPubkey returns the XMSS key that a deposit for pubkey is for.
func ComputeDepositPubkey(pubkey common.Bytes48) common.Hash {
	if IsLegacyPubkey(pubkey) {
		return common.Hash(crypto.Keccak256(pubkey[:], []byte{legacyXMSSPubkeyDomain}))
	}
	return common.Hash(pubkey[16:])
}

// ComputeDepositVrfRoot returns the VRF root of the validator that a deposit creates. PQ deposits carry the
// root in the first 32 bytes of the signature field.
func ComputeDepositVrfRoot(deposit *solid.PendingDeposit) common.Hash {
	if IsLegacyPubkey(deposit.PubKey) {
		return common.Hash(crypto.Keccak256(deposit.PubKey[:], []byte{legacyVRFRootDomain}))
	}
	return common.Hash(deposit.Signature[:32])
}

// PadXMSSPubkey returns the 48-byte form of an XMSS key that validator and builder records use.
func PadXMSSPubkey(pubkey common.Hash) (padded common.Bytes48) {
	copy(padded[16:], pubkey[:])
	return padded
}

// IsPendingValidatorPQ reports whether a pending deposit is for pubkey. PQ deposits carry no signature to check.
func IsPendingValidatorPQ(pendingDeposits *solid.ListSSZ[*solid.PendingDeposit], pubkey common.Hash) bool {
	for i := range pendingDeposits.Len() {
		if ComputeDepositPubkey(pendingDeposits.Get(i).PubKey) == pubkey {
			return true
		}
	}
	return false
}

func GetValidatorPreregistration(s abstract.BeaconState, pubkey common.Hash) *solid.ValidatorPreregistration {
	return findPreregistration(s.GetValidatorPreregistrations(), func(p *solid.ValidatorPreregistration) bool { return p.PubKey == pubkey })
}

func GetBuilderPreregistration(s abstract.BeaconState, pubkey common.Hash) *solid.BuilderPreregistration {
	return findPreregistration(s.GetBuilderPreregistrations(), func(p *solid.BuilderPreregistration) bool { return p.PubKey == pubkey })
}

// RemoveValidatorPreregistration keeps the order of the other records, which the state root commits to.
func RemoveValidatorPreregistration(s abstract.BeaconState, pubkey common.Hash) {
	s.SetValidatorPreregistrations(withoutPreregistration(s.GetValidatorPreregistrations(), func(p *solid.ValidatorPreregistration) bool { return p.PubKey == pubkey }))
}

func RemoveBuilderPreregistration(s abstract.BeaconState, pubkey common.Hash) {
	s.SetBuilderPreregistrations(withoutPreregistration(s.GetBuilderPreregistrations(), func(p *solid.BuilderPreregistration) bool { return p.PubKey == pubkey }))
}

// RemoveExpiredPreregistrations checks expiry against the epoch of the latest payload, because its
// requests are applied only in the next block.
func RemoveExpiredPreregistrations(s abstract.BeaconState) {
	latestPayloadEpoch := GetEpochAtSlot(s.BeaconConfig(), s.GetLatestExecutionPayloadBid().Slot)
	validators := s.GetValidatorPreregistrations()
	if active := withoutPreregistration(validators, func(p *solid.ValidatorPreregistration) bool {
		return latestPayloadEpoch >= p.ExpiryEpoch
	}); active.Len() != validators.Len() {
		s.SetValidatorPreregistrations(active)
	}
	builders := s.GetBuilderPreregistrations()
	if active := withoutPreregistration(builders, func(p *solid.BuilderPreregistration) bool {
		return latestPayloadEpoch >= p.ExpiryEpoch
	}); active.Len() != builders.Len() {
		s.SetBuilderPreregistrations(active)
	}
}

func findPreregistration[T solid.EncodableHashableSSZ](list *solid.ListSSZ[T], match func(T) bool) T {
	for i := range list.Len() {
		if p := list.Get(i); match(p) {
			return p
		}
	}
	var zero T
	return zero
}

func withoutPreregistration[T solid.EncodableHashableSSZ](list *solid.ListSSZ[T], match func(T) bool) *solid.ListSSZ[T] {
	out := list.ShallowCopy()
	out.Truncate(0)
	for i := range list.Len() {
		if p := list.Get(i); !match(p) {
			out.Append(p)
		}
	}
	return out
}
