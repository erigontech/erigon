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
	"github.com/erigontech/erigon/common/length"
)

const (
	legacyXMSSPubkeyDomain = 0x00
	legacyVRFRootDomain    = 0x01
	legacyDepositKeyDomain = 0x02

	// xmssDepositPrefixSize is the length of the spec XMSS_DEPOSIT_PREFIX, the zero bytes before an XMSS key in a 48-byte pubkey.
	xmssDepositPrefixSize = length.Bytes48 - length.Bytes40
)

// IsLegacyPubkey reports whether a request pubkey is a BLS key rather than XMSS_DEPOSIT_PREFIX followed by an XMSS key.
func IsLegacyPubkey(pubkey common.Bytes48) bool {
	return [xmssDepositPrefixSize]byte(pubkey[:xmssDepositPrefixSize]) != [xmssDepositPrefixSize]byte{}
}

// RequestXMSSPubkey is the XMSS key of a request pubkey that is not a legacy one.
func RequestXMSSPubkey(pubkey common.Bytes48) common.Bytes40 {
	return common.Bytes40(pubkey[xmssDepositPrefixSize:])
}

// ComputeLegacyXMSSPubkey returns the XMSS key derived from the BLS key pubkey.
func ComputeLegacyXMSSPubkey(pubkey common.Bytes48) common.Bytes40 {
	return legacyKey(pubkey[:], []byte{legacyXMSSPubkeyDomain})
}

// ComputeLegacyVrfRoot returns the VRF root derived from the BLS key pubkey.
func ComputeLegacyVrfRoot(pubkey common.Bytes48) common.Bytes40 {
	return legacyKey(pubkey[:], []byte{legacyVRFRootDomain})
}

// ComputeDepositPubkey returns the XMSS key that a deposit for pubkey with withdrawalCredentials is for.
// The key of a legacy deposit is bound to its withdrawal credentials.
func ComputeDepositPubkey(pubkey common.Bytes48, withdrawalCredentials common.Hash) common.Bytes40 {
	if IsLegacyPubkey(pubkey) {
		return legacyKey(pubkey[:], withdrawalCredentials[:], []byte{legacyDepositKeyDomain})
	}
	return RequestXMSSPubkey(pubkey)
}

// ComputeDepositVrfRoot returns the VRF root of the validator that a deposit creates. PQ deposits carry the
// root at the start of the signature field.
func ComputeDepositVrfRoot(deposit *solid.PendingDeposit) common.Bytes40 {
	if IsLegacyPubkey(deposit.PubKey) {
		return ComputeLegacyVrfRoot(deposit.PubKey)
	}
	return common.Bytes40(deposit.Signature[:length.Bytes40])
}

// legacyKey is the keccak256 of data followed by 8 zero bytes.
func legacyKey(data ...[]byte) (out common.Bytes40) {
	copy(out[:], crypto.Keccak256(data...))
	return out
}

// PadXMSSPubkey returns the 48-byte form of an XMSS key that validator and builder records use.
func PadXMSSPubkey(pubkey common.Bytes40) (padded common.Bytes48) {
	copy(padded[xmssDepositPrefixSize:], pubkey[:])
	return padded
}

// IsPendingValidatorPQ reports whether a pending deposit is for pubkey. PQ deposits carry no signature to check.
func IsPendingValidatorPQ(pendingDeposits *solid.ListSSZ[*solid.PendingDeposit], pubkey common.Bytes40) bool {
	for i := range pendingDeposits.Len() {
		if deposit := pendingDeposits.Get(i); ComputeDepositPubkey(deposit.PubKey, deposit.WithdrawalCredentials) == pubkey {
			return true
		}
	}
	return false
}

func GetValidatorPreregistration(s abstract.BeaconState, pubkey common.Bytes40) *solid.ValidatorPreregistration {
	return findPreregistration(s.GetValidatorPreregistrations(), func(p *solid.ValidatorPreregistration) bool { return p.PubKey == pubkey })
}

func GetBuilderPreregistration(s abstract.BeaconState, pubkey common.Bytes40) *solid.BuilderPreregistration {
	return findPreregistration(s.GetBuilderPreregistrations(), func(p *solid.BuilderPreregistration) bool { return p.PubKey == pubkey })
}

// RemoveValidatorPreregistration keeps the order of the other records, which the state root commits to.
func RemoveValidatorPreregistration(s abstract.BeaconState, pubkey common.Bytes40) {
	s.SetValidatorPreregistrations(withoutPreregistration(s.GetValidatorPreregistrations(), func(p *solid.ValidatorPreregistration) bool { return p.PubKey == pubkey }))
}

func RemoveBuilderPreregistration(s abstract.BeaconState, pubkey common.Bytes40) {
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
