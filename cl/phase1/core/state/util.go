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

package state

import (
	"fmt"
	"slices"

	"github.com/erigontech/erigon/cl/utils/bls"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

func GetIndexedAttestation(attestation *solid.Attestation, attestingIndicies []uint64) *cltypes.IndexedAttestation {
	// Sort the attestation indicies.
	slices.Sort(attestingIndicies)
	return &cltypes.IndexedAttestation{
		AttestingIndices: solid.NewRawUint64List(2048*64, attestingIndicies),
		Data:             attestation.Data,
		Signature:        attestation.Signature,
	}
}

func GetValidatorFromDeposit(s abstract.BeaconState, pubkey [48]byte, withdrawalCredentials common.Hash, amount uint64) solid.Validator {
	conf := s.BeaconConfig()
	version := s.Version()

	validator := solid.NewValidator()
	if version >= clparams.IzarVersion {
		validator = solid.NewValidatorPQ()
	}
	validator.SetPublicKey(pubkey)
	validator.SetWithdrawalCredentials(withdrawalCredentials)
	validator.SetActivationEligibilityEpoch(conf.FarFutureEpoch)
	validator.SetActivationEpoch(conf.FarFutureEpoch)
	validator.SetExitEpoch(conf.FarFutureEpoch)
	validator.SetWithdrawableEpoch(conf.FarFutureEpoch)

	// maxEffectiveBalance differs based on the version
	maxEffectiveBalance := GetMaxEffectiveBalanceByVersion(validator.View(), conf, version)
	effectiveBalance := min(amount-amount%conf.EffectiveBalanceIncrement, maxEffectiveBalance)
	validator.SetEffectiveBalance(effectiveBalance)
	return validator
}

func HasEth1WithdrawalCredential(validator solid.ValidatorView, conf *clparams.BeaconChainConfig) bool {
	withdrawalCredentials := validator.WithdrawalCredentials()
	return withdrawalCredentials[0] == byte(conf.ETH1AddressWithdrawalPrefixByte)
}

func HasCompoundingWithdrawalCredential(validator solid.ValidatorView, conf *clparams.BeaconChainConfig) bool {
	withdrawalCredentials := validator.WithdrawalCredentials()
	return withdrawalCredentials[0] == byte(conf.CompoundingWithdrawalPrefix)
}

func HasExecutionWithdrawalCredential(validator solid.ValidatorView, conf *clparams.BeaconChainConfig) bool {
	return HasCompoundingWithdrawalCredential(validator, conf) || HasEth1WithdrawalCredential(validator, conf)
}

// Check whether a validator is fully withdrawable at the given epoch.
func isFullyWithdrawableValidator(b abstract.BeaconState, validator solid.ValidatorView, balance uint64, epoch uint64) bool {
	conf := b.BeaconConfig()
	if b.Version().BeforeOrEqual(clparams.DenebVersion) {
		return HasEth1WithdrawalCredential(validator, conf) &&
			validator.WithdrawableEpoch() <= epoch &&
			balance > 0
	}
	// electra and after
	return HasExecutionWithdrawalCredential(validator, conf) &&
		validator.WithdrawableEpoch() <= epoch &&
		balance > 0
}

// getMaxEffectiveBalanceElectra is new in electra
func getMaxEffectiveBalanceElectra(v solid.ValidatorView, conf *clparams.BeaconChainConfig) uint64 {
	if HasCompoundingWithdrawalCredential(v, conf) {
		return conf.MaxEffectiveBalanceElectra
	}
	return conf.MinActivationBalance
}

// GetMaxEffectiveBalanceByVersion is a helper function to get the max effective balance based on the state version.
// In Electra, the max effective balance is different based on the withdrawal credential.
func GetMaxEffectiveBalanceByVersion(v solid.ValidatorView, conf *clparams.BeaconChainConfig, version clparams.StateVersion) uint64 {
	if version.BeforeOrEqual(clparams.DenebVersion) {
		return conf.MaxEffectiveBalance
	}
	return getMaxEffectiveBalanceElectra(v, conf)
}

// Check whether a validator is partially withdrawable.
func isPartiallyWithdrawableValidator(b abstract.BeaconState, validator solid.ValidatorView, balance uint64) bool {
	conf := b.BeaconConfig()
	withdrawalCredentials := validator.WithdrawalCredentials()
	if b.Version().BeforeOrEqual(clparams.DenebVersion) {
		return withdrawalCredentials[0] == byte(conf.ETH1AddressWithdrawalPrefixByte) &&
			validator.EffectiveBalance() == conf.MaxEffectiveBalance &&
			balance > conf.MaxEffectiveBalance
	}
	// electra and after
	maxEffectiveBalance := getMaxEffectiveBalanceElectra(validator, conf)
	return HasExecutionWithdrawalCredential(validator, conf) &&
		validator.EffectiveBalance() == maxEffectiveBalance &&
		balance > maxEffectiveBalance
}

func ComputeActivationExitEpoch(config *clparams.BeaconChainConfig, epoch uint64) uint64 {
	return epoch + 1 + config.MaxSeedLookahead
}

func GetActivationExitChurnLimit(s abstract.BeaconState) uint64 {
	return min(
		s.BeaconConfig().MaxPerEpochActivationExitChurnLimit,
		GetBalanceChurnLimit(s),
	)
}

func GetBalanceChurnLimit(s abstract.BeaconState) uint64 {
	churnLimitQuotient := s.BeaconConfig().ChurnLimitQuotient
	if s.Version() >= clparams.GloasVersion {
		churnLimitQuotient = s.BeaconConfig().ChurnLimitQuotientGloas
	}
	churn := max(
		s.BeaconConfig().MinPerEpochChurnLimitElectra,
		s.GetTotalActiveBalance()/churnLimitQuotient,
	)
	return churn - churn%s.BeaconConfig().EffectiveBalanceIncrement
}

// GetExitChurnLimit returns the per-epoch exit churn limit. [New in Gloas:EIP8061]
func GetExitChurnLimit(s abstract.BeaconState) uint64 {
	return GetBalanceChurnLimit(s)
}

// GetActivationChurnLimit returns the per-epoch activation churn limit. [New in Gloas:EIP8061]
func GetActivationChurnLimit(s abstract.BeaconState) uint64 {
	return min(
		s.BeaconConfig().MaxPerEpochActivationChurnLimitGloas,
		GetBalanceChurnLimit(s),
	)
}

func GetConsolidationChurnLimit(s abstract.BeaconState) uint64 {
	if s.Version() >= clparams.GloasVersion {
		churn := s.GetTotalActiveBalance() / s.BeaconConfig().ConsolidationChurnLimitQuotient
		return churn - churn%s.BeaconConfig().EffectiveBalanceIncrement
	}
	return GetBalanceChurnLimit(s) - GetActivationExitChurnLimit(s)
}

func QueueExcessActiveBalance(s abstract.BeaconState, vindex uint64, validator solid.ValidatorView) error {
	balance, err := s.ValidatorBalance(int(vindex))
	if err != nil {
		return err
	}
	if balance > s.BeaconConfig().MinActivationBalance {
		excessBalance := balance - s.BeaconConfig().MinActivationBalance
		if err := s.SetValidatorBalance(int(vindex), s.BeaconConfig().MinActivationBalance); err != nil {
			return err
		}
		// Use bls.G2_POINT_AT_INFINITY (zero bytes from PQ) as a signature field placeholder
		// and GENESIS_SLOT to distinguish from a pending deposit request
		deposit := &solid.PendingDeposit{
			PubKey:                validator.PublicKey(),
			WithdrawalCredentials: validator.WithdrawalCredentials(),
			Amount:                excessBalance,
			Slot:                  s.BeaconConfig().GenesisSlot,
		}
		if s.Version() < clparams.IzarVersion {
			deposit.Signature = bls.InfiniteSignature
		}
		s.AppendPendingDeposit(deposit)
	}
	return nil
}

func GetValidatorsCustodyRequirement(s abstract.BeaconState, validatorIndices []uint64) uint64 {
	totalNodeBalance := uint64(0)
	for _, index := range validatorIndices {
		effectiveBalance, err := s.ValidatorEffectiveBalance(int(index))
		if err != nil {
			continue
		}
		totalNodeBalance += effectiveBalance
	}

	count := totalNodeBalance / s.BeaconConfig().BalancePerAdditionalCustodyGroup
	return min(
		max(count, s.BeaconConfig().ValidatorCustodyRequirement),
		s.BeaconConfig().NumberOfCustodyGroups,
	)
}

// IsAttestationSameSlot checks if the attestation is for the block proposed at the attestation slot.
func IsAttestationSameSlot(s abstract.BeaconState, data *solid.AttestationData) (bool, error) {
	if data.Slot == 0 {
		return true, nil
	}

	blockRoot := data.BeaconBlockRoot
	slotBlockRoot, err := s.GetBlockRootAtSlot(data.Slot)
	if err != nil {
		return false, err
	}
	prevBlockRoot, err := s.GetBlockRootAtSlot(data.Slot - 1)
	if err != nil {
		return false, err
	}

	return blockRoot == slotBlockRoot && blockRoot != prevBlockRoot, nil
}

func MinAttestationInclusionDelay(s abstract.BeaconState) uint64 {
	if s.Version() >= clparams.IzarVersion {
		return s.BeaconConfig().MinAttestationInclusionDelayPQ
	}
	return s.BeaconConfig().MinAttestationInclusionDelay
}

// GetLatestBlockSlot returns the slot of the latest block at or before slot, where parentSlot is the slot of
// the parent of the block being processed. Implements PQ get_latest_block_slot.
func GetLatestBlockSlot(s abstract.BeaconState, slot, parentSlot uint64) (uint64, error) {
	if parentSlot <= slot {
		return parentSlot, nil
	}
	blockRoot, err := s.GetBlockRootAtSlot(slot)
	if err != nil {
		return 0, err
	}
	for slot > 0 && slot+s.BeaconConfig().SlotsPerHistoricalRoot > s.Slot() {
		prevRoot, err := s.GetBlockRootAtSlot(slot - 1)
		if err != nil {
			return 0, err
		}
		if prevRoot != blockRoot {
			break
		}
		slot--
	}
	return slot, nil
}

// CheckValidatorCountFitsUint32 panics when a registry of n entries has an index that does not fit in uint32, i.e. n > 1<<32.
func CheckValidatorCountFitsUint32(n int) {
	if uint64(n) > 1<<32 {
		panic(fmt.Sprintf("validator registry length %d has indices that do not fit in uint32", n))
	}
}
