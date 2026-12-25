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
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"

	"github.com/erigontech/erigon/cl/phase1/core/state/shuffling"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/utils/threading"
)

const PreAllocatedRewardsAndPenalties = 8192

// these are view functions that should only getters, but are here as common utilities for packages to use

// GetEpochAtSlot gives the epoch for a certain slot
func GetEpochAtSlot(config *clparams.BeaconChainConfig, slot uint64) uint64 {
	return slot / config.SlotsPerEpoch
}

// Epoch returns current epoch.
func Epoch(b abstract.BeaconStateBasic) uint64 {
	return GetEpochAtSlot(b.BeaconConfig(), b.Slot())
}

func IsAggregator(cfg *clparams.BeaconChainConfig, committeeLength uint64, slotSignature common.Bytes96) bool {
	modulo := max(1, committeeLength/cfg.TargetAggregatorsPerCommittee)
	hashSlotSignatue := crypto.Sha256(slotSignature[:])
	return binary.LittleEndian.Uint64(hashSlotSignatue[:8])%modulo == 0
}

// GetTotalBalance return the sum of all balances within the given validator set.
func GetTotalBalance(b abstract.BeaconStateBasic, validatorSet []uint32) (uint64, error) {
	var total uint64
	for _, validatorIndex := range validatorSet {
		// Should be in bounds.
		delta, err := b.ValidatorEffectiveBalance(int(validatorIndex))
		if err != nil {
			return 0, err
		}
		total += delta
	}
	// Always minimum set to EffectiveBalanceIncrement
	if total < b.BeaconConfig().EffectiveBalanceIncrement {
		total = b.BeaconConfig().EffectiveBalanceIncrement
	}
	return total, nil
}

// GetTotalSlashingAmount return the sum of all slashings.
func GetTotalSlashingAmount(b abstract.BeaconState) (t uint64) {
	b.ForEachSlashingSegment(func(idx int, v uint64, total int) bool {
		t += v
		return true
	})
	return
}

// PreviousEpoch returns previous epoch.
func PreviousEpoch(b abstract.BeaconState) uint64 {
	epoch := Epoch(b)
	if epoch == 0 {
		return epoch
	}
	return epoch - 1
}

// GetBlockRoot returns blook root at start of a given epoch
func GetBlockRoot(b abstract.BeaconState, epoch uint64) (common.Hash, error) {
	return b.GetBlockRootAtSlot(epoch * b.BeaconConfig().SlotsPerEpoch)
}

// FinalityDelay determines by how many epochs we are late on finality.
func FinalityDelay(b abstract.BeaconState) uint64 {
	return PreviousEpoch(b) - b.FinalizedCheckpoint().Epoch
}

// InactivityLeaking returns whether epochs are in inactivity penalty.
// Implementation of is_in_inactivity_leak as defined in the ETH 2.0 specs.
func InactivityLeaking(b abstract.BeaconState) bool {
	return FinalityDelay(b) > b.BeaconConfig().MinEpochsToInactivityPenalty
}

// EligibleValidatorsIndicies Implementation of get_eligible_validator_indices as defined in the eth 2.0 specs.
func EligibleValidatorsIndicies(b abstract.BeaconState) (eligibleValidators []uint64) {
	/* This is a parallel implementation of get_eligible_validator_indices*/

	// We divide computation into multiple threads to speed up the process.
	numThreads := runtime.NumCPU()
	wp := threading.NewParallelExecutor()
	eligibleValidatorsShards := make([][]uint64, numThreads)
	shardSize := b.ValidatorLength() / numThreads
	for i := range eligibleValidatorsShards {
		eligibleValidatorsShards[i] = make([]uint64, 0, shardSize)
	}
	previousEpoch := PreviousEpoch(b)
	var attesting map[uint64]struct{}
	if b.Version() >= clparams.IzarVersion {
		set, err := GetAttestingSet(b, previousEpoch)
		if err != nil {
			return nil
		}
		attesting = make(map[uint64]struct{}, set.Core.Length()+set.Orbit.Length())
		for i := range set.Core.Length() {
			attesting[set.Core.Get(i)] = struct{}{}
		}
		for i := range set.Orbit.Length() {
			attesting[set.Orbit.Get(i)] = struct{}{}
		}
	}
	// Iterate over all validators and include the active ones that have flag_index enabled and are not slashed.
	for i := range numThreads {
		workerID := i
		wp.AddWork(func() error {
			from := workerID * shardSize
			to := (workerID + 1) * shardSize
			if workerID == numThreads-1 {
				to = b.ValidatorLength()
			}
			for j, validator := range b.ValidatorSet().All(from, to) {
				eligible := validator.Slashed() && previousEpoch+1 < validator.WithdrawableEpoch()
				if !eligible {
					if attesting != nil {
						_, eligible = attesting[uint64(j)]
					} else {
						eligible = validator.Active(previousEpoch)
					}
				}
				if eligible {
					eligibleValidatorsShards[workerID] = append(eligibleValidatorsShards[workerID], uint64(j))
				}
			}
			return nil
		})
	}
	_ = wp.Execute()
	// Merge the results from all threads.
	total := 0
	for i := range eligibleValidatorsShards {
		total += len(eligibleValidatorsShards[i])
	}
	if total == 0 {
		return nil
	}
	eligibleValidators = make([]uint64, 0, total)
	for i := range eligibleValidatorsShards {
		eligibleValidators = append(eligibleValidators, eligibleValidatorsShards[i]...)
	}

	return
}

func ValidateIndexedAttestation(b abstract.BeaconStateBasic, att *cltypes.IndexedAttestation) error {
	inds := att.AttestingIndices
	if err := ValidateIndexedAttestationIndices(b.BeaconConfig(), b.Version(), inds); err != nil {
		return err
	}
	if last := inds.Get(inds.Length() - 1); last >= uint64(b.ValidatorLength()) {
		return fmt.Errorf("isValidIndexedAttestation: attesting index %d is out of range", last)
	}
	if b.Version() < clparams.IzarVersion {
		return nil
	}
	if att.XMSSSignatures == nil || att.XMSSSignatures.Len() != inds.Length() {
		got := 0
		if att.XMSSSignatures != nil {
			got = att.XMSSSignatures.Len()
		}
		return fmt.Errorf("isValidIndexedAttestation: signature count %d does not match attesting indices count %d", got, inds.Length())
	}
	return nil
}

func IsValidIndexedAttestation(b abstract.BeaconStateBasic, att *cltypes.IndexedAttestation) (bool, error) {
	valid, _, _, err := IsValidIndexedAttestationWithStats(b, att)
	return valid, err
}

func IsValidIndexedAttestationWithStats(b abstract.BeaconStateBasic, att *cltypes.IndexedAttestation) (valid bool, fresh, cacheHits uint64, err error) {
	if err := ValidateIndexedAttestation(b, att); err != nil {
		return false, 0, 0, err
	}
	inds := att.AttestingIndices

	if b.Version() >= clparams.IzarVersion {
		domain, err := b.GetDomain(b.BeaconConfig().DomainBeaconAttester, att.Data.Target.Epoch)
		if err != nil {
			return false, 0, 0, fmt.Errorf("unable to get the domain: %w", err)
		}
		signingRoot, err := fork.ComputeSigningRoot(att.Data, domain)
		if err != nil {
			return false, 0, 0, fmt.Errorf("unable to get signing root: %w", err)
		}
		msg := pq.SigningMessage(signingRoot)
		items := make([]pq.XMSSVerifyItem, inds.Length())
		for i := range items {
			val, err := b.ValidatorForValidatorIndex(int(inds.Get(i)))
			if err != nil {
				return false, 0, 0, err
			}
			sig := att.XMSSSignatures.Get(i)
			items[i] = pq.XMSSVerifyItem{
				PublicKey: val.XMSSPublicKey(),
				Message:   msg,
				Signature: sig[:],
			}
		}
		fresh, cacheHits, err = pq.VerifyBatchWithStats(items)
		if err != nil {
			return false, fresh, cacheHits, err
		}
		return true, fresh, cacheHits, nil
	}

	pks := make([][]byte, 0, inds.Length())
	if err := solid.RangeErr[uint64](inds, func(_ int, v uint64, _ int) error {
		val, err := b.ValidatorForValidatorIndex(int(v))
		if err != nil {
			return err
		}
		pk := val.PublicKeyBytes()
		pks = append(pks, pk)
		return nil
	}); err != nil {
		return false, 0, 0, err
	}

	domain, err := b.GetDomain(b.BeaconConfig().DomainBeaconAttester, att.Data.Target.Epoch)
	if err != nil {
		return false, 0, 0, fmt.Errorf("unable to get the domain: %w", err)
	}

	signingRoot, err := fork.ComputeSigningRoot(att.Data, domain)
	if err != nil {
		return false, 0, 0, fmt.Errorf("unable to get signing root: %w", err)
	}

	valid, err = bls.VerifyAggregate(att.Signature[:], signingRoot[:], pks)
	if err != nil {
		return false, 0, 0, fmt.Errorf("error while validating signature: %w", err)
	}
	if !valid {
		return false, 0, 0, errors.New("invalid aggregate signature")
	}
	return true, 0, 0, nil
}

func ValidateIndexedAttestationIndices(cfg *clparams.BeaconChainConfig, version clparams.StateVersion, inds *solid.RawUint64List) error {
	if inds == nil || inds.Length() == 0 {
		return errors.New("isValidIndexedAttestation: attesting indices are not sorted or are null")
	}
	if cfg == nil {
		return errors.New("isValidIndexedAttestation: beacon config is nil")
	}
	if limit := MaxIndexedAttestationIndices(cfg, version); uint64(inds.Length()) > limit {
		return fmt.Errorf("isValidIndexedAttestation: too many attesting indices: %d > %d", inds.Length(), limit)
	}
	if !solid.IsUint64SortedSet(inds) {
		return errors.New("isValidIndexedAttestation: attesting indices are not sorted or are null")
	}
	return nil
}

func MaxIndexedAttestationIndices(cfg *clparams.BeaconChainConfig, version clparams.StateVersion) uint64 {
	limit := cfg.MaxValidatorsPerCommittee
	if version < clparams.ElectraVersion {
		return limit
	}
	committees := cfg.MaxCommitteesPerSlot
	if committees != 0 && limit > ^uint64(0)/committees {
		return ^uint64(0)
	}
	return limit * committees
}

// IsValidatorEligibleForActivationQueue returns whether the validator is eligible to be placed into the activation queue.
// Implementation of is_eligible_for_activation_queue.
// Specs at: https://github.com/ethereum/consensus-specs/blob/dev/specs/phase0/beacon-chain.md#is_eligible_for_activation_queue
// updated for Electra: https://github.com/ethereum/consensus-specs/blob/dev/specs/electra/beacon-chain.md#modified-is_eligible_for_activation_queue
func IsValidatorEligibleForActivationQueue(b abstract.BeaconState, validator solid.ValidatorView) bool {
	if b.Version() <= clparams.DenebVersion {
		return validator.ActivationEligibilityEpoch() == b.BeaconConfig().FarFutureEpoch &&
			validator.EffectiveBalance() == b.BeaconConfig().MaxEffectiveBalance
	}
	// Electra and after
	return validator.ActivationEligibilityEpoch() == b.BeaconConfig().FarFutureEpoch &&
		validator.EffectiveBalance() >= b.BeaconConfig().MinActivationBalance
}

// IsMergeTransitionComplete returns whether a merge transition is complete by verifying the presence of a valid execution payload header.
func IsMergeTransitionComplete(b abstract.BeaconState) bool {
	if b.Version() < clparams.BellatrixVersion {
		return false
	}
	if b.Version() > clparams.BellatrixVersion {
		return true
	}
	return !b.LatestExecutionPayloadHeader().IsZero()
}

// ComputeTimestampAtSlot computes the Unix timestamp at the specified slot number.
func ComputeTimestampAtSlot(b abstract.BeaconState, slot uint64) uint64 {
	return b.GenesisTime() + (slot-b.BeaconConfig().GenesisSlot)*b.BeaconConfig().SecondsPerSlot
}

// GetPendingPartialWithdrawals processes pending partial withdrawals for validators,
// respecting the combined limit of prior withdrawals + MAX_PENDING_PARTIALS_PER_WITHDRAWALS_SWEEP
// and MAX_WITHDRAWALS_PER_PAYLOAD - 1.
// Returns the new withdrawals, updated withdrawal index, and the number of processed entries.
func GetPendingPartialWithdrawals(b abstract.BeaconState, withdrawalIndex uint64, priorWithdrawals []*cltypes.Withdrawal) ([]*cltypes.Withdrawal, uint64, uint64, error) {
	epoch := Epoch(b)
	cfg := b.BeaconConfig()
	validatorSetLen := b.ValidatorLength()

	withdrawalsLimit := min(
		len(priorWithdrawals)+int(cfg.MaxPendingPartialsPerWithdrawalsSweep),
		int(cfg.MaxWithdrawalsPerPayload)-1,
	)

	var processedCount uint64
	var withdrawals []*cltypes.Withdrawal
	var rangeErr error

	b.GetPendingPartialWithdrawals().Range(func(_ int, w *solid.PendingPartialWithdrawal, _ int) bool {
		isWithdrawable := w.WithdrawableEpoch <= epoch
		hasReachedLimit := len(priorWithdrawals)+len(withdrawals) >= withdrawalsLimit
		if !isWithdrawable || hasReachedLimit {
			return false
		}

		if w.ValidatorIndex >= uint64(validatorSetLen) {
			rangeErr = fmt.Errorf("GetPendingPartialWithdrawals: validator_index %d out of range (validators length %d)", w.ValidatorIndex, validatorSetLen)
			return false
		}

		validator := b.ValidatorSet().Get(int(w.ValidatorIndex))
		balance := getBalanceAfterWithdrawals(b, w.ValidatorIndex, priorWithdrawals, withdrawals)

		if validator.ExitEpoch() == cfg.FarFutureEpoch &&
			validator.EffectiveBalance() >= cfg.MinActivationBalance &&
			balance > cfg.MinActivationBalance {

			withdrawalAmount := min(balance-cfg.MinActivationBalance, w.Amount)
			withdrawals = append(withdrawals, &cltypes.Withdrawal{
				Index:     withdrawalIndex,
				Validator: w.ValidatorIndex,
				Address:   withdrawalAddress(b, validator),
				Amount:    withdrawalAmount,
			})
			withdrawalIndex++
		}

		processedCount++
		return true
	})

	if rangeErr != nil {
		return nil, withdrawalIndex, 0, rangeErr
	}
	return withdrawals, withdrawalIndex, processedCount, nil
}

func withdrawalAddress(b abstract.BeaconState, validator solid.ValidatorView) common.Address {
	if b.Version() >= clparams.IzarVersion {
		return validator.ExecutionAddress()
	}
	wc := validator.WithdrawalCredentials()
	return common.BytesToAddress(wc[12:])
}

// getBalanceAfterWithdrawals returns a validator's balance minus the total amount
// already withdrawn across all provided withdrawal slices.
func getBalanceAfterWithdrawals(b abstract.BeaconState, validatorIndex uint64, withdrawalSets ...[]*cltypes.Withdrawal) uint64 {
	balance, err := b.ValidatorBalance(int(validatorIndex))
	if err != nil {
		log.Warn("Failed to get validator balance", "index", validatorIndex, "error", err)
		return 0
	}
	var totalWithdrawn uint64
	for _, set := range withdrawalSets {
		for _, w := range set {
			if w.Validator == validatorIndex {
				totalWithdrawn += w.Amount
			}
		}
	}
	if balance > totalWithdrawn {
		return balance - totalWithdrawn
	}
	return 0
}

func getBuilderBalanceAfterWithdrawals(balance uint64, builderIndex uint64, withdrawalSets ...[]*cltypes.Withdrawal) uint64 {
	validatorIndex := ConvertBuilderIndexToValidatorIndex(builderIndex)
	for _, set := range withdrawalSets {
		for _, withdrawal := range set {
			if withdrawal.Validator == validatorIndex {
				if withdrawal.Amount >= balance {
					return 0
				}
				balance -= withdrawal.Amount
			}
		}
	}
	return balance
}

// GetExpectedWithdrawals calculates the expected withdrawals that can be made by validators in the current epoch
func GetExpectedWithdrawals(b abstract.BeaconState, currentEpoch uint64) (*cltypes.ExpectedWithdrawals, error) {
	nextWithdrawalIndex := b.NextWithdrawalIndex()
	expWithdrawals := &cltypes.ExpectedWithdrawals{
		Withdrawals: []*cltypes.Withdrawal{},
	}

	// [New in Gloas:EIP7732] Get builder withdrawals
	if b.Version() >= clparams.GloasVersion {
		builderWithdrawals, nextIdx, processedBuilderWithdrawalsCount := GetBuilderWithdrawals(b, nextWithdrawalIndex, expWithdrawals.Withdrawals)
		expWithdrawals.Withdrawals = append(expWithdrawals.Withdrawals, builderWithdrawals...)
		nextWithdrawalIndex = nextIdx
		expWithdrawals.ProcessedBuilderWithdrawalsCount = processedBuilderWithdrawalsCount
	}

	// [New in Electra:EIP7251] Consume pending partial withdrawals
	if b.Version() >= clparams.ElectraVersion {
		partialWithdrawals, nextIdx, count, err := GetPendingPartialWithdrawals(b, nextWithdrawalIndex, expWithdrawals.Withdrawals)
		if err != nil {
			return nil, err
		}
		expWithdrawals.Withdrawals = append(expWithdrawals.Withdrawals, partialWithdrawals...)
		nextWithdrawalIndex = nextIdx
		expWithdrawals.ProcessedPartialWithdrawalsCount = count
	}

	// [New in Gloas:EIP7732] Get builders sweep withdrawals
	if b.Version() >= clparams.GloasVersion {
		buildersSweepWithdrawals, nextIdx, processedBuildersSweepCount, err := GetBuildersSweepWithdrawals(b, nextWithdrawalIndex, expWithdrawals.Withdrawals)
		if err != nil {
			return nil, err
		}
		expWithdrawals.Withdrawals = append(expWithdrawals.Withdrawals, buildersSweepWithdrawals...)
		nextWithdrawalIndex = nextIdx
		expWithdrawals.ProcessedBuildersSweepCount = processedBuildersSweepCount
	}

	// Sweep for remaining withdrawals
	sweepWithdrawals, nextIdx, processedValidatorsSweepCount, err := GetValidatorsSweepWithdrawals(b, nextWithdrawalIndex, currentEpoch, expWithdrawals.Withdrawals)
	if err != nil {
		return nil, err
	}
	expWithdrawals.Withdrawals = append(expWithdrawals.Withdrawals, sweepWithdrawals...)
	_ = nextIdx

	expWithdrawals.ProcessedSweepWithdrawalsCount = processedValidatorsSweepCount
	return expWithdrawals, nil
}

// GetValidatorsSweepWithdrawals sweeps through validators starting from next_withdrawal_validator_index,
// collecting full and partial withdrawals.
// Returns the new withdrawals, updated withdrawal index, and the number of processed validators.
func GetValidatorsSweepWithdrawals(b abstract.BeaconState, withdrawalIndex uint64, epoch uint64, priorWithdrawals []*cltypes.Withdrawal) ([]*cltypes.Withdrawal, uint64, uint64, error) {
	cfg := b.BeaconConfig()
	maxValidators := uint64(b.ValidatorLength())
	if maxValidators == 0 {
		return nil, withdrawalIndex, 0, nil
	}
	validatorsLimit := min(maxValidators, cfg.MaxValidatorsPerWithdrawalsSweep)
	withdrawalsLimit := int(cfg.MaxWithdrawalsPerPayload)

	var processedCount uint64
	var withdrawals []*cltypes.Withdrawal
	validatorIndex := b.NextWithdrawalValidatorIndex()
	if validatorIndex >= maxValidators {
		return nil, withdrawalIndex, 0, fmt.Errorf("GetValidatorsSweepWithdrawals: next_withdrawal_validator_index %d out of range (validators length %d)", validatorIndex, maxValidators)
	}

	for range validatorsLimit {
		if len(priorWithdrawals)+len(withdrawals) >= withdrawalsLimit {
			break
		}

		validator, err := b.ValidatorForValidatorIndex(int(validatorIndex))
		if err != nil {
			return nil, withdrawalIndex, 0, fmt.Errorf("GetValidatorsSweepWithdrawals: %w", err)
		}
		var balance uint64
		if b.Version() >= clparams.ElectraVersion {
			balance = getBalanceAfterWithdrawals(b, validatorIndex, priorWithdrawals, withdrawals)
		} else {
			balance, _ = b.ValidatorBalance(int(validatorIndex))
		}
		if isFullyWithdrawableValidator(b, validator, balance, epoch) {
			withdrawals = append(withdrawals, &cltypes.Withdrawal{
				Index:     withdrawalIndex,
				Validator: validatorIndex,
				Address:   withdrawalAddress(b, validator),
				Amount:    balance,
			})
			withdrawalIndex++
		} else if isPartiallyWithdrawableValidator(b, validator, balance) {
			// [Modified in Electra:EIP7251]
			maxEffectiveBalance := GetMaxEffectiveBalanceByVersion(validator, cfg, b.Version())
			withdrawals = append(withdrawals, &cltypes.Withdrawal{
				Index:     withdrawalIndex,
				Validator: validatorIndex,
				Address:   withdrawalAddress(b, validator),
				Amount:    balance - maxEffectiveBalance,
			})
			withdrawalIndex++
		}

		validatorIndex = (validatorIndex + 1) % maxValidators
		processedCount++
	}

	return withdrawals, withdrawalIndex, processedCount, nil
}

// GetBuilderWithdrawals constructs withdrawal entries from builder pending withdrawals,
// respecting the MAX_WITHDRAWALS_PER_PAYLOAD - 1 limit combined with prior withdrawals.
// Returns the new withdrawals, updated withdrawal index, and the number of processed entries.
func GetBuilderWithdrawals(b abstract.BeaconState, withdrawalIndex uint64, priorWithdrawals []*cltypes.Withdrawal) ([]*cltypes.Withdrawal, uint64, uint64) {
	withdrawalsLimit := int(b.BeaconConfig().MaxWithdrawalsPerPayload) - 1
	if len(priorWithdrawals) > withdrawalsLimit {
		log.Warn("GetBuilderWithdrawals: prior withdrawals exceed limit", "prior", len(priorWithdrawals), "limit", withdrawalsLimit)
		return []*cltypes.Withdrawal{}, withdrawalIndex, 0
	}

	var processedCount uint64
	var withdrawals []*cltypes.Withdrawal

	pendingWithdrawals := b.GetBuilderPendingWithdrawals()
	if pendingWithdrawals == nil {
		log.Warn("GetBuilderWithdrawals: builder_pending_withdrawals is nil")
		return withdrawals, withdrawalIndex, processedCount
	}

	pendingWithdrawals.Range(func(_ int, w *cltypes.BuilderPendingWithdrawal, _ int) bool {
		if len(priorWithdrawals)+len(withdrawals) >= withdrawalsLimit {
			return false
		}
		withdrawals = append(withdrawals, &cltypes.Withdrawal{
			Index:     withdrawalIndex,
			Validator: ConvertBuilderIndexToValidatorIndex(w.BuilderIndex),
			Address:   w.FeeRecipient,
			Amount:    w.Amount,
		})
		withdrawalIndex++
		processedCount++
		return true
	})

	return withdrawals, withdrawalIndex, processedCount
}

// GetBuildersSweepWithdrawals sweeps through builders starting from next_withdrawal_builder_index,
// collecting withdrawals for builders whose withdrawable_epoch has passed and have a positive balance.
// Returns the new withdrawals, updated withdrawal index, and the number of processed builders.
func GetBuildersSweepWithdrawals(b abstract.BeaconState, withdrawalIndex uint64, priorWithdrawals []*cltypes.Withdrawal) ([]*cltypes.Withdrawal, uint64, uint64, error) {
	epoch := Epoch(b)
	cfg := b.BeaconConfig()

	builders := b.GetBuilders()
	if builders == nil {
		log.Warn("GetBuildersSweepWithdrawals: builders is nil")
		return nil, withdrawalIndex, 0, nil
	}

	buildersLen := builders.Len()
	if buildersLen == 0 {
		return nil, withdrawalIndex, 0, nil
	}
	buildersLimit := min(buildersLen, int(cfg.MaxBuildersPerWithdrawalsSweep))
	withdrawalsLimit := int(cfg.MaxWithdrawalsPerPayload) - 1
	if len(priorWithdrawals) > withdrawalsLimit {
		log.Warn("GetBuildersSweepWithdrawals: prior withdrawals exceed limit", "prior", len(priorWithdrawals), "limit", withdrawalsLimit)
		return []*cltypes.Withdrawal{}, withdrawalIndex, 0, nil
	}

	var processedCount uint64
	var withdrawals []*cltypes.Withdrawal
	builderIndex := b.GetNextWithdrawalBuilderIndex()
	if builderIndex >= uint64(buildersLen) {
		return nil, withdrawalIndex, 0, fmt.Errorf("GetBuildersSweepWithdrawals: next_withdrawal_builder_index %d out of range (builders length %d)", builderIndex, buildersLen)
	}

	for range buildersLimit {
		if len(priorWithdrawals)+len(withdrawals) >= withdrawalsLimit {
			break
		}

		builder := builders.Get(int(builderIndex))
		if builder != nil {
			balance := getBuilderBalanceAfterWithdrawals(builder.Balance, builderIndex, priorWithdrawals, withdrawals)
			if builder.WithdrawableEpoch <= epoch && balance > 0 {
				withdrawals = append(withdrawals, &cltypes.Withdrawal{
					Index:     withdrawalIndex,
					Validator: ConvertBuilderIndexToValidatorIndex(builderIndex),
					Address:   builder.ExecutionAddress,
					Amount:    balance,
				})
				withdrawalIndex++
			}
		}

		builderIndex = (builderIndex + 1) % uint64(buildersLen)
		processedCount++
	}

	return withdrawals, withdrawalIndex, processedCount, nil
}

// GetNextSyncCommitteeIndices returns the sync committee indices, with possible duplicates,
// for the next sync committee.
// [Modified in Gloas:EIP7732]
func GetNextSyncCommitteeIndices(b *CachingBeaconState) ([]uint64, error) {
	conf := b.BeaconConfig()
	epoch := Epoch(b) + 1

	mixPosition := (epoch + conf.EpochsPerHistoricalVector - conf.MinSeedLookahead - 1) %
		conf.EpochsPerHistoricalVector
	mix := b.GetRandaoMix(int(mixPosition))
	seed := shuffling.GetSeed(mix, epoch, conf.DomainSyncCommittee)

	indices := b.GetActiveValidatorsIndices(epoch)
	if len(indices) == 0 {
		return nil, fmt.Errorf("cannot compute next sync committee: %w at epoch %d", ErrNoActiveValidators, epoch)
	}
	return shuffling.ComputeBalanceWeightedSelection(b.BeaconState, indices, seed, conf.SyncCommitteeSize, true)
}
