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
	"fmt"
	"maps"
	"slices"
	"sort"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

// UpgradeToIzar is upgrade_to_izar.
func (b *CachingBeaconState) UpgradeToIzar() error {
	b.previousStateRoot = common.Hash{}
	epoch := Epoch(b.BeaconState)
	cfg := b.BeaconConfig()

	b.removeUnfinalizedPQRegistrations()
	legacyPubkeys := b.legacyValidatorPubkeys()
	registrations := b.selfPQRegistrations(legacyPubkeys)
	sweepThresholds, err := b.processValidatorPQRegistrations(registrations)
	if err != nil {
		return fmt.Errorf("UpgradeToIzar: %w", err)
	}
	validators := b.computeIzarValidators(registrations, sweepThresholds, legacyPubkeys)
	pendingDeposits := b.computeIzarPendingDeposits(validators)
	registeredBuilders := b.builderPQRegistrations()
	builders := b.computeIzarBuilders(registeredBuilders)
	builderPendingPayments := b.computeIzarBuilderPendingPayments(registeredBuilders)
	builderPendingWithdrawals := b.computeIzarBuilderPendingWithdrawals(registeredBuilders)

	forkData := b.Fork()
	forkData.Epoch = epoch
	forkData.PreviousVersion = forkData.CurrentVersion
	forkData.CurrentVersion = utils.Uint32ToBytes4(uint32(cfg.IzarForkVersion))
	b.SetFork(forkData)

	b.SetVersion(clparams.IzarVersion)
	for _, validator := range validators {
		b.BeaconState.AppendValidator(validator)
	}
	b.rebuildPubkeyIndex()
	b.SetBuilders(builders)
	b.SetPendingDeposits(pendingDeposits)
	b.SetBuilderPendingPayments(builderPendingPayments)
	b.SetBuilderPendingWithdrawals(builderPendingWithdrawals)
	b.SetValidatorPreregistrations(solid.NewStaticProgressiveListSSZ[*solid.ValidatorPreregistration](clparams.PreregistrationsLimit, new(solid.ValidatorPreregistration).EncodingSizeSSZ()))
	b.SetBuilderPreregistrations(solid.NewStaticProgressiveListSSZ[*solid.BuilderPreregistration](clparams.PreregistrationsLimit, new(solid.BuilderPreregistration).EncodingSizeSSZ()))
	if err := b.reinitCaches(nil); err != nil {
		return fmt.Errorf("UpgradeToIzar: %w", err)
	}

	if err := b.redrawIzarProposerLookahead(epoch); err != nil {
		return fmt.Errorf("UpgradeToIzar: %w", err)
	}
	if err := b.redrawIzarPtcWindow(epoch); err != nil {
		return fmt.Errorf("UpgradeToIzar: %w", err)
	}

	log.Debug("Upgrade to Izar complete")
	return nil
}

// removeUnfinalizedPQRegistrations is remove_unfinalized_pq_registrations.
func (b *CachingBeaconState) removeUnfinalizedPQRegistrations() {
	cfg := b.BeaconConfig()
	finalizedSlot := b.FinalizedCheckpoint().Epoch * cfg.SlotsPerEpoch

	validatorRegistrations := solid.NewValidatorPQRegistrationList(cfg.ValidatorRegistryLimit)
	b.GetValidatorPQRegistrations().Range(func(_ int, registration *solid.ValidatorPQRegistration, _ int) bool {
		if registration.Slot <= finalizedSlot {
			validatorRegistrations.Append(registration)
		}
		return true
	})
	b.SetValidatorPQRegistrations(validatorRegistrations)

	builderRegistrations := solid.NewBuilderPQRegistrationList(cfg.BuilderRegistryLimit)
	b.GetBuilderPQRegistrations().Range(func(_ int, registration *solid.BuilderPQRegistration, _ int) bool {
		if registration.Slot <= finalizedSlot {
			builderRegistrations.Append(registration)
		}
		return true
	})
	b.SetBuilderPQRegistrations(builderRegistrations)
}

// legacyValidatorPubkeys returns compute_legacy_xmss_pubkey of each validator, in registry order.
func (b *CachingBeaconState) legacyValidatorPubkeys() []common.Bytes40 {
	keys := make([]common.Bytes40, b.ValidatorLength())
	for index, validator := range b.ValidatorSet().All(0, b.ValidatorLength()) {
		keys[index] = ComputeLegacyXMSSPubkey(validator.PublicKey())
	}
	return keys
}

// selfPQRegistrations is get_validator_pq_registrations, keyed by validator index.
func (b *CachingBeaconState) selfPQRegistrations(legacyPubkeys []common.Bytes40) map[uint64]*solid.ValidatorPQRegistration {
	legacy := make(map[common.Bytes40]struct{}, len(legacyPubkeys))
	for _, key := range legacyPubkeys {
		legacy[key] = struct{}{}
	}
	registrations := map[uint64]*solid.ValidatorPQRegistration{}
	b.GetValidatorPQRegistrations().Range(func(_ int, registration *solid.ValidatorPQRegistration, _ int) bool {
		if _, isLegacy := legacy[common.Bytes40(registration.PQData[:40])]; registration.TargetIndex == registration.ValidatorIndex && !isLegacy {
			registrations[registration.ValidatorIndex] = registration
		}
		return true
	})
	return registrations
}

// upgradeSweepThreshold is get_upgrade_sweep_threshold.
func (b *CachingBeaconState) upgradeSweepThreshold(registration *solid.ValidatorPQRegistration) (uint64, error) {
	cfg := b.BeaconConfig()
	validator, err := b.ValidatorForValidatorIndex(int(registration.ValidatorIndex))
	if err != nil {
		return 0, err
	}
	sweepThreshold := uint64(registration.SweepThreshold) * cfg.EffectiveBalanceIncrement
	if sweepThreshold < cfg.MinActivationBalance || sweepThreshold > cfg.MaxEffectiveBalanceIzar {
		sweepThreshold = getMaxEffectiveBalanceElectra(validator, cfg)
	}
	return max(sweepThreshold, validator.EffectiveBalance()), nil
}

// consolidationTargets is get_consolidation_targets. It returns source and target pairs.
func (b *CachingBeaconState) consolidationTargets(registered map[uint64]*solid.ValidatorPQRegistration) ([][2]uint64, error) {
	epoch := Epoch(b.BeaconState)
	var registrations []*solid.ValidatorPQRegistration
	b.GetValidatorPQRegistrations().Range(func(_ int, registration *solid.ValidatorPQRegistration, _ int) bool {
		registrations = append(registrations, registration)
		return true
	})
	sort.SliceStable(registrations, func(i, j int) bool {
		if registrations[i].Slot != registrations[j].Slot {
			return registrations[i].Slot < registrations[j].Slot
		}
		return registrations[i].ValidatorIndex < registrations[j].ValidatorIndex
	})

	var consolidations [][2]uint64
	for _, registration := range registrations {
		if registration.TargetIndex == registration.ValidatorIndex {
			continue
		}
		if _, ok := registered[registration.TargetIndex]; !ok {
			continue
		}
		source, err := b.ValidatorForValidatorIndex(int(registration.ValidatorIndex))
		if err != nil {
			return nil, err
		}
		if source.ActivationEpoch() > epoch {
			continue
		}
		consolidations = append(consolidations, [2]uint64{registration.ValidatorIndex, registration.TargetIndex})
	}

	var err error
	b.GetPendingConsolidations().Range(func(_ int, pending *solid.PendingConsolidation, _ int) bool {
		var source solid.ValidatorView
		if source, err = b.ValidatorForValidatorIndex(int(pending.SourceIndex)); err != nil {
			return false
		}
		if source.Slashed() {
			return true
		}
		if _, ok := registered[pending.TargetIndex]; !ok {
			return true
		}
		consolidations = append(consolidations, [2]uint64{pending.SourceIndex, pending.TargetIndex})
		return true
	})
	return consolidations, err
}

// applyUpgradeConsolidation is apply_upgrade_consolidation.
func (b *CachingBeaconState) applyUpgradeConsolidation(source, target, amount uint64) error {
	if err := IncreaseBalance(b, target, amount); err != nil {
		return err
	}
	if err := DecreaseBalance(b, source, amount); err != nil {
		return err
	}
	validator, err := b.ValidatorForValidatorIndex(int(source))
	if err != nil {
		return err
	}
	balance, err := b.ValidatorBalance(int(source))
	if err != nil {
		return err
	}
	floored := balance - balance%b.BeaconConfig().EffectiveBalanceIncrement
	return b.SetEffectiveBalanceForValidatorAtIndex(int(source), min(validator.EffectiveBalance(), floored))
}

// processValidatorPQRegistrations is process_validator_pq_registrations. It returns the sweep thresholds.
func (b *CachingBeaconState) processValidatorPQRegistrations(registered map[uint64]*solid.ValidatorPQRegistration) (map[uint64]uint64, error) {
	sweepThresholds := make(map[uint64]uint64, len(registered))
	for index, registration := range registered {
		threshold, err := b.upgradeSweepThreshold(registration)
		if err != nil {
			return nil, err
		}
		sweepThresholds[index] = threshold
	}

	consolidations, err := b.consolidationTargets(registered)
	if err != nil {
		return nil, err
	}
	sources := map[uint64]struct{}{}
	targets := map[uint64]struct{}{}
	for _, consolidation := range consolidations {
		source, target := consolidation[0], consolidation[1]
		sources[source] = struct{}{}
		targetBalance, err := b.ValidatorBalance(int(target))
		if err != nil {
			return nil, err
		}
		if targetBalance >= sweepThresholds[target] {
			continue
		}
		sourceBalance, err := b.ValidatorBalance(int(source))
		if err != nil {
			return nil, err
		}
		if err := b.applyUpgradeConsolidation(source, target, min(sourceBalance, sweepThresholds[target]-targetBalance)); err != nil {
			return nil, err
		}
		targets[target] = struct{}{}
	}

	pendingConsolidations := solid.NewPendingConsolidationList(b.BeaconConfig())
	b.GetPendingConsolidations().Range(func(_ int, pending *solid.PendingConsolidation, _ int) bool {
		if _, ok := sources[pending.SourceIndex]; !ok {
			pendingConsolidations.Append(pending)
		}
		return true
	})
	b.SetPendingConsolidations(pendingConsolidations)

	increment := b.BeaconConfig().EffectiveBalanceIncrement
	for _, target := range slices.Sorted(maps.Keys(targets)) {
		balance, err := b.ValidatorBalance(int(target))
		if err != nil {
			return nil, err
		}
		if err := b.SetEffectiveBalanceForValidatorAtIndex(int(target), balance-balance%increment); err != nil {
			return nil, err
		}
	}
	// The builder payment quorum of the upgrade counts the consolidated effective balances.
	b.totalActiveBalanceCache = nil
	return sweepThresholds, nil
}

// computeIzarValidators is compute_validators.
func (b *CachingBeaconState) computeIzarValidators(registered map[uint64]*solid.ValidatorPQRegistration, sweepThresholds map[uint64]uint64, legacyPubkeys []common.Bytes40) []solid.Validator {
	cfg := b.BeaconConfig()
	epoch := Epoch(b.BeaconState)
	validators := make([]solid.Validator, 0, b.ValidatorLength())
	for index, validator := range b.ValidatorSet().All(0, b.ValidatorLength()) {
		var (
			pubkey                       common.Bytes40
			vrfRoot                      common.Bytes40
			sweepThreshold               uint64
			exitEpoch, withdrawableEpoch = validator.ExitEpoch(), validator.WithdrawableEpoch()
		)
		if registration, ok := registered[uint64(index)]; ok {
			pubkey = common.Bytes40(registration.PQData[:40])
			vrfRoot = common.Bytes40(registration.PQData[40:])
			sweepThreshold = sweepThresholds[uint64(index)]
		} else {
			pubkey = legacyPubkeys[index]
			vrfRoot = ComputeLegacyVrfRoot(validator.PublicKey())
			sweepThreshold = getMaxEffectiveBalanceElectra(validator, cfg)
			exitEpoch = min(exitEpoch, epoch)
			if !validator.Slashed() {
				withdrawableEpoch = min(withdrawableEpoch, epoch+cfg.UnregisteredValidatorWithdrawabilityDelay)
			}
		}
		var executionAddress common.Address
		if HasExecutionWithdrawalCredential(validator, cfg) {
			credentials := validator.WithdrawalCredentials()
			executionAddress = common.Address(credentials[12:])
		}
		post := solid.NewValidatorPQ()
		post.SetPublicKey(PadXMSSPubkey(pubkey))
		post.SetVrfRoot(vrfRoot)
		post.SetExecutionAddress(executionAddress)
		post.SetMaxEffectiveBalance(sweepThreshold)
		post.SetEffectiveBalance(validator.EffectiveBalance())
		post.SetSlashed(validator.Slashed())
		post.SetActivationEligibilityEpoch(validator.ActivationEligibilityEpoch())
		post.SetActivationEpoch(validator.ActivationEpoch())
		post.SetExitEpoch(exitEpoch)
		post.SetWithdrawableEpoch(withdrawableEpoch)
		validators = append(validators, post)
	}
	return validators
}

// computeIzarPendingDeposits is compute_pending_deposits. It must run before the registry changes.
func (b *CachingBeaconState) computeIzarPendingDeposits(validators []solid.Validator) *solid.ListSSZ[*solid.PendingDeposit] {
	pendingDeposits := solid.NewPendingDepositList(b.BeaconConfig())
	b.GetPendingDeposits().Range(func(_ int, deposit *solid.PendingDeposit, _ int) bool {
		pubkey := deposit.PubKey
		if index, ok := b.ValidatorIndexByPubkey(deposit.PubKey); ok {
			pubkey = validators[index].PublicKey()
		} else if !IsLegacyPubkey(deposit.PubKey) {
			return true
		}
		pendingDeposits.Append(&solid.PendingDeposit{
			PubKey:                pubkey,
			WithdrawalCredentials: deposit.WithdrawalCredentials,
			Amount:                deposit.Amount,
			Signature:             deposit.Signature,
			Slot:                  deposit.Slot,
		})
		return true
	})
	return pendingDeposits
}

// builderPQRegistrations is get_builder_pq_registrations, as a map from builder pubkey to XMSS key.
func (b *CachingBeaconState) builderPQRegistrations() map[common.Bytes48]common.Bytes40 {
	legacy := map[common.Bytes40]struct{}{}
	b.GetBuilders().Range(func(_ int, builder *cltypes.Builder, _ int) bool {
		legacy[ComputeLegacyXMSSPubkey(builder.Pubkey)] = struct{}{}
		return true
	})
	registered := map[common.Bytes48]common.Bytes40{}
	b.GetBuilderPQRegistrations().Range(func(_ int, registration *solid.BuilderPQRegistration, _ int) bool {
		if _, isLegacy := legacy[registration.PQData]; !isLegacy {
			registered[registration.BuilderPubkey] = registration.PQData
		}
		return true
	})
	return registered
}

// computeIzarBuilders is compute_builders.
func (b *CachingBeaconState) computeIzarBuilders(registered map[common.Bytes48]common.Bytes40) *solid.ListSSZ[*cltypes.Builder] {
	cfg := b.BeaconConfig()
	epoch := Epoch(b.BeaconState)
	builders := solid.NewStaticListSSZ[*cltypes.Builder](int(cfg.BuilderRegistryLimit), cltypes.BuilderEncodingSize(clparams.IzarVersion))
	b.GetBuilders().Range(func(_ int, builder *cltypes.Builder, _ int) bool {
		pubkey, ok := registered[builder.Pubkey]
		withdrawableEpoch := builder.WithdrawableEpoch
		if !ok {
			pubkey = ComputeLegacyXMSSPubkey(builder.Pubkey)
			withdrawableEpoch = min(withdrawableEpoch, epoch)
		}
		post := &cltypes.Builder{
			Pubkey:            PadXMSSPubkey(pubkey),
			Version:           builder.Version,
			ExecutionAddress:  builder.ExecutionAddress,
			Balance:           builder.Balance,
			DepositEpoch:      builder.DepositEpoch,
			WithdrawableEpoch: withdrawableEpoch,
		}
		post.SetStateVersion(clparams.IzarVersion)
		builders.Append(post)
		return true
	})
	return builders
}

func (b *CachingBeaconState) isUnregisteredBuilderPayment(payment *cltypes.BuilderPendingPayment, registered map[common.Bytes48]common.Bytes40) bool {
	_, ok := registered[b.GetBuilders().Get(int(payment.Withdrawal.BuilderIndex)).Pubkey]
	return !ok
}

// computeIzarBuilderPendingPayments is compute_builder_pending_payments.
func (b *CachingBeaconState) computeIzarBuilderPendingPayments(registered map[common.Bytes48]common.Bytes40) *solid.VectorSSZ[*cltypes.BuilderPendingPayment] {
	pre := b.GetBuilderPendingPayments()
	payments := solid.NewVectorSSZ[*cltypes.BuilderPendingPayment](pre.Length())
	for i := range pre.Length() {
		payment := pre.Get(i)
		if payment.Withdrawal.Amount != 0 && b.isUnregisteredBuilderPayment(payment, registered) {
			payment = &cltypes.BuilderPendingPayment{Withdrawal: &cltypes.BuilderPendingWithdrawal{}}
		}
		payments.Set(i, payment)
	}
	return payments
}

// computeIzarBuilderPendingWithdrawals is compute_builder_pending_withdrawals.
func (b *CachingBeaconState) computeIzarBuilderPendingWithdrawals(registered map[common.Bytes48]common.Bytes40) *solid.ListSSZ[*cltypes.BuilderPendingWithdrawal] {
	cfg := b.BeaconConfig()
	withdrawals := solid.NewStaticListSSZ[*cltypes.BuilderPendingWithdrawal](int(cfg.BuilderPendingWithdrawalsLimit), new(cltypes.BuilderPendingWithdrawal).EncodingSizeSSZ())
	b.GetBuilderPendingWithdrawals().Range(func(_ int, withdrawal *cltypes.BuilderPendingWithdrawal, _ int) bool {
		withdrawals.Append(withdrawal)
		return true
	})
	quorum := b.GetBuilderPaymentQuorumThreshold()
	payments := b.GetBuilderPendingPayments()
	for i := range payments.Length() {
		payment := payments.Get(i)
		if payment.Withdrawal.Amount == 0 {
			continue
		}
		if b.isUnregisteredBuilderPayment(payment, registered) && payment.Weight >= quorum {
			withdrawals.Append(payment.Withdrawal)
		}
	}
	return withdrawals
}

func (b *CachingBeaconState) redrawIzarProposerLookahead(epoch uint64) error {
	cfg := b.BeaconConfig()
	lookahead := solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch))
	for i := range cfg.MinSeedLookahead + 1 {
		proposers, err := b.GetBeaconProposerIndices(epoch + i)
		if err != nil {
			return err
		}
		for j, proposer := range proposers {
			lookahead.Set(int(i*cfg.SlotsPerEpoch)+j, proposer)
		}
	}
	b.SetProposerLookahead(lookahead)
	return nil
}

func (b *CachingBeaconState) redrawIzarPtcWindow(epoch uint64) error {
	cfg := b.BeaconConfig()
	window := b.GetPtcWindow()
	for offset := int(cfg.SlotsPerEpoch); offset < window.Length(); offset++ {
		ptc, err := b.ComputePTC(epoch*cfg.SlotsPerEpoch + uint64(offset) - cfg.SlotsPerEpoch)
		if err != nil {
			return err
		}
		committee := solid.NewUint64VectorSSZ(len(ptc))
		for j, index := range ptc {
			committee.Set(j, index)
		}
		window.Set(offset, committee)
	}
	b.SetPtcWindow(window)
	return nil
}
