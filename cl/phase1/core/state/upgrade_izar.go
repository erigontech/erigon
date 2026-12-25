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

	legacyPubkeys := b.legacyValidatorPubkeys()
	validators, err := b.computeIzarValidators(b.selfPQRegistrations(), legacyPubkeys)
	if err != nil {
		return fmt.Errorf("UpgradeToIzar: %w", err)
	}
	if err := b.processIzarConsolidations(validators, legacyPubkeys); err != nil {
		return fmt.Errorf("UpgradeToIzar: %w", err)
	}
	pendingDeposits := b.computeIzarPendingDeposits(validators)
	pendingPartialWithdrawals := b.computeIzarPendingPartialWithdrawals(validators, legacyPubkeys)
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
	b.SetPendingPartialWithdrawals(pendingPartialWithdrawals)
	b.SetPendingConsolidations(solid.NewPendingConsolidationList(cfg))
	b.SetBuilderPendingPayments(builderPendingPayments)
	b.SetBuilderPendingWithdrawals(builderPendingWithdrawals)
	if err := ProcessEffectiveBalanceUpdates(b); err != nil {
		return fmt.Errorf("UpgradeToIzar: %w", err)
	}
	if err := InitializeAttestingSets(b); err != nil {
		return fmt.Errorf("UpgradeToIzar: %w", err)
	}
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

// legacyValidatorPubkeys returns compute_legacy_xmss_pubkey of each validator, in registry order.
func (b *CachingBeaconState) legacyValidatorPubkeys() []common.Bytes40 {
	keys := make([]common.Bytes40, b.ValidatorLength())
	for index, validator := range b.ValidatorSet().All(0, b.ValidatorLength()) {
		keys[index] = ComputeLegacyXMSSPubkey(validator.PublicKey())
	}
	return keys
}

func (b *CachingBeaconState) selfPQRegistrations() map[uint64]*solid.ValidatorPQRegistration {
	finalizedSlot := b.FinalizedCheckpoint().Epoch * b.BeaconConfig().SlotsPerEpoch
	registrations := map[uint64]*solid.ValidatorPQRegistration{}
	b.GetValidatorPQRegistrations().Range(func(_ int, registration *solid.ValidatorPQRegistration, _ int) bool {
		if registration.Slot <= finalizedSlot && registration.TargetIndex == registration.ValidatorIndex {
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

func (b *CachingBeaconState) processIzarConsolidations(validators []solid.Validator, legacyPubkeys []common.Bytes40) error {
	cfg := b.BeaconConfig()
	epoch := Epoch(b.BeaconState)
	finalizedSlot := b.FinalizedCheckpoint().Epoch * cfg.SlotsPerEpoch

	var consolidations [][2]uint64
	b.GetPendingConsolidations().Range(func(_ int, pending *solid.PendingConsolidation, _ int) bool {
		consolidations = append(consolidations, [2]uint64{pending.SourceIndex, pending.TargetIndex})
		return true
	})
	var err error
	b.GetValidatorPQRegistrations().Range(func(_ int, registration *solid.ValidatorPQRegistration, _ int) bool {
		if registration.Slot > finalizedSlot || registration.TargetIndex == registration.ValidatorIndex {
			return true
		}
		var source solid.ValidatorView
		if source, err = b.ValidatorForValidatorIndex(int(registration.ValidatorIndex)); err != nil {
			return false
		}
		if source.ExitEpoch() == cfg.FarFutureEpoch {
			consolidations = append(consolidations, [2]uint64{registration.ValidatorIndex, registration.TargetIndex})
		}
		return true
	})
	if err != nil {
		return err
	}

	lockedBalances := map[uint64]uint64{}
	b.GetPendingPartialWithdrawals().Range(func(_ int, withdrawal *solid.PendingPartialWithdrawal, _ int) bool {
		lockedBalances[withdrawal.ValidatorIndex] += withdrawal.Amount
		return true
	})

	for _, consolidation := range consolidations {
		sourceIndex, targetIndex := consolidation[0], consolidation[1]
		source, err := b.ValidatorForValidatorIndex(int(sourceIndex))
		if err != nil {
			return err
		}
		target, err := b.ValidatorForValidatorIndex(int(targetIndex))
		if err != nil {
			return err
		}
		if source.ActivationEpoch() > epoch || source.Slashed() || target.ExitEpoch() != cfg.FarFutureEpoch ||
			validators[targetIndex].XMSSPublicKey() == legacyPubkeys[targetIndex] {
			continue
		}
		targetBalance, err := b.ValidatorBalance(int(targetIndex))
		if err != nil {
			return err
		}
		sourceBalance, err := b.ValidatorBalance(int(sourceIndex))
		if err != nil {
			return err
		}
		sweepThreshold := validators[targetIndex].MaxEffectiveBalance()
		amount := min(sweepThreshold-min(sweepThreshold, targetBalance), sourceBalance-min(sourceBalance, lockedBalances[sourceIndex]))
		if err := DecreaseBalance(b, sourceIndex, amount); err != nil {
			return err
		}
		if err := IncreaseBalance(b, targetIndex, amount); err != nil {
			return err
		}
	}
	return nil
}

func (b *CachingBeaconState) computeIzarValidators(registered map[uint64]*solid.ValidatorPQRegistration, legacyPubkeys []common.Bytes40) ([]solid.Validator, error) {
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
			var err error
			if sweepThreshold, err = b.upgradeSweepThreshold(registration); err != nil {
				return nil, err
			}
		} else {
			pubkey = legacyPubkeys[index]
			vrfRoot = ComputeLegacyVrfRoot(validator.PublicKey())
			sweepThreshold = getMaxEffectiveBalanceElectra(validator, cfg)
		}
		if pubkey == legacyPubkeys[index] && !validator.Slashed() && withdrawableEpoch >= epoch {
			delayedEpoch := epoch + cfg.UnregisteredValidatorWithdrawabilityDelay
			if exitEpoch != cfg.FarFutureEpoch {
				delayedEpoch = max(withdrawableEpoch, delayedEpoch)
			}
			exitEpoch, withdrawableEpoch = min(exitEpoch, epoch), delayedEpoch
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
	return validators, nil
}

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

func (b *CachingBeaconState) computeIzarPendingPartialWithdrawals(validators []solid.Validator, legacyPubkeys []common.Bytes40) *solid.ListSSZ[*solid.PendingPartialWithdrawal] {
	withdrawals := solid.NewPendingWithdrawalList(b.BeaconConfig())
	b.GetPendingPartialWithdrawals().Range(func(_ int, withdrawal *solid.PendingPartialWithdrawal, _ int) bool {
		if validators[withdrawal.ValidatorIndex].XMSSPublicKey() != legacyPubkeys[withdrawal.ValidatorIndex] {
			withdrawals.Append(withdrawal)
		}
		return true
	})
	return withdrawals
}

func (b *CachingBeaconState) builderPQRegistrations() map[common.Bytes48]common.Bytes40 {
	cfg := b.BeaconConfig()
	notExiting := map[common.Bytes48]struct{}{}
	b.GetBuilders().Range(func(_ int, builder *cltypes.Builder, _ int) bool {
		if builder.WithdrawableEpoch == cfg.FarFutureEpoch {
			notExiting[builder.Pubkey] = struct{}{}
		}
		return true
	})
	registered := map[common.Bytes48]common.Bytes40{}
	b.GetBuilderPQRegistrations().Range(func(_ int, registration *solid.BuilderPQRegistration, _ int) bool {
		if _, ok := notExiting[registration.BuilderPubkey]; ok {
			registered[registration.BuilderPubkey] = registration.PQData
		}
		return true
	})
	return registered
}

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
