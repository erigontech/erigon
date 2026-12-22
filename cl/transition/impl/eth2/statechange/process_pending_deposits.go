package statechange

import (
	"errors"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/monitor"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/math"
)

func ProcessPendingDeposits(s abstract.BeaconState) error {
	defer monitor.ObserveElaspedTime(monitor.ProcessPendingDepositsTime).End()

	nextEpoch := s.Slot()/s.BeaconConfig().SlotsPerEpoch + 1
	var churnLimit uint64
	if s.Version() >= clparams.GloasVersion {
		churnLimit = state.GetActivationChurnLimit(s)
	} else {
		churnLimit = state.GetActivationExitChurnLimit(s)
	}
	availableForProcessing, overflow := math.SafeAdd(s.GetDepositBalanceToConsume(), churnLimit)
	if overflow {
		return errors.New("pending deposit churn limit overflow")
	}
	var (
		processAmount       = uint64(0)
		nextDepositIndex    = 0
		depositToPostpone   = []*solid.PendingDeposit{}
		isChurnLimitReached = false
		finalizedSlot       = s.FinalizedCheckpoint().Epoch * s.BeaconConfig().SlotsPerEpoch
		applyErr            error
	)
	s.GetPendingDeposits().Range(func(i int, d *solid.PendingDeposit, length int) bool {
		// Do not process deposit requests if Eth1 bridge deposits are not yet applied.
		if s.Version() < clparams.FuluVersion && d.Slot > s.BeaconConfig().GenesisSlot && s.Eth1DepositIndex() < s.GetDepositRequestsStartIndex() {
			return false
		}
		// Check if deposit has been finalized, otherwise, stop processing.
		if d.Slot > finalizedSlot {
			return false
		}
		// Check if number of processed deposits has not reached the limit, otherwise, stop processing.
		if nextDepositIndex >= int(s.BeaconConfig().MaxPendingDepositsPerEpoch) {
			return false
		}
		isValidatorExited := false
		isValidatorWithdrawn := false
		if vindex, exist := s.ValidatorIndexByPubkey(depositPubkey(s, d)); exist {
			validator := s.ValidatorSet().Get(int(vindex))
			isValidatorExited = validator.ExitEpoch() < s.BeaconConfig().FarFutureEpoch
			isValidatorWithdrawn = validator.WithdrawableEpoch() < nextEpoch
		}

		switch {
		case isValidatorWithdrawn:
			// Deposited balance will never become active. Increase balance but do not consume churn
			if applyErr = applyPendingDeposit(s, d); applyErr != nil {
				return false
			}
		case isValidatorExited:
			// Validator is exiting, postpone the deposit until after withdrawable epoch
			depositToPostpone = append(depositToPostpone, d)
		default:
			// Check if deposit fits in the churn, otherwise, do no more deposit processing in this epoch.
			nextAmount, overflow := math.SafeAdd(processAmount, d.Amount)
			if overflow {
				applyErr = errors.New("pending deposit amount overflow")
				return false
			}
			isChurnLimitReached = nextAmount > availableForProcessing
			if isChurnLimitReached {
				return false
			}
			// Consume churn and apply deposit.
			processAmount = nextAmount
			if applyErr = applyPendingDeposit(s, d); applyErr != nil {
				return false
			}
		}
		nextDepositIndex++
		return true
	})
	if applyErr != nil {
		return applyErr
	}

	// update pending deposits. [nextDepositIndex:] + [postponed]
	newPendingDeposits := s.GetPendingDeposits().ShallowCopy()
	newPendingDeposits.Cut(nextDepositIndex)
	for _, d := range depositToPostpone {
		newPendingDeposits.Append(d)
	}
	s.SetPendingDeposits(newPendingDeposits)

	// Accumulate churn only if the churn limit has been hit.
	if isChurnLimitReached {
		s.SetDepositBalanceToConsume(availableForProcessing - processAmount)
	} else {
		s.SetDepositBalanceToConsume(0)
	}
	return nil
}

// depositPubkey returns the key that a deposit is for, in the form of the validator pubkey index.
func depositPubkey(s abstract.BeaconState, d *solid.PendingDeposit) common.Bytes48 {
	if s.Version() >= clparams.IzarVersion {
		return state.PadXMSSPubkey(state.ComputeDepositPubkey(d.PubKey, d.WithdrawalCredentials))
	}
	return d.PubKey
}

func applyPendingDeposit(s abstract.BeaconState, d *solid.PendingDeposit) error {
	pubkey := depositPubkey(s, d)
	vindex, exist := s.ValidatorIndexByPubkey(pubkey)
	if !exist {
		if s.Version().IsHezeLineage() && d.WithdrawalCredentials[0] == byte(s.BeaconConfig().BLSWithdrawalPrefixByte) {
			return nil
		}
		if s.Version() >= clparams.IzarVersion {
			return applyPendingDepositPQ(s, d, pubkey)
		}
		if valid, _ := IsValidDepositSignature(&cltypes.DepositData{
			PubKey:                d.PubKey,
			WithdrawalCredentials: d.WithdrawalCredentials,
			Amount:                d.Amount,
			Signature:             d.Signature,
		}, s.BeaconConfig()); valid {
			return AddValidatorToRegistry(s, d.PubKey, common.Bytes40{}, d.WithdrawalCredentials, d.Amount)
		}
		return nil
	}
	// increase balance
	return state.IncreaseBalance(s, vindex, d.Amount)
}

// applyPendingDepositPQ adds a new validator without a signature check. A legacy-key validator can never sign, so
// it is exited at once without consuming exit churn.
func applyPendingDepositPQ(s abstract.BeaconState, d *solid.PendingDeposit, pubkey common.Bytes48) error {
	if err := AddValidatorToRegistry(s, pubkey, state.ComputeDepositVrfRoot(d), d.WithdrawalCredentials, d.Amount); err != nil {
		return err
	}
	if !state.IsLegacyPubkey(d.PubKey) {
		return nil
	}
	index, epoch := s.ValidatorLength()-1, state.Epoch(s)
	if err := s.SetExitEpochForValidatorAtIndex(index, epoch); err != nil {
		return err
	}
	return s.SetWithdrawableEpochForValidatorAtIndex(index, epoch+s.BeaconConfig().MinValidatorWithdrawabilityDelay)
}
