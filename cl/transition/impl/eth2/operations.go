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

package eth2

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/monitor"

	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
	"github.com/erigontech/erigon/cl/transition/machine"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"

	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/utils/bls"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/utils"
)

const (
	FullExitRequestAmount = 0
)

func invalidExecutionPayloadBid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", machine.ErrInvalidExecutionPayloadBid, fmt.Sprintf(format, args...))
}

func (imp *impl) FullValidate() bool {
	return imp.FullValidation
}

func (imp *impl) ProcessProposerSlashing(
	s abstract.BeaconState,
	propSlashing *cltypes.ProposerSlashing,
) error {
	h1 := propSlashing.Header1.Header
	h2 := propSlashing.Header2.Header

	if h1.Slot != h2.Slot {
		return fmt.Errorf("non-matching slots on proposer slashing: %d != %d", h1.Slot, h2.Slot)
	}

	if h1.ProposerIndex != h2.ProposerIndex {
		return fmt.Errorf(
			"non-matching proposer indices proposer slashing: %d != %d",
			h1.ProposerIndex,
			h2.ProposerIndex,
		)
	}

	if *h1 == *h2 {
		return errors.New("proposee slashing headers are the same")
	}

	proposer, err := s.ValidatorForValidatorIndex(int(h1.ProposerIndex))
	if err != nil {
		return err
	}
	if !proposer.IsSlashable(state.Epoch(s)) {
		return fmt.Errorf("proposer is not slashable: %v", proposer)
	}

	// Set whistleblower index to 0 so current proposer gets reward.
	pr, err := s.SlashValidator(h1.ProposerIndex, nil)
	if imp.BlockRewardsCollector != nil {
		imp.BlockRewardsCollector.ProposerSlashings += pr
	}
	return err
}

func validateIndexedAttestationForMode(s abstract.BeaconState, att *cltypes.IndexedAttestation, fullValidation bool) (bool, error) {
	if fullValidation {
		return state.IsValidIndexedAttestation(s, att)
	}
	inds := att.AttestingIndices
	if err := state.ValidateIndexedAttestationIndices(s.BeaconConfig(), s.Version(), inds); err != nil {
		return false, err
	}
	if last := inds.Get(inds.Length() - 1); last >= uint64(s.ValidatorLength()) {
		return false, fmt.Errorf("isValidIndexedAttestation: attesting index %d is out of range", last)
	}
	if s.Version() >= clparams.IzarVersion {
		if att.XMSSSignatures == nil || att.XMSSSignatures.Len() != inds.Length() {
			got := 0
			if att.XMSSSignatures != nil {
				got = att.XMSSSignatures.Len()
			}
			return false, fmt.Errorf("isValidIndexedAttestation: signature count %d does not match attesting indices count %d", got, inds.Length())
		}
	}
	return true, nil
}

func (imp *impl) ProcessAttesterSlashing(
	s abstract.BeaconState,
	attSlashing *cltypes.AttesterSlashing,
) error {
	att1 := attSlashing.Attestation_1
	att2 := attSlashing.Attestation_2

	if !cltypes.IsSlashableAttestationData(att1.Data, att2.Data) {
		return fmt.Errorf("attestation data not slashable: %+v; %+v", att1.Data, att2.Data)
	}

	valid, err := validateIndexedAttestationForMode(s, att1, imp.FullValidation)
	if err != nil {
		return fmt.Errorf("error calculating indexed attestation 1 validity: %w", err)
	}
	if !valid {
		return errors.New("invalid indexed attestation 1")
	}

	valid, err = validateIndexedAttestationForMode(s, att2, imp.FullValidation)
	if err != nil {
		return fmt.Errorf("error calculating indexed attestation 2 validity: %w", err)
	}
	if !valid {
		return errors.New("invalid indexed attestation 2")
	}
	return imp.SlashAttesters(s, attSlashing)
}

func (imp *impl) SlashAttesters(s abstract.BeaconState, attSlashing *cltypes.AttesterSlashing) error {
	slashedAny := false
	currentEpoch := state.GetEpochAtSlot(s.BeaconConfig(), s.Slot())
	for _, ind := range solid.IntersectionOfSortedSets(
		solid.IterableSSZ[uint64](attSlashing.Attestation_1.AttestingIndices),
		solid.IterableSSZ[uint64](attSlashing.Attestation_2.AttestingIndices),
	) {
		validator, err := s.ValidatorForValidatorIndex(int(ind))
		if err != nil {
			return err
		}
		if validator.IsSlashable(currentEpoch) {
			pr, err := s.SlashValidator(ind, nil)
			if err != nil {
				return fmt.Errorf("unable to slash validator: %d: %w", ind, err)
			}
			if imp.BlockRewardsCollector != nil {
				imp.BlockRewardsCollector.AttesterSlashings += pr
			}
			slashedAny = true
		}
	}

	if !slashedAny {
		return errors.New("no validators slashed")
	}
	return nil
}

func (imp *impl) ProcessDeposit(s abstract.BeaconState, deposit *cltypes.Deposit) error {
	if deposit == nil {
		return nil
	}
	if s.Version() >= clparams.FuluVersion {
		return errors.New("old-style deposits are not supported after Fulu")
	}
	depositLeaf, err := deposit.Data.HashSSZ()
	if err != nil {
		return err
	}
	depositIndex := s.Eth1DepositIndex()
	eth1Data := s.Eth1Data()
	rawProof := []common.Hash{}
	deposit.Proof.Range(func(_ int, l common.Hash, _ int) bool {
		rawProof = append(rawProof, l)
		return true
	})
	// Validate merkle proof for deposit leaf.
	if imp.FullValidation && !utils.IsValidMerkleBranch(
		depositLeaf,
		rawProof,
		s.BeaconConfig().DepositContractTreeDepth+1,
		depositIndex,
		eth1Data.Root,
	) {
		return errors.New("processDepositForAltair: Could not validate deposit root")
	}
	// Increment index
	s.SetEth1DepositIndex(depositIndex + 1)
	publicKey := deposit.Data.PubKey
	amount := deposit.Data.Amount
	// Check if pub key is in validator set
	validatorIndex, has := s.ValidatorIndexByPubkey(publicKey)
	if !has {
		// Check if the deposit is valid
		if valid, err := statechange.IsValidDepositSignature(deposit.Data, s.BeaconConfig()); err != nil {
			return err
		} else if !valid {
			return nil
		}
		// Append validator
		if s.Version() >= clparams.ElectraVersion {
			if err := statechange.AddValidatorToRegistry(s, publicKey, common.Bytes40{}, deposit.Data.WithdrawalCredentials, 0); err != nil {
				return err
			}
		} else {
			// Append validator and done
			return statechange.AddValidatorToRegistry(s, publicKey, common.Bytes40{}, deposit.Data.WithdrawalCredentials, amount)
		}
	}
	if s.Version() >= clparams.ElectraVersion {
		s.AppendPendingDeposit(&solid.PendingDeposit{
			PubKey:                publicKey,
			WithdrawalCredentials: deposit.Data.WithdrawalCredentials,
			Amount:                amount,
			Signature:             deposit.Data.Signature,
			Slot:                  s.BeaconConfig().GenesisSlot, // Use GENESIS_SLOT to distinguish from a pending deposit request
		})
		return nil
	} else {
		// Deneb and before: Increase the balance if exists already
		return state.IncreaseBalance(s, validatorIndex, amount)
	}
}

func GetPendingBalanceToWithdraw(s abstract.BeaconState, validatorIndex uint64) uint64 {
	ws := s.GetPendingPartialWithdrawals()
	balance := uint64(0)
	ws.Range(func(index int, withdrawal *solid.PendingPartialWithdrawal, length int) bool {
		if withdrawal.ValidatorIndex == validatorIndex {
			balance += withdrawal.Amount
		}
		return true
	})
	return balance
}

func IsVoluntaryExitApplicable(s abstract.BeaconState, voluntaryExit *cltypes.VoluntaryExit) error {
	currentEpoch := state.Epoch(s)

	// Exits must specify an epoch when they become valid; they are not valid before then
	if currentEpoch < voluntaryExit.Epoch {
		return errors.New("ProcessVoluntaryExit: exit is happening in the future")
	}

	if s.Version() >= clparams.GloasVersion && state.IsBuilderIndex(voluntaryExit.ValidatorIndex) {
		return errors.New("ProcessVoluntaryExit: builder index voluntary exits are not supported")
	}

	// Validator exit path
	validator, err := s.ValidatorForValidatorIndex(int(voluntaryExit.ValidatorIndex))
	if err != nil {
		return err
	}
	// Verify the validator is active
	if !validator.Active(currentEpoch) {
		return errors.New("ProcessVoluntaryExit: validator is not active")
	}
	// Verify exit has not been initiated
	if validator.ExitEpoch() != s.BeaconConfig().FarFutureEpoch {
		return errors.New(
			"ProcessVoluntaryExit: another exit for the same validator is already getting processed",
		)
	}
	// Verify the validator has been active long enough
	if currentEpoch < validator.ActivationEpoch()+s.BeaconConfig().ShardCommitteePeriod {
		return errors.New("ProcessVoluntaryExit: exit is happening too fast")
	}
	if s.Version() >= clparams.ElectraVersion {
		// Only exit validator if it has no pending withdrawals in the queue
		if b := GetPendingBalanceToWithdraw(s, voluntaryExit.ValidatorIndex); b > 0 {
			return fmt.Errorf("ProcessVoluntaryExit: validator has pending balance to withdraw: %d", b)
		}
	}
	return nil
}

// ProcessVoluntaryExit takes a voluntary exit and applies state transition.
func (imp *impl) ProcessVoluntaryExit(
	s abstract.BeaconState,
	signedVoluntaryExit *cltypes.SignedVoluntaryExit,
) error {
	// Sanity checks so that we know it is good.
	voluntaryExit := signedVoluntaryExit.VoluntaryExit
	err := IsVoluntaryExitApplicable(s, voluntaryExit)
	if err != nil {
		return err
	}

	// Do the exit (same process in slashing).
	return s.InitiateValidatorExit(voluntaryExit.ValidatorIndex)
}

// ProcessWithdrawals processes withdrawals by decreasing the balance of each validator
// and updating the next withdrawal index and validator index.
func (imp *impl) ProcessWithdrawals(
	s abstract.BeaconState,
	withdrawals *solid.ListSSZ[*cltypes.Withdrawal],
) error {
	// [Modified in Gloas:EIP7732]
	if s.Version() >= clparams.GloasVersion {
		return imp.processWithdrawalsGloas(s)
	}
	return imp.processWithdrawalsPreGloas(s, withdrawals)
}

// processWithdrawalsGloas implements the Gloas version of process_withdrawals.
// The payload parameter is removed; withdrawals are computed internally.
func (imp *impl) processWithdrawalsGloas(s abstract.BeaconState) error {
	// [Modified in Gloas:EIP7732] Return early if the parent block is empty.
	// Spec: if state.latest_block_hash != state.latest_execution_payload_bid.block_hash: return
	latestBlockHash := s.GetLatestBlockHash()
	bid := s.GetLatestExecutionPayloadBid()

	bidBlockHash := common.Hash{}
	if bid != nil {
		bidBlockHash = bid.BlockHash
	}
	if latestBlockHash != bidBlockHash {
		return nil
	}

	// Get expected withdrawals
	expected, err := state.GetExpectedWithdrawals(s, state.Epoch(s))
	if err != nil {
		return err
	}

	// Build a ListSSZ from expected withdrawals for applyWithdrawals
	withdrawalsList := solid.NewStaticListSSZ[*cltypes.Withdrawal](
		int(s.BeaconConfig().MaxWithdrawalsPerPayload),
		new(cltypes.Withdrawal).EncodingSizeSSZ(),
	)
	for _, w := range expected.Withdrawals {
		withdrawalsList.Append(w)
	}

	// Apply expected withdrawals
	if err := applyWithdrawals(s, withdrawalsList); err != nil {
		return err
	}

	// Update withdrawals fields in the state
	updateNextWithdrawalIndex(s, expected.Withdrawals)
	// [New in Gloas:EIP7732]
	updatePayloadExpectedWithdrawals(s, withdrawalsList)
	// [New in Gloas:EIP7732]
	updateBuilderPendingWithdrawals(s, expected.ProcessedBuilderWithdrawalsCount)
	updatePendingPartialWithdrawals(s, expected.ProcessedPartialWithdrawalsCount)
	// [New in Gloas:EIP7732]
	updateNextWithdrawalBuilderIndex(s, expected.ProcessedBuildersSweepCount)
	updateNextWithdrawalValidatorIndex(s, expected.Withdrawals)

	return nil
}

// processWithdrawalsPreGloas implements process_withdrawals for pre-Gloas versions.
func (imp *impl) processWithdrawalsPreGloas(
	s abstract.BeaconState,
	withdrawals *solid.ListSSZ[*cltypes.Withdrawal],
) error {
	// Check if full validation is required and verify expected withdrawals.
	expectedWithdrawals, err := state.GetExpectedWithdrawals(s, state.Epoch(s))
	if err != nil {
		return err
	}
	if imp.FullValidation {
		if len(expectedWithdrawals.Withdrawals) != withdrawals.Len() {
			return fmt.Errorf(
				"ProcessWithdrawals: expected %d withdrawals, but got %d",
				len(expectedWithdrawals.Withdrawals),
				withdrawals.Len(),
			)
		}
		if err := solid.RangeErr[*cltypes.Withdrawal](withdrawals, func(i int, w *cltypes.Withdrawal, _ int) error {
			if *expectedWithdrawals.Withdrawals[i] != *w {
				return fmt.Errorf("ProcessWithdrawals: withdrawal %d does not match expected withdrawal", i)
			}
			return nil
		}); err != nil {
			return err
		}
	}

	if err := applyWithdrawals(s, withdrawals); err != nil {
		return err
	}

	// Convert to slice for shared helper functions
	withdrawalSlice := make([]*cltypes.Withdrawal, withdrawals.Len())
	for i := 0; i < withdrawals.Len(); i++ {
		withdrawalSlice[i] = withdrawals.Get(i)
	}

	updateNextWithdrawalIndex(s, withdrawalSlice)
	if s.Version() >= clparams.ElectraVersion {
		updatePendingPartialWithdrawals(s, expectedWithdrawals.ProcessedPartialWithdrawalsCount)
	}
	updateNextWithdrawalValidatorIndex(s, withdrawalSlice)

	return nil
}

// updateNextWithdrawalIndex sets the next_withdrawal_index from the last withdrawal.
func updateNextWithdrawalIndex(s abstract.BeaconState, withdrawals []*cltypes.Withdrawal) {
	if len(withdrawals) > 0 {
		lastWithdrawalIndex := withdrawals[len(withdrawals)-1].Index
		s.SetNextWithdrawalIndex(lastWithdrawalIndex + 1)
	}
}

// updatePendingPartialWithdrawals removes the first processedCount entries from pending_partial_withdrawals.
// [New in Electra:EIP7251]
func updatePendingPartialWithdrawals(s abstract.BeaconState, processedCount uint64) {
	pending := s.GetPendingPartialWithdrawals()
	pending.Cut(int(processedCount))
	s.SetPendingPartialWithdrawals(pending)
}

// updateNextWithdrawalValidatorIndex advances next_withdrawal_validator_index based on processed_validators_sweep_count.
func updateNextWithdrawalValidatorIndex(s abstract.BeaconState, withdrawals []*cltypes.Withdrawal) {
	beaconConfig := s.BeaconConfig()
	numValidators := uint64(s.ValidatorLength())
	if uint64(len(withdrawals)) == beaconConfig.MaxWithdrawalsPerPayload {
		lastWithdrawalValidatorIndex := withdrawals[len(withdrawals)-1].Validator + 1
		s.SetNextWithdrawalValidatorIndex(lastWithdrawalValidatorIndex % numValidators)
	} else {
		nextIndex := s.NextWithdrawalValidatorIndex() + beaconConfig.MaxValidatorsPerWithdrawalsSweep
		s.SetNextWithdrawalValidatorIndex(nextIndex % numValidators)
	}
}

func applyWithdrawals(s abstract.BeaconState, withdrawals *solid.ListSSZ[*cltypes.Withdrawal]) error {
	builders := s.GetBuilders()
	buildersModified := false
	err := solid.RangeErr[*cltypes.Withdrawal](withdrawals, func(_ int, w *cltypes.Withdrawal, _ int) error {
		if w == nil {
			return nil
		}
		// [Modified in Gloas:EIP7732]
		if s.Version() >= clparams.GloasVersion && state.IsBuilderIndex(w.Validator) {
			builderIndex := state.ConvertValidatorIndexToBuilderIndex(w.Validator)
			if builders == nil || builderIndex >= uint64(builders.Len()) {
				buildersLen := 0
				if builders != nil {
					buildersLen = builders.Len()
				}
				return fmt.Errorf("applyWithdrawals: builder_index %d out of range (builders length %d)", builderIndex, buildersLen)
			}
			builder := builders.Get(int(builderIndex))
			if builder == nil {
				return fmt.Errorf("applyWithdrawals: builder_index %d is nil", builderIndex)
			}
			// Copy-on-write: create a new Builder to avoid mutating a shared pointer
			// (ShallowCopy shares *Builder pointers across state copies).
			newBuilder := *builder
			newBuilder.Balance -= min(w.Amount, newBuilder.Balance)
			builders.Set(int(builderIndex), &newBuilder)
			buildersModified = true
			return nil
		}
		return state.DecreaseBalance(s, w.Validator, w.Amount)
	})
	if err != nil {
		return err
	}
	if buildersModified {
		s.SetBuilders(builders)
	}
	return nil
}

// updatePayloadExpectedWithdrawals stores the withdrawals into state.payload_expected_withdrawals.
// [New in Gloas:EIP7732]
func updatePayloadExpectedWithdrawals(s abstract.BeaconState, withdrawals *solid.ListSSZ[*cltypes.Withdrawal]) {
	s.SetPayloadExpectedWithdrawals(withdrawals.ShallowCopy())
}

// updateBuilderPendingWithdrawals removes the first processedCount entries from builder_pending_withdrawals.
// [New in Gloas:EIP7732]
func updateBuilderPendingWithdrawals(s abstract.BeaconState, processedCount uint64) {
	pending := s.GetBuilderPendingWithdrawals().ShallowCopy()
	pending.Cut(int(processedCount))
	s.SetBuilderPendingWithdrawals(pending)
}

// updateNextWithdrawalBuilderIndex advances the next_withdrawal_builder_index by processedCount.
// [New in Gloas:EIP7732]
func updateNextWithdrawalBuilderIndex(s abstract.BeaconState, processedBuildersSweepCount uint64) {
	builders := s.GetBuilders()
	if builders == nil || builders.Len() == 0 {
		return
	}
	nextIndex := s.GetNextWithdrawalBuilderIndex() + processedBuildersSweepCount
	s.SetNextWithdrawalBuilderIndex(nextIndex % uint64(builders.Len()))
}

// ProcessExecutionPayloadBid processes the execution payload bid from the block.
// [New in Gloas:EIP7732]
func (imp *impl) ProcessExecutionPayloadBid(s abstract.BeaconState, block cltypes.GenericBeaconBlock) error {
	signedBid := block.GetBody().GetSignedExecutionPayloadBid()
	if signedBid == nil || signedBid.Message == nil {
		return invalidExecutionPayloadBid("processExecutionPayloadBid: signed bid or bid message is nil")
	}
	bid := signedBid.Message
	builderIndex := bid.BuilderIndex
	amount := bid.Value

	// For self-builds, amount must be zero regardless of withdrawal credential prefix
	if builderIndex == clparams.BuilderIndexSelfBuild {
		if amount != 0 {
			return invalidExecutionPayloadBid("processExecutionPayloadBid: self-build bid must have zero value")
		}
		if s.Version() >= clparams.IzarVersion {
			if !bytes.Equal(signedBid.XMSSSignature, make([]byte, clparams.XMSSSignatureSize)) {
				return invalidExecutionPayloadBid("processExecutionPayloadBid: self-build bid must have zero signature")
			}
		} else if signedBid.Signature != common.Bytes96(bls.InfiniteSignature) {
			return invalidExecutionPayloadBid("processExecutionPayloadBid: self-build bid must have infinite signature")
		}
	} else {
		// Verify that the builder is active
		if !state.IsActiveBuilder(s, builderIndex) {
			return invalidExecutionPayloadBid("processExecutionPayloadBid: builder is not active")
		}
		builders := s.GetBuilders()
		if builders == nil || builderIndex >= uint64(builders.Len()) || builders.Get(int(builderIndex)) == nil {
			return invalidExecutionPayloadBid("processExecutionPayloadBid: invalid builder index")
		}
		if builders.Get(int(builderIndex)).Version != s.BeaconConfig().PayloadBuilderVersion {
			return invalidExecutionPayloadBid("processExecutionPayloadBid: builder is not a payload builder")
		}
		// Verify that the builder has funds to cover the bid
		if !state.CanBuilderCoverBid(s, builderIndex, amount) {
			return invalidExecutionPayloadBid("processExecutionPayloadBid: builder cannot cover bid")
		}
	}

	// Verify commitments are under limit
	epoch := state.Epoch(s)
	if bid.BlobKzgCommitments.Len() > int(s.BeaconConfig().GetBlobParameters(epoch).MaxBlobsPerBlock) {
		return invalidExecutionPayloadBid(
			"processExecutionPayloadBid: too many blob kzg commitments: %d > %d",
			bid.BlobKzgCommitments.Len(),
			s.BeaconConfig().GetBlobParameters(epoch).MaxBlobsPerBlock,
		)
	}

	if bid.Slot != s.Slot() {
		return invalidExecutionPayloadBid("processExecutionPayloadBid: bid slot %d does not match state slot %d", bid.Slot, s.Slot())
	}
	if s.Slot() <= s.BeaconConfig().GenesisSlot {
		return invalidExecutionPayloadBid("processExecutionPayloadBid: bid at genesis slot")
	}
	parentBid := s.GetLatestExecutionPayloadBid()
	if parentBid == nil {
		return errors.New("processExecutionPayloadBid: state has no latest execution payload bid")
	}
	// Verify that the bid is for the right parent block
	if bid.ParentBlockHash != s.GetLatestBlockHash() {
		return invalidExecutionPayloadBid("processExecutionPayloadBid: parent block hash mismatch")
	}
	if bid.BlockHash == bid.ParentBlockHash {
		return invalidExecutionPayloadBid("processExecutionPayloadBid: block hash equals parent block hash")
	}
	parentBlockRoot, err := s.GetBlockRootAtSlot(s.Slot() - 1)
	if err != nil {
		return fmt.Errorf("processExecutionPayloadBid: failed to get parent block root: %w", err)
	}
	if bid.ParentBlockRoot != parentBlockRoot {
		return invalidExecutionPayloadBid("processExecutionPayloadBid: parent block root mismatch")
	}
	if bid.PrevRandao != s.GetRandaoMixes(state.Epoch(s)) {
		return invalidExecutionPayloadBid("processExecutionPayloadBid: prev randao mismatch")
	}

	// Record the pending payment if there is some payment
	if amount > 0 {
		proposerIndex, err := s.GetBeaconProposerIndex()
		if err != nil {
			return fmt.Errorf("processExecutionPayloadBid: failed to get beacon proposer index: %w", err)
		}
		pendingPayment := &cltypes.BuilderPendingPayment{
			Weight: 0,
			Withdrawal: &cltypes.BuilderPendingWithdrawal{
				FeeRecipient: bid.FeeRecipient,
				Amount:       amount,
				BuilderIndex: builderIndex,
			},
			ProposerIndex: proposerIndex,
		}
		slotsPerEpoch := s.BeaconConfig().SlotsPerEpoch
		index := int(slotsPerEpoch + bid.Slot%slotsPerEpoch)
		payments := s.GetBuilderPendingPayments()
		payments.Set(index, pendingPayment)
		s.SetBuilderPendingPayments(payments)
	}

	s.SetLatestExecutionPayloadBid(bid)

	return nil
}

func nilSafeLen[T solid.EncodableHashableSSZ](list *solid.ListSSZ[T]) int {
	if list == nil {
		return 0
	}
	return list.Len()
}

// ApplyParentExecutionPayload applies the effects of a full parent execution payload to state.
// It settles the builder payment before processing execution requests, then updates
// latest_block_hash. This is the spec's apply_parent_execution_payload.
// [New in Gloas:EIP7732]
func (imp *impl) ApplyParentExecutionPayload(s abstract.BeaconState, requests *cltypes.ExecutionRequests) error {
	if requests == nil {
		return errors.New("ApplyParentExecutionPayload: nil execution requests")
	}
	cfg := s.BeaconConfig()
	requestCounts := []struct {
		name  string
		count int
		limit uint64
	}{
		{"withdrawal", nilSafeLen(requests.Withdrawals), cfg.MaxWithdrawalRequestsPerPayload},
		{"consolidation", nilSafeLen(requests.Consolidations), cfg.MaxConsolidationRequestsPerPayload},
		{"builder deposit", nilSafeLen(requests.BuilderDeposits), cfg.MaxBuilderDepositRequestsPerPayload},
		{"builder exit", nilSafeLen(requests.BuilderExits), cfg.MaxBuilderExitRequestsPerPayload},
		{"validator PQ registration", nilSafeLen(requests.ValidatorPQRegistrations), cfg.MaxValidatorPQRegistrationRequestsPerPayload},
		{"builder PQ registration", nilSafeLen(requests.BuilderPQRegistrations), cfg.MaxBuilderPQRegistrationRequestsPerPayload},
	}
	for _, requestCount := range requestCounts {
		if uint64(requestCount.count) > requestCount.limit {
			return fmt.Errorf("ApplyParentExecutionPayload: too many %s requests: %d > %d", requestCount.name, requestCount.count, requestCount.limit)
		}
	}
	parentBid := s.GetLatestExecutionPayloadBid()
	// Settle the builder payment using parent_slot.
	beaconConfig := s.BeaconConfig()
	parentSlot := s.LatestBlockHeader().Slot
	slotsPerEpoch := beaconConfig.SlotsPerEpoch
	parentEpoch := parentSlot / slotsPerEpoch
	currentEpoch := state.Epoch(s)

	var paymentIndex int
	switch {
	case parentEpoch == currentEpoch:
		paymentIndex = int(slotsPerEpoch + parentSlot%slotsPerEpoch)
	case parentEpoch+1 == currentEpoch:
		// previous epoch
		paymentIndex = int(parentSlot % slotsPerEpoch)
	case parentBid.Value > 0:
		// Parent is older than the previous epoch, its payment entry has been
		// evicted from builder_pending_payments. Append the withdrawal directly.
		withdrawals := s.GetBuilderPendingWithdrawals()
		withdrawals.Append(&cltypes.BuilderPendingWithdrawal{
			FeeRecipient: parentBid.FeeRecipient,
			Amount:       parentBid.Value,
			BuilderIndex: parentBid.BuilderIndex,
		})
		s.SetBuilderPendingWithdrawals(withdrawals)
		paymentIndex = -1
	default:
		paymentIndex = -1
	}

	if paymentIndex >= 0 {
		// settle_builder_payment: move payment to withdrawals and clear the entry
		payments := s.GetBuilderPendingPayments()
		payment := payments.Get(paymentIndex)
		if payment != nil && payment.Withdrawal != nil && payment.Withdrawal.Amount > 0 {
			withdrawals := s.GetBuilderPendingWithdrawals()
			withdrawals.Append(payment.Withdrawal)
			s.SetBuilderPendingWithdrawals(withdrawals)
		}
		payments.Set(paymentIndex, &cltypes.BuilderPendingPayment{
			Withdrawal: &cltypes.BuilderPendingWithdrawal{},
		})
		s.SetBuilderPendingPayments(payments)
	}

	if requests.Deposits != nil {
		if err := solid.RangeErr[*solid.DepositRequest](requests.Deposits, func(_ int, req *solid.DepositRequest, _ int) error {
			return imp.ProcessDepositRequest(s, req)
		}); err != nil {
			return fmt.Errorf("ApplyParentExecutionPayload: ProcessDepositRequest: %w", err)
		}
	}
	if requests.Withdrawals != nil {
		if err := solid.RangeErr[*solid.WithdrawalRequest](requests.Withdrawals, func(_ int, req *solid.WithdrawalRequest, _ int) error {
			return imp.ProcessWithdrawalRequest(s, req)
		}); err != nil {
			return fmt.Errorf("ApplyParentExecutionPayload: ProcessWithdrawalRequest: %w", err)
		}
	}
	if requests.Consolidations != nil {
		if err := solid.RangeErr[*solid.ConsolidationRequest](requests.Consolidations, func(_ int, req *solid.ConsolidationRequest, _ int) error {
			return imp.ProcessConsolidationRequest(s, req)
		}); err != nil {
			return fmt.Errorf("ApplyParentExecutionPayload: ProcessConsolidationRequest: %w", err)
		}
	}
	if requests.BuilderDeposits != nil {
		if err := solid.RangeErr[*solid.BuilderDepositRequest](requests.BuilderDeposits, func(_ int, req *solid.BuilderDepositRequest, _ int) error {
			return imp.ProcessBuilderDepositRequest(s, req)
		}); err != nil {
			return fmt.Errorf("ApplyParentExecutionPayload: ProcessBuilderDepositRequest: %w", err)
		}
	}
	if requests.BuilderExits != nil {
		if err := solid.RangeErr[*solid.BuilderExitRequest](requests.BuilderExits, func(_ int, req *solid.BuilderExitRequest, _ int) error {
			return imp.ProcessBuilderExitRequest(s, req)
		}); err != nil {
			return fmt.Errorf("ApplyParentExecutionPayload: ProcessBuilderExitRequest: %w", err)
		}
	}
	if s.Version() == clparams.HezeVersion {
		if requests.ValidatorPQRegistrations != nil {
			if err := ProcessValidatorPQRegistrations(s, requests.ValidatorPQRegistrations); err != nil {
				return fmt.Errorf("ApplyParentExecutionPayload: ProcessValidatorPQRegistrations: %w", err)
			}
		}
		if requests.BuilderPQRegistrations != nil {
			if err := ProcessBuilderPQRegistrations(s, requests.BuilderPQRegistrations); err != nil {
				return fmt.Errorf("ApplyParentExecutionPayload: ProcessBuilderPQRegistrations: %w", err)
			}
		}
	}

	// Update state
	s.SetExecutionPayloadAvailability(parentSlot, true)
	s.SetLatestBlockHash(parentBid.BlockHash)

	return nil
}

// ProcessParentExecutionPayload verifies and applies the previous slot's execution payload effects.
// If the parent was full (payload delivered), it verifies the execution requests match
// the committed bid and calls ApplyParentExecutionPayload. If the parent was empty, it
// asserts no requests.
// [New in Gloas:EIP7732]
func (imp *impl) ProcessParentExecutionPayload(s abstract.BeaconState, block cltypes.GenericBeaconBlock) error {
	if s.Version() < clparams.GloasVersion {
		return nil
	}

	body := block.GetBody()
	signedBid := body.GetSignedExecutionPayloadBid()
	if signedBid == nil || signedBid.Message == nil {
		return errors.New("ProcessParentExecutionPayload: block has no signed execution payload bid")
	}
	bid := signedBid.Message
	parentBid := s.GetLatestExecutionPayloadBid()
	if parentBid == nil {
		return errors.New("ProcessParentExecutionPayload: state has no latest execution payload bid")
	}
	parentExecutionRequests := body.GetParentExecutionRequests()

	// Determine if the parent block was empty
	// Spec: is_parent_block_empty = bid.parent_block_hash != parent_bid.block_hash
	isParentBlockEmpty := bid.ParentBlockHash != parentBid.BlockHash

	if isParentBlockEmpty {
		// Parent was EMPTY or genesis: assert no requests
		if parentExecutionRequests != nil {
			if nilSafeLen(parentExecutionRequests.Deposits) > 0 ||
				nilSafeLen(parentExecutionRequests.Withdrawals) > 0 ||
				nilSafeLen(parentExecutionRequests.Consolidations) > 0 ||
				nilSafeLen(parentExecutionRequests.BuilderDeposits) > 0 ||
				nilSafeLen(parentExecutionRequests.BuilderExits) > 0 ||
				parentExecutionRequests.HasPQRegistrations() {
				return errors.New("ProcessParentExecutionPayload: parent was empty but parent_execution_requests is not empty")
			}
		}
		return nil
	}

	// Parent was FULL: verify requests match commitment
	if parentExecutionRequests == nil {
		return errors.New("ProcessParentExecutionPayload: parent was full but parent_execution_requests is nil")
	}
	committedRequests := parentExecutionRequests
	parentEpoch := parentBid.Slot / s.BeaconConfig().SlotsPerEpoch
	if s.Version().IsHezeLineage() && parentEpoch < s.BeaconConfig().HezeForkEpoch {
		if parentExecutionRequests.HasPQRegistrations() {
			return errors.New("ProcessParentExecutionPayload: pre-fork parent cannot carry PQ registration requests")
		}
		committedRequests = parentExecutionRequests.ToGloas()
	}
	requestsRoot, err := committedRequests.HashSSZ()
	if err != nil {
		return fmt.Errorf("ProcessParentExecutionPayload: failed to hash parent_execution_requests: %w", err)
	}
	if requestsRoot != parentBid.ExecutionRequestsRoot {
		return fmt.Errorf("ProcessParentExecutionPayload: parent_execution_requests root %v does not match committed bid execution_requests_root %v", requestsRoot, parentBid.ExecutionRequestsRoot)
	}

	return imp.ApplyParentExecutionPayload(s, parentExecutionRequests)
}

// ProcessExecutionPayloadEnvelope checks a Gloas envelope against the beacon state.
// When execution validation is enabled, fork choice calls NewPayload after these checks pass.
// [New in Gloas:EIP7732]
func (imp *impl) ProcessExecutionPayloadEnvelope(s abstract.BeaconState, signedEnvelope *cltypes.SignedExecutionPayloadEnvelope) error {
	if signedEnvelope == nil || signedEnvelope.Message == nil {
		return errors.New("ProcessExecutionPayloadEnvelope: signed envelope or envelope message is nil")
	}
	envelope := signedEnvelope.Message
	payload := envelope.Payload
	if payload == nil {
		return errors.New("ProcessExecutionPayloadEnvelope: envelope has nil payload")
	}
	if payload.Transactions == nil {
		return errors.New("ProcessExecutionPayloadEnvelope: payload has nil transactions")
	}

	// Verify signature
	if imp.FullValidation {
		valid, err := verifyExecutionPayloadEnvelopeSignature(s, signedEnvelope)
		if err != nil {
			return fmt.Errorf("ProcessExecutionPayloadEnvelope: failed to verify signature: %w", err)
		}
		if !valid {
			return errors.New("ProcessExecutionPayloadEnvelope: invalid envelope signature")
		}
	}

	// Compute the block root locally without mutating state.
	// Per spec: header = copy(state.latest_block_header); header.state_root = hash_tree_root(state)
	latestBlockHeader := s.LatestBlockHeader()
	// Prefer the previously-saved state root (set by TransitionState after VerifyTransition)
	// over recomputing HashSSZ(). The incremental hash cache can diverge when the state is
	// used as a shared reference (e.g. fork-choice operations between AddChainSegment and
	// pending-envelope processing). PreviousStateRoot() is authoritative because
	// VerifyTransition already confirmed it equals the block's state_root.
	stateRoot := s.PreviousStateRoot()
	if stateRoot != (common.Hash{}) {
		// PreviousStateRoot() is consume-once; put it back so the next
		// transitionSlot() call can use it instead of falling back to HashSSZ().
		s.SetPreviousStateRoot(stateRoot)
	} else {
		var err error
		stateRoot, err = s.HashSSZ()
		if err != nil {
			return fmt.Errorf("ProcessExecutionPayloadEnvelope: failed to compute state root: %w", err)
		}
	}
	latestBlockHeader.Root = stateRoot
	headerRoot, err := latestBlockHeader.HashSSZ()
	if err != nil {
		return fmt.Errorf("ProcessExecutionPayloadEnvelope: failed to hash block header: %w", err)
	}
	if envelope.BeaconBlockRoot != headerRoot {
		return fmt.Errorf("ProcessExecutionPayloadEnvelope: beacon_block_root %v does not match latest_block_header root %v", envelope.BeaconBlockRoot, headerRoot)
	}

	// Verify parent_beacon_block_root matches state.latest_block_header.parent_root
	if envelope.ParentBeaconBlockRoot != latestBlockHeader.ParentRoot {
		return fmt.Errorf("ProcessExecutionPayloadEnvelope: parent_beacon_block_root %v does not match latest_block_header parent_root %v", envelope.ParentBeaconBlockRoot, latestBlockHeader.ParentRoot)
	}

	// Verify slot_number matches state slot (EIP-7843: block.slot == envelope.payload.slot_number)
	if payload.SlotNumber != s.Slot() {
		return fmt.Errorf("ProcessExecutionPayloadEnvelope: payload.slot_number %d != state slot %d", payload.SlotNumber, s.Slot())
	}

	// Verify consistency with the committed bid
	committedBid := s.GetLatestExecutionPayloadBid()
	if committedBid == nil {
		return errors.New("ProcessExecutionPayloadEnvelope: state has no latest execution payload bid")
	}
	if envelope.BuilderIndex != committedBid.BuilderIndex {
		return fmt.Errorf("ProcessExecutionPayloadEnvelope: builder_index %d != committed bid builder_index %d", envelope.BuilderIndex, committedBid.BuilderIndex)
	}
	if committedBid.PrevRandao != payload.PrevRandao {
		return errors.New("ProcessExecutionPayloadEnvelope: prev_randao mismatch with committed bid")
	}
	if committedBid.GasLimit != payload.GasLimit {
		return fmt.Errorf("ProcessExecutionPayloadEnvelope: gas_limit %d != committed bid gas_limit %d", payload.GasLimit, committedBid.GasLimit)
	}
	if committedBid.BlockHash != payload.BlockHash {
		return errors.New("ProcessExecutionPayloadEnvelope: block_hash mismatch with committed bid")
	}

	// Verify execution requests root matches committed bid
	requests := envelope.ExecutionRequests
	if requests == nil {
		return errors.New("ProcessExecutionPayloadEnvelope: envelope has nil execution_requests")
	}
	requestsRoot, err := requests.HashSSZ()
	if err != nil {
		return fmt.Errorf("ProcessExecutionPayloadEnvelope: failed to hash execution_requests: %w", err)
	}
	if requestsRoot != committedBid.ExecutionRequestsRoot {
		return fmt.Errorf("ProcessExecutionPayloadEnvelope: execution_requests root %v does not match committed bid execution_requests_root %v", requestsRoot, committedBid.ExecutionRequestsRoot)
	}

	return ValidatePayloadAgainstState(s, payload)
}

func ValidatePayloadAgainstState(s abstract.BeaconState, payload *cltypes.Eth1Block) error {
	// Verify consistency of the parent hash with respect to the previous execution payload
	if payload.ParentHash != s.GetLatestBlockHash() {
		return errors.New("ProcessExecutionPayloadEnvelope: parent_hash mismatch with latest block hash")
	}
	// Verify timestamp
	if payload.Time != state.ComputeTimestampAtSlot(s, s.Slot()) {
		return errors.New("ProcessExecutionPayloadEnvelope: invalid timestamp")
	}

	// Verify consistency with expected withdrawals
	payloadWithdrawals := payload.Withdrawals
	if payloadWithdrawals == nil {
		return errors.New("ProcessExecutionPayloadEnvelope: payload has nil withdrawals")
	}
	expectedWithdrawals := s.GetPayloadExpectedWithdrawals()
	if expectedWithdrawals == nil {
		return errors.New("ProcessExecutionPayloadEnvelope: state has nil expected withdrawals")
	}
	payloadWithdrawalsRoot, err := payloadWithdrawals.HashSSZProgressive(nil)
	if err != nil {
		return fmt.Errorf("ProcessExecutionPayloadEnvelope: failed to hash payload withdrawals: %w", err)
	}
	expectedWithdrawalsRoot, err := expectedWithdrawals.HashSSZProgressive(nil)
	if err != nil {
		return fmt.Errorf("ProcessExecutionPayloadEnvelope: failed to hash expected withdrawals: %w", err)
	}
	if payloadWithdrawalsRoot != expectedWithdrawalsRoot {
		return errors.New("ProcessExecutionPayloadEnvelope: withdrawals root mismatch with expected")
	}

	return nil
}

// ProcessExecutionPayload sets the latest payload header accordinly.
func (imp *impl) ProcessExecutionPayload(s abstract.BeaconState, body cltypes.GenericBeaconBody) error {
	payloadHeader, err := body.GetPayloadHeader()
	if err != nil {
		return err
	}
	parentHash := payloadHeader.ParentHash
	prevRandao := payloadHeader.PrevRandao
	time := payloadHeader.Time
	if state.IsMergeTransitionComplete(s) {
		// Verify consistency of the parent hash with respect to the previous execution payload header
		// assert payload.parent_hash == state.latest_execution_payload_header.block_hash
		if !bytes.Equal(parentHash[:], s.LatestExecutionPayloadHeader().BlockHash[:]) {
			return errors.New("ProcessExecutionPayload: invalid eth1 chain. mismatching parent")
		}
	}
	random := s.GetRandaoMixes(state.Epoch(s))
	if !bytes.Equal(prevRandao[:], random[:]) {
		// Verify prev_randao
		// assert payload.prev_randao == get_randao_mix(state, get_current_epoch(state))
		return fmt.Errorf(
			"ProcessExecutionPayload: randao mix mismatches with mix digest, expected %x, got %x",
			random,
			prevRandao,
		)
	}
	expectedTimestamp := state.ComputeTimestampAtSlot(s, s.Slot())
	if time != expectedTimestamp {
		// Verify timestamp
		// assert payload.timestamp == compute_timestamp_at_slot(state, state.slot)
		return fmt.Errorf("ProcessExecutionPayload: invalid Eth1 timestamp: got %d, expected %d (slot=%d, genesisTime=%d, genesisSlot=%d, secsPerSlot=%d)",
			time, expectedTimestamp, s.Slot(), s.GenesisTime(), s.BeaconConfig().GenesisSlot, s.BeaconConfig().SecondsPerSlot)
	}

	// Verify commitments are under limit
	if s.Version() >= clparams.FuluVersion {
		// Fulu:EIP7892
		blobParameters := s.BeaconConfig().GetBlobParameters(state.Epoch(s))
		if body.GetBlobKzgCommitments().Len() > int(blobParameters.MaxBlobsPerBlock) {
			return errors.New("ProcessExecutionPayload: too many blob commitments")
		}
	} else if body.GetBlobKzgCommitments().Len() > int(s.BeaconConfig().MaxBlobsPerBlockByVersion(s.Version())) {
		// assert len(body.blob_kzg_commitments) <= MAX_BLOBS_PER_BLOCK
		return errors.New("ProcessExecutionPayload: too many blob commitments")
	}

	s.SetLatestExecutionPayloadHeader(payloadHeader)
	return nil
}

func (imp *impl) ProcessSyncAggregate(s abstract.BeaconState, sync *cltypes.SyncAggregate) error {
	votedKeys, err := imp.processSyncAggregate(s, sync)
	if err != nil {
		return err
	}
	if imp.FullValidation {
		previousSlot := s.PreviousSlot()

		domain, err := fork.Domain(
			s.Fork(),
			state.GetEpochAtSlot(s.BeaconConfig(), previousSlot),
			s.BeaconConfig().DomainSyncCommittee,
			s.GenesisValidatorsRoot(),
		)
		if err != nil {
			return err
		}
		blockRoot, err := s.GetBlockRootAtSlot(previousSlot)
		if err != nil {
			return err
		}
		msg := crypto.Sha256(blockRoot[:], domain)
		isValid, err := bls.VerifyAggregate(sync.SyncCommiteeSignature[:], msg[:], votedKeys)
		if err != nil {
			return err
		}
		if !isValid {
			return errors.New("ProcessSyncAggregate: cannot validate sync committee signature")
		}
	}
	return nil
}

// processSyncAggregate applies all the logic in the spec function `process_sync_aggregate` except
// verifying the BLS signatures. It returns the modified beacons state and the list of validators'
// public keys that voted, for future signature verification.
func (imp *impl) processSyncAggregate(
	s abstract.BeaconState,
	sync *cltypes.SyncAggregate,
) ([][]byte, error) {
	currentSyncCommittee := s.CurrentSyncCommittee()

	if currentSyncCommittee == nil {
		return nil, errors.New("nil current sync committee in s")
	}
	committeeKeys := currentSyncCommittee.GetCommittee()
	if len(sync.SyncCommiteeBits)*8 > len(committeeKeys) {
		return nil, errors.New("bits length exceeds committee length")
	}
	var votedKeys [][]byte

	proposerReward, participantReward, err := s.SyncRewards()
	if err != nil {
		return nil, err
	}

	proposerIndex, err := s.GetBeaconProposerIndex()
	if err != nil {
		return nil, err
	}

	indices, err := s.CurrentSyncCommitteeIndices()
	if err != nil {
		return nil, err
	}

	syncAggregateBits := sync.SyncCommiteeBits
	earnedProposerReward := uint64(0)
	currPubKeyIndex := 0
	for i := range syncAggregateBits {
		for bit := 1; bit <= 128; bit *= 2 {
			vIdx := indices[currPubKeyIndex]
			if syncAggregateBits[i]&byte(bit) > 0 {
				votedKeys = append(votedKeys, committeeKeys[currPubKeyIndex][:])
				if err := state.IncreaseBalance(s, vIdx, participantReward); err != nil {
					return nil, err
				}
				earnedProposerReward += proposerReward
			} else {
				if err := state.DecreaseBalance(s, vIdx, participantReward); err != nil {
					return nil, err
				}
			}
			currPubKeyIndex++
		}
	}

	if imp.BlockRewardsCollector != nil {
		imp.BlockRewardsCollector.SyncAggregate = earnedProposerReward
	}
	return votedKeys, state.IncreaseBalance(s, proposerIndex, earnedProposerReward)
}

// ProcessBlsToExecutionChange processes a BLSToExecutionChange message by updating a validator's withdrawal credentials.
func (imp *impl) ProcessBlsToExecutionChange(
	s abstract.BeaconState,
	signedChange *cltypes.SignedBLSToExecutionChange,
) error {
	change := signedChange.Message
	beaconConfig := s.BeaconConfig()
	validator, err := s.ValidatorForValidatorIndex(int(change.ValidatorIndex))
	if err != nil {
		return err
	}
	credentials := validator.WithdrawalCredentials()
	// assert validator.withdrawal_credentials[:1] == BLS_WITHDRAWAL_PREFIX
	if credentials[0] != byte(beaconConfig.BLSWithdrawalPrefixByte) {
		return errors.New("ProcessBlsToExecutionChange: withdrawal credentials prefix mismatch")
	}
	// assert validator.withdrawal_credentials[1:] == hash(address_change.from_bls_pubkey)[1:]
	hashKey := crypto.Sha256(change.From[:])
	if !bytes.Equal(credentials[1:], hashKey[1:]) {
		return errors.New("ProcessBlsToExecutionChange: withdrawal credentials mismatch")
	}

	if imp.FullValidation {
		// Fork-agnostic domain since address changes are valid across forks
		domain, err := fork.ComputeDomain(
			s.BeaconConfig().DomainBLSToExecutionChange[:],
			utils.Uint32ToBytes4(uint32(s.BeaconConfig().GenesisForkVersion)),
			s.GenesisValidatorsRoot(),
		)
		if err != nil {
			return err
		}
		signingRoot, err := fork.ComputeSigningRoot(change, domain)
		if err != nil {
			return err
		}
		ok, err := bls.Verify(signedChange.Signature[:], signingRoot[:], change.From[:])
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("ProcessBlsToExecutionChange: invalid signature")
		}
	}

	// Reset the validator's withdrawal credentials.
	credentials[0] = byte(beaconConfig.ETH1AddressWithdrawalPrefixByte)
	copy(credentials[1:], make([]byte, 11))
	copy(credentials[12:], change.To[:])

	// Update the state with the modified validator.
	return s.SetWithdrawalCredentialForValidatorAtIndex(int(change.ValidatorIndex), credentials)
}

func (imp *impl) ProcessAttestations(
	s abstract.BeaconState,
	attestations *solid.ListSSZ[*solid.Attestation],
	parentSlot uint64,
) error {
	attestingIndiciesSet := make([][]uint64, attestations.Len())
	baseRewardPerIncrement := s.BaseRewardPerIncrement()

	var err error
	if err := solid.RangeErr[*solid.Attestation](attestations, func(i int, a *solid.Attestation, _ int) error {
		if attestingIndiciesSet[i], err = imp.processAttestation(s, a, baseRewardPerIncrement, parentSlot); err != nil {
			return err
		}
		return nil
	}); err != nil {
		return err
	}
	if err != nil {
		return err
	}
	var valid bool
	if imp.FullValidation {
		var observer BlockVerificationObserver
		if s.Version() >= clparams.IzarVersion {
			observer = imp.BlockVerificationObserver
		}
		start := time.Now()
		var fresh, cacheHits uint64
		valid, fresh, cacheHits, err = verifyAttestationsWithStats(s, attestations, attestingIndiciesSet)
		finish := time.Now()
		if observer != nil {
			recordIzarBlockVerification(observer, s.Slot(), attestations, start, finish, valid, fresh, cacheHits, err)
		}
		if err != nil {
			return err
		}
		if !valid {
			return errors.New("ProcessAttestation: invalid attestation signature")
		}
		monitor.ObserveAttestationBlockProcessingTime(start)
	}

	return nil
}

func (imp *impl) processAttestationPostAltair(
	s abstract.BeaconState,
	attestation *solid.Attestation,
	baseRewardPerIncrement uint64,
	parentSlot uint64,
) ([]uint64, error) {
	data := attestation.Data
	currentEpoch := state.Epoch(s)
	stateSlot := s.Slot()
	beaconConfig := s.BeaconConfig()

	if s.Version() >= clparams.ElectraVersion {
		// [Modified in Gloas:EIP7732] assert data.index < 2
		if s.Version() >= clparams.GloasVersion {
			if data.CommitteeIndex >= 2 {
				return nil, errors.New("processAttestationPostAltair: committee index must be less than 2")
			}
		} else {
			if data.CommitteeIndex != 0 {
				return nil, errors.New("processAttestationPostAltair: committee index must be 0")
			}
		}
		// check committee
		committeeIndices := attestation.CommitteeBits.GetOnIndices()
		committeeOffset := 0
		for _, committeeIndex := range committeeIndices {
			// assert committee_index < get_committee_count_per_slot(state, data.target.epoch)
			if uint64(committeeIndex) >= s.CommitteeCount(data.Target.Epoch) {
				return nil, errors.New("processAttestationPostAltair: committee index out of bounds")
			}
			committee, err := s.GetBeaconCommitee(data.Slot, uint64(committeeIndex))
			if err != nil {
				return nil, err
			}
			hasAttester := false
			for i := range committee {
				if attestation.AggregationBits.GetBitAt(committeeOffset + i) {
					hasAttester = true
					break
				}
			}
			// assert len(committee_attesters) > 0
			if !hasAttester {
				return nil, errors.New("processAttestationPostAltair: no attesters in committee")
			}
			committeeOffset += len(committee)
		}
		// Bitfield length matches total number of participants
		// assert len(attestation.aggregation_bits) == committee_offset
		if attestation.AggregationBits.Bits() != committeeOffset {
			return nil, errors.New("processAttestationPostAltair: aggregation bits length mismatch")
		}
	}

	participationFlagsIndicies, err := s.GetAttestationParticipationFlagIndicies(
		data,
		stateSlot-data.Slot,
		parentSlot,
		false,
	)
	if err != nil {
		return nil, err
	}

	attestingIndicies, err := s.GetAttestingIndicies(attestation, true)
	if err != nil {
		return nil, err
	}

	var proposerRewardNumerator uint64

	isCurrentEpoch := data.Target.Epoch == currentEpoch

	// [New in Gloas:EIP7732] Read builder pending payment for weight accumulation
	var payment *cltypes.BuilderPendingPayment
	var paymentIndex int
	var isSameSlot bool
	var paymentWeightDelta uint64
	if s.Version() >= clparams.GloasVersion {
		slotsPerEpoch := beaconConfig.SlotsPerEpoch
		if isCurrentEpoch {
			paymentIndex = int(slotsPerEpoch + data.Slot%slotsPerEpoch)
		} else {
			paymentIndex = int(data.Slot % slotsPerEpoch)
		}
		payments := s.GetBuilderPendingPayments()
		payment = payments.Get(paymentIndex)
		isSameSlot, err = state.IsAttestationSameSlot(s, data)
		if err != nil {
			return nil, fmt.Errorf("processAttestationPostAltair: failed to check attestation same slot: %w", err)
		}
	}

	for _, attesterIndex := range attestingIndicies {
		val, err := s.ValidatorEffectiveBalance(int(attesterIndex))
		if err != nil {
			return nil, err
		}

		var baseReward uint64
		if s.Version() >= clparams.IzarVersion {
			baseReward, err = state.GetAttesterBaseReward(s, attesterIndex, data.Target.Epoch)
			if err != nil {
				return nil, err
			}
		} else {
			baseReward = (val / beaconConfig.EffectiveBalanceIncrement) * baseRewardPerIncrement
		}
		hadNoParticipation := s.EpochParticipationForValidatorIndex(isCurrentEpoch, int(attesterIndex)) == 0
		willSetNewFlag := false // [New in Gloas:EIP7732]
		for flagIndex, weight := range beaconConfig.ParticipationWeightsForVersion(s.Version()) {
			flagParticipation := s.EpochParticipationForValidatorIndex(
				isCurrentEpoch,
				int(attesterIndex),
			)
			if !slices.Contains(participationFlagsIndicies, uint8(flagIndex)) ||
				flagParticipation.HasFlag(flagIndex) {
				continue
			}
			s.SetEpochParticipationForValidatorIndex(
				isCurrentEpoch,
				int(attesterIndex),
				flagParticipation.Add(flagIndex),
			)
			proposerRewardNumerator += baseReward * weight
			willSetNewFlag = true // [New in Gloas:EIP7732]
		}

		if s.Version() >= clparams.GloasVersion &&
			willSetNewFlag &&
			hadNoParticipation &&
			isSameSlot &&
			payment != nil && payment.Withdrawal != nil && payment.Withdrawal.Amount > 0 {
			paymentWeightDelta += val
		}
	}

	if s.Version() >= clparams.GloasVersion && payment != nil && paymentWeightDelta > 0 {
		payment = payment.Clone().(*cltypes.BuilderPendingPayment)
		payment.Weight += paymentWeightDelta
		payments := s.GetBuilderPendingPayments()
		payments.Set(paymentIndex, payment)
		s.SetBuilderPendingPayments(payments)
	}

	// Reward proposer
	proposer, err := s.GetBeaconProposerIndex()
	if err != nil {
		return nil, err
	}
	proposerRewardDenominator := (beaconConfig.WeightDenominator - beaconConfig.ProposerWeight) * beaconConfig.WeightDenominator / beaconConfig.ProposerWeight
	reward := proposerRewardNumerator / proposerRewardDenominator
	if imp.BlockRewardsCollector != nil {
		imp.BlockRewardsCollector.Attestations += reward
	}
	return attestingIndicies, state.IncreaseBalance(s, proposer, reward)
}

// processAttestationPhase0 implements the rules for phase0 processing.
func (imp *impl) processAttestationPhase0(
	s abstract.BeaconState,
	attestation *solid.Attestation,
) ([]uint64, error) {
	data := attestation.Data
	// NOTE: this function is only called in phase0, so don't need to change committee index field by electra fork.
	committee, err := s.GetBeaconCommitee(data.Slot, data.CommitteeIndex)
	if err != nil {
		return nil, err
	}

	if len(committee) != utils.GetBitlistLength(attestation.AggregationBits.Bytes()) {
		return nil, errors.New("processAttestationPhase0: mismatching aggregation bits size")
	}
	// Cached so it is performant.
	proposerIndex, err := s.GetBeaconProposerIndex()
	if err != nil {
		return nil, err
	}
	// Create the attestation to add to pending attestations
	pendingAttestation := &solid.PendingAttestation{
		AggregationBits: attestation.AggregationBits,
		Data:            data,
		InclusionDelay:  s.Slot() - data.Slot,
		ProposerIndex:   proposerIndex,
	}

	isCurrentAttestation := data.Target.Epoch == state.Epoch(s)
	// Depending of what slot we are on we put in either the current justified or previous justified.
	if isCurrentAttestation {
		if !data.Source.Equal(s.CurrentJustifiedCheckpoint()) {
			return nil, errors.New("processAttestationPhase0: mismatching sources")
		}
		s.AddCurrentEpochAtteastation(pendingAttestation)
	} else {
		if !data.Source.Equal(s.PreviousJustifiedCheckpoint()) {
			return nil, errors.New("processAttestationPhase0: mismatching sources")
		}
		s.AddPreviousEpochAttestation(pendingAttestation)
	}
	// Not required by specs but needed if we want performant epoch transition.
	indicies, err := s.GetAttestingIndicies(
		attestation,
		true,
	)
	if err != nil {
		return nil, err
	}
	epochRoot, err := state.GetBlockRoot(s, attestation.Data.Target.Epoch)
	if err != nil {
		return nil, err
	}
	slotRoot, err := s.GetBlockRootAtSlot(attestation.Data.Slot)
	if err != nil {
		return nil, err
	}
	// Basically we flag all validators we are currently attesting. will be important for rewards/finalization processing.
	for _, index := range indicies {
		minCurrentInclusionDelayAttestation, err := s.ValidatorMinCurrentInclusionDelayAttestation(
			int(index),
		)
		if err != nil {
			return nil, err
		}

		minPreviousInclusionDelayAttestation, err := s.ValidatorMinPreviousInclusionDelayAttestation(
			int(index),
		)
		if err != nil {
			return nil, err
		}
		// NOTE: does not affect state root.
		// We need to set it to currents or previouses depending on which attestation we process.
		if isCurrentAttestation {
			if minCurrentInclusionDelayAttestation == nil ||
				minCurrentInclusionDelayAttestation.InclusionDelay > pendingAttestation.InclusionDelay {
				if err := s.SetValidatorMinCurrentInclusionDelayAttestation(int(index), pendingAttestation); err != nil {
					return nil, err
				}
			}
			if err := s.SetValidatorIsCurrentMatchingSourceAttester(int(index), true); err != nil {
				return nil, err
			}
			if attestation.Data.Target.Root == epochRoot {
				if err := s.SetValidatorIsCurrentMatchingTargetAttester(int(index), true); err != nil {
					return nil, err
				}
			} else {
				continue
			}
			if attestation.Data.BeaconBlockRoot == slotRoot {
				if err := s.SetValidatorIsCurrentMatchingHeadAttester(int(index), true); err != nil {
					return nil, err
				}
			}
		} else {
			if minPreviousInclusionDelayAttestation == nil ||
				minPreviousInclusionDelayAttestation.InclusionDelay > pendingAttestation.InclusionDelay {
				if err := s.SetValidatorMinPreviousInclusionDelayAttestation(int(index), pendingAttestation); err != nil {
					return nil, err
				}
			}
			if err := s.SetValidatorIsPreviousMatchingSourceAttester(int(index), true); err != nil {
				return nil, err
			}
			if attestation.Data.Target.Root != epochRoot {
				continue
			}
			if err := s.SetValidatorIsPreviousMatchingTargetAttester(int(index), true); err != nil {
				return nil, err
			}
			if attestation.Data.BeaconBlockRoot == slotRoot {
				if err := s.SetValidatorIsPreviousMatchingHeadAttester(int(index), true); err != nil {
					return nil, err
				}
			}
		}
	}
	return indicies, nil
}

func IsAttestationApplicable(s abstract.BeaconState, attestation *solid.Attestation) error {
	data := attestation.Data
	currentEpoch := state.Epoch(s)
	previousEpoch := state.PreviousEpoch(s)
	stateSlot := s.Slot()
	beaconConfig := s.BeaconConfig()
	// Prelimary checks.
	if (data.Target.Epoch != currentEpoch && data.Target.Epoch != previousEpoch) ||
		data.Target.Epoch != state.GetEpochAtSlot(s.BeaconConfig(), data.Slot) {
		return errors.New("ProcessAttestation: attestation with invalid epoch")
	}
	if s.Version() < clparams.DenebVersion &&
		((data.Slot+beaconConfig.MinAttestationInclusionDelay > stateSlot) || (stateSlot > data.Slot+beaconConfig.SlotsPerEpoch)) {
		return errors.New("ProcessAttestation: attestation slot not in range")
	}
	if s.Version() >= clparams.DenebVersion &&
		data.Slot+beaconConfig.MinAttestationInclusionDelay > stateSlot {
		return errors.New("ProcessAttestation: attestation slot not in range")
	}
	cIndex := data.CommitteeIndex
	if s.Version().AfterOrEqual(clparams.ElectraVersion) {
		index, err := attestation.GetCommitteeIndexFromBits()
		if err != nil {
			return err
		}
		cIndex = index
	}
	if cIndex >= s.CommitteeCount(data.Target.Epoch) {
		return errors.New("ProcessAttestation: attester index out of range")
	}
	return nil
}

// ProcessAttestation takes an attestation and process it.
func (imp *impl) processAttestation(
	s abstract.BeaconState,
	attestation *solid.Attestation,
	baseRewardPerIncrement uint64,
	parentSlot uint64,
) ([]uint64, error) {
	// Prelimary checks.
	if err := IsAttestationApplicable(s, attestation); err != nil {
		return nil, err
	}
	// check if we need to use rules for phase0 or post-altair.
	if s.Version() == clparams.Phase0Version {
		return imp.processAttestationPhase0(s, attestation)
	}
	return imp.processAttestationPostAltair(s, attestation, baseRewardPerIncrement, parentSlot)
}

type BlockVerificationEvent struct {
	Slot           uint64
	Started        time.Time
	Finished       time.Time
	TimingMissing  string
	Outcome        string
	Reason         string
	CountsCoverage string
	InputSigs      uint64
	Fresh          uint64
	CacheHits      uint64
	HasCounts      bool
}

type BlockVerificationObserver func(BlockVerificationEvent)

func recordIzarBlockVerification(
	observer BlockVerificationObserver,
	slot uint64,
	attestations *solid.ListSSZ[*solid.Attestation],
	start, finish time.Time,
	valid bool,
	fresh, cacheHits uint64,
	err error,
) {
	var inputSigs uint64
	attestations.Range(func(_ int, a *solid.Attestation, _ int) bool {
		if a != nil && a.XMSSSignatures != nil {
			inputSigs += uint64(a.XMSSSignatures.Len())
		}
		return true
	})
	ev := BlockVerificationEvent{
		Slot:      slot,
		Started:   start,
		Finished:  finish,
		InputSigs: inputSigs,
		Fresh:     fresh,
		CacheHits: cacheHits,
		HasCounts: true,
	}
	if inputSigs == 0 {
		ev.Started = time.Time{}
		ev.Finished = time.Time{}
		ev.TimingMissing = "not_applicable"
	}
	switch {
	case err == nil && valid:
		ev.Outcome = "valid"
		ev.Reason = "none"
		ev.CountsCoverage = "complete"
	case errors.Is(err, pq.ErrInvalidSignature) || (err == nil && !valid):
		ev.Outcome = "invalid"
		ev.Reason = "invalid_signature"
		if fresh+cacheHits >= inputSigs {
			ev.CountsCoverage = "complete"
		} else {
			ev.CountsCoverage = "partial"
		}
	default:
		ev.Outcome = "failed"
		ev.Reason = "backend_error"
		if fresh+cacheHits > 0 {
			ev.CountsCoverage = "partial"
		} else {
			ev.CountsCoverage = "not_exposed"
			ev.HasCounts = false
		}
	}
	observer(ev)
}

func verifyAttestationsWithStats(
	s abstract.BeaconState,
	attestations *solid.ListSSZ[*solid.Attestation],
	attestingIndicies [][]uint64,
) (bool, uint64, uint64, error) {
	indexedAttestations := make([]*cltypes.IndexedAttestation, 0, attestations.Len())
	attestations.Range(func(idx int, a *solid.Attestation, _ int) bool {
		idxAttestations := state.GetIndexedAttestation(a, attestingIndicies[idx])
		indexedAttestations = append(indexedAttestations, idxAttestations)
		return true
	})

	return batchVerifyAttestations(s, indexedAttestations)
}

type indexedAttestationVerificationResult struct {
	valid     bool
	fresh     uint64
	cacheHits uint64
	err       error
}

// Concurrent verification of attestation signatures.
func batchVerifyAttestations(
	s abstract.BeaconState,
	indexedAttestations []*cltypes.IndexedAttestation,
) (valid bool, fresh, cacheHits uint64, err error) {
	c := make(chan indexedAttestationVerificationResult, len(indexedAttestations))

	for idx := range indexedAttestations {
		go func(idx int) {
			valid, f, h, err := state.IsValidIndexedAttestationWithStats(s, indexedAttestations[idx])
			c <- indexedAttestationVerificationResult{
				valid:     valid,
				fresh:     f,
				cacheHits: h,
				err:       err,
			}
		}(idx)
	}
	for range indexedAttestations {
		result := <-c
		fresh += result.fresh
		cacheHits += result.cacheHits
		if result.err != nil {
			return false, fresh, cacheHits, result.err
		}
		if !result.valid {
			return false, fresh, cacheHits, nil
		}
	}
	return true, fresh, cacheHits, nil
}

func (imp *impl) ProcessBlockHeader(s abstract.BeaconState, slot, proposerIndex uint64, parentRoot common.Hash, bodyRoot [32]byte) error {
	if slot != s.Slot() {
		return fmt.Errorf("state slot: %d, not equal to block slot: %d", s.Slot(), slot)
	}
	if slot <= s.LatestBlockHeader().Slot {
		return fmt.Errorf(
			"slock slot: %d, not greater than latest block slot: %d",
			slot,
			s.LatestBlockHeader().Slot,
		)
	}
	propInd, err := s.GetBeaconProposerIndex()
	if err != nil {
		return fmt.Errorf("error in GetBeaconProposerIndex: %w", err)
	}
	if proposerIndex != propInd {
		return fmt.Errorf(
			"block proposer index: %d, does not match beacon proposer index: %d",
			proposerIndex,
			propInd,
		)
	}
	blockHeader := s.LatestBlockHeader()
	latestRoot, err := (&blockHeader).HashSSZ()
	if err != nil {
		return fmt.Errorf("unable to hash tree root of latest block header: %w", err)
	}
	if parentRoot != latestRoot {
		stateRoot, _ := s.HashSSZ()
		return fmt.Errorf(
			"block parent root: %x, does not match latest block root: %x (header: slot=%d proposer=%d parentRoot=%x bodyRoot=%x stateRoot=%x headerRoot=%x stateHashSSZ=%x)",
			parentRoot,
			latestRoot,
			blockHeader.Slot,
			blockHeader.ProposerIndex,
			blockHeader.ParentRoot,
			blockHeader.BodyRoot,
			blockHeader.Root,
			latestRoot,
			stateRoot,
		)
	}

	s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{
		Slot:          slot,
		ProposerIndex: proposerIndex,
		ParentRoot:    parentRoot,
		BodyRoot:      bodyRoot,
	})

	proposer, err := s.ValidatorForValidatorIndex(int(proposerIndex))
	if err != nil {
		return err
	}
	if proposer.Slashed() {
		return fmt.Errorf("proposer: %d is slashed", proposerIndex)
	}
	return nil
}

// ProcessRandao mixes the reveal into the current RANDAO mix. The reveal is a BLS signature before PQ and a VRF
// proof from PQ, where the mix takes the revealed secret (the first chunk of the proof).
func (imp *impl) ProcessRandao(s abstract.BeaconState, reveal []byte, proposerIndex uint64) error {
	epoch := state.Epoch(s)
	randaoMixes := s.GetRandaoMixes(epoch)
	index := int(epoch % s.BeaconConfig().EpochsPerHistoricalVector)
	if s.Version() >= clparams.IzarVersion {
		if len(reveal) != clparams.VRFProofSize {
			return fmt.Errorf("ProcessRandao: VRF proof has %d bytes, want %d", len(reveal), clparams.VRFProofSize)
		}
		if imp.FullValidation {
			proposer, err := s.ValidatorForValidatorIndex(int(proposerIndex))
			if err != nil {
				return err
			}
			if err := pq.VRFVerify(proposer.VrfRoot(), s.Slot(), reveal); err != nil {
				return fmt.Errorf("ProcessRandao: %w", err)
			}
		}
		domain := s.BeaconConfig().DomainRandao
		return s.SetRandaoMixAt(index, crypto.Sha256(randaoMixes[:], reveal[:clparams.VRFProofChunkSize], domain[:]))
	}
	randaoHash := crypto.Sha256(reveal)
	mix := [32]byte{}
	for i := range mix {
		mix[i] = randaoMixes[i] ^ randaoHash[i]
	}
	return s.SetRandaoMixAt(index, mix)
}

func (imp *impl) ProcessEth1Data(state abstract.BeaconState, eth1Data *cltypes.Eth1Data) error {
	if err := state.AddEth1DataVote(eth1Data); err != nil {
		return err
	}
	newVotes := state.Eth1DataVotes()

	// Count how many times body.Eth1Data appears in the votes.
	numVotes := 0
	newVotes.Range(func(index int, value *cltypes.Eth1Data, length int) bool {
		if eth1Data.Equal(value) {
			numVotes += 1
		}
		return true
	})

	if uint64(numVotes*2) > state.BeaconConfig().EpochsPerEth1VotingPeriod*state.BeaconConfig().SlotsPerEpoch {
		state.SetEth1Data(eth1Data)
	}
	return nil
}

func (imp *impl) ProcessSlots(s abstract.BeaconState, slot uint64) error {
	beaconConfig := s.BeaconConfig()
	sSlot := s.Slot()
	if slot <= sSlot {
		return fmt.Errorf("new slot: %d not greater than current slot: %d", slot, sSlot)
	}
	// Process each slot.
	for i := sSlot; i < slot; i++ {
		err := transitionSlot(s)
		if err != nil {
			return fmt.Errorf("unable to process slot transition: %w", err)
		}

		if (sSlot+1)%beaconConfig.SlotsPerEpoch == 0 {
			start := time.Now()
			if err := statechange.ProcessEpoch(s); err != nil {
				return err
			}
			log.Debug(
				"Processed new epoch successfully",
				"epoch",
				state.Epoch(s),
				"process_epoch_elpsed",
				time.Since(start),
			)
		}

		sSlot += 1
		if err := s.SetSlot(sSlot); err != nil {
			return err
		}
		if sSlot%beaconConfig.SlotsPerEpoch != 0 {
			continue
		}
		if state.Epoch(s) == beaconConfig.AltairForkEpoch {
			if err := s.UpgradeToAltair(); err != nil {
				return err
			}
		}
		if state.Epoch(s) == beaconConfig.BellatrixForkEpoch {
			if err := s.UpgradeToBellatrix(); err != nil {
				return err
			}
		}
		if state.Epoch(s) == beaconConfig.CapellaForkEpoch {
			if err := s.UpgradeToCapella(); err != nil {
				return err
			}
		}
		if state.Epoch(s) == beaconConfig.DenebForkEpoch {
			if err := s.UpgradeToDeneb(); err != nil {
				return err
			}
		}

		if state.Epoch(s) == beaconConfig.ElectraForkEpoch {
			if err := s.UpgradeToElectra(); err != nil {
				return err
			}
		}

		if state.Epoch(s) == beaconConfig.FuluForkEpoch {
			if err := s.UpgradeToFulu(); err != nil {
				return err
			}
		}

		if state.Epoch(s) == beaconConfig.GloasForkEpoch {
			if err := s.UpgradeToGloas(); err != nil {
				return err
			}
		}

		if state.Epoch(s) == beaconConfig.HezeForkEpoch {
			if err := s.UpgradeToHeze(); err != nil {
				return err
			}
		}

		if state.Epoch(s) == beaconConfig.IzarForkEpoch {
			if err := s.UpgradeToIzar(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (imp *impl) ProcessDepositRequest(s abstract.BeaconState, depositRequest *solid.DepositRequest) error {
	// Set deposit request start index on first deposit request.
	if s.Version() < clparams.FuluVersion {
		if s.GetDepositRequestsStartIndex() == s.BeaconConfig().UnsetDepositRequestsStartIndex {
			s.SetDepositRequestsStartIndex(depositRequest.Index)
		}
	}
	if s.Version() >= clparams.IzarVersion {
		if state.IsLegacyPubkey(depositRequest.PubKey) {
			return nil
		}
	}

	// Add validator deposits to the queue
	s.AppendPendingDeposit(&solid.PendingDeposit{
		PubKey:                depositRequest.PubKey,
		WithdrawalCredentials: depositRequest.WithdrawalCredentials,
		Amount:                depositRequest.Amount,
		Signature:             depositRequest.Signature,
		Slot:                  s.Slot(),
	})
	return nil
}

func (imp *impl) ProcessWithdrawalRequest(s abstract.BeaconState, req *solid.WithdrawalRequest) error {
	var (
		amount            = req.Amount
		isFullExitRequest = req.Amount == FullExitRequestAmount
		reqPubkey         = req.ValidatorPubKey
	)
	// If partial withdrawal queue is full, only full exits are processed
	if uint64(s.GetPendingPartialWithdrawals().Len()) >= s.BeaconConfig().PendingPartialWithdrawalsLimit && !isFullExitRequest {
		return nil
	}
	// Verify pubkey exists (check validators first, then builders)
	vindex, exist := s.ValidatorIndexByPubkey(reqPubkey)
	if !exist {
		return nil
	}
	validator, err := s.ValidatorForValidatorIndex(int(vindex))
	if err != nil {
		return fmt.Errorf("ProcessWithdrawalRequest: validator not found for index %d", vindex)
	}
	if !hasExecutionSource(s, validator, req.SourceAddress) {
		return nil
	}
	// check validator is active
	if !validator.Active(state.Epoch(s)) {
		return nil
	}
	// Verify exit has not been initiated
	if validator.ExitEpoch() != s.BeaconConfig().FarFutureEpoch {
		return nil
	}
	// Verify the validator has been active long enough
	if state.Epoch(s) < validator.ActivationEpoch()+s.BeaconConfig().ShardCommitteePeriod {
		return nil
	}
	pendingBalanceToWithdraw := GetPendingBalanceToWithdraw(s, vindex)
	if isFullExitRequest {
		// Only exit validator if it has no pending withdrawals in the queue
		if pendingBalanceToWithdraw == 0 {
			return s.InitiateValidatorExit(vindex)
		}
		return nil
	}

	vbalance, err := s.ValidatorBalance(int(vindex))
	if err != nil {
		return err
	}
	hasSufficientEffectiveBalance := validator.EffectiveBalance() >= s.BeaconConfig().MinActivationBalance
	hasExcessBalance := vbalance > s.BeaconConfig().MinActivationBalance+pendingBalanceToWithdraw
	// Before Izar, only allow partial withdrawals with compounding withdrawal credentials
	hasCompounding := s.Version() >= clparams.IzarVersion || state.HasCompoundingWithdrawalCredential(validator, s.BeaconConfig())
	if hasCompounding && hasSufficientEffectiveBalance && hasExcessBalance {
		toWithdraw := min(
			vbalance-s.BeaconConfig().MinActivationBalance-pendingBalanceToWithdraw,
			amount,
		)
		exitQueueEpoch := s.ComputeExitEpochAndUpdateChurn(toWithdraw)
		withdrawableEpoch := exitQueueEpoch + s.BeaconConfig().MinValidatorWithdrawabilityDelay
		s.AppendPendingPartialWithdrawal(&solid.PendingPartialWithdrawal{
			ValidatorIndex:    vindex,
			Amount:            toWithdraw,
			WithdrawableEpoch: withdrawableEpoch,
		})
	}
	return nil
}

func (imp *impl) ProcessBuilderDepositRequest(s abstract.BeaconState, req *solid.BuilderDepositRequest) error {
	if req == nil {
		return errors.New("ProcessBuilderDepositRequest: nil request")
	}
	return state.ApplyBuilderDepositRequest(s, req)
}

func (imp *impl) ProcessBuilderExitRequest(s abstract.BeaconState, req *solid.BuilderExitRequest) error {
	if req == nil {
		return errors.New("ProcessBuilderExitRequest: nil request")
	}
	pubkey := req.PubKey
	if s.Version() >= clparams.IzarVersion {
		if state.IsLegacyPubkey(req.PubKey) {
			return nil
		}
		pubkey = state.PadXMSSPubkey(state.RequestXMSSPubkey(req.PubKey))
	}
	builderIndex, ok := state.BuilderIndexByPubkey(s, pubkey)
	if !ok {
		return nil
	}
	builder := s.GetBuilders().Get(builderIndex)

	if req.SourceAddress != builder.ExecutionAddress {
		return nil
	}

	if !state.IsActiveBuilder(s, uint64(builderIndex)) {
		return nil
	}

	pendingBalance := state.GetPendingBalanceToWithdrawForBuilder(s, uint64(builderIndex))
	if pendingBalance > 0 {
		return nil
	}

	s.InitiateBuilderExit(uint64(builderIndex))
	return nil
}

// pqRegistrationPlan is a request that passed the checks that read only the validator registry,
// which a batch never changes.
type pqRegistrationPlan struct {
	validatorIndex uint64
	targetIndex    uint64
	consolidation  bool
	req            *solid.ValidatorPQRegistrationRequest
}

// ProcessValidatorPQRegistrations applies the requests in order. The registration list holds at
// most one entry per validator, and registrations (not consolidations, whose PQ data is zero) at
// most one per first 40 bytes of PQ data, so it is indexed only by the validators, prefixes and
// consolidation targets the batch names.
func ProcessValidatorPQRegistrations(s abstract.BeaconState, requests *solid.ListSSZ[*solid.ValidatorPQRegistrationRequest]) error {
	if requests.Len() == 0 {
		return nil
	}
	cfg := s.BeaconConfig()
	plans := make([]*pqRegistrationPlan, 0, requests.Len())
	named := make(map[uint64]struct{}, requests.Len())
	namedPrefixes := make(map[common.Bytes40]struct{}, requests.Len())
	selfRegistered := make(map[uint64]bool)
	if err := solid.RangeErr[*solid.ValidatorPQRegistrationRequest](requests, func(_ int, req *solid.ValidatorPQRegistrationRequest, _ int) error {
		if req == nil {
			return errors.New("ProcessValidatorPQRegistrations: nil request")
		}
		plan, err := planValidatorPQRegistration(s, cfg, req)
		if err != nil || plan == nil {
			return err
		}
		plans = append(plans, plan)
		named[plan.validatorIndex] = struct{}{}
		if plan.consolidation {
			selfRegistered[plan.targetIndex] = false
		} else {
			namedPrefixes[common.Bytes40(req.PQData[:40])] = struct{}{}
		}
		return nil
	}); err != nil {
		return err
	}
	if len(plans) == 0 {
		return nil
	}
	registrations := s.GetValidatorPQRegistrations()
	position := make(map[uint64]int, len(named))
	prefixOwner := make(map[common.Bytes40]uint64, len(namedPrefixes))
	registrations.Range(func(i int, registration *solid.ValidatorPQRegistration, _ int) bool {
		if _, ok := named[registration.ValidatorIndex]; ok {
			position[registration.ValidatorIndex] = i
		}
		if _, ok := selfRegistered[registration.ValidatorIndex]; ok {
			selfRegistered[registration.ValidatorIndex] = registration.TargetIndex == registration.ValidatorIndex
		}
		prefix := common.Bytes40(registration.PQData[:40])
		if _, ok := namedPrefixes[prefix]; ok {
			prefixOwner[prefix] = registration.ValidatorIndex
		}
		return true
	})

	changed := false
	for _, plan := range plans {
		req := plan.req
		prefix := common.Bytes40(req.PQData[:40])
		if plan.consolidation {
			if !selfRegistered[plan.targetIndex] {
				continue
			}
		} else if owner, taken := prefixOwner[prefix]; taken && owner != plan.validatorIndex {
			continue
		}
		registration := &solid.ValidatorPQRegistration{
			ValidatorIndex: plan.validatorIndex,
			TargetIndex:    plan.targetIndex,
			SweepThreshold: req.SweepThreshold,
			Slot:           s.Slot(),
		}
		if !plan.consolidation {
			registration.PQData = req.PQData
		}
		if overwrite, ok := position[plan.validatorIndex]; ok {
			delete(prefixOwner, common.Bytes40(registrations.Get(overwrite).PQData[:40]))
			registrations.Set(overwrite, registration)
		} else {
			position[plan.validatorIndex] = registrations.Len()
			registrations.Append(registration)
		}
		changed = true
		if !plan.consolidation {
			prefixOwner[prefix] = plan.validatorIndex
		}
		if _, ok := selfRegistered[plan.validatorIndex]; ok {
			selfRegistered[plan.validatorIndex] = !plan.consolidation
		}
	}
	if changed {
		s.SetValidatorPQRegistrations(registrations)
	}
	return nil
}

// planValidatorPQRegistration applies the spec checks that read only the validator registry. It
// returns nil for a request the spec ignores.
func planValidatorPQRegistration(s abstract.BeaconState, cfg *clparams.BeaconChainConfig, req *solid.ValidatorPQRegistrationRequest) (*pqRegistrationPlan, error) {
	validatorIndex, exist := s.ValidatorIndexByPubkey(req.ValidatorPubkey)
	if !exist {
		return nil, nil
	}
	validator, err := s.ValidatorForValidatorIndex(int(validatorIndex))
	if err != nil {
		return nil, err
	}
	if validator.ExitEpoch() != cfg.FarFutureEpoch || !state.HasExecutionWithdrawalCredential(validator, cfg) {
		return nil, nil
	}
	withdrawalCredentials := validator.WithdrawalCredentials()
	if !bytes.Equal(withdrawalCredentials[12:], req.SourceAddress[:]) {
		return nil, nil
	}
	plan := &pqRegistrationPlan{validatorIndex: validatorIndex, targetIndex: validatorIndex, req: req}
	if common.Hash(req.PQData[:32]) != (common.Hash{}) {
		return plan, nil
	}
	plan.consolidation = true
	targetIndex, exist := s.ValidatorIndexByPubkey(common.Bytes48(req.PQData[32:]))
	if !exist || targetIndex == validatorIndex || req.SweepThreshold != 0 {
		return nil, nil
	}
	target, err := s.ValidatorForValidatorIndex(int(targetIndex))
	if err != nil {
		return nil, err
	}
	if !target.Active(state.Epoch(s)) {
		return nil, nil
	}
	plan.targetIndex = targetIndex
	return plan, nil
}

// ProcessBuilderPQRegistrations is the builder counterpart: at most one entry per builder pubkey
// and per PQ data value.
func ProcessBuilderPQRegistrations(s abstract.BeaconState, requests *solid.ListSSZ[*solid.BuilderPQRegistrationRequest]) error {
	if requests.Len() == 0 {
		return nil
	}
	requested := make(map[common.Bytes48]struct{}, requests.Len())
	if err := solid.RangeErr[*solid.BuilderPQRegistrationRequest](requests, func(_ int, req *solid.BuilderPQRegistrationRequest, _ int) error {
		if req == nil {
			return errors.New("ProcessBuilderPQRegistrations: nil request")
		}
		requested[req.BuilderPubkey] = struct{}{}
		return nil
	}); err != nil {
		return err
	}
	builders := s.GetBuilders()
	requestedBuilders := make(map[common.Bytes48]*cltypes.Builder, len(requested))
	if builders != nil {
		builders.Range(func(_ int, builder *cltypes.Builder, _ int) bool {
			if builder == nil {
				return true
			}
			if _, ok := requested[builder.Pubkey]; ok {
				requestedBuilders[builder.Pubkey] = builder
			}
			return len(requestedBuilders) < len(requested)
		})
	}
	eligible := func(req *solid.BuilderPQRegistrationRequest) bool {
		builder, ok := requestedBuilders[req.BuilderPubkey]
		return ok && builder.WithdrawableEpoch == s.BeaconConfig().FarFutureEpoch && builder.ExecutionAddress == req.SourceAddress
	}
	namedData := make(map[common.Bytes40]struct{}, requests.Len())
	requests.Range(func(_ int, req *solid.BuilderPQRegistrationRequest, _ int) bool {
		if eligible(req) {
			namedData[req.PQData] = struct{}{}
		}
		return true
	})
	if len(namedData) == 0 {
		return nil
	}
	registrations := s.GetBuilderPQRegistrations()
	position := make(map[common.Bytes48]int, len(requestedBuilders))
	registeredData := make(map[common.Bytes40]struct{}, len(namedData))
	registrations.Range(func(i int, registration *solid.BuilderPQRegistration, _ int) bool {
		if _, ok := requestedBuilders[registration.BuilderPubkey]; ok {
			position[registration.BuilderPubkey] = i
		}
		if _, ok := namedData[registration.PQData]; ok {
			registeredData[registration.PQData] = struct{}{}
		}
		return true
	})

	requests.Range(func(_ int, req *solid.BuilderPQRegistrationRequest, _ int) bool {
		if !eligible(req) {
			return true
		}
		if _, duplicate := registeredData[req.PQData]; duplicate {
			return true
		}
		registration := &solid.BuilderPQRegistration{BuilderPubkey: req.BuilderPubkey, PQData: req.PQData, Slot: s.Slot()}
		if overwrite, ok := position[req.BuilderPubkey]; ok {
			delete(registeredData, registrations.Get(overwrite).PQData)
			registrations.Set(overwrite, registration)
		} else {
			position[req.BuilderPubkey] = registrations.Len()
			registrations.Append(registration)
		}
		registeredData[req.PQData] = struct{}{}
		return true
	})
	s.SetBuilderPQRegistrations(registrations)
	return nil
}

// hasExecutionSource reports whether sourceAddress controls validator: its execution address from Izar,
// and its execution withdrawal credentials before.
func hasExecutionSource(s abstract.BeaconState, validator solid.ValidatorView, sourceAddress common.Address) bool {
	if s.Version() >= clparams.IzarVersion {
		return validator.ExecutionAddress() == sourceAddress
	}
	wc := validator.WithdrawalCredentials()
	return state.HasExecutionWithdrawalCredential(validator, s.BeaconConfig()) && bytes.Equal(sourceAddress[:], wc[12:])
}

func (imp *impl) ProcessConsolidationRequest(s abstract.BeaconState, consolidationRequest *solid.ConsolidationRequest) error {
	if s.Version() < clparams.IzarVersion && isValidSwitchToCompoundingRequest(s, consolidationRequest) {
		// source index
		sourceIndex, exist := s.ValidatorIndexByPubkey(consolidationRequest.SourcePubKey)
		if !exist {
			log.Debug("Validator index not found for source pubkey", "pubkey", consolidationRequest.SourcePubKey)
			return nil
		}
		if err := switchToCompoundingValidator(s, sourceIndex); err != nil {
			return err
		}
		return nil
	}
	// Verify that source != target, so a consolidation cannot be used as an exit.
	if bytes.Equal(consolidationRequest.SourcePubKey[:], consolidationRequest.TargetPubKey[:]) {
		return nil
	}
	// If the pending consolidations queue is full, consolidation requests are ignored
	if s.GetPendingConsolidations().Len() == int(s.BeaconConfig().PendingConsolidationsLimit) {
		return nil
	}
	// If there is too little available consolidation churn limit, consolidation requests are ignored
	if state.GetConsolidationChurnLimit(s) <= s.BeaconConfig().MinActivationBalance {
		return nil
	}
	// source/target index and validator
	sourceIndex, exist := s.ValidatorIndexByPubkey(consolidationRequest.SourcePubKey)
	if !exist {
		log.Debug("Validator index not found for source pubkey", "pubkey", consolidationRequest.SourcePubKey)
		return nil
	}
	targetIndex, exist := s.ValidatorIndexByPubkey(consolidationRequest.TargetPubKey)
	if !exist {
		log.Debug("Validator index not found for target pubkey", "pubkey", consolidationRequest.TargetPubKey)
		return nil
	}
	sourceValidator, err := s.ValidatorForValidatorIndex(int(sourceIndex))
	if err != nil {
		return err
	}
	targetValidator, err := s.ValidatorForValidatorIndex(int(targetIndex))
	if err != nil {
		return err
	}

	if !hasExecutionSource(s, sourceValidator, consolidationRequest.SourceAddress) {
		return nil
	}
	if s.Version() >= clparams.IzarVersion {
		sourceBalance, err := s.ValidatorBalance(int(sourceIndex))
		if err != nil {
			return err
		}
		targetBalance, err := s.ValidatorBalance(int(targetIndex))
		if err != nil {
			return err
		}
		if sourceBalance+targetBalance > targetValidator.MaxEffectiveBalance()+s.BeaconConfig().EffectiveBalanceIncrement {
			return nil
		}
	} else if !state.HasCompoundingWithdrawalCredential(targetValidator, s.BeaconConfig()) {
		// Verify that target has compounding withdrawal credentials
		return nil
	}
	// Verify the source and the target are active
	curEpoch := state.Epoch(s)
	if !sourceValidator.Active(curEpoch) || !targetValidator.Active(curEpoch) {
		return nil
	}
	// Verify exits for source and target have not been initiated
	if sourceValidator.ExitEpoch() != s.BeaconConfig().FarFutureEpoch ||
		targetValidator.ExitEpoch() != s.BeaconConfig().FarFutureEpoch {
		return nil
	}
	// Verify the source has been active long enough
	if curEpoch < sourceValidator.ActivationEpoch()+s.BeaconConfig().ShardCommitteePeriod {
		log.Info("[Consolidation] Source has not been active long enough, ignoring consolidation request", "slot", s.Slot(), "curEpoch", curEpoch, "activationEpoch", sourceValidator.ActivationEpoch())
		return nil
	}
	// Verify the source has no pending withdrawals in the queue
	if GetPendingBalanceToWithdraw(s, sourceIndex) > 0 {
		log.Info("[Consolidation] Source has pending withdrawals, ignoring consolidation request", "slot", s.Slot())
		return nil
	}

	// Initiate source validator exit and append pending consolidation
	exitEpoch := computeConsolidationEpochAndUpdateChurn(s, sourceValidator.EffectiveBalance())
	if err := s.SetExitEpochForValidatorAtIndex(int(sourceIndex), exitEpoch); err != nil {
		return err
	}
	if err := s.SetWithdrawableEpochForValidatorAtIndex(int(sourceIndex), exitEpoch+s.BeaconConfig().MinValidatorWithdrawabilityDelay); err != nil {
		return err
	}

	s.AppendPendingConsolidation(&solid.PendingConsolidation{
		SourceIndex: sourceIndex,
		TargetIndex: targetIndex,
	})
	s.RemoveValidatorPQRegistration(sourceIndex)
	return nil
}

func isValidSwitchToCompoundingRequest(s abstract.BeaconState, request *solid.ConsolidationRequest) bool {
	// Switch to compounding requires source and target be equal
	if !bytes.Equal(request.SourcePubKey[:], request.TargetPubKey[:]) {
		return false
	}
	// Verify pubkey exists
	vindex, exist := s.ValidatorIndexByPubkey(request.SourcePubKey)
	if !exist {
		return false
	}
	sourceValidator, err := s.ValidatorForValidatorIndex(int(vindex))
	if err != nil {
		log.Warn("Error getting validator for source pubkey", "error", err)
		return false
	}
	// Verify request has been authorized
	wc := sourceValidator.WithdrawalCredentials()
	if !bytes.Equal(wc[12:], request.SourceAddress[:]) {
		return false
	}
	// Verify source withdrawal credentials
	if !state.HasEth1WithdrawalCredential(sourceValidator, s.BeaconConfig()) {
		return false
	}
	// Verify the source is active
	curEpoch := state.Epoch(s)
	if !sourceValidator.Active(curEpoch) {
		return false
	}
	// Verify exit for source has not been initiated
	if sourceValidator.ExitEpoch() != s.BeaconConfig().FarFutureEpoch {
		return false
	}
	return true
}

func switchToCompoundingValidator(s abstract.BeaconState, vindex uint64) error {
	validator, err := s.ValidatorForValidatorIndex(int(vindex))
	if err != nil {
		return err
	}
	// copy the withdrawal credentials
	wc := validator.WithdrawalCredentials()
	newWc := common.Hash{}
	copy(newWc[:], wc[:])
	newWc[0] = byte(s.BeaconConfig().CompoundingWithdrawalPrefix)
	if err := s.SetWithdrawalCredentialForValidatorAtIndex(int(vindex), newWc); err != nil {
		return err
	}
	validator, err = s.ValidatorForValidatorIndex(int(vindex))
	if err != nil {
		return err
	}
	return state.QueueExcessActiveBalance(s, vindex, validator)
}

// compute_consolidation_epoch_and_update_churn
func computeConsolidationEpochAndUpdateChurn(s abstract.BeaconState, consolidationBalance uint64) uint64 {
	earlistConsolidationEpoch := max(
		s.GetEarlistConsolidationEpoch(),
		state.ComputeActivationExitEpoch(s.BeaconConfig(), state.Epoch(s)),
	)
	perEpochConsolidationChurn := state.GetConsolidationChurnLimit(s)
	// New epoch for consolidations.
	var consolidationBalanceToConsume uint64
	if s.GetEarlistConsolidationEpoch() < earlistConsolidationEpoch {
		consolidationBalanceToConsume = perEpochConsolidationChurn
	} else {
		consolidationBalanceToConsume = s.GetConsolidationBalanceToConsume()
	}
	// Consolidation doesn't fit in the current earliest epoch.
	if consolidationBalance > consolidationBalanceToConsume {
		balanceToProcess := consolidationBalance - consolidationBalanceToConsume
		additionalEpochs := (balanceToProcess-1)/perEpochConsolidationChurn + 1
		earlistConsolidationEpoch += additionalEpochs
		consolidationBalanceToConsume += additionalEpochs * perEpochConsolidationChurn
	}
	// Consume the balance and update state variables.
	s.SetConsolidationBalanceToConsume(consolidationBalanceToConsume - consolidationBalance)
	s.SetEarlistConsolidationEpoch(earlistConsolidationEpoch)
	return earlistConsolidationEpoch
}

// ProcessPayloadAttestation validates a single payload attestation.
// [New in Gloas:EIP7732]
func (imp *impl) ProcessPayloadAttestation(s abstract.BeaconState, payloadAttestation *cltypes.PayloadAttestation) error {
	if payloadAttestation == nil || payloadAttestation.Data == nil || payloadAttestation.AggregationBits == nil {
		return errors.New("ProcessPayloadAttestation: nil payload attestation")
	}
	data := payloadAttestation.Data
	// Check that the attestation is for the parent beacon block
	header := s.LatestBlockHeader()
	if data.BeaconBlockRoot != header.ParentRoot {
		return fmt.Errorf("ProcessPayloadAttestation: beacon_block_root %v does not match latest_block_header.parent_root %v", data.BeaconBlockRoot, header.ParentRoot)
	}
	// Check that the attestation is for the previous slot
	if data.Slot+1 != s.Slot() {
		return fmt.Errorf("ProcessPayloadAttestation: attestation slot %d + 1 != state slot %d", data.Slot, s.Slot())
	}
	return nil
}
