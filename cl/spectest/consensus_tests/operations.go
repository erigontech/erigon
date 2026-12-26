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

package consensus_tests

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/spectest/spectest"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
)

const (
	attestationFileName      = "attestation.ssz_snappy"
	attesterSlashingFileName = "attester_slashing.ssz_snappy"
	proposerSlashingFileName = "proposer_slashing.ssz_snappy"
	blockFileName            = "block.ssz_snappy"
	depositFileName          = "deposit.ssz_snappy"
	syncAggregateFileName    = "sync_aggregate.ssz_snappy"
	voluntaryExitFileName    = "voluntary_exit.ssz_snappy"
	executionPayloadFileName = "execution_payload.ssz_snappy"
	addressChangeFileName    = "address_change.ssz_snappy"
	builderDepositFileName   = "builder_deposit_request.ssz_snappy"
	builderExitFileName      = "builder_exit_request.ssz_snappy"

	validatorPQRegistrationFileName = "validator_pq_registration_request.ssz_snappy"
	builderPQRegistrationFileName   = "builder_pq_registration_request.ssz_snappy"
)

func operationAttestationHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	att := &solid.Attestation{}
	if err := spectest.ReadSszOld(root, att, c.Version(), attestationFileName); err != nil {
		return err
	}
	var parentSlot uint64
	if preState.Version() >= clparams.GloasVersion {
		parentSlot = preState.LatestBlockHeader().Slot
	}
	if err := c.Machine.ProcessAttestations(preState, solid.NewDynamicListSSZFromList([]*solid.Attestation{att}, 128), parentSlot); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)
	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationAttesterSlashingHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	att := &cltypes.AttesterSlashing{}
	if err := spectest.ReadSszOld(root, att, c.Version(), attesterSlashingFileName); err != nil {
		return err
	}
	if err := c.Machine.ProcessAttesterSlashing(preState, att); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)
	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationProposerSlashingHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	att := &cltypes.ProposerSlashing{}
	if err := spectest.ReadSszOld(root, att, c.Version(), proposerSlashingFileName); err != nil {
		return err
	}
	if err := c.Machine.ProcessProposerSlashing(preState, att); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	proposer, err := preState.ValidatorForValidatorIndex(int(att.Header1.Header.ProposerIndex))
	if err != nil {
		return err
	}
	for _, signedHeader := range []*cltypes.SignedBeaconBlockHeader{att.Header1, att.Header2} {
		domain, err := preState.GetDomain(
			preState.BeaconConfig().DomainBeaconProposer,
			state.GetEpochAtSlot(preState.BeaconConfig(), signedHeader.Header.Slot),
		)
		if err != nil {
			return fmt.Errorf("unable to get domain: %w", err)
		}
		signingRoot, err := fork.ComputeSigningRoot(signedHeader.Header, domain)
		if err != nil {
			return fmt.Errorf("unable to compute signing root: %w", err)
		}
		var valid bool
		if preState.Version() >= clparams.IzarVersion {
			err = pq.XMSSVerify(proposer.XMSSPublicKey(), pq.SigningMessage(signingRoot), signedHeader.XMSSSignature)
			valid = err == nil
		} else {
			pk := proposer.PublicKey()
			valid, err = bls.Verify(signedHeader.Signature[:], signingRoot[:], pk[:])
		}
		if err != nil || !valid {
			if expectedError {
				return nil
			}
			return errors.New("verification error")
		}
	}

	if expectedError {
		return errors.New("expected error")
	}

	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)
	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationRandaoHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	body := cltypes.NewBeaconBody(&clparams.MainnetBeaconConfig, c.Version())
	if err := spectest.ReadSszOld(root, body, c.Version(), "body.ssz_snappy"); err != nil {
		return err
	}
	proposerIndex, err := preState.GetBeaconProposerIndex()
	if err != nil {
		return err
	}
	var reveal []byte
	if c.Version() >= clparams.IzarVersion {
		reveal = body.GetVRFProof()
	} else {
		randao := body.GetRandaoReveal()
		reveal = randao[:]
	}
	if err := c.Machine.ProcessRandao(preState, reveal, proposerIndex); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)
	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)
	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationBlockHeaderHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	block := cltypes.NewBeaconBlock(&clparams.MainnetBeaconConfig, c.Version())
	if err := spectest.ReadSszOld(root, block, c.Version(), blockFileName); err != nil {
		return err
	}
	bodyRoot, err := block.Body.HashSSZ()
	require.NoError(t, err)
	if err := c.Machine.ProcessBlockHeader(preState, block.Slot, block.ProposerIndex, block.ParentRoot, bodyRoot); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)
	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationDepositHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	deposit := &cltypes.Deposit{}
	if err := spectest.ReadSszOld(root, deposit, c.Version(), depositFileName); err != nil {
		return err
	}
	if err := c.Machine.ProcessDeposit(preState, deposit); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)
	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationSyncAggregateHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	agg := cltypes.NewSyncAggregate()
	if err := spectest.ReadSszOld(root, agg, c.Version(), syncAggregateFileName); err != nil {
		return err
	}
	if err := c.Machine.ProcessSyncAggregate(preState, agg); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)
	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationVoluntaryExitHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	vo := &cltypes.SignedVoluntaryExit{}
	if err := spectest.ReadSszOld(root, vo, c.Version(), voluntaryExitFileName); err != nil {
		return err
	}
	if err := c.Machine.ProcessVoluntaryExit(preState, vo); err != nil {
		if expectedError {
			return nil
		}
		return err
	}

	// we have removed signature verification from the function, to make this test pass we do it here.
	var domain []byte
	voluntaryExit := vo.VoluntaryExit

	if preState.Version() < clparams.DenebVersion {
		domain, err = preState.GetDomain(preState.BeaconConfig().DomainVoluntaryExit, voluntaryExit.Epoch)
	} else if preState.Version() >= clparams.DenebVersion {
		domain, err = fork.ComputeDomain(preState.BeaconConfig().DomainVoluntaryExit[:], utils.Uint32ToBytes4(uint32(preState.BeaconConfig().CapellaForkVersion)), preState.GenesisValidatorsRoot())
	}
	if err != nil {
		return err
	}
	signingRoot, err := fork.ComputeSigningRoot(voluntaryExit, domain)
	if err != nil {
		return err
	}

	// [New in Gloas:EIP7732] Get pubkey from builders for builder indices
	var pk [48]byte
	if preState.Version() >= clparams.GloasVersion && state.IsBuilderIndex(voluntaryExit.ValidatorIndex) {
		builderIndex := state.ConvertValidatorIndexToBuilderIndex(voluntaryExit.ValidatorIndex)
		builders := preState.GetBuilders()
		if builders == nil || builderIndex >= uint64(builders.Len()) {
			if expectedError {
				return nil
			}
			return fmt.Errorf("invalid builder index %d", builderIndex)
		}
		pk = builders.Get(int(builderIndex)).Pubkey
	} else {
		validator, err := preState.ValidatorForValidatorIndex(int(voluntaryExit.ValidatorIndex))
		if err != nil {
			return err
		}
		pk = validator.PublicKey()
	}

	valid, err := bls.Verify(vo.Signature[:], signingRoot[:], pk[:])
	if err != nil || !valid {
		if expectedError {
			return nil
		}
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)
	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationWithdrawalHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}

	// [Modified in Gloas:EIP7732] In GLOAS, withdrawals are computed from state
	// rather than extracted from an execution payload.
	var withdrawals *solid.ListSSZ[*cltypes.Withdrawal]
	if c.Version() < clparams.GloasVersion {
		executionPayload := cltypes.NewEth1Block(c.Version(), &clparams.MainnetBeaconConfig)
		if err := spectest.ReadSszOld(root, executionPayload, c.Version(), executionPayloadFileName); err != nil {
			return err
		}
		withdrawals = executionPayload.Withdrawals
	}

	if err := c.Machine.ProcessWithdrawals(preState, withdrawals); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)
	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationSignedBlsChangeHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	change := &cltypes.SignedBLSToExecutionChange{}
	if err := spectest.ReadSszOld(root, change, c.Version(), addressChangeFileName); err != nil {
		return err
	}
	if err := c.Machine.ProcessBlsToExecutionChange(preState, change); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)

	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationConsolidationRequestHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	consolidation := &solid.ConsolidationRequest{}
	if err := spectest.ReadSszOld(root, consolidation, c.Version(), "consolidation_request.ssz_snappy"); err != nil {
		return err
	}
	if err := c.Machine.ProcessConsolidationRequest(preState, consolidation); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)

	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationDepositRequstHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	request := &solid.DepositRequest{}
	if err := spectest.ReadSszOld(root, request, c.Version(), "deposit_request.ssz_snappy"); err != nil {
		return err
	}
	if err := c.Machine.ProcessDepositRequest(preState, request); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)

	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationWithdrawalRequstHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	request := &solid.WithdrawalRequest{}
	if err := spectest.ReadSszOld(root, request, c.Version(), "withdrawal_request.ssz_snappy"); err != nil {
		return err
	}
	if err := c.Machine.ProcessWithdrawalRequest(preState, request); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)

	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationBuilderDepositRequestHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	request := &solid.BuilderDepositRequest{}
	if err := spectest.ReadSszOld(root, request, c.Version(), builderDepositFileName); err != nil {
		return err
	}
	if err := c.Machine.ProcessBuilderDepositRequest(preState, request); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)
	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationBuilderExitRequestHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	request := &solid.BuilderExitRequest{}
	if err := spectest.ReadSszOld(root, request, c.Version(), builderExitFileName); err != nil {
		return err
	}
	if err := c.Machine.ProcessBuilderExitRequest(preState, request); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)
	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationValidatorPQRegistrationRequestHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	request := &solid.ValidatorPQRegistrationRequest{}
	if err := spectest.ReadSszOld(root, request, c.Version(), validatorPQRegistrationFileName); err != nil {
		return err
	}
	return runPQRegistrationRequest(t, root, c, func(s *state.CachingBeaconState) error {
		requests := cltypes.NewExecutionRequestsWithVersion(s.BeaconConfig(), c.Version()).ValidatorPQRegistrations
		requests.Append(request)
		return eth2.ProcessValidatorPQRegistrations(s, requests)
	})
}

func operationBuilderPQRegistrationRequestHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	request := &solid.BuilderPQRegistrationRequest{}
	if err := spectest.ReadSszOld(root, request, c.Version(), builderPQRegistrationFileName); err != nil {
		return err
	}
	return runPQRegistrationRequest(t, root, c, func(s *state.CachingBeaconState) error {
		requests := cltypes.NewExecutionRequestsWithVersion(s.BeaconConfig(), c.Version()).BuilderPQRegistrations
		requests.Append(request)
		return eth2.ProcessBuilderPQRegistrations(s, requests)
	})
}

func runPQRegistrationRequest(t *testing.T, root fs.FS, c spectest.TestCase, apply func(*state.CachingBeaconState) error) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	if err := apply(preState); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)
	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)
	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationExecutionPayloadHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}

	var execMeta struct {
		ExecutionValid bool `yaml:"execution_valid"`
	}
	execMeta.ExecutionValid = true // default to true if file doesn't exist
	// file may not exist (e.g. GLOAS tests use signed_envelope); ignore
	_ = spectest.ReadMeta(root, "execution.yaml", &execMeta)

	if c.Version() >= clparams.GloasVersion {
		// [New in Gloas:EIP7732] execution_payload tests use signed_envelope.ssz_snappy
		envelope := &cltypes.SignedExecutionPayloadEnvelope{
			Message: cltypes.NewExecutionPayloadEnvelope(&clparams.MainnetBeaconConfig),
		}
		if err := spectest.ReadSszOld(root, envelope, c.Version(), "signed_envelope.ssz_snappy"); err != nil {
			return err
		}
		if err := c.Machine.ProcessExecutionPayloadEnvelope(preState, envelope); err != nil {
			if expectedError {
				return nil
			}
			return err
		}
	} else {
		body := cltypes.NewBeaconBody(&clparams.MainnetBeaconConfig, c.Version())
		if err := spectest.ReadSszOld(root, body, c.Version(), "body.ssz_snappy"); err != nil {
			return err
		}
		if err := c.Machine.ProcessExecutionPayload(preState, body); err != nil {
			if expectedError {
				return nil
			}
			return err
		}
	}

	// If the EL would reject this payload (execution_valid: false) but the CL
	// handler returned no error, treat as pass — we cannot simulate EL rejection
	// in a CL-only spectest.
	if !execMeta.ExecutionValid && expectedError {
		return nil
	}

	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)

	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func verifySignatureSet(signature, signingRoot, publicKey []byte, err error) error {
	if err != nil {
		return err
	}
	valid, err := bls.Verify(signature, signingRoot, publicKey)
	if err != nil {
		return err
	}
	if !valid {
		return errors.New("verification error")
	}
	return nil
}

func operationExecutionPayloadBidHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	signedBid := &cltypes.SignedExecutionPayloadBid{}
	if err := spectest.ReadSszOld(root, signedBid, c.Version(), "execution_payload_bid.ssz_snappy"); err != nil {
		return err
	}
	if signedBid.Message == nil {
		return errors.New("execution payload bid message is nil")
	}
	block := cltypes.NewBeaconBlock(&clparams.MainnetBeaconConfig, c.Version())
	block.Slot = signedBid.Message.Slot
	block.ParentRoot = signedBid.Message.ParentBlockRoot
	block.Body.SignedExecutionPayloadBid = signedBid
	if err := c.Machine.ProcessExecutionPayloadBid(preState, block); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if signedBid.Message.BuilderIndex != clparams.BuilderIndexSelfBuild {
		var err error
		if preState.Version() >= clparams.IzarVersion {
			var signingRoot, pubkey []byte
			_, signingRoot, pubkey, err = state.ExecutionPayloadBidSignatureSet(preState, signedBid)
			if err == nil {
				err = pq.XMSSVerify(state.RequestXMSSPubkey(common.Bytes48(pubkey)), pq.SigningMessage([32]byte(signingRoot)), signedBid.XMSSSignature)
			}
		} else {
			err = verifySignatureSet(state.ExecutionPayloadBidSignatureSet(preState, signedBid))
		}
		if err != nil {
			if expectedError {
				return nil
			}
			return err
		}
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)

	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationParentExecutionPayloadHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	block := cltypes.NewBeaconBlock(&clparams.MainnetBeaconConfig, c.Version())
	if err := spectest.ReadSszOld(root, block, c.Version(), blockFileName); err != nil {
		return err
	}
	if err := c.Machine.ProcessParentExecutionPayload(preState, block); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)

	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}

func operationPayloadAttestationHandler(t *testing.T, root fs.FS, c spectest.TestCase) error {
	preState := readFrozenPreState(t, root, c.Version())
	postState, err := spectest.ReadBeaconState(root, c.Version(), "post.ssz_snappy")
	expectedError := os.IsNotExist(err)
	if err != nil && !expectedError {
		return err
	}
	att := &cltypes.PayloadAttestation{}
	if err := spectest.ReadSszOld(root, att, c.Version(), "payload_attestation.ssz_snappy"); err != nil {
		return err
	}
	if err := c.Machine.ProcessPayloadAttestation(preState, att); err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	indexedAttestation, err := preState.GetIndexedPayloadAttestation(att)
	if err == nil {
		err = verifySignatureSet(state.IndexedPayloadAttestationSignatureSet(preState, indexedAttestation))
	}
	if err != nil {
		if expectedError {
			return nil
		}
		return err
	}
	if expectedError {
		return errors.New("expected error")
	}
	haveRoot, err := preState.HashSSZ()
	require.NoError(t, err)

	expectedRoot, err := postState.HashSSZ()
	require.NoError(t, err)

	assert.EqualValues(t, expectedRoot, haveRoot)
	return nil
}
