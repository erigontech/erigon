package state

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
)

func TestBuilderBalanceAfterWithdrawalsSaturatesWithoutOverflow(t *testing.T) {
	validatorIndex := ConvertBuilderIndexToValidatorIndex(0)
	withdrawals := []*cltypes.Withdrawal{
		{Validator: validatorIndex, Amount: math.MaxUint64},
		{Validator: validatorIndex, Amount: 1},
	}

	require.Zero(t, getBuilderBalanceAfterWithdrawals(10, 0, withdrawals))
}

func TestIsValidIndexedAttestationRejectsOversizedGloasIndicesBeforeLookup(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	limit := int(cfg.MaxValidatorsPerCommittee * cfg.MaxCommitteesPerSlot)
	indices := make([]uint64, limit+1)
	for i := range indices {
		indices[i] = uint64(i)
	}
	attestation := cltypes.NewIndexedAttestationWithConfig(clparams.GloasVersion, &cfg)
	attestation.AttestingIndices = solid.NewRawUint64List(limit, indices)

	valid, err := IsValidIndexedAttestation(New(&cfg), attestation)
	require.False(t, valid)
	require.ErrorContains(t, err, "too many attesting indices")
}

func TestValidateIndexedAttestationRejectsUnknownValidatorBeforeIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := New(&cfg)
	s.SetVersion(clparams.HezeVersion)
	require.NoError(t, s.AddValidator(solid.NewValidator(), 0))
	attestation := cltypes.NewIndexedAttestationWithConfig(clparams.HezeVersion, &cfg)
	attestation.AttestingIndices = solid.NewRawUint64List(2, []uint64{0, 1})

	require.ErrorContains(t, ValidateIndexedAttestation(s, attestation), "attesting index 1 is out of range")
}

func TestValidateIndexedAttestationIndicesSaturatesConfigLimit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MaxValidatorsPerCommittee = 1 << 63
	cfg.MaxCommitteesPerSlot = 2
	indices := solid.NewRawUint64List(1, []uint64{0})

	require.NoError(t, ValidateIndexedAttestationIndices(&cfg, clparams.GloasVersion, indices))
}

func TestValidateIndexedAttestationIndicesRejectsNilConfig(t *testing.T) {
	indices := solid.NewRawUint64List(1, []uint64{0})
	require.Error(t, ValidateIndexedAttestationIndices(nil, clparams.GloasVersion, indices))
}

func TestGetPendingPartialWithdrawalsRejectsIndexPastInt(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := New(&cfg)
	s.SetVersion(clparams.ElectraVersion)
	for _, index := range []uint64{1 << 63, math.MaxUint64} {
		s.SetPendingPartialWithdrawals(solid.NewPendingWithdrawalList(&cfg))
		s.AppendPendingPartialWithdrawal(&solid.PendingPartialWithdrawal{ValidatorIndex: index, Amount: 1})
		_, _, _, err := GetPendingPartialWithdrawals(s, 0, nil)
		require.ErrorContains(t, err, "out of range")
	}
}
