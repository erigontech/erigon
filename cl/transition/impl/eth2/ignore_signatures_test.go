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

package eth2

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

func TestIgnoreSignatures(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := state.New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	require.NoError(t, s.SetSlot(40))
	for range 2 {
		require.NoError(t, s.AddValidator(solid.NewValidatorPQ(), 0))
	}
	unsigned := func(root byte, signatures int) *cltypes.IndexedAttestation {
		att := cltypes.NewIndexedAttestationWithConfig(clparams.IzarVersion, &cfg)
		att.AttestingIndices = solid.NewRawUint64List(2, []uint64{0, 1})
		att.Data = &solid.AttestationData{BeaconBlockRoot: common.Hash{root}}
		for range signatures {
			att.XMSSSignatures.Append(&solid.XMSSSignature{})
		}
		return att
	}
	slashing := &cltypes.AttesterSlashing{Attestation_1: unsigned(1, 2), Attestation_2: unsigned(2, 2)}
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.IzarVersion)
	verifying := &impl{FullValidation: true}
	ignoring := &impl{FullValidation: true, IgnoreSignatures: true}

	require.ErrorIs(t, verifying.VerifyBlockSignature(s, block), ErrInvalidBlockSignature)
	require.NoError(t, ignoring.VerifyBlockSignature(s, block))

	require.ErrorIs(t, verifying.ProcessAttesterSlashing(s, slashing), pq.ErrInvalidSignature)
	require.EqualError(t, ignoring.ProcessAttesterSlashing(s, slashing), "no validators slashed")

	attestations := []*cltypes.IndexedAttestation{slashing.Attestation_1}
	_, err := verifying.batchVerifyAttestations(s, attestations)
	require.ErrorIs(t, err, pq.ErrInvalidSignature)
	valid, err := ignoring.batchVerifyAttestations(s, attestations)
	require.NoError(t, err)
	require.True(t, valid)

	_, err = ignoring.batchVerifyAttestations(s, []*cltypes.IndexedAttestation{unsigned(1, 1)})
	require.ErrorContains(t, err, "signature count")
}
