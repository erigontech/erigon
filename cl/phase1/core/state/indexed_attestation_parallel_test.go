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

package state_test

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/utils/bls"
)

func TestIsValidUniqueIndexedAttestationManyAttesters(t *testing.T) {
	const count = 5000
	cfg := &clparams.MainnetBeaconConfig
	s := state.New(cfg)
	s.SetVersion(clparams.ElectraVersion)

	data := &solid.AttestationData{}
	domain, err := s.GetDomain(cfg.DomainBeaconAttester, data.Target.Epoch)
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(data, domain)
	require.NoError(t, err)

	var keys [4][48]byte
	var signatures [4][]byte
	for i := range keys {
		privateKey, err := bls.GenerateKey()
		require.NoError(t, err)
		copy(keys[i][:], bls.CompressPublicKey(privateKey.PublicKey()))
		signatures[i] = privateKey.Sign(signingRoot[:]).Bytes()
	}

	var indices []uint64
	var signed [][]byte
	for i := range count {
		require.NoError(t, s.AddValidator(solid.NewValidatorFromParameters(keys[i%4], [32]byte{}, 0, false, 0, 0, 0, 0), 0))
		indices = append(indices, uint64(i))
		signed = append(signed, signatures[i%4])
	}
	aggregate, err := bls.AggregateSignatures(signed)
	require.NoError(t, err)

	verify := func() (bool, error) {
		att := &cltypes.IndexedAttestation{AttestingIndices: solid.NewRawUint64List(len(indices), indices), Data: data}
		copy(att.Signature[:], aggregate)
		return state.IsValidUniqueIndexedAttestation(s, att)
	}

	valid, err := verify()
	require.NoError(t, err)
	require.True(t, valid)

	indices[count/2+1]++
	_, err = verify()
	require.ErrorContains(t, err, "invalid aggregate signature")

	indices[count/2+1] = count
	_, err = verify()
	require.ErrorIs(t, err, raw.ErrInvalidValidatorIndex)

	indices[count/2+1] = 1<<64 - 1
	_, err = verify()
	require.ErrorIs(t, err, raw.ErrInvalidValidatorIndex)

	var undecodable [48]byte
	copy(undecodable[:], bytes.Repeat([]byte{0xff}, 48))
	require.NoError(t, s.AddValidator(solid.NewValidatorFromParameters(undecodable, [32]byte{}, 0, false, 0, 0, 0, 0), 0))
	indices[count/2+1] = count
	_, err = verify()
	require.ErrorContains(t, err, bls.ErrDeserializePublicKey.Error())
}
