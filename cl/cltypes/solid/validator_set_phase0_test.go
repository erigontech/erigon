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

package solid

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidatorSetWithoutPhase0DataStaysLazy(t *testing.T) {
	tests := map[string]func(*testing.T) *ValidatorSet{
		"constructed": func(t *testing.T) *ValidatorSet {
			return NewValidatorSetWithLength(4, 2, false)
		},
		"decoded": func(t *testing.T) *ValidatorSet {
			set := NewValidatorSet(4)
			require.NoError(t, set.DecodeSSZ(make([]byte, 2*ValidatorSize), 0))
			return set
		},
	}

	for name, newSet := range tests {
		t.Run(name, func(t *testing.T) {
			set := newSet(t)
			require.Nil(t, set.phase0Data)

			copySet := NewValidatorSet(4)
			set.CopyTo(copySet)
			require.Nil(t, copySet.phase0Data)

			set.Append(NewValidator())
			copySet.Append(NewValidator())
			require.Nil(t, set.phase0Data)
			require.Nil(t, copySet.phase0Data)
		})
	}
}

func TestValidatorSetPhase0DataSettersCheckBounds(t *testing.T) {
	set := NewValidatorSetWithLength(4, 2, false)
	attestation := &PendingAttestation{}

	require.Panics(t, func() {
		set.SetMinCurrentInclusionDelayAttestation(set.Length(), attestation)
	})
	require.Panics(t, func() {
		set.SetMinPreviousInclusionDelayAttestation(set.Length(), attestation)
	})
}

func TestValidatorSetPhase0DataCopyTo(t *testing.T) {
	set, current, previous := newValidatorSetWithPhase0Data()

	copySet := NewValidatorSetWithLength(4, 2, false)
	copySet.SetMinCurrentInclusionDelayAttestation(0, &PendingAttestation{})
	copyBacking := &copySet.phase0Data[0]
	set.CopyTo(copySet)
	require.Same(t, copyBacking, &copySet.phase0Data[0])
	require.Same(t, current, copySet.MinCurrentInclusionDelayAttestation(0))
	require.Same(t, previous, copySet.MinPreviousInclusionDelayAttestation(1))
}

func TestValidatorSetPhase0DataAppend(t *testing.T) {
	set, current, previous := newValidatorSetWithPhase0Data()
	copySet := NewValidatorSetWithLength(4, 2, false)
	set.CopyTo(copySet)

	set.Append(NewValidator())
	copySet.Append(NewValidator())
	for _, validators := range []*ValidatorSet{set, copySet} {
		require.Len(t, validators.phase0Data, validators.Length())
		require.Nil(t, validators.MinCurrentInclusionDelayAttestation(2))
		require.Nil(t, validators.MinPreviousInclusionDelayAttestation(2))
		require.Same(t, current, validators.MinCurrentInclusionDelayAttestation(0))
		require.Same(t, previous, validators.MinPreviousInclusionDelayAttestation(1))
	}
}

func newValidatorSetWithPhase0Data() (*ValidatorSet, *PendingAttestation, *PendingAttestation) {
	set := NewValidatorSetWithLength(4, 2, false)
	current := &PendingAttestation{InclusionDelay: 1}
	previous := &PendingAttestation{InclusionDelay: 2}
	set.SetMinCurrentInclusionDelayAttestation(0, current)
	set.SetMinPreviousInclusionDelayAttestation(1, previous)
	return set, current, previous
}

func TestValidatorSetCopyWithoutPhase0DataClearsTarget(t *testing.T) {
	source := NewValidatorSetWithLength(4, 2, false)
	target := NewValidatorSetWithLength(4, 2, false)
	target.SetMinCurrentInclusionDelayAttestation(0, &PendingAttestation{InclusionDelay: 1})
	target.SetMinPreviousInclusionDelayAttestation(1, &PendingAttestation{InclusionDelay: 2})

	source.CopyTo(target)

	require.Nil(t, target.phase0Data)
	for i := range target.Length() {
		require.Nil(t, target.MinCurrentInclusionDelayAttestation(i))
		require.Nil(t, target.MinPreviousInclusionDelayAttestation(i))
	}
}

func TestValidatorSetClearPhase0Data(t *testing.T) {
	set := NewValidatorSetWithLength(4, 2, false)
	set.SetMinCurrentInclusionDelayAttestation(0, &PendingAttestation{InclusionDelay: 1})

	set.ClearPhase0Data()

	require.Equal(t, 2, set.Length())
	require.Nil(t, set.phase0Data)
	require.Nil(t, set.MinCurrentInclusionDelayAttestation(0))
}

func TestValidatorSetClearClearsPhase0Data(t *testing.T) {
	set := NewValidatorSetWithLength(4, 2, false)
	set.SetMinPreviousInclusionDelayAttestation(1, &PendingAttestation{InclusionDelay: 2})
	set.Clear()
	require.Zero(t, set.Length())
	require.Nil(t, set.phase0Data)
}

func TestValidatorSetDecodeSSZClearsPhase0Data(t *testing.T) {
	set := NewValidatorSetWithLength(4, 2, false)
	set.SetMinCurrentInclusionDelayAttestation(0, &PendingAttestation{InclusionDelay: 1})
	require.NotNil(t, set.phase0Data)

	require.NoError(t, set.DecodeSSZ(make([]byte, 3*ValidatorSize), 0))

	require.Nil(t, set.phase0Data)
	for i := range set.Length() {
		require.Nil(t, set.MinCurrentInclusionDelayAttestation(i))
		require.Nil(t, set.MinPreviousInclusionDelayAttestation(i))
	}
}
