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

package machine

import (
	"bytes"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	corestate "github.com/erigontech/erigon/cl/phase1/core/state"
)

// pqBlockProcessor fails on every operation that PQ removes from block processing.
type pqBlockProcessor struct {
	parentSlotProcessor
	randaoReveal []byte
}

var errRemovedInPQ = errors.New("removed in PQ")

func (p *pqBlockProcessor) ProcessRandao(_ abstract.BeaconState, reveal []byte, _ uint64) error {
	p.randaoReveal = reveal
	return nil
}

func (*pqBlockProcessor) ProcessSyncAggregate(abstract.BeaconState, *cltypes.SyncAggregate) error {
	return errRemovedInPQ
}

func (*pqBlockProcessor) ProcessVoluntaryExit(abstract.BeaconState, *cltypes.SignedVoluntaryExit) error {
	return errRemovedInPQ
}

func (*pqBlockProcessor) ProcessBlsToExecutionChange(abstract.BeaconState, *cltypes.SignedBLSToExecutionChange) error {
	return errRemovedInPQ
}

func (*pqBlockProcessor) ProcessPayloadAttestation(abstract.BeaconState, *cltypes.PayloadAttestation) error {
	return errRemovedInPQ
}

func TestProcessBlockPQ(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := corestate.New(&cfg)
	s.SetVersion(clparams.PQVersion)
	require.NoError(t, s.SetSlot(65))
	require.NoError(t, s.AddValidator(solid.NewValidatorPQ(), 0))
	s.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: 63})
	s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{})
	block := cltypes.NewBeaconBlock(&cfg, clparams.PQVersion)
	block.Slot = 65
	block.Body.VRFProof = bytes.Repeat([]byte{7}, clparams.VRFProofSize)
	block.Body.VoluntaryExits.Append(&cltypes.SignedVoluntaryExit{VoluntaryExit: &cltypes.VoluntaryExit{}})
	block.Body.ExecutionChanges.Append(&cltypes.SignedBLSToExecutionChange{Message: &cltypes.BLSToExecutionChange{}})
	block.Body.PayloadAttestations.Append(&cltypes.PayloadAttestation{})
	p := &pqBlockProcessor{}

	require.NoError(t, ProcessBlock(p, s, block))
	require.Equal(t, block.Body.VRFProof, p.randaoReveal)
	require.Equal(t, uint64(63), p.attestationParentSlot)
}

func TestProcessOperationsPQAttestationLimit(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := corestate.New(&cfg)
	s.SetVersion(clparams.PQVersion)
	body := cltypes.NewBeaconBody(&cfg, clparams.PQVersion)
	for range cfg.MaxAttestationsPQ {
		body.Attestations.Append(&solid.Attestation{})
	}
	_, _, _, err := ProcessOperations(noopBlockOperationProcessor{}, s, body, 0)
	require.NoError(t, err)

	body.Attestations.Append(&solid.Attestation{})
	_, _, _, err = ProcessOperations(noopBlockOperationProcessor{}, s, body, 0)
	require.ErrorContains(t, err, "too many attestations")
}
