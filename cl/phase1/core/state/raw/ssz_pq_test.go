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

package raw

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common"
)

func newTestPQState(t *testing.T) *BeaconState {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	s := New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	s.slot = 77
	s.latestBlockHash = common.HexToHash("0x33")
	for i := range 3 {
		v := solid.NewValidatorPQ()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1)})
		v.SetVrfRoot(common.Bytes40{0: byte(i + 1)})
		v.SetEffectiveBalance(32_000_000_000)
		s.validators.Append(v)
		s.balances.Append(32_000_000_000 + uint64(i))
		s.inactivityScores.Append(uint64(i))
		s.previousEpochParticipation.Append(1)
		s.currentEpochParticipation.Append(2)
	}
	builder := &cltypes.Builder{}
	builderSSZ := append(bytes.Repeat([]byte{7}, 32), make([]byte, cltypes.BuilderEncodingSize(clparams.IzarVersion)-32)...)
	require.NoError(t, builder.DecodeSSZ(builderSSZ, int(clparams.IzarVersion)))
	s.builders.Append(builder)
	s.ptcWindow = solid.NewUint64VectorOfVectors(int((2+cfg.MinSeedLookahead)*cfg.SlotsPerEpoch), int(cfg.PtcSizeIzar))
	s.ptcWindow.Get(5).Set(31, 2)
	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(1, solid.NewAttestingSet(
		1,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 5, 2, 9),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 3, 8),
		42,
	))
	s.SetAttestingSets(sets)
	s.SetCoreEntryBalance(128_000_000_000)
	return s
}

func hashOf(t *testing.T, f func() ([32]byte, error)) []byte {
	t.Helper()
	root, err := f()
	require.NoError(t, err)
	return root[:]
}

// pqStateRoot hashes the PQ container from its field objects, independent of the state's leaf cache.
func pqStateRoot(t *testing.T, s *BeaconState) [32]byte {
	t.Helper()
	active := make([]bool, StateLeafSizeIzar)
	for i := range active {
		active[i] = !slices.Contains([]int{8, 9, 10, 22, 23, 28, 46, 47}, i)
	}
	fields := []any{
		s.genesisTime, s.genesisValidatorsRoot[:], s.slot, s.fork, s.latestBlockHeader, s.blockRoots, s.stateRoots, s.historicalRoots,
		hashOf(t, s.validators.HashSSZProgressive), hashOf(t, func() ([32]byte, error) { return hashUint64ListProgressive(s.balances) }),
		s.randaoMixes, s.slashings,
		hashOf(t, s.previousEpochParticipation.HashSSZProgressive), hashOf(t, s.currentEpochParticipation.HashSSZProgressive),
		hashOf(t, s.justificationBits.HashSSZ), &s.previousJustifiedCheckpoint, &s.currentJustifiedCheckpoint, &s.finalizedCheckpoint,
		hashOf(t, func() ([32]byte, error) { return hashUint64ListProgressive(s.inactivityScores) }),
		s.latestBlockHash[:], s.nextWithdrawalIndex, s.nextWithdrawalValidatorIndex, s.historicalSummaries,
		s.depositBalanceToConsume, s.exitBalanceToConsume, s.earliestExitEpoch,
		s.consolidationBalanceToConsume, s.earliestConsolidationEpoch,
		hashOf(t, func() ([32]byte, error) { return s.pendingDeposits.HashSSZProgressive(nil) }),
		hashOf(t, func() ([32]byte, error) { return s.pendingPartialWithdrawals.HashSSZProgressive(nil) }),
		hashOf(t, func() ([32]byte, error) { return s.pendingConsolidations.HashSSZProgressive(nil) }),
		s.proposerLookahead,
		hashOf(t, func() ([32]byte, error) { return s.builders.HashSSZProgressive(nil) }),
		s.nextWithdrawalBuilderIndex, s.executionPayloadAvailability, s.builderPendingPayments,
		hashOf(t, func() ([32]byte, error) { return s.builderPendingWithdrawals.HashSSZProgressive(nil) }),
		s.latestExecutionPayloadBid,
		hashOf(t, func() ([32]byte, error) { return s.payloadExpectedWithdrawals.HashSSZProgressive(nil) }),
		s.ptcWindow,
		s.attestingSets,
		s.coreEntryBalance,
	}
	root, err := merkle_tree.ProgressiveContainerRoot(active, fields...)
	require.NoError(t, err)
	return root
}

func TestPQWindowKeepsHezePrefix(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := New(&cfg)
	s.SetVersion(clparams.HezeVersion)
	for i := range s.GetPtcWindow().Length() {
		row := s.GetPtcWindow().Get(i)
		require.Equal(t, 512, row.Length())
		row.Set(31, uint64(i+1))
		row.Set(32, uint64(i+2))
	}
	s.SetVersion(clparams.IzarVersion)
	for i := range s.GetPtcWindow().Length() {
		row := s.GetPtcWindow().Get(i)
		require.Equal(t, 32, row.Length())
		require.Equal(t, uint64(i+1), row.Get(31))
	}
}

func TestBeaconStatePQSSZ(t *testing.T) {
	s := newTestPQState(t)
	require.Equal(t, 32, s.GetPtcWindow().Get(0).Length())
	s.GetPtcWindow().Get(0).Set(31, 2)
	root, err := s.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, pqStateRoot(t, s), root)

	enc, err := s.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, len(enc), s.EncodingSizeSSZ())

	cfg := clparams.MainnetBeaconConfig
	decoded := New(&cfg)
	require.NoError(t, decoded.DecodeSSZ(enc, int(clparams.IzarVersion)))
	require.Equal(t, 3, decoded.validators.Length())
	require.Equal(t, common.Bytes40{0: 3}, decoded.validators.Get(2).VrfRoot())
	require.Equal(t, int(cfg.PtcSizeIzar), decoded.ptcWindow.Get(5).Length())
	require.Equal(t, uint64(2), decoded.ptcWindow.Get(5).Get(31))
	require.Equal(t, uint64(1), decoded.GetAttestingSets().Get(1).Epoch)
	require.Equal(t, uint64(42), decoded.GetAttestingSets().Get(1).OrbitCandidateCount)
	require.Equal(t, uint64(128_000_000_000), decoded.GetCoreEntryBalance())
	decodedRoot, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, root, decodedRoot)
	reenc, err := decoded.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, reenc)

	streamed := New(&cfg)
	require.NoError(t, streamed.DecodeCanonicalSSZFrom(bytes.NewReader(enc), len(enc), int(clparams.IzarVersion)))
	var out bytes.Buffer
	require.NoError(t, streamed.EncodeSSZTo(&out))
	require.Equal(t, enc, out.Bytes())

	cpy, err := decoded.Copy()
	require.NoError(t, err)
	require.Equal(t, 32, cpy.GetPtcWindow().Get(0).Length())
	require.Equal(t, uint64(2), cpy.GetPtcWindow().Get(0).Get(31))
	copied, err := cpy.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, copied)
	cpyRoot, err := cpy.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, root, cpyRoot)
	out.Reset()
	require.NoError(t, cpy.EncodeSSZTo(&out))
	require.Equal(t, enc, out.Bytes())

	cpy.GetAttestingSets().Get(1).Core.Set(0, 999)
	cpy.SetCoreEntryBalance(555)
	require.Equal(t, uint64(5), decoded.GetAttestingSets().Get(1).Core.Get(0))
	require.Equal(t, uint64(128_000_000_000), decoded.GetCoreEntryBalance())

	rawJSON, err := json.Marshal(decoded)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(rawJSON, &fields))
	require.Contains(t, fields, "attesting_sets")
	require.Equal(t, json.RawMessage(`"128000000000"`), fields["core_entry_balance"])
}

func TestPQStateProofsUseActiveFieldsRoot(t *testing.T) {
	s := newTestPQState(t)
	var wantActiveRoot common.Hash
	for i := range StateLeafSizeIzar {
		if !slices.Contains([]int{8, 9, 10, 22, 23, 28, 46, 47}, i) {
			wantActiveRoot[i/8] |= 1 << uint(i%8)
		}
	}
	proof, err := s.FinalityRootBranch()
	require.NoError(t, err)
	require.Equal(t, wantActiveRoot, common.Hash(proof[len(proof)-1]))
}
