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

package state_accessors

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/stretchr/testify/require"
)

func TestEpochData(t *testing.T) {
	e := &EpochData{
		TotalActiveBalance:          123,
		JustificationBits:           &cltypes.JustificationBits{true},
		CurrentJustifiedCheckpoint:  solid.Checkpoint{Epoch: 123},
		PreviousJustifiedCheckpoint: solid.Checkpoint{Epoch: 123},
		FinalizedCheckpoint:         solid.Checkpoint{Epoch: 123},
		HistoricalSummariesLength:   235,
		HistoricalRootsLength:       345,
	}
	var b bytes.Buffer
	if err := e.Serialize(&b); err != nil {
		t.Fatal(err)
	}

	e2 := &EpochData{}
	if err := e2.Deserialize(&b); err != nil {
		t.Fatal(err)
	}

	require.Equal(t, e, e2)
}

func TestEpochDataFromBeaconStateTotalActiveBalance(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	s := state.New(cfg)
	require.NoError(t, s.SetSlot(5*cfg.SlotsPerEpoch))
	epoch := state.Epoch(s)

	const never = ^uint64(0)
	type validatorSpec struct{ balance, activation, exit uint64 }
	specs := []validatorSpec{
		{32_000_000_000, 0, never},
		{31_000_000_000, 0, never},
		{17_000_000_000, epoch + 1, never}, // not activated yet
		{30_000_000_000, 0, epoch},         // already exited
		{29_000_000_000, 1, epoch + 3},
		{28_000_000_000, never, never},
		{27_000_000_000, epoch, never},
	}
	var want uint64
	for i, spec := range specs {
		var pk [48]byte
		binary.BigEndian.PutUint64(pk[:], uint64(i))
		v := solid.NewValidator()
		v.SetPublicKey(pk)
		v.SetEffectiveBalance(spec.balance)
		v.SetActivationEpoch(spec.activation)
		v.SetExitEpoch(spec.exit)
		require.NoError(t, s.AddValidator(v, spec.balance))
		if v.Active(epoch) {
			want += v.EffectiveBalance()
		}
	}

	got := EpochDataFromBeaconState(s)
	require.NotNil(t, got)
	require.Equal(t, want, got.TotalActiveBalance)
}

func TestEpochDataFromBeaconStateTotalActiveBalanceIzar(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := state.New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	require.NoError(t, s.SetSlot(5*cfg.SlotsPerEpoch))
	epoch := state.Epoch(s)

	for i := range 3 {
		v := solid.NewValidatorPQ()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1)})
		v.SetEffectiveBalance(32_000_000_000)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(v, 32_000_000_000))
	}
	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(int(epoch%cfg.AttestingSetEpochs), solid.NewAttestingSet(
		epoch,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit)),
		0,
	))
	s.SetAttestingSets(sets)

	got := EpochDataFromBeaconState(s)
	require.NotNil(t, got)
	require.Equal(t, uint64(3*32_000_000_000), got.TotalActiveBalance)
}

func TestValidateEpochDataWordRejectsMalformedFrames(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MinSeedLookahead = 1
	cfg.SlotsPerEpoch = 4
	encode := func(t *testing.T) []byte {
		t.Helper()
		var buf bytes.Buffer
		require.NoError(t, (&EpochData{
			Version:           clparams.FuluVersion,
			BeaconConfig:      &cfg,
			JustificationBits: &cltypes.JustificationBits{},
			ProposerLookahead: solid.NewUint64VectorSSZ(int((1 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch)),
		}).Serialize(&buf))
		return buf.Bytes()
	}

	t.Run("declared length", func(t *testing.T) {
		raw := encode(t)
		binary.LittleEndian.PutUint64(raw[:8], uint64(len(raw)))
		require.Error(t, ValidateEpochDataWord(raw, clparams.FuluVersion, &cfg))
	})
	t.Run("truncated payload", func(t *testing.T) {
		raw := encode(t)
		raw = raw[:len(raw)-1]
		require.Error(t, ValidateEpochDataWord(raw, clparams.FuluVersion, &cfg))
	})
	t.Run("trailing bytes", func(t *testing.T) {
		raw := append(encode(t), 0)
		require.Error(t, ValidateEpochDataWord(raw, clparams.FuluVersion, &cfg))
	})
	t.Run("missing config", func(t *testing.T) {
		require.Error(t, ValidateEpochDataWord(encode(t), clparams.FuluVersion, nil))
	})
	t.Run("unsupported version", func(t *testing.T) {
		require.Error(t, ValidateEpochDataWord(encode(t), clparams.HighestStateVersion+1, &cfg))
	})
}

func TestEpochDataDeserializeAcceptsFuluLookahead(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.MinSeedLookahead = 1
	cfg.SlotsPerEpoch = 4
	want := &EpochData{
		Version:            clparams.FuluVersion,
		BeaconConfig:       &cfg,
		JustificationBits:  &cltypes.JustificationBits{true},
		TotalActiveBalance: 123,
		ProposerLookahead:  solid.NewUint64VectorSSZ(int((1 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch)),
	}
	var buf bytes.Buffer
	require.NoError(t, want.Serialize(&buf))
	require.NoError(t, ValidateEpochDataWord(buf.Bytes(), want.Version, &cfg))

	got := &EpochData{Version: clparams.FuluVersion, BeaconConfig: &cfg}
	require.NoError(t, got.Deserialize(&buf))
	require.Equal(t, want.ProposerLookahead.Bytes(), got.ProposerLookahead.Bytes())
	want.ProposerLookahead, got.ProposerLookahead = nil, nil
	require.Equal(t, want, got)
}

func TestEpochDataDeserializeReadsConsecutiveFrames(t *testing.T) {
	var frames bytes.Buffer
	for _, balance := range []uint64{100, 200} {
		row := EpochData{Version: clparams.ElectraVersion, JustificationBits: &cltypes.JustificationBits{}, TotalActiveBalance: balance}
		require.NoError(t, row.Serialize(&frames))
	}
	for _, balance := range []uint64{100, 200} {
		row := EpochData{Version: clparams.ElectraVersion}
		require.NoError(t, row.Deserialize(&frames))
		require.Equal(t, balance, row.TotalActiveBalance)
	}
	require.Zero(t, frames.Len())
}
