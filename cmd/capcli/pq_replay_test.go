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

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

var pqDevnetConfig = filepath.Join("..", "..", "cl", "clparams", "testdata", "pq_devnet_config.yaml")

func writePQState(t *testing.T, dir string, slot uint64) string {
	t.Helper()
	cfg, _, err := clparams.CustomConfig(pqDevnetConfig)
	require.NoError(t, err)
	s := state.New(&cfg)
	s.SetVersion(clparams.PQVersion)
	require.NoError(t, s.SetSlot(slot))
	buf, err := s.EncodeSSZ(nil)
	require.NoError(t, err)
	path := filepath.Join(dir, "state.ssz")
	require.NoError(t, os.WriteFile(path, buf, 0o644))
	return path
}

func writePQBlock(t *testing.T, dir string, slot uint64) {
	t.Helper()
	cfg, _, err := clparams.CustomConfig(pqDevnetConfig)
	require.NoError(t, err)
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.PQVersion)
	block.Block.Slot = slot
	buf, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("%d.ssz", slot)), buf, 0o644))
}

func writePQEnvelope(t *testing.T, dir string, slot uint64) {
	t.Helper()
	cfg, _, err := clparams.CustomConfig(pqDevnetConfig)
	require.NoError(t, err)
	envelope := cltypes.NewSignedExecutionPayloadEnvelope(&cfg, clparams.PQVersion)
	envelope.XMSSSignature = make([]byte, clparams.XMSSSignatureSize)
	buf, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("%d.envelope.ssz", slot)), buf, 0o644))
}

func TestPQReplayGloasBlock(t *testing.T) {
	fixture := tests.GetGloasFixture("finality_no_updates_at_genesis", false, 0)
	dir := t.TempDir()
	r := &PQReplay{Config: filepath.Join(dir, "config.yaml"), State: filepath.Join(dir, "state.ssz"), Blocks: dir}
	require.NoError(t, os.WriteFile(r.Config, []byte(replaySchedule), 0o644))
	data, err := fixture.PreState.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(r.State, data, 0o644))
	block := fixture.Blocks[0]
	data, err = block.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("%d.ssz", block.Block.Slot)), data, 0o644))
	require.NoError(t, r.Run(t.Context()))
	r.Checks = true
	require.NoError(t, r.Run(t.Context()))
	envelope := cltypes.NewSignedExecutionPayloadEnvelope(fixture.Config, clparams.GloasVersion)
	data, err = envelope.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("%d.envelope.ssz", block.Block.Slot)), data, 0o644))
	require.ErrorContains(t, r.Run(t.Context()), "process envelope:")
	r.Checks = false
	require.ErrorContains(t, r.Run(t.Context()), "process envelope:")
}

const replaySchedule = `
ALTAIR_FORK_EPOCH: 0
BELLATRIX_FORK_EPOCH: 0
CAPELLA_FORK_EPOCH: 0
DENEB_FORK_EPOCH: 0
ELECTRA_FORK_EPOCH: 0
FULU_FORK_EPOCH: 0
GLOAS_FORK_EPOCH: 0
HEZE_FORK_EPOCH: 1
PQ_FORK_EPOCH: 5
`

func TestPQReplayForkSchedule(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(config, []byte("PRESET_BASE: minimal\n"+replaySchedule), 0o644))
	cfg, _, err := clparams.CustomConfig(config)
	require.NoError(t, err)
	for _, tc := range []struct {
		slot uint64
		from clparams.StateVersion
		to   clparams.StateVersion
	}{
		{0, clparams.GloasVersion, clparams.GloasVersion},
		{cfg.SlotsPerEpoch - 1, clparams.GloasVersion, clparams.HezeVersion},
		{cfg.SlotsPerEpoch, clparams.HezeVersion, clparams.HezeVersion},
		{5*cfg.SlotsPerEpoch - 1, clparams.HezeVersion, clparams.PQVersion},
		{5 * cfg.SlotsPerEpoch, clparams.PQVersion, clparams.PQVersion},
	} {
		t.Run(tc.from.String()+" to "+tc.to.String(), func(t *testing.T) {
			slot := tc.slot
			r := &PQReplay{Config: config, State: filepath.Join(dir, "state.ssz"), Blocks: t.TempDir()}
			s := state.New(&cfg)
			s.SetVersion(tc.from)
			require.NoError(t, s.SetSlot(slot))
			data, err := s.EncodeSSZ(nil)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(r.State, data, 0o644))
			require.NoError(t, r.Run(t.Context()))

			block := cltypes.NewSignedBeaconBlock(&cfg, tc.to)
			block.Block.Slot = slot + 1
			path := filepath.Join(r.Blocks, fmt.Sprintf("%d.ssz", block.Block.Slot))
			data, err = block.EncodeSSZ(nil)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, data, 0o644))
			require.ErrorContains(t, r.Run(t.Context()), "process block:")
			r.Checks = true
			require.ErrorContains(t, r.Run(t.Context()), "process block:")
			block.Block.Slot++
			data, err = block.EncodeSSZ(nil)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, data, 0o644))
			require.ErrorContains(t, r.Run(t.Context()), "block slot does not match")
			r.Checks = false
			require.ErrorContains(t, r.Run(t.Context()), "block slot does not match")
		})
	}
}

func TestPQReplayShortState(t *testing.T) {
	dir := t.TempDir()
	r := &PQReplay{Config: pqDevnetConfig, State: filepath.Join(dir, "state.ssz"), Blocks: dir}
	require.NoError(t, os.WriteFile(r.State, make([]byte, 47), 0o644))
	require.ErrorContains(t, r.Run(t.Context()), "decode start state: serialized beacon state too short")
}

func TestPQBlockSlots(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"10.ssz", "10.envelope.ssz", "10.json", "9.ssz", "100.ssz", "missing.txt", "x.ssz"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), nil, 0o644))
	}
	slots, err := pqBlockSlots(dir)
	require.NoError(t, err)
	require.Equal(t, []uint64{9, 10, 100}, slots)
}

func TestPQReplayReportsFailingSlot(t *testing.T) {
	dir := t.TempDir()
	blocks := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(blocks, 0o755))
	writePQBlock(t, blocks, 1)
	writePQEnvelope(t, blocks, 1)

	// The state has no validators, so block 1 cannot be processed.
	r := &PQReplay{Config: pqDevnetConfig, State: writePQState(t, dir, 0), Blocks: blocks}
	require.ErrorContains(t, r.Run(context.Background()), "slot 1:")
}

func TestPQReplaySkipsBlocksAtOrBeforeStateSlot(t *testing.T) {
	dir := t.TempDir()
	blocks := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(blocks, 0o755))
	writePQBlock(t, blocks, 1)

	r := &PQReplay{Config: pqDevnetConfig, State: writePQState(t, dir, 1), Blocks: blocks}
	require.NoError(t, r.Run(context.Background()))
}

func TestPQReplayStopsAfterToSlot(t *testing.T) {
	dir := t.TempDir()
	blocks := filepath.Join(dir, "blocks")
	require.NoError(t, os.Mkdir(blocks, 0o755))
	writePQBlock(t, blocks, 52)

	// Block 52 fails on an empty state, so only a run that stops before it succeeds.
	r := &PQReplay{Config: pqDevnetConfig, State: writePQState(t, dir, 1), Blocks: blocks}
	require.ErrorContains(t, r.Run(context.Background()), "slot 52:")
	r.To = 51
	require.NoError(t, r.Run(context.Background()))
}
