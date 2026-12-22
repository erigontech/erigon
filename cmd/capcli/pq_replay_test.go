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
	"github.com/erigontech/erigon/common/ssz"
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

func writeReplaySSZ(t *testing.T, path string, obj ssz.Marshaler) {
	t.Helper()
	data, err := obj.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data, 0o644))
}

func TestPQReplayGloasBlock(t *testing.T) {
	fixture := tests.GetGloasFixture("finality_no_updates_at_genesis", false, 0)
	dir := t.TempDir()
	r := PQReplay{Config: filepath.Join(dir, "config.yaml"), State: filepath.Join(dir, "state.ssz"), Blocks: dir}
	require.NoError(t, os.WriteFile(r.Config, []byte(replaySchedule), 0o644))
	writeReplaySSZ(t, r.State, fixture.PreState)
	block := fixture.Blocks[0]
	blockName := fmt.Sprintf("%d.ssz", block.Block.Slot)
	writeReplaySSZ(t, filepath.Join(r.Blocks, blockName), block)
	require.NoError(t, r.Run(t.Context()))
	r.Checks = true
	require.NoError(t, r.Run(t.Context()))
	envelope := cltypes.NewSignedExecutionPayloadEnvelope(fixture.Config, clparams.GloasVersion)
	envelopePath := filepath.Join(dir, fmt.Sprintf("%d.envelope.ssz", block.Block.Slot))
	writeReplaySSZ(t, envelopePath, envelope)
	require.ErrorContains(t, r.Run(t.Context()), "process envelope:")
	r.Checks = false
	require.ErrorContains(t, r.Run(t.Context()), "process envelope:")

	envelope.Message.ExecutionRequests = envelope.Message.ExecutionRequests.ToHeze()
	writeReplaySSZ(t, envelopePath, envelope)
	checkReplayError(t, r, "decode envelope:", ssz.ErrFirstOffset)

	r.Blocks = t.TempDir()
	block.Block.Body.ParentExecutionRequests = block.Block.Body.ParentExecutionRequests.ToHeze()
	writeReplaySSZ(t, filepath.Join(r.Blocks, blockName), block)
	checkReplayError(t, r, "decode block:", ssz.ErrFirstOffset)
}

func checkReplayError(t *testing.T, r PQReplay, want string, cause error) {
	t.Helper()
	for _, checks := range []bool{false, true} {
		t.Run(fmt.Sprintf("%s/checks=%t", want, checks), func(t *testing.T) {
			r.Checks = checks
			err := r.Run(t.Context())
			require.ErrorContains(t, err, want)
			if cause != nil {
				require.ErrorIs(t, err, cause)
			}
		})
	}
}

const replayThroughElectra = `
ALTAIR_FORK_EPOCH: 0
BELLATRIX_FORK_EPOCH: 0
CAPELLA_FORK_EPOCH: 0
DENEB_FORK_EPOCH: 0
ELECTRA_FORK_EPOCH: 0
`

const replaySchedule = replayThroughElectra + `
FULU_FORK_EPOCH: 0
GLOAS_FORK_EPOCH: 0
HEZE_FORK_EPOCH: 1
PQ_FORK_EPOCH: 5
`

func TestPQReplayElectraStartState(t *testing.T) {
	dir := t.TempDir()
	r := PQReplay{Config: filepath.Join(dir, "config.yaml"), State: filepath.Join(dir, "state.ssz"), Blocks: dir}
	blocks, s, _ := tests.GetElectraRandom()
	writeReplaySSZ(t, r.State, s)
	require.NoError(t, os.WriteFile(r.Config, []byte(replayThroughElectra+"GLOAS_FORK_EPOCH: 5\n"), 0o644))
	checkReplayError(t, r, "GLOAS_FORK_EPOCH requires FULU_FORK_EPOCH", nil)

	require.NoError(t, os.WriteFile(r.Config, []byte(replayThroughElectra), 0o644))
	require.NoError(t, r.Run(t.Context()))
	slot := blocks[0].Block.Slot
	writeReplaySSZ(t, filepath.Join(dir, fmt.Sprintf("%d.ssz", slot)), blocks[0])
	require.NoError(t, r.Run(t.Context()))
	r.Checks = true
	require.NoError(t, r.Run(t.Context()))
	envelope := cltypes.NewSignedExecutionPayloadEnvelope(s.BeaconConfig(), clparams.ElectraVersion)
	writeReplaySSZ(t, filepath.Join(dir, fmt.Sprintf("%d.envelope.ssz", slot)), envelope)
	checkReplayError(t, r, "decode envelope: unsupported execution payload envelope consensus version", nil)

	r.Blocks = t.TempDir()
	require.NoError(t, s.UpgradeToFulu())
	writeReplaySSZ(t, r.State, s)
	checkReplayError(t, r, "decode start state:", ssz.ErrBadOffset)
	require.NoError(t, os.WriteFile(r.Config, []byte(replayThroughElectra+"FULU_FORK_EPOCH: 0\n"), 0o644))
	require.NoError(t, r.Run(t.Context()))
}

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
