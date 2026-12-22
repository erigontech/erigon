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
	s.SetVersion(clparams.IzarVersion)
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
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.IzarVersion)
	block.Block.Slot = slot
	buf, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("%d.ssz", slot)), buf, 0o644))
}

func writePQEnvelope(t *testing.T, dir string, slot uint64) {
	t.Helper()
	cfg, _, err := clparams.CustomConfig(pqDevnetConfig)
	require.NoError(t, err)
	envelope := cltypes.NewSignedExecutionPayloadEnvelope(&cfg, clparams.IzarVersion)
	envelope.XMSSSignature = make([]byte, clparams.XMSSSignatureSize)
	buf, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("%d.envelope.ssz", slot)), buf, 0o644))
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
