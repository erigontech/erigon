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
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
)

type PQReplay struct {
	Config string
	State  string
	Blocks string
	To     uint64
	Checks bool
}

func (r *PQReplay) Run(ctx context.Context) error {
	cfg, _, err := clparams.CustomConfig(r.Config)
	if err != nil {
		return err
	}
	for v := clparams.AltairVersion; v <= clparams.HighestStateVersion; v++ {
		if cfg.GetForkEpochByVersion(v) < cfg.GetForkEpochByVersion(v-1) {
			return fmt.Errorf("%s_FORK_EPOCH requires %s_FORK_EPOCH", strings.ToUpper(v.String()), strings.ToUpper((v - 1).String()))
		}
	}
	buf, err := os.ReadFile(r.State)
	if err != nil {
		return err
	}
	startSlot, err := utils.ExtractSlotFromSerializedBeaconState(buf)
	if err != nil {
		return fmt.Errorf("decode start state: %w", err)
	}
	s := state.New(&cfg)
	version := cfg.GetCurrentStateVersion(startSlot / cfg.SlotsPerEpoch)
	if err := s.BeaconState.DecodeCanonicalSSZFrom(bytes.NewReader(buf), len(buf), int(version)); err != nil {
		return fmt.Errorf("decode start state: %w", err)
	}
	if got, want := utils.Bytes4ToUint32(s.Fork().CurrentVersion), cfg.GetForkVersionByVersion(version); got != want {
		return fmt.Errorf("start state fork version at slot %d: got %#08x, want %#08x", startSlot, got, want)
	}
	if err := s.InitBeaconState(); err != nil {
		return fmt.Errorf("initialize start state: %w", err)
	}
	slots, err := pqBlockSlots(r.Blocks)
	if err != nil {
		return err
	}
	replayed := 0
	start := time.Now()
	for _, slot := range slots {
		if slot <= startSlot {
			continue
		}
		if r.To != 0 && slot > r.To {
			break
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.replaySlot(&cfg, s, slot); err != nil {
			return fmt.Errorf("slot %d: %w", slot, err)
		}
		replayed++
		if slot%cfg.SlotsPerEpoch == 0 {
			fmt.Printf("progress: slot %d, %d blocks\n", slot, replayed)
		}
	}
	fmt.Printf("all blocks match: %d blocks after slot %d, last slot %d, checks %t, %s\n", replayed, startSlot, s.Slot(), r.Checks, time.Since(start))
	return nil
}

func (r *PQReplay) replaySlot(cfg *clparams.BeaconChainConfig, s *state.CachingBeaconState, slot uint64) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("panic: %v", rec)
		}
	}()
	buf, err := os.ReadFile(filepath.Join(r.Blocks, fmt.Sprintf("%d.ssz", slot)))
	if err != nil {
		return err
	}
	version := cfg.GetCurrentStateVersion(slot / cfg.SlotsPerEpoch)
	block := cltypes.NewSignedBeaconBlock(cfg, version)
	if err := block.DecodeSSZStrict(buf, int(version)); err != nil {
		return fmt.Errorf("decode block: %w", err)
	}
	if block.Block.Slot != slot {
		return fmt.Errorf("block slot does not match file slot: got %d, want %d", block.Block.Slot, slot)
	}
	if r.Checks {
		err = transition.TransitionState(s, block, nil, true)
	} else {
		err = transition.TransitionStateForReplay(s, block, nil)
	}
	if err != nil {
		return fmt.Errorf("process block: %w", err)
	}
	root, err := s.HashSSZ()
	if err != nil {
		return err
	}
	if root != block.Block.StateRoot {
		return fmt.Errorf("state root %x, block state_root %x", root, block.Block.StateRoot)
	}

	buf, err = os.ReadFile(filepath.Join(r.Blocks, fmt.Sprintf("%d.envelope.ssz", slot)))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := cltypes.ValidateExecutionPayloadEnvelopeVersion(version); err != nil {
		return fmt.Errorf("decode envelope: %w", err)
	}
	envelope := cltypes.NewSignedExecutionPayloadEnvelope(cfg, version)
	if err := envelope.DecodeSSZStrict(buf, int(version)); err != nil {
		return fmt.Errorf("decode envelope: %w", err)
	}
	machine := transition.DefaultMachine
	if r.Checks {
		machine = transition.ValidatingMachine
	}
	if err := machine.ProcessExecutionPayloadEnvelope(s, envelope); err != nil {
		return fmt.Errorf("process envelope: %w", err)
	}
	return nil
}

// pqBlockSlots returns the sorted slots of the N.ssz block files in dir.
func pqBlockSlots(dir string) ([]uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var slots []uint64
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), ".ssz")
		if !ok {
			continue
		}
		if slot, err := strconv.ParseUint(name, 10, 64); err == nil {
			slots = append(slots, slot)
		}
	}
	slices.Sort(slots)
	return slots, nil
}
