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

package handler

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

type slotHookReader struct {
	*tests.MockBlockReader
	hook          func(slot uint64)
	stateReadHook func(slot uint64)
}

func (h *slotHookReader) ReadBlindedBlockBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBlindedBeaconBlock, error) {
	h.stateReadHook(slot)
	return h.MockBlockReader.ReadBlindedBlockBySlot(ctx, tx, slot)
}

func (h *slotHookReader) ReadBeaconBlockBodyBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	h.hook(slot)
	return h.MockBlockReader.ReadBeaconBlockBodyBySlot(ctx, tx, slot)
}

func missedEpochSetup(t *testing.T, progress uint64, droppedValidators ...uint64) (*ApiHandler, kv.RwDB, *state_accessors.StaticValidatorTable, *slotHookReader) {
	return missedEpochSetupWithReplay(t, progress, true, droppedValidators...)
}

func missedEpochSetupWithReplay(t *testing.T, progress uint64, replay bool, droppedValidators ...uint64) (*ApiHandler, kv.RwDB, *state_accessors.StaticValidatorTable, *slotHookReader) {
	db, _, _, preState, _, h, _, _, fcu, _ := setupTestingHandler(t, clparams.BellatrixVersion, log.Root(), true)
	fcu.FinalizedSlotVal = 159
	mockBlocks := h.blockReader.(*tests.MockBlockReader)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := state_accessors.SetStateProcessingProgress(tx, progress); err != nil {
			return err
		}
		for _, index := range droppedValidators {
			if err := tx.Delete(kv.StaticValidators, base_encoding.Encode64ToBytes4(index)); err != nil {
				return err
			}
		}
		require.NoError(t, tx.Delete(kv.SlotData, base_encoding.Encode64ToBytes4(95)))
		require.NoError(t, tx.Delete(kv.CanonicalBlockRoots, base_encoding.Encode64ToBytes4(95)))
		for slot := uint64(128); slot < 160; slot++ {
			delete(mockBlocks.U, slot)
			if err := tx.Delete(kv.SlotData, base_encoding.Encode64ToBytes4(slot)); err != nil {
				return err
			}
			if err := tx.Delete(kv.CanonicalBlockRoots, base_encoding.Encode64ToBytes4(slot)); err != nil {
				return err
			}
		}
		return nil
	}))
	table := loadHistoricalDutiesTable(t, db, true, replay)
	hr := &slotHookReader{MockBlockReader: mockBlocks, hook: func(uint64) {}, stateReadHook: func(uint64) {}}
	h.blockReader = hr
	h.stateReader = historical_states_reader.NewHistoricalStatesReader(h.beaconChainCfg, hr, table, preState, nil, h.syncedData)
	return h, db, table, hr
}

func TestHistoricalProposerDutiesMissedEpochPendingProgress(t *testing.T) {
	for _, progress := range []uint64{128, 150} {
		h, _, _, _ := missedEpochSetup(t, progress)
		status, body := dutiesSpecStatusRequest(t, h, http.MethodGet, "/eth/v1/validator/duties/proposer/4", "")
		require.Equal(t, http.StatusServiceUnavailable, status, "progress %d: %s", progress, body)
	}
}

func TestHistoricalProposerDutiesMissedEpochWithoutSeedRandaoMix(t *testing.T) {
	const epoch = uint64(4)
	for _, fork := range []struct {
		name  string
		apply func(cfg *clparams.BeaconChainConfig)
	}{
		{name: "bellatrix", apply: func(*clparams.BeaconChainConfig) {}},
		{name: "fulu fork epoch", apply: func(cfg *clparams.BeaconChainConfig) {
			cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch = epoch, epoch, epoch, epoch
			cfg.InitializeForkSchedule()
		}},
	} {
		for _, version := range []string{"v1", "v2"} {
			t.Run(fork.name+"/"+version, func(t *testing.T) {
				path := "/eth/" + version + "/validator/duties/proposer/4"
				h, _, _, _ := missedEpochSetup(t, 160)
				fork.apply(h.beaconChainCfg)
				status, body := dutiesSpecStatusRequest(t, h, http.MethodGet, path, "")
				require.Equal(t, http.StatusOK, status, body)

				h, db, _, _ := missedEpochSetup(t, 160)
				cfg := h.beaconChainCfg
				fork.apply(cfg)
				seedEpoch := epoch - cfg.MinSeedLookahead - 1
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					return tx.Delete(kv.RandaoMixes, base_encoding.Encode64ToBytes4(seedEpoch*cfg.SlotsPerEpoch))
				}))
				status, body = dutiesSpecStatusRequest(t, h, http.MethodGet, path, "")
				require.Equal(t, http.StatusInternalServerError, status, body)

				h, db, _, _ = missedEpochSetupWithReplay(t, 160, false)
				fork.apply(h.beaconChainCfg)
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					return tx.Delete(kv.RandaoMixes, base_encoding.Encode64ToBytes4(seedEpoch*cfg.SlotsPerEpoch))
				}))
				status, body = dutiesSpecStatusRequest(t, h, http.MethodGet, path, "")
				require.Equal(t, http.StatusBadRequest, status, body)

				h, db, _, _ = missedEpochSetupWithReplay(t, 160, false)
				fork.apply(h.beaconChainCfg)
				priorSlot := epoch*cfg.SlotsPerEpoch - 1
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					return tx.Delete(kv.IntraRandaoMixes, base_encoding.Encode64ToBytes4(priorSlot))
				}))
				status, body = dutiesSpecStatusRequest(t, h, http.MethodGet, path, "")
				require.Equal(t, http.StatusBadRequest, status, body)
			})
		}
	}
}

func TestHistoricalProposerDutiesMissedEpochReplayRewind(t *testing.T) {
	h, _, table, hr := missedEpochSetup(t, 160)
	hr.hook = func(slot uint64) {
		if slot == 159 {
			table.SetSlot(100)
		}
	}
	status, body := dutiesSpecStatusRequest(t, h, http.MethodGet, "/eth/v1/validator/duties/proposer/4", "")
	require.Equal(t, http.StatusServiceUnavailable, status, body)
}

func TestHistoricalProposerDutiesMissedEpochRewindDuringStateRead(t *testing.T) {
	h, _, table, hr := missedEpochSetup(t, 160)
	rewound := false
	hr.stateReadHook = func(uint64) {
		rewound = true
		table.SetSlot(100)
	}
	status, body := dutiesSpecStatusRequest(t, h, http.MethodGet, "/eth/v1/validator/duties/proposer/4", "")
	require.True(t, rewound, "state read hook never ran")
	require.Equal(t, http.StatusServiceUnavailable, status, body)
}

func TestHistoricalProposerDutiesMissedEpochTableGapRepairPending(t *testing.T) {
	for _, tc := range []struct {
		name              string
		droppedValidators []uint64
		want              int
		wantMessage       string
	}{
		{name: "intact table", want: http.StatusOK},
		{
			name: "gap waits for repair", droppedValidators: []uint64{1}, want: http.StatusServiceUnavailable,
			wantMessage: "static validator table is truncated at slot 127: have 1 validators, want 256: static validator table repair is pending",
		},
		{
			name: "lost last row waits for repair", droppedValidators: []uint64{255}, want: http.StatusServiceUnavailable,
			wantMessage: "static validator table is truncated at slot 127: have 255 validators, want 256: static validator table repair is pending",
		},
	} {
		for _, version := range []string{"v1", "v2"} {
			t.Run(tc.name+"/"+version, func(t *testing.T) {
				h, _, _, _ := missedEpochSetup(t, 160, tc.droppedValidators...)
				status, body := dutiesSpecStatusRequest(t, h, http.MethodGet, "/eth/"+version+"/validator/duties/proposer/4", "")
				require.Equal(t, tc.want, status, body)
				if tc.wantMessage != "" {
					require.Contains(t, body, tc.wantMessage)
				}
			})
		}
	}
}

func TestHistoricalProposerDutiesMissedEpochWithoutActiveIndices(t *testing.T) {
	h, db, _, _ := missedEpochSetupWithReplay(t, 160, false)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.ActiveValidatorIndicies, base_encoding.Encode64ToBytes4(2*h.beaconChainCfg.SlotsPerEpoch))
	}))
	for _, version := range []string{"v1", "v2"} {
		status, body := dutiesSpecStatusRequest(t, h, http.MethodGet, "/eth/"+version+"/validator/duties/proposer/4", "")
		require.Equal(t, http.StatusBadRequest, status, body)
		require.Contains(t, body, "active validator indices unavailable")
	}
}
