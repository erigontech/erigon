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

package antiquary

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
)

func TestPQRegistrationsGenesisRestartKeepsForkRowSentinel(t *testing.T) {
	const changeSlot = 33
	fixture, _ := builderChangeFixture(t, changeSlot)
	env := newGloasAntiquaryEnv(t, fixture)
	require.NoError(t, env.newAntiquary(nil).IncrementBeaconState(context.Background(), changeSlot))
	genesisSlot := fixture.PreState.Slot()
	prevAt := func() uint64 {
		var prev uint64
		require.NoError(t, env.db.View(context.Background(), func(tx kv.Tx) error {
			row, err := tx.GetOne(kv.PQRegistrations, base_encoding.Encode64ToBytes4(genesisSlot))
			require.NoError(t, err)
			_, prev, _, err = base_encoding.ParsePQRegistrationsRow(row)
			require.NoError(t, err)
			return nil
		}))
		return prev
	}
	require.Equal(t, base_encoding.PQRegistrationsNoPreviousRow, prevAt(), "first run")

	restarted := env.newAntiquary(nil)
	require.NoError(t, env.db.View(context.Background(), func(tx kv.Tx) error {
		return state_accessors.ReadValidatorsTable(tx, restarted.validatorsTable)
	}))
	require.NoError(t, restarted.IncrementBeaconState(context.Background(), changeSlot+1))
	got := prevAt()

	replay := snapshotsync.NewPQRegistrationsReplay(env.cfg)
	var replayErr error
	require.NoError(t, env.db.View(context.Background(), func(tx kv.Tx) error {
		return tx.ForEach(kv.PQRegistrations, nil, func(k, v []byte) error {
			if replayErr == nil {
				replayErr = replay.Add(base_encoding.Decode64FromBytes4(k), v)
			}
			return nil
		})
	}))
	require.Equal(t, base_encoding.PQRegistrationsNoPreviousRow, got, "restart from genesis rewrites the fork row")
	require.NoError(t, replayErr)
}

func TestPQRegistrationsGenesisStateKeepsSeededRowSlot(t *testing.T) {
	fixture := tests.GetGloasFixture("empty_epoch_transition", false, 0)
	fixture.Config.HezeForkEpoch = 1
	fixture.Blocks = nil
	dump := uint64(clparams.SlotsPerDump)
	forkSlot := fixture.Config.HezeForkEpoch * fixture.Config.SlotsPerEpoch
	require.NotZero(t, forkSlot%dump)

	env := newGloasAntiquaryEnv(t, fixture)
	a := env.newAntiquary(nil)
	require.NoError(t, a.IncrementBeaconState(context.Background(), forkSlot+1))
	require.Equal(t, fixture.PreState.Slot(), a.currentState.Slot())
	require.Equal(t, []uint64{forkSlot}, tableSlots(t, env.db, kv.PQRegistrations))
	require.NoError(t, a.IncrementBeaconState(context.Background(), dump+1))
	require.Equal(t, []uint64{forkSlot, dump}, tableSlots(t, env.db, kv.PQRegistrations))

	replay := snapshotsync.NewPQRegistrationsReplay(env.cfg)
	require.NoError(t, env.db.View(context.Background(), func(tx kv.Tx) error {
		return tx.ForEach(kv.PQRegistrations, nil, func(k, v []byte) error {
			slot := base_encoding.Decode64FromBytes4(k)
			if slot == dump {
				_, prev, _, err := base_encoding.ParsePQRegistrationsRow(v)
				require.NoError(t, err)
				require.Equal(t, forkSlot, prev)
			}
			return replay.Add(slot, v)
		})
	}))
}
