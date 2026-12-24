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

package caplin1

import (
	"bytes"
	"testing"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/stretchr/testify/require"
)

func TestLoadStaticValidatorTableWithoutReplay(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	validator := solid.NewValidator()
	key := [48]byte{0x42}
	validator.SetPublicKey(key)
	var data bytes.Buffer
	require.NoError(t, state_accessors.NewStaticValidatorFromValidator(validator.View(), 0).Serialize(&data))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := tx.Put(kv.StaticValidators, base_encoding.Encode64ToBytes4(0), data.Bytes()); err != nil {
			return err
		}
		return state_accessors.SetStateProcessingProgress(tx, 96)
	}))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		config := clparams.CaplinConfig{Retention: clparams.CaplinRetention{States: clparams.CaplinFloor{AtSlot: true}}}
		table, err := state_accessors.LoadStaticValidatorTable(tx, config.Retention.States.AtSlot, antiquary.StateHistoryEnabled(config.Retention.States.AtSlot, config.Retention.Blocks.AtSlot, &clparams.MainnetBeaconConfig))
		require.NoError(t, err)
		require.Equal(t, uint64(96), table.Slot())
		validators, err := table.CopyValidatorsAtSlot(96, 1, 10, false)
		require.NoError(t, err)
		require.Equal(t, key, validators.Get(0).PublicKey())
		_, err = table.CopyValidatorsAtSlot(97, 1, 10, false)
		require.ErrorIs(t, err, state_accessors.ErrValidatorTableHistoryDisabled)
		return nil
	}))
}
