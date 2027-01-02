// Copyright 2021 The Erigon Authors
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

package kvcache

import (
	"encoding/binary"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

func TestGetCodeReflectsAccountChanges(t *testing.T) {
	for name, cache := range map[string]Cache{
		"latest batch": NewLatestBatchCache(), "snapshot batch": NewSnapshotBatchCache(),
	} {
		t.Run(name, func(t *testing.T) {
			db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
			addr := common.Address{19: 1}
			for i, code := range [][]byte{{0xef, 1, 0}, {0x60, 0}, nil} {
				version := uint64(i + 1)
				require.NoError(t, db.UpdateTemporal(t.Context(), func(tx kv.TemporalRwTx) error {
					return tx.Put(kv.Sequence, kv.PlainStateVersion, binary.BigEndian.AppendUint64(nil, version))
				}))
				account := accounts.NewAccount()
				account.CodeHash = accounts.NewCode(code).Hash
				action := remoteproto.Action_UPSERT_CODE
				reportedCode := code
				if code == nil {
					action = remoteproto.Action_REMOVE
					reportedCode = []byte{0x60, 0}
				}
				cache.OnNewBlock(&remoteproto.StateChangeBatch{StateVersionId: version, ChangeBatch: []*remoteproto.StateChange{{
					Changes: []*remoteproto.AccountChange{{Address: gointerfaces.ConvertAddressToH160(addr), Action: action, Data: accounts.SerialiseV3(&account), Code: reportedCode}},
				}}})
				require.NoError(t, db.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
					view, err := cache.View(t.Context(), tx)
					require.NoError(t, err)
					got, err := view.GetCode(addr[:])
					require.NoError(t, err)
					require.Equal(t, code, got)
					return nil
				}))
			}
			require.NoError(t, db.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
				view, err := cache.View(t.Context(), tx)
				require.NoError(t, err)
				var hash common.Hash
				_, err = view.GetCode(hash[:])
				require.Error(t, err, "code lookups require an address")
				return nil
			}))
		})
	}
}

func TestLatestBatchCodeOnlyAnnouncementBeforeCommit(t *testing.T) {
	ctx := t.Context()
	tx, domains := temporaltest.NewTestTxSD(t, temporaltest.NewTestDB(t, datadir.New(t.TempDir())))

	addr := common.Address{19: 1}
	address := gointerfaces.ConvertAddressToH160(addr)
	oldCode, newCode := []byte{0x60, 1}, []byte{0x60, 2}
	record := func(nonce uint64, code []byte) []byte {
		account := accounts.Account{Nonce: nonce, Balance: *uint256.NewInt(23), Incarnation: 1, CodeHash: accounts.NewCode(code).Hash}
		return accounts.SerialiseV3(&account)
	}
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, tx, addr[:], record(7, oldCode), 0, nil))
	require.NoError(t, domains.DomainPut(kv.CodeDomain, tx, addr[:], oldCode, 0, nil))
	require.NoError(t, domains.Flush(ctx, tx))

	replace := &remoteproto.AccountChange{Address: address, Incarnation: 1, Action: remoteproto.Action_CODE, Code: newCode}
	clearCode := &remoteproto.AccountChange{Address: address, Incarnation: 1, Action: remoteproto.Action_CODE}
	update := &remoteproto.AccountChange{Address: address, Incarnation: 1, Action: remoteproto.Action_UPSERT, Data: record(8, oldCode)}
	refreshed := &remoteproto.AccountChange{Address: address, Incarnation: 1, Action: remoteproto.Action_UPSERT, Data: record(8, newCode)}
	remove := &remoteproto.AccountChange{Address: address, Action: remoteproto.Action_REMOVE}
	for _, tc := range []struct {
		name       string
		changes    []*remoteproto.AccountChange
		account    []byte
		code       []byte
		incomplete bool
	}{
		{"replace code", []*remoteproto.AccountChange{replace}, record(7, newCode), newCode, false},
		{"clear code", []*remoteproto.AccountChange{clearCode}, record(7, nil), nil, false},
		{"account then code", []*remoteproto.AccountChange{update, replace}, record(8, newCode), newCode, false},
		{"code then account", []*remoteproto.AccountChange{replace, update}, record(8, oldCode), oldCode, false},
		{"code then removal", []*remoteproto.AccountChange{replace, remove}, nil, nil, false},
		{"removed account stays absent", []*remoteproto.AccountChange{remove, replace}, nil, nil, false},
		{"incomplete batch without final account", []*remoteproto.AccountChange{replace}, record(7, oldCode), oldCode, true},
		{"refreshed account uses announced code", []*remoteproto.AccountChange{replace, refreshed}, record(8, newCode), newCode, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			batch := &remoteproto.StateChangeBatch{StateVersionId: 1, StateChangesIncomplete: tc.incomplete}
			for _, change := range tc.changes {
				batch.ChangeBatch = append(batch.ChangeBatch, &remoteproto.StateChange{Changes: []*remoteproto.AccountChange{change}})
			}
			cache := NewLatestBatchCache()
			cache.OnNewBlock(batch)
			view, err := cache.View(ctx, tx)
			require.NoError(t, err)
			code, err := view.GetCode(addr[:])
			require.NoError(t, err)
			require.Equal(t, tc.code, code)
			account, err := view.Get(addr[:])
			require.NoError(t, err)
			require.Equal(t, tc.account, account)
		})
	}
}

// An incomplete batch can hold an earlier code change of an account next to its final record.
func TestLatestBatchCacheCodeFollowsFinalAccountRecord(t *testing.T) {
	ctx := t.Context()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	addr := common.Address{19: 1}
	recorded, final := []byte{0x60, 1}, []byte{0x60, 2}
	record := func(code []byte) []byte {
		account := accounts.NewAccount()
		account.CodeHash = accounts.NewCode(code).Hash
		return accounts.SerialiseV3(&account)
	}
	require.NoError(t, db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
		d, err := execctx.NewSharedDomains(ctx, tx, log.New())
		if err != nil {
			return err
		}
		defer d.Close()
		if err := d.DomainPut(kv.AccountsDomain, tx, addr[:], record(final), 0, nil); err != nil {
			return err
		}
		if err := d.DomainPut(kv.CodeDomain, tx, addr[:], final, 0, nil); err != nil {
			return err
		}
		return d.Flush(ctx, tx)
	}))
	cache := NewLatestBatchCache()
	address := gointerfaces.ConvertAddressToH160(addr)
	cache.OnNewBlock(&remoteproto.StateChangeBatch{StateChangesIncomplete: true, ChangeBatch: []*remoteproto.StateChange{
		{Changes: []*remoteproto.AccountChange{{Address: address, Action: remoteproto.Action_UPSERT_CODE, Data: record(recorded), Code: recorded}}},
		{Changes: []*remoteproto.AccountChange{{Address: address, Action: remoteproto.Action_UPSERT, Data: record(final)}}},
	}})
	require.NoError(t, db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		view, err := cache.View(ctx, tx)
		require.NoError(t, err)
		account, err := view.Get(addr[:])
		require.NoError(t, err)
		require.Equal(t, record(final), account)
		code, err := view.GetCode(addr[:])
		require.NoError(t, err)
		require.Equal(t, final, code)

		// A later announcement may arrive while this caller still holds its view.
		cache.OnNewBlock(&remoteproto.StateChangeBatch{ChangeBatch: []*remoteproto.StateChange{{
			Changes: []*remoteproto.AccountChange{{Address: address, Action: remoteproto.Action_REMOVE}},
		}}})
		code, err = view.GetCode(addr[:])
		require.NoError(t, err)
		require.Equal(t, final, code)
		next, err := cache.View(ctx, tx)
		require.NoError(t, err)
		code, err = next.GetCode(addr[:])
		require.NoError(t, err)
		require.Empty(t, code)

		// The snapshot has the earlier code and the announcement has only the new account.
		cache.OnNewBlock(&remoteproto.StateChangeBatch{StateChangesIncomplete: true, ChangeBatch: []*remoteproto.StateChange{{
			Changes: []*remoteproto.AccountChange{{Address: address, Action: remoteproto.Action_UPSERT, Data: record(recorded)}},
		}}})
		next, err = cache.View(ctx, tx)
		require.NoError(t, err)
		code, err = next.GetCode(addr[:])
		require.Error(t, err)
		require.Empty(t, code)
		return nil
	}))
}
