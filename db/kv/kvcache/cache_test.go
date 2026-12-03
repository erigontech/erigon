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
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	keccak "github.com/erigontech/fastkeccak"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

func TestEvictionInUnexpectedOrder(t *testing.T) {
	// Order: View - 2, OnNewBlock - 2, View - 5, View - 6, OnNewBlock - 3, OnNewBlock - 4, View - 5, OnNewBlock - 5, OnNewBlock - 100
	require := require.New(t)
	cfg := DefaultCoherentConfig
	cfg.CacheSize = 3
	cfg.NewBlockWait = 0
	c := New(cfg)
	c.selectOrCreateRoot(2)
	require.Len(c.roots, 1)
	require.Zero(int(c.latestStateVersionID))
	require.False(c.roots[2].isCanonical)

	c.add([]byte{1}, nil, c.roots[2], 2)
	require.Zero(c.stateEvict.Len())

	c.advanceRoot(2, false)
	require.Len(c.roots, 1)
	require.Equal(2, int(c.latestStateVersionID))
	require.True(c.roots[2].isCanonical)

	c.add([]byte{1}, nil, c.roots[2], 2)
	require.Equal(1, c.stateEvict.Len())

	c.selectOrCreateRoot(5)
	require.Len(c.roots, 2)
	require.Equal(2, int(c.latestStateVersionID))
	require.False(c.roots[5].isCanonical)

	c.add([]byte{2}, nil, c.roots[5], 5) // not added to evict list
	require.Equal(1, c.stateEvict.Len())
	c.add([]byte{2}, nil, c.roots[2], 2) // added to evict list, because it's latest view
	require.Equal(2, c.stateEvict.Len())

	c.selectOrCreateRoot(6)
	require.Len(c.roots, 3)
	require.Equal(2, int(c.latestStateVersionID))
	require.False(c.roots[6].isCanonical) // parrent exists, but parent has isCanonical=false

	c.advanceRoot(3, false)
	require.Len(c.roots, 4)
	require.Equal(3, int(c.latestStateVersionID))
	require.True(c.roots[3].isCanonical)

	c.advanceRoot(4, false)
	require.Len(c.roots, 5)
	require.Equal(4, int(c.latestStateVersionID))
	require.True(c.roots[4].isCanonical)

	c.selectOrCreateRoot(5)
	require.Len(c.roots, 5)
	require.Equal(4, int(c.latestStateVersionID))
	require.False(c.roots[5].isCanonical)

	c.advanceRoot(5, false)
	require.Len(c.roots, 5)
	require.Equal(5, int(c.latestStateVersionID))
	require.True(c.roots[5].isCanonical)

	c.advanceRoot(100, false)
	require.Len(c.roots, 6)
	require.Equal(100, int(c.latestStateVersionID))
	require.True(c.roots[100].isCanonical)

	//c.add([]byte{1}, nil, c.roots[2], 2)
	require.Equal(0, c.latestStateView.cache.Len())
	require.Equal(0, c.stateEvict.Len())
}

func TestEviction(t *testing.T) {
	require, ctx := require.New(t), t.Context()
	cfg := DefaultCoherentConfig
	cfg.CacheSize = 21
	cfg.NewBlockWait = 0
	c := New(cfg)

	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs)
	k1, k2 := [20]byte{1}, [20]byte{2}

	var id uint64
	_ = db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
		id = tx.ViewID()
		var versionID [8]byte
		binary.BigEndian.PutUint64(versionID[:], id)
		_ = tx.Put(kv.Sequence, kv.PlainStateVersion, versionID[:])
		cacheView, _ := c.View(ctx, tx)
		view := cacheView.(*CoherentView)
		_, _ = c.Get(k1[:], tx, view.stateVersionID)
		_, _ = c.Get([]byte{1}, tx, view.stateVersionID)
		_, _ = c.Get([]byte{2}, tx, view.stateVersionID)
		_, _ = c.Get([]byte{3}, tx, view.stateVersionID)
		//require.Equal(c.roots[c.latestViewID].cache.Len(), c.stateEvict.Len())
		return nil
	})
	require.Equal(0, c.stateEvict.Len())
	//require.Equal(c.roots[c.latestViewID].cache.Len(), c.stateEvict.Len())
	c.OnNewBlock(&remoteproto.StateChangeBatch{
		StateVersionId: id + 1,
		ChangeBatch: []*remoteproto.StateChange{
			{
				Direction: remoteproto.Direction_FORWARD,
				Changes: []*remoteproto.AccountChange{{
					Action:  remoteproto.Action_UPSERT,
					Address: gointerfaces.ConvertAddressToH160(k1),
					Data:    []byte{2},
				}},
			},
		},
	})
	require.Equal(21, c.stateEvict.Size())
	require.Equal(1, c.stateEvict.Len())
	require.Equal(c.roots[c.latestStateVersionID].cache.Len(), c.stateEvict.Len())
	_ = db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
		id = tx.ViewID()
		cacheView, _ := c.View(ctx, tx)
		var versionID [8]byte
		binary.BigEndian.PutUint64(versionID[:], id)
		_ = tx.Put(kv.Sequence, kv.PlainStateVersion, versionID[:])
		view := cacheView.(*CoherentView)
		_, _ = c.Get(k1[:], tx, view.stateVersionID)
		_, _ = c.Get(k2[:], tx, view.stateVersionID)
		_, _ = c.Get([]byte{5}, tx, view.stateVersionID)
		_, _ = c.Get([]byte{6}, tx, view.stateVersionID)
		return nil
	})
	require.Equal(c.roots[c.latestStateVersionID].cache.Len(), c.stateEvict.Len())
	require.Equal(int(cfg.CacheSize.Bytes()), c.stateEvict.Size())
}

func TestAPI(t *testing.T) {
	require := require.New(t)

	// Create a context with timeout for the entire test
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	c := New(DefaultCoherentConfig)
	k1, k2 := [20]byte{1}, [20]byte{2}
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))

	acc := accounts.Account{
		Nonce:       1,
		Balance:     *uint256.NewInt(11),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 2,
	}
	account1Enc := accounts.SerialiseV3(&acc)
	acc.Incarnation = 3
	account2Enc := accounts.SerialiseV3(&acc)
	acc.Incarnation = 5
	account4Enc := accounts.SerialiseV3(&acc)

	get := func(key [20]byte, expectTxnID uint64) (res [1]chan []byte) {
		wg := sync.WaitGroup{}
		for idx := range len(res) {
			res[idx] = make(chan []byte, 1) // Buffered channel to prevent deadlock
			wg.Go(func() {
				err := db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
					if expectTxnID != tx.ViewID() {
						panic(fmt.Sprintf("epxected: %d, got: %d", expectTxnID, tx.ViewID()))
					}
					cacheView, err := c.View(ctx, tx)
					if err != nil {
						panic(fmt.Sprintf("View error: %v", err))
					}
					view := cacheView.(*CoherentView)
					v, err := c.Get(key[:], tx, view.stateVersionID)
					if err != nil {
						panic(fmt.Sprintf("Get error: %v", err))
					}

					select {
					case res[idx] <- bytes.Clone(v):
					case <-ctx.Done():
						panic("Context done while sending result")
					}
					return nil
				})
				if err != nil {
					panic(fmt.Sprintf("Database error: %v", err))
				}
			})
		}
		wg.Wait() // ensure that all goroutines started their transactions
		return res
	}

	put := func(k, v []byte) uint64 {
		var txID uint64
		err := db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
			txID = tx.ViewID()
			d, err := execctx.NewSharedDomains(ctx, tx, log.New())
			if err != nil {
				return err
			}
			defer d.Close()
			txNum := uint64(0)
			if err := d.DomainPut(kv.AccountsDomain, tx, k, v, txNum, nil); err != nil {
				return err
			}
			return d.Flush(ctx, tx)
		})
		require.NoError(err)
		return txID
	}
	// block 1 - represents existing state (no notifications about this data will come to client)
	txID1 := put(k2[:], account1Enc)

	wg := sync.WaitGroup{}

	res1, res2 := get(k1, txID1), get(k2, txID1) // will return immediately
	wg.Go(func() {
		for i := range res1 {
			select {
			case v := <-res1[i]:
				if v != nil {
					panic(fmt.Sprintf("expected nil, got: %x", v))
				}
			case <-ctx.Done():
				panic("Context done while checking res1")
			}
		}
		for i := range res2 {
			select {
			case v := <-res2[i]:
				if !bytes.Equal(account1Enc, v) {
					panic(fmt.Sprintf("expected: %x, got: %x", account1Enc, v))
				}
			case <-ctx.Done():
				panic("Context done while checking res2")
			}
		}

		fmt.Printf("done1: \n")
	})

	txID2 := put(k1[:], account2Enc)
	fmt.Printf("-----1 %d, %d\n", txID1, txID2)
	res3, res4 := get(k1, txID2), get(k2, txID2) // will see View of transaction 2
	txID3 := put(k1[:], account2Enc)             // even if core already on block 3

	c.OnNewBlock(&remoteproto.StateChangeBatch{
		StateVersionId:      txID2,
		PendingBlockBaseFee: 1,
		ChangeBatch: []*remoteproto.StateChange{
			{
				Direction:   remoteproto.Direction_FORWARD,
				BlockHeight: 2,
				BlockHash:   gointerfaces.ConvertHashToH256([32]byte{}),
				Changes: []*remoteproto.AccountChange{{
					Action:  remoteproto.Action_UPSERT,
					Address: gointerfaces.ConvertAddressToH160(k1),
					Data:    account2Enc,
				}},
			},
		},
	})

	wg.Go(func() {
		for i := range res3 {
			select {
			case v := <-res3[i]:
				if !bytes.Equal(account2Enc, v) {
					panic(fmt.Sprintf("expected: %x, got: %x", account2Enc, v))
				}
			case <-ctx.Done():
				panic("Context done while checking res3")
			}
		}
		for i := range res4 {
			select {
			case v := <-res4[i]:
				if !bytes.Equal(account1Enc, v) {
					panic(fmt.Sprintf("expected: %x, got: %x", account1Enc, v))
				}
			case <-ctx.Done():
				panic("Context done while checking res4")
			}
		}
		fmt.Printf("done2: \n")
	})
	fmt.Printf("-----2\n")

	res5, res6 := get(k1, txID3), get(k2, txID3) // will see View of transaction 3, even if notification has not enough changes
	c.OnNewBlock(&remoteproto.StateChangeBatch{
		StateVersionId:      txID3,
		PendingBlockBaseFee: 1,
		ChangeBatch: []*remoteproto.StateChange{
			{
				Direction:   remoteproto.Direction_FORWARD,
				BlockHeight: 3,
				BlockHash:   gointerfaces.ConvertHashToH256([32]byte{}),
				Changes: []*remoteproto.AccountChange{{
					Action:  remoteproto.Action_UPSERT,
					Address: gointerfaces.ConvertAddressToH160(k1),
					Data:    account2Enc,
				}},
			},
		},
	})

	wg.Go(func() {
		for i := range res5 {
			select {
			case v := <-res5[i]:
				if !bytes.Equal(account2Enc, v) {
					panic(fmt.Sprintf("expected: %x, got: %x", account2Enc, v))
				}
			case <-ctx.Done():
				panic("Context done while checking res5")
			}
		}
		fmt.Printf("-----21\n")

		for i := range res6 {
			select {
			case v := <-res6[i]:
				if !bytes.Equal(account1Enc, v) {
					panic(fmt.Sprintf("expected: %x, got: %x", account1Enc, v))
				}
			case <-ctx.Done():
				panic("Context done while checking res6")
			}
		}
		fmt.Printf("done3: \n")
	})
	fmt.Printf("-----3\n")
	txID4 := put(k1[:], account2Enc)

	c.OnNewBlock(&remoteproto.StateChangeBatch{
		StateVersionId:      txID4,
		PendingBlockBaseFee: 1,
		ChangeBatch: []*remoteproto.StateChange{
			{
				Direction:   remoteproto.Direction_UNWIND,
				BlockHeight: 2,
				BlockHash:   gointerfaces.ConvertHashToH256([32]byte{}),
				Changes: []*remoteproto.AccountChange{{
					Action:  remoteproto.Action_UPSERT,
					Address: gointerfaces.ConvertAddressToH160(k1),
					Data:    account4Enc,
				}},
			},
		},
	})
	fmt.Printf("-----4\n")
	txID5 := put(k1[:], account4Enc) // reorg to new chain
	c.OnNewBlock(&remoteproto.StateChangeBatch{
		StateVersionId:      txID5,
		PendingBlockBaseFee: 1,
		ChangeBatch: []*remoteproto.StateChange{
			{
				Direction:   remoteproto.Direction_FORWARD,
				BlockHeight: 3,
				BlockHash:   gointerfaces.ConvertHashToH256([32]byte{2}),
				Changes: []*remoteproto.AccountChange{{
					Action:  remoteproto.Action_UPSERT,
					Address: gointerfaces.ConvertAddressToH160(k1),
					Data:    account4Enc,
				}},
			},
		},
	})
	fmt.Printf("-----5\n")

	res7, res8 := get(k1, txID5), get(k2, txID5) // will see View of transaction 3, even if notification has not enough changes

	wg.Go(func() {
		for i := range res7 {
			select {
			case v := <-res7[i]:
				if !bytes.Equal(account4Enc, v) {
					panic(fmt.Sprintf("expected: %x, got: %x", account4Enc, v))
				}
			case <-ctx.Done():
				panic("Context done while checking res7")
			}
		}
		for i := range res8 {
			select {
			case v := <-res8[i]:
				if !bytes.Equal(account1Enc, v) {
					panic(fmt.Sprintf("expected: %x, got: %x", account1Enc, v))
				}
			case <-ctx.Done():
				panic("Context done while checking res8")
			}
		}
		fmt.Printf("done4: \n")
	})
	// TODO: Used in other places too cant modify this.
	// err := db.View(t.Context(), func(tx kv.Tx) error {
	// 	_, err := AssertCheckValues(t.Context(), tx, c)
	// 	require.NoError(err)
	// 	return nil
	// })
	// require.NoError(err)

	// Wait for all goroutines to complete or timeout
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// All goroutines completed successfully
	case <-ctx.Done():
		t.Error("Test timed out waiting for goroutines to complete")
	}
}

func TestOnNewBlockIncompleteChanges(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version uint64
	}{
		{name: "consecutive version", version: 8},
		{name: "repeated version", version: 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			c := New(DefaultCoherentConfig)
			db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
			omitted, announced := common.Address{1}, common.Address{2}
			oldAccount := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(100), CodeHash: accounts.EmptyCodeHash}
			newAccount := accounts.Account{Nonce: 2, Balance: *uint256.NewInt(25), CodeHash: accounts.EmptyCodeHash}
			currentValue := accounts.SerialiseV3(&newAccount)
			require.NoError(t, db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
				d, err := execctx.NewSharedDomains(ctx, tx, log.New())
				if err != nil {
					return err
				}
				defer d.Close()
				if err := d.DomainPut(kv.AccountsDomain, tx, omitted[:], currentValue, 1, nil); err != nil {
					return err
				}
				if err := d.Flush(ctx, tx); err != nil {
					return err
				}
				return tx.Put(kv.Sequence, kv.PlainStateVersion, binary.BigEndian.AppendUint64(nil, tc.version))
			}))

			c.OnNewBlock(&remoteproto.StateChangeBatch{StateVersionId: 7, ChangeBatch: []*remoteproto.StateChange{{
				Changes: []*remoteproto.AccountChange{{
					Address: gointerfaces.ConvertAddressToH160(omitted), Action: remoteproto.Action_UPSERT,
					Data: accounts.SerialiseV3(&oldAccount),
				}},
			}}})
			ready := c.selectOrCreateRoot(tc.version).ready
			c.OnNewBlock(&remoteproto.StateChangeBatch{
				StateVersionId: tc.version, StateChangesIncomplete: true,
				ChangeBatch: []*remoteproto.StateChange{{Changes: []*remoteproto.AccountChange{{
					Address: gointerfaces.ConvertAddressToH160(announced), Action: remoteproto.Action_UPSERT, Data: currentValue,
				}}}},
			})
			select {
			case <-ready:
			default:
				t.Fatal("readers waiting for the state version were not notified")
			}
			require.NoError(t, db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
				view, err := c.View(ctx, tx)
				require.NoError(t, err)
				value, err := view.Get(omitted[:])
				require.NoError(t, err)
				require.Equal(t, currentValue, value, "omitted accounts must be read from the database")
				value, err = view.Get(announced[:])
				require.NoError(t, err)
				require.Equal(t, currentValue, value, "announced accounts must still be applied")
				return nil
			}))
		})
	}
}

func TestOnNewBlockCodeHashKey(t *testing.T) {
	require := require.New(t)
	cfg := DefaultCoherentConfig
	cfg.NewBlockWait = 0
	c := New(cfg)

	code := []byte{0x01, 0x02, 0x03, 0x04}
	addr := common.Address{0xAA}
	old := c.advanceRoot(1, false)
	accountData := []byte("account data")
	c.add(addr[:], accountData, old, 1)
	oldCode := []byte{0x00}
	c.addCode(addr[:], oldCode, old, 1)

	batch := &remoteproto.StateChangeBatch{
		StateVersionId: 2,
		ChangeBatch: []*remoteproto.StateChange{
			{
				Direction: remoteproto.Direction_FORWARD,
				Changes: []*remoteproto.AccountChange{
					{
						Action:  remoteproto.Action_CODE,
						Address: gointerfaces.ConvertAddressToH160(addr),
						Code:    code,
					},
				},
			},
		},
	}

	c.OnNewBlock(batch)

	c.lock.Lock()
	defer c.lock.Unlock()

	require.NotNil(c.latestStateView)
	require.Equal(uint64(2), c.latestStateVersionID)
	account, found := c.latestStateView.cache.Get(&Element{K: addr[:]})
	require.True(found)
	require.Equal(accountData, account.V, "a code-only change must preserve the cached account")
	_, found = c.latestStateView.codeCache.Get(&Element{K: addr[:]})
	require.False(found, "a code change must evict the previous address lookup")
	entry, found := old.codeCache.Get(&Element{K: addr[:]})
	require.True(found)
	require.Equal(oldCode, entry.V)

	h := keccak.NewFastKeccak()
	_, _ = h.Write(code)
	entry, found = c.latestStateView.codeCache.Get(&Element{K: h.Sum(nil)})
	require.True(found)
	require.Equal(code, entry.V)
	require.Equal(1, c.latestStateView.codeCache.Len())
	require.Equal(1, c.codeEvict.Len())
}

func TestCode(t *testing.T) {
	require, ctx := require.New(t), t.Context()
	c := New(DefaultCoherentConfig)
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	k1 := [20]byte{1}
	code := []byte{0x60, 0x00, 0x60, 0x00}

	require.NoError(db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
		d, err := execctx.NewSharedDomains(ctx, tx, log.New())
		if err != nil {
			return err
		}
		defer d.Close()
		if err := d.DomainPut(kv.CodeDomain, tx, k1[:], code, 0, nil); err != nil {
			return err
		}
		return d.Flush(ctx, tx)
	}))

	require.NoError(db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		cacheView, err := c.View(ctx, tx)
		require.NoError(err)
		view := cacheView.(*CoherentView)

		v, err := c.GetCode(k1[:], tx, view.stateVersionID)
		require.NoError(err)
		require.Equal(code, v)

		// second read is served from the cache
		v, err = c.GetCode(k1[:], tx, view.stateVersionID)
		require.NoError(err)
		require.Equal(code, v)
		return nil
	}))
}

func TestValidateCurrentRootWithStorage(t *testing.T) {
	require, ctx := require.New(t), t.Context()
	cfg := DefaultCoherentConfig
	cfg.NewBlockWait = 0
	c := New(cfg)
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	acc := [20]byte{1}
	slot := append(acc[:], make([]byte, 32)...)

	require.NoError(db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
		d, err := execctx.NewSharedDomains(ctx, tx, log.New())
		if err != nil {
			return err
		}
		defer d.Close()
		d.SetDisableInlineTouchKey(true)
		if err := d.DomainPut(kv.AccountsDomain, tx, acc[:], []byte{0x01}, 0, nil); err != nil {
			return err
		}
		if err := d.DomainPut(kv.StorageDomain, tx, slot, []byte{0x02}, 0, nil); err != nil {
			return err
		}
		return d.Flush(ctx, tx)
	}))

	require.NoError(db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		stateID, err := tx.ReadSequence(string(kv.PlainStateVersion))
		require.NoError(err)
		c.OnNewBlock(&remoteproto.StateChangeBatch{StateVersionId: stateID})
		view, err := c.View(ctx, tx)
		require.NoError(err)
		_, err = view.Get(acc[:])
		require.NoError(err)
		_, err = view.Get(slot)
		require.NoError(err)

		result, err := c.ValidateCurrentRoot(ctx, tx)
		require.NoError(err)
		require.False(result.LatestStateBehind)
		require.Empty(result.StateKeysOutOfSync)
		require.False(result.CacheCleared)
		return nil
	}))
}

func TestValidateCurrentRootWithStreamedStorage(t *testing.T) {
	require, ctx := require.New(t), t.Context()
	cfg := DefaultCoherentConfig
	cfg.NewBlockWait = 0
	c := New(cfg)
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	acc, loc := common.Address{1}, common.Hash{2}
	slot := slices.Concat(acc[:], loc[:])

	require.NoError(db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
		d, err := execctx.NewSharedDomains(ctx, tx, log.New())
		if err != nil {
			return err
		}
		defer d.Close()
		if err := d.DomainPut(kv.StorageDomain, tx, slot, []byte{0x09}, 0, nil); err != nil {
			return err
		}
		return d.Flush(ctx, tx)
	}))

	require.NoError(db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		stateID, err := tx.ReadSequence(string(kv.PlainStateVersion))
		require.NoError(err)
		c.OnNewBlock(&remoteproto.StateChangeBatch{StateVersionId: stateID, ChangeBatch: []*remoteproto.StateChange{{
			Direction: remoteproto.Direction_FORWARD,
			Changes: []*remoteproto.AccountChange{{
				Action:         remoteproto.Action_STORAGE,
				Address:        gointerfaces.ConvertAddressToH160(acc),
				Incarnation:    1,
				StorageChanges: []*remoteproto.StorageChange{{Location: gointerfaces.ConvertHashToH256(loc), Data: []byte{0x09}}},
			}},
		}}})

		result, err := c.ValidateCurrentRoot(ctx, tx)
		require.NoError(err)
		require.False(result.LatestStateBehind)
		require.Empty(result.StateKeysOutOfSync)
		require.False(result.CacheCleared)
		return nil
	}))
}

// A slot read in one block and changed by the next must not be served from the cache.
func TestStorageChangedByNextBlockIsNotStale(t *testing.T) {
	require, ctx := require.New(t), t.Context()
	cfg := DefaultCoherentConfig
	cfg.NewBlockWait = 0
	c := New(cfg)
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	acc, loc := common.Address{1}, common.Hash{2}
	slot := slices.Concat(acc[:], loc[:])
	put := func(v byte, txNum uint64) {
		require.NoError(db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
			d, err := execctx.NewSharedDomains(ctx, tx, log.New())
			if err != nil {
				return err
			}
			defer d.Close()
			if err := d.DomainPut(kv.StorageDomain, tx, slot, []byte{v}, txNum, nil); err != nil {
				return err
			}
			return d.Flush(ctx, tx)
		}))
	}

	put(0x01, 1)
	var id uint64
	require.NoError(db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		var err error
		id, err = tx.ReadSequence(string(kv.PlainStateVersion))
		require.NoError(err)
		c.OnNewBlock(&remoteproto.StateChangeBatch{StateVersionId: id})
		v, err := c.Get(slot, tx, id)
		require.NoError(err)
		require.Equal([]byte{0x01}, v)
		return nil
	}))

	put(0x02, 2)
	c.OnNewBlock(&remoteproto.StateChangeBatch{StateVersionId: id + 1, ChangeBatch: []*remoteproto.StateChange{{
		Direction: remoteproto.Direction_FORWARD,
		Changes: []*remoteproto.AccountChange{{
			Action:         remoteproto.Action_STORAGE,
			Address:        gointerfaces.ConvertAddressToH160(acc),
			Incarnation:    1,
			StorageChanges: []*remoteproto.StorageChange{{Location: gointerfaces.ConvertHashToH256(loc), Data: []byte{0x02}}},
		}},
	}}})
	require.NoError(db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		v, err := c.Get(slot, tx, id+1)
		require.NoError(err)
		require.Equal([]byte{0x02}, v)
		return nil
	}))
}

// Streamed storage writes can be undone later in the block (selfdestruct), so the
// cache must read the slot from the DB instead of serving the streamed value.
func TestStreamedStorageValueIsNotServed(t *testing.T) {
	require, ctx := require.New(t), t.Context()
	cfg := DefaultCoherentConfig
	cfg.NewBlockWait = 0
	c := New(cfg)
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	acc, loc := common.Address{1}, common.Hash{2}

	require.NoError(db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		id, err := tx.ReadSequence(string(kv.PlainStateVersion))
		require.NoError(err)
		c.OnNewBlock(&remoteproto.StateChangeBatch{StateVersionId: id, ChangeBatch: []*remoteproto.StateChange{{
			Direction: remoteproto.Direction_FORWARD,
			Changes: []*remoteproto.AccountChange{{
				Action:         remoteproto.Action_STORAGE,
				Address:        gointerfaces.ConvertAddressToH160(acc),
				StorageChanges: []*remoteproto.StorageChange{{Location: gointerfaces.ConvertHashToH256(loc), Data: []byte{0x07}}},
			}},
		}}})
		v, err := c.Get(append(acc[:], loc[:]...), tx, id)
		require.NoError(err)
		require.Empty(v)
		return nil
	}))
}

func TestOnNewBlockRemoveInvalidatesStorageAndCode(t *testing.T) {
	c := New(DefaultCoherentConfig)
	old := c.advanceRoot(1, false)
	address := common.Address{0xaa}
	neighbor := common.Address{0xaa, 19: 1}
	code := []byte{0x60, 0x01}
	maxSlot := new(uint256.Int).SetAllOne().Bytes32()
	var keys [][]byte
	for _, addr := range []common.Address{address, neighbor} {
		c.addCode(addr[:], bytes.Clone(code), old, 1)
		keys = append(keys, bytes.Clone(addr[:]))
		for slot := range 100 {
			location := common.Hash{31: byte(slot)}
			keys = append(keys, dbutils.GenerateStoragePlainKey(addr, location))
		}
		keys = append(keys, dbutils.GenerateStoragePlainKey(addr, maxSlot))
	}
	for _, key := range keys {
		c.add(key, []byte{1}, old, 1)
	}
	c.OnNewBlock(&remoteproto.StateChangeBatch{
		StateVersionId: 2,
		ChangeBatch: []*remoteproto.StateChange{{Changes: []*remoteproto.AccountChange{{
			Address: gointerfaces.ConvertAddressToH160(address), Action: remoteproto.Action_REMOVE,
		}}}},
	})
	for _, key := range keys {
		value, err := c.Get(key, nil, 1)
		require.NoError(t, err)
		require.Equal(t, []byte{1}, value, "older readers retain their storage")
		if bytes.HasPrefix(key, address[:]) && len(key) > len(address) {
			_, ok := c.latestStateView.cache.Get(&Element{K: key})
			require.False(t, ok, "deleted storage must fall back to the reader's transaction")
		} else {
			value, err = c.Get(key, nil, 2)
			require.NoError(t, err)
			if bytes.Equal(key, address[:]) {
				require.Empty(t, value)
			} else {
				require.Equal(t, []byte{1}, value, "neighboring accounts retain their cache entries")
			}
		}
	}
	require.Equal(t, c.latestStateView.cache.Len(), c.stateEvict.Len())

	oldCode, found := old.codeCache.Get(&Element{K: address[:]})
	require.True(t, found)
	require.Equal(t, code, oldCode.V, "older readers retain the contract code")
	_, found = c.latestStateView.codeCache.Get(&Element{K: address[:]})
	require.False(t, found, "deleted code must fall back to the reader's transaction")
	neighborCode, found := c.latestStateView.codeCache.Get(&Element{K: neighbor[:]})
	require.True(t, found, "neighboring accounts retain their code")
	require.Equal(t, 1, c.codeEvict.Len())
	require.Same(t, neighborCode, c.codeEvict.Front())
}
