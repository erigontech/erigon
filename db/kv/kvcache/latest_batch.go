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
	"fmt"
	"sync"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

// LatestBatchCache serves account records and bytecode from the latest batch,
// even when the caller's database snapshot predates the announcement. Other
// reads use the caller's snapshot. Each view keeps the batch it opened with.
type LatestBatchCache struct {
	mu       sync.RWMutex
	accounts map[common.Address][]byte // address → latest serialised account
	code     map[common.Hash][]byte    // bytecode announced in the batch, by its hash
}

var (
	_ Cache     = (*LatestBatchCache)(nil) // compile-time interface check
	_ CacheView = (*LatestBatchView)(nil)  // compile-time interface check
)

func NewLatestBatchCache() *LatestBatchCache { return &LatestBatchCache{} }
func (c *LatestBatchCache) View(_ context.Context, tx kv.TemporalTx) (CacheView, error) {
	return c.view(tx), nil
}

func (c *LatestBatchCache) view(tx kv.TemporalTx) *LatestBatchView {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return &LatestBatchView{accounts: c.accounts, code: c.code, tx: tx}
}

func (c *LatestBatchCache) OnNewBlock(sc *remoteproto.StateChangeBatch) {
	if sc == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// By this point new database transactions should see the previous batch's commit.
	c.accounts = nil
	c.code = nil
	for _, change := range sc.ChangeBatch {
		for _, account := range change.Changes {
			if account.Action == remoteproto.Action_STORAGE {
				continue
			}
			addr := gointerfaces.ConvertH160toAddress(account.Address)
			if (account.Action == remoteproto.Action_UPSERT_CODE || account.Action == remoteproto.Action_CODE) && len(account.Code) > 0 {
				if c.code == nil {
					c.code = make(map[common.Hash][]byte)
				}
				hash := crypto.Keccak256Hash(account.Code)
				if _, ok := c.code[hash]; !ok {
					c.code[hash] = bytes.Clone(account.Code)
				}
			}
			var data []byte
			switch account.Action {
			case remoteproto.Action_UPSERT, remoteproto.Action_UPSERT_CODE:
				data = bytes.Clone(account.Data)
			case remoteproto.Action_REMOVE:
				// Retain a nil entry: the database snapshot may still contain the deleted account.
			default:
				continue
			}
			if c.accounts == nil {
				c.accounts = make(map[common.Address][]byte)
			}
			c.accounts[addr] = data
		}
	}
}

func (c *LatestBatchCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.accounts)
}

func (c *LatestBatchCache) Get(k []byte, tx kv.TemporalTx) ([]byte, error) {
	return c.view(tx).Get(k)
}

func (c *LatestBatchCache) GetCode(k []byte, tx kv.TemporalTx) ([]byte, error) {
	return c.view(tx).GetCode(k)
}

func (c *LatestBatchCache) ValidateCurrentRoot(_ context.Context, _ kv.TemporalTx) (*CacheValidationResult, error) {
	return &CacheValidationResult{Enabled: false}, nil
}

type LatestBatchView struct {
	accounts map[common.Address][]byte
	code     map[common.Hash][]byte
	tx       kv.TemporalTx
}

func (c *LatestBatchView) Get(k []byte) ([]byte, error) {
	domain := kv.StorageDomain
	if len(k) == length.Addr {
		if v, ok := c.accounts[common.Address(k)]; ok {
			return bytes.Clone(v), nil
		}
		domain = kv.AccountsDomain
	}
	v, _, err := c.tx.GetLatest(domain, k, kv.GetLatestOptions{})
	return v, err
}

// The cache holds latest-state only, so historical reads always fall through.
func (c *LatestBatchView) GetAsOf(key []byte, ts uint64) (v []byte, ok bool, err error) {
	return nil, false, nil
}

func (c *LatestBatchView) GetCode(k []byte) ([]byte, error) {
	var hash []byte
	if len(k) == length.Addr {
		if record, ok := c.accounts[common.Address(k)]; ok {
			// Incomplete batches can announce earlier bytecode and only the final account record.
			hash = accounts.DeserialiseV3CodeHash(record)
			if hash == nil {
				return nil, nil
			}
			if code, ok := c.code[common.Hash(hash)]; ok {
				return bytes.Clone(code), nil
			}
		}
	}
	code, _, err := c.tx.GetLatest(kv.CodeDomain, k, kv.GetLatestOptions{})
	if err != nil {
		return nil, err
	}
	if hash != nil && crypto.Keccak256Hash(code) != common.Hash(hash) {
		return nil, fmt.Errorf("code at %x does not match account code hash %x", k, hash)
	}
	return code, nil
}
