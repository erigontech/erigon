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

// LatestBatchCache serves account records from the latest batch.
// Other reads use the caller's database snapshot. Each view keeps the batch it opened with.
type LatestBatchCache struct {
	matchStateVersion bool

	mu       sync.RWMutex
	version  uint64                    // zero for an unversioned batch
	accounts map[common.Address][]byte // address → latest serialised account
}

var (
	_ Cache     = (*LatestBatchCache)(nil) // compile-time interface check
	_ CacheView = (*LatestBatchView)(nil)  // compile-time interface check
)

// NewLatestBatchCache lets the pool use announced state before it commits.
func NewLatestBatchCache() *LatestBatchCache { return &LatestBatchCache{} }

// NewSnapshotBatchCache serves RPC reads from a batch only when its state version
// matches the database snapshot used to select the requested block.
func NewSnapshotBatchCache() *LatestBatchCache { return &LatestBatchCache{matchStateVersion: true} }

func (c *LatestBatchCache) View(_ context.Context, tx kv.TemporalTx) (CacheView, error) {
	c.mu.RLock()
	view := LatestBatchView{accounts: c.accounts, tx: tx}
	batchVersion := c.version
	c.mu.RUnlock()

	if c.matchStateVersion && view.accounts != nil {
		version, err := tx.ReadSequence(string(kv.PlainStateVersion))
		if err != nil {
			return nil, err
		}
		if batchVersion == 0 || version != batchVersion {
			view = LatestBatchView{tx: tx}
		}
	}
	return &view, nil
}

func (c *LatestBatchCache) OnNewBlock(sc *remoteproto.StateChangeBatch) {
	if sc == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// By this point new database transactions should see the previous batch's commit.
	// Open views still read the old maps without a lock, so each batch needs fresh maps.
	c.version = sc.StateVersionId
	c.accounts = nil
	for _, change := range sc.ChangeBatch {
		for _, account := range change.Changes {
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
			c.accounts[gointerfaces.ConvertH160toAddress(account.Address)] = data
		}
	}
}

func (c *LatestBatchCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.accounts)
}

func (c *LatestBatchCache) ValidateCurrentRoot(_ context.Context, _ kv.TemporalTx) (*CacheValidationResult, error) {
	return &CacheValidationResult{Enabled: false}, nil
}

type LatestBatchView struct {
	accounts map[common.Address][]byte
	tx       kv.TemporalTx
}

func (c *LatestBatchView) Get(k []byte) ([]byte, error) {
	domain := kv.StorageDomain
	if len(k) == length.Addr {
		if record, ok := c.accounts[common.Address(k)]; ok {
			return bytes.Clone(record), nil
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

func (c *LatestBatchView) GetCode(address []byte) ([]byte, error) {
	if len(address) != length.Addr {
		return nil, fmt.Errorf("invalid code lookup address length %d", len(address))
	}
	var hash []byte
	if record, ok := c.accounts[common.Address(address)]; ok {
		hash = accounts.DeserialiseV3CodeHash(record)
		if hash == nil {
			return nil, nil
		}
	}
	code, _, err := c.tx.GetLatest(kv.CodeDomain, address, kv.GetLatestOptions{})
	if err != nil {
		return nil, err
	}
	// Batches carry no bytecode, so code announced before its commit is not readable yet.
	if hash != nil && crypto.Keccak256Hash(code) != common.Hash(hash) {
		return nil, fmt.Errorf("code at %x does not match account code hash %x", address, hash)
	}
	return code, nil
}
