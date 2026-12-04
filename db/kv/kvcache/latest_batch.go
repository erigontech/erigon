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

// LatestBatchCache serves account records and bytecode from the latest batch.
// Other reads use the caller's database snapshot. Each view keeps the batch it opened with.
type LatestBatchCache struct {
	matchStateVersion bool

	mu       sync.RWMutex
	version  uint64                    // zero for an unversioned batch
	accounts map[common.Address][]byte // address → latest serialised account
	code     map[common.Hash][]byte    // bytecode announced in the batch, by its hash
	// Code-only changes after the last full account record. A zero hash clears code.
	codeOnly map[common.Address]common.Hash
}

var (
	_ Cache     = (*LatestBatchCache)(nil) // compile-time interface check
	_ CacheView = (*LatestBatchView)(nil)  // compile-time interface check
)

// NewLatestBatchCache lets the pool use announced state before it commits.
// A newer database snapshot supersedes the batch.
func NewLatestBatchCache() *LatestBatchCache { return &LatestBatchCache{} }

// NewSnapshotBatchCache serves RPC reads from a batch only when its state version
// matches the database snapshot used to select the requested block.
func NewSnapshotBatchCache() *LatestBatchCache { return &LatestBatchCache{matchStateVersion: true} }

func (c *LatestBatchCache) View(_ context.Context, tx kv.TemporalTx) (CacheView, error) {
	c.mu.RLock()
	view := LatestBatchView{accounts: c.accounts, code: c.code, codeOnly: c.codeOnly, tx: tx}
	batchVersion := c.version
	c.mu.RUnlock()

	if c.matchStateVersion && batchVersion == 0 {
		return &LatestBatchView{tx: tx}, nil
	}
	if batchVersion != 0 && (view.accounts != nil || view.codeOnly != nil) {
		version, err := tx.ReadSequence(string(kv.PlainStateVersion))
		if err != nil {
			return nil, err
		}
		if version > batchVersion || (c.matchStateVersion && version != batchVersion) {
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
	c.code = nil
	c.codeOnly = nil
	for _, change := range sc.ChangeBatch {
		for _, account := range change.Changes {
			var hash common.Hash
			if (account.Action == remoteproto.Action_UPSERT_CODE || account.Action == remoteproto.Action_CODE) && len(account.Code) > 0 {
				if c.code == nil {
					c.code = make(map[common.Hash][]byte)
				}
				hash = crypto.Keccak256Hash(account.Code)
				if _, ok := c.code[hash]; !ok {
					c.code[hash] = bytes.Clone(account.Code)
				}
			}
			var data []byte
			switch account.Action {
			case remoteproto.Action_UPSERT, remoteproto.Action_UPSERT_CODE:
				data = bytes.Clone(account.Data)
			case remoteproto.Action_CODE:
				if sc.StateChangesIncomplete {
					continue
				}
				if c.codeOnly == nil {
					c.codeOnly = make(map[common.Address]common.Hash)
				}
				c.codeOnly[gointerfaces.ConvertH160toAddress(account.Address)] = hash
				continue
			case remoteproto.Action_REMOVE:
				// Retain a nil entry: the database snapshot may still contain the deleted account.
			default:
				continue
			}
			if c.accounts == nil {
				c.accounts = make(map[common.Address][]byte)
			}
			addr := gointerfaces.ConvertH160toAddress(account.Address)
			c.accounts[addr] = data
			delete(c.codeOnly, addr)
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
	code     map[common.Hash][]byte
	codeOnly map[common.Address]common.Hash
	tx       kv.TemporalTx
}

// A code-only change preserves the account's other fields and cannot create an account.
func (c *LatestBatchView) accountBeforeCodeChange(k []byte) ([]byte, error) {
	if record, ok := c.accounts[common.Address(k)]; ok {
		return record, nil
	}
	record, _, err := c.tx.GetLatest(kv.AccountsDomain, k, kv.GetLatestOptions{})
	return record, err
}

func (c *LatestBatchView) Get(k []byte) ([]byte, error) {
	domain := kv.StorageDomain
	if len(k) == length.Addr {
		addr := common.Address(k)
		if hash, ok := c.codeOnly[addr]; ok {
			record, err := c.accountBeforeCodeChange(k)
			if err != nil || len(record) == 0 {
				return nil, err
			}
			var account accounts.Account
			if err := accounts.DeserialiseV3(&account, record); err != nil {
				return nil, err
			}
			account.CodeHash = accounts.InternCodeHash(hash)
			return accounts.SerialiseV3(&account), nil
		}
		if record, ok := c.accounts[addr]; ok {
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
	addr := common.Address(address)
	if changedHash, ok := c.codeOnly[addr]; ok {
		record, err := c.accountBeforeCodeChange(address)
		if err != nil || len(record) == 0 {
			return nil, err
		}
		return bytes.Clone(c.code[changedHash]), nil
	}
	var hash []byte
	if record, ok := c.accounts[addr]; ok {
		// Incomplete batches can announce earlier bytecode and only the final account record.
		hash = accounts.DeserialiseV3CodeHash(record)
		if hash == nil {
			return nil, nil
		}
		if code, ok := c.code[common.Hash(hash)]; ok {
			return bytes.Clone(code), nil
		}
	}
	code, _, err := c.tx.GetLatest(kv.CodeDomain, address, kv.GetLatestOptions{})
	if err != nil {
		return nil, err
	}
	if hash != nil && crypto.Keccak256Hash(code) != common.Hash(hash) {
		return nil, fmt.Errorf("code at %x does not match account code hash %x", address, hash)
	}
	return code, nil
}
