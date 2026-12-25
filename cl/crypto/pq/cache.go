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

package pq

import (
	"crypto/sha256"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common/lru"
)

const DefaultVerifiedCacheSize = 65536

type XMSSVerifyItem struct {
	PublicKey [XMSSPublicKeySize]byte
	Message   [MessageSize]byte
	Signature []byte
}

// VerifiedCache caches verified valid XMSS signatures keyed by the SHA-256 digest of
// the public key, signing message, and full signature bytes.
type VerifiedCache struct {
	cache *lru.Cache[[32]byte, struct{}]
}

var defaultVerifiedCache = NewVerifiedCache(DefaultVerifiedCacheSize)

func NewVerifiedCache(capacity int) *VerifiedCache {
	return &VerifiedCache{
		cache: lru.NewCache[[32]byte, struct{}](capacity),
	}
}

func verifiedCacheKey(publicKey [XMSSPublicKeySize]byte, message [MessageSize]byte, signature []byte) [32]byte {
	h := sha256.New()
	h.Write(publicKey[:])
	h.Write(message[:])
	h.Write(signature)
	var key [32]byte
	h.Sum(key[:0])
	return key
}

func (c *VerifiedCache) Len() int {
	return c.cache.Len()
}

func (c *VerifiedCache) Verify(publicKey [XMSSPublicKeySize]byte, message [MessageSize]byte, signature []byte) error {
	if len(signature) != XMSSSignatureSize {
		return ErrInvalidSignature
	}
	key := verifiedCacheKey(publicKey, message, signature)
	if c.cache.Contains(key) {
		return nil
	}
	if err := XMSSVerify(publicKey, message, signature); err != nil {
		return err
	}
	c.cache.Add(key, struct{}{})
	return nil
}

// VerifyBatch verifies items concurrently with bounded worker count and returns the first error in index order.
func (c *VerifiedCache) VerifyBatch(items []XMSSVerifyItem) error {
	if len(items) == 0 {
		return nil
	}
	if len(items) == 1 {
		return c.Verify(items[0].PublicKey, items[0].Message, items[0].Signature)
	}
	workers := min(max(runtime.GOMAXPROCS(0), 1), len(items))
	errs := make([]error, len(items))
	var next atomic.Int64
	var failed atomic.Bool
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for !failed.Load() {
				idx := int(next.Add(1) - 1)
				if idx >= len(items) {
					return
				}
				item := items[idx]
				if err := c.Verify(item.PublicKey, item.Message, item.Signature); err != nil {
					errs[idx] = err
					failed.Store(true)
					return
				}
			}
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func XMSSVerifyCached(publicKey [XMSSPublicKeySize]byte, message [MessageSize]byte, signature []byte) error {
	return defaultVerifiedCache.Verify(publicKey, message, signature)
}

func VerifyBatch(items []XMSSVerifyItem) error {
	return defaultVerifiedCache.VerifyBatch(items)
}
