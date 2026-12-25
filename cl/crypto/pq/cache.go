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

func (c *VerifiedCache) verify(publicKey [XMSSPublicKeySize]byte, message [MessageSize]byte, signature []byte) (cacheHit, startedXMSS bool, err error) {
	if len(signature) != XMSSSignatureSize {
		return false, false, ErrInvalidSignature
	}
	key := verifiedCacheKey(publicKey, message, signature)
	if c.cache.Contains(key) {
		return true, false, nil
	}
	if err := XMSSVerify(publicKey, message, signature); err != nil {
		return false, true, err
	}
	c.cache.Add(key, struct{}{})
	return false, true, nil
}

func (c *VerifiedCache) Verify(publicKey [XMSSPublicKeySize]byte, message [MessageSize]byte, signature []byte) error {
	_, _, err := c.verify(publicKey, message, signature)
	return err
}

// VerifyBatch verifies items concurrently with bounded worker count and returns the first error in index order.
func (c *VerifiedCache) VerifyBatch(items []XMSSVerifyItem) error {
	_, _, err := c.VerifyBatchWithStats(items)
	return err
}

// VerifyBatchWithStats verifies items concurrently and reports fresh XMSS calls and cache hits.
func (c *VerifiedCache) VerifyBatchWithStats(items []XMSSVerifyItem) (fresh, cacheHits uint64, err error) {
	if len(items) == 0 {
		return 0, 0, nil
	}
	if len(items) == 1 {
		hit, started, err := c.verify(items[0].PublicKey, items[0].Message, items[0].Signature)
		if hit {
			return 0, 1, err
		}
		if started {
			return 1, 0, err
		}
		return 0, 0, err
	}
	workers := min(max(runtime.GOMAXPROCS(0), 1), len(items))
	errs := make([]error, len(items))
	var next atomic.Int64
	var failed atomic.Bool
	var freshCount, hitCount atomic.Uint64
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
				hit, started, verr := c.verify(item.PublicKey, item.Message, item.Signature)
				if hit {
					hitCount.Add(1)
				} else if started {
					freshCount.Add(1)
				}
				if verr != nil {
					errs[idx] = verr
					failed.Store(true)
					return
				}
			}
		}()
	}
	wg.Wait()
	for _, verr := range errs {
		if verr != nil {
			return freshCount.Load(), hitCount.Load(), verr
		}
	}
	return freshCount.Load(), hitCount.Load(), nil
}

func XMSSVerifyCached(publicKey [XMSSPublicKeySize]byte, message [MessageSize]byte, signature []byte) error {
	return defaultVerifiedCache.Verify(publicKey, message, signature)
}

func VerifyBatch(items []XMSSVerifyItem) error {
	return defaultVerifiedCache.VerifyBatch(items)
}

func VerifyBatchWithStats(items []XMSSVerifyItem) (fresh, cacheHits uint64, err error) {
	return defaultVerifiedCache.VerifyBatchWithStats(items)
}
