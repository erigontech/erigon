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
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"
)

func testXMSSPair(t *testing.T, seed byte) ([XMSSPublicKeySize]byte, [MessageSize]byte, []byte) {
	t.Helper()
	key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{seed}, 0, 0)
	require.NoError(t, err)
	t.Cleanup(key.Close)
	pubkey, err := key.PublicKey()
	require.NoError(t, err)
	msg := SigningMessage([32]byte{seed, 0xaa})
	sig, err := key.Sign(msg, 0)
	require.NoError(t, err)
	return pubkey, msg, sig[:]
}

func TestVerifiedCacheKeysByFullSignature(t *testing.T) {
	pubkey, msg, validSig := testXMSSPair(t, 1)
	tampered := slices.Clone(validSig)
	tampered[100] ^= 1

	cache := NewVerifiedCache(8)
	require.ErrorIs(t, cache.Verify(pubkey, msg, tampered), ErrInvalidSignature)
	require.Zero(t, cache.Len())

	require.NoError(t, cache.Verify(pubkey, msg, validSig))
	require.Equal(t, 1, cache.Len())

	// Same key, message, and signature bytes hit the cache.
	require.NoError(t, cache.Verify(pubkey, msg, validSig))
	require.Equal(t, 1, cache.Len())

	// Same key and message with different signature bytes must NOT hit the cache.
	require.ErrorIs(t, cache.Verify(pubkey, msg, tampered), ErrInvalidSignature)
	require.Equal(t, 1, cache.Len())

	// Wrong length never enters the cache.
	require.ErrorIs(t, cache.Verify(pubkey, msg, validSig[:10]), ErrInvalidSignature)
	require.Equal(t, 1, cache.Len())
}

func TestVerifiedCacheBoundedEviction(t *testing.T) {
	cache := NewVerifiedCache(2)
	for i := range 3 {
		pubkey, msg, sig := testXMSSPair(t, byte(i+1))
		require.NoError(t, cache.Verify(pubkey, msg, sig))
	}
	require.Equal(t, 2, cache.Len())
}

func TestVerifyBatchParallelAndDeterministic(t *testing.T) {
	items := make([]XMSSVerifyItem, 8)
	for i := range items {
		pk, msg, sig := testXMSSPair(t, byte(i+1))
		items[i] = XMSSVerifyItem{PublicKey: pk, Message: msg, Signature: sig}
	}

	cache := NewVerifiedCache(16)
	errs := make([]error, 4)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Go(func() {
			errs[i] = cache.VerifyBatch(items)
		})
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, len(items), cache.Len())

	bad := slices.Clone(items)
	badSig := slices.Clone(bad[3].Signature)
	badSig[50] ^= 1
	bad[3].Signature = badSig
	require.ErrorIs(t, cache.VerifyBatch(bad), ErrInvalidSignature)
	require.ErrorIs(t, VerifyBatch(bad), ErrInvalidSignature)
}

func TestVerifyBatchWithStatsWrongLengthNotFresh(t *testing.T) {
	pk, msg, validSig := testXMSSPair(t, 1)
	cache := NewVerifiedCache(8)

	fresh, hits, err := cache.VerifyBatchWithStats([]XMSSVerifyItem{
		{PublicKey: pk, Message: msg, Signature: validSig[:10]},
	})
	require.ErrorIs(t, err, ErrInvalidSignature)
	require.Zero(t, fresh)
	require.Zero(t, hits)

	pk2, msg2, validSig2 := testXMSSPair(t, 2)
	require.NoError(t, cache.Verify(pk2, msg2, validSig2))
	fresh, hits, err = cache.VerifyBatchWithStats([]XMSSVerifyItem{
		{PublicKey: pk2, Message: msg2, Signature: validSig2},
		{PublicKey: pk, Message: msg, Signature: validSig[:10]},
	})
	require.ErrorIs(t, err, ErrInvalidSignature)
	require.Zero(t, fresh)
	require.LessOrEqual(t, hits, uint64(1))
}
