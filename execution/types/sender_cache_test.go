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

package types

import (
	"sync"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/secp256k1"
)

func signedSenderCacheTx(t *testing.T, signer *Signer, nonce uint64) (Transaction, accounts.Address) {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	chainID := signer.ChainID()
	txn, err := SignTx(NewEIP1559Transaction(*chainID, nonce, common.Address{1}, new(uint256.Int), 21_000, new(uint256.Int), new(uint256.Int), nil), *signer, key)
	require.NoError(t, err)
	return txn, accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey))
}

// withHash returns a copy of txn with the given cached hash and a junk signature.
func withHash(txn Transaction, hash common.Hash) Transaction {
	forged := withForeignSignature(txn, 0).(*DynamicFeeTransaction)
	forged.setCachedHash(&hash)
	return forged
}

// withForeignSignature keeps txn's hash but swaps in a junk signature, so recovering it would not give txn's sender.
func withForeignSignature(txn Transaction, v uint64) Transaction {
	forged := txn.(*DynamicFeeTransaction).copy()
	forged.V.SetUint64(v)
	forged.R.SetUint64(1)
	forged.S.SetUint64(1)
	hash := txn.Hash()
	forged.setCachedHash(&hash)
	return forged
}

func TestSenderCacheHitSkipsRecovery(t *testing.T) {
	signer := LatestSignerForChainID(uint256.NewInt(1))
	txn, sender := signedSenderCacheTx(t, signer, 0)
	c := NewSenderCache()
	from, err := c.Recover(signer, txn)
	require.NoError(t, err)
	require.Equal(t, sender, from)

	from, err = c.Sender(secp256k1.DefaultContext, signer, withForeignSignature(txn, 0))
	require.NoError(t, err)
	require.Equal(t, sender, from, "a tx with a cached hash takes the cached sender without ecrecover")

	other, otherSender := signedSenderCacheTx(t, signer, 1)
	from, err = c.Sender(secp256k1.DefaultContext, signer, other)
	require.NoError(t, err)
	require.Equal(t, otherSender, from, "a miss recovers the sender")
	from, err = c.Sender(secp256k1.DefaultContext, signer, withForeignSignature(other, 0))
	require.NoError(t, err)
	require.NotEqual(t, otherSender, from, "Sender reads the cache but never fills it")
}

func TestSenderCacheIgnoresPresetSender(t *testing.T) {
	signer := LatestSignerForChainID(uint256.NewInt(1))
	txn, sender := signedSenderCacheTx(t, signer, 0)
	txn.SetSender(accounts.InternAddress(common.Address{19: 1}))
	c := NewSenderCache()
	from, err := c.Recover(signer, txn)
	require.NoError(t, err)
	require.Equal(t, sender, from, "Recover recovers the sender itself and ignores a sender set on the tx")

	from, err = c.Sender(secp256k1.DefaultContext, signer, withForeignSignature(txn, 0))
	require.NoError(t, err)
	require.Equal(t, sender, from, "the cache keeps the recovered sender, not the preset one")
}

func TestSenderCacheSkipsFailedRecovery(t *testing.T) {
	signer := LatestSignerForChainID(uint256.NewInt(1))
	txn, sender := signedSenderCacheTx(t, signer, 0)
	c := NewSenderCache()
	_, err := c.Recover(signer, withForeignSignature(txn, 5))
	require.ErrorIs(t, err, ErrInvalidSig)

	from, err := c.Sender(secp256k1.DefaultContext, signer, txn)
	require.NoError(t, err)
	require.Equal(t, sender, from, "a failed recovery leaves nothing in the cache")
}

func TestSenderCacheKeepsSignerChecks(t *testing.T) {
	signer := LatestSignerForChainID(uint256.NewInt(1))
	txn, _ := signedSenderCacheTx(t, signer, 0)
	c := NewSenderCache()
	_, err := c.Recover(signer, txn)
	require.NoError(t, err)

	_, err = c.Sender(secp256k1.DefaultContext, LatestSignerForChainID(uint256.NewInt(2)), txn)
	require.ErrorIs(t, err, ErrInvalidChainId, "a cache hit still runs the block signer's checks")
}

func TestSenderCacheSlotCollision(t *testing.T) {
	signer := LatestSignerForChainID(uint256.NewInt(1))
	a, aSender := signedSenderCacheTx(t, signer, 0)
	b, bSender := signedSenderCacheTx(t, signer, 1)
	c := NewSenderCache()
	_, err := c.Recover(signer, a)
	require.NoError(t, err)

	sameSlot := a.Hash()
	sameSlot[31] ^= 1
	from, _ := c.Sender(secp256k1.DefaultContext, signer, withHash(a, sameSlot))
	require.NotEqual(t, aSender, from, "another hash in the same slot does not get the cached sender")

	bInSlot := b.(*DynamicFeeTransaction).copy()
	bInSlot.setCachedHash(&sameSlot)
	from, err = c.Recover(signer, bInSlot)
	require.NoError(t, err)
	require.Equal(t, bSender, from)
	from, _ = c.Sender(secp256k1.DefaultContext, signer, withForeignSignature(a, 0))
	require.NotEqual(t, aSender, from, "a colliding entry replaced a's entry")
}

func TestSenderCacheConcurrentFillAndRead(t *testing.T) {
	signer := LatestSignerForChainID(uint256.NewInt(1))
	const n = 64
	txns := make([]Transaction, n)
	senders := make([]accounts.Address, n)
	for i := range txns {
		txns[i], senders[i] = signedSenderCacheTx(t, signer, uint64(i))
	}
	c := NewSenderCache()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range txns {
				var from accounts.Address
				var err error
				if (i+g)%2 == 0 {
					from, err = c.Recover(signer, txns[i])
				} else {
					from, err = c.Sender(secp256k1.DefaultContext, signer, txns[i])
				}
				if err != nil || from != senders[i] {
					t.Errorf("tx %d: got %v, %v; want %v", i, from, err, senders[i])
				}
			}
		})
	}
	wg.Wait()
}

func TestSenderCachePrefaultKeepsEntries(t *testing.T) {
	signer := LatestSignerForChainID(uint256.NewInt(1))
	txn, sender := signedSenderCacheTx(t, signer, 0)
	c := NewSenderCache()
	_, err := c.Recover(signer, txn)
	require.NoError(t, err)
	c.prefault()
	from, err := c.Sender(secp256k1.DefaultContext, signer, withForeignSignature(txn, 0))
	require.NoError(t, err)
	require.Equal(t, sender, from)
}
