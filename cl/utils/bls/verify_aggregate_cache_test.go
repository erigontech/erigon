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

package bls

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestVerifyAggregateCachedKeysNeedNoDecodeSlot(t *testing.T) {
	SetEnabledCaching(true)
	t.Cleanup(func() { SetEnabledCaching(false) })

	msg := []byte("message")
	privateKey, err := GenerateKey()
	require.NoError(t, err)
	encoded := CompressPublicKey(privateKey.PublicKey())
	_, err = NewPublicKeyFromBytes(encoded) // warm the cache
	require.NoError(t, err)
	signature := privateKey.Sign(msg).Bytes()

	for range cap(publicKeyDecodeSlots) {
		publicKeyDecodeSlots <- struct{}{}
	}
	t.Cleanup(func() {
		for range cap(publicKeyDecodeSlots) {
			<-publicKeyDecodeSlots
		}
	})

	done := make(chan error, 1)
	go func() {
		valid, err := VerifyAggregate(signature, msg, [][]byte{encoded})
		if err == nil && !valid {
			err = ErrNotGroupSignature
		}
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("a cached key went to the decoder")
	}
}
