package bls

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The decode slots are shared by all calls: with every slot taken, no key is decoded, and each key,
// bad or not, gives its slot back. One key and several keys take different paths.
func TestVerifyAggregateWaitsForAFreeDecodeSlot(t *testing.T) {
	for _, keyCount := range []int{1, 4} {
		message := []byte("message")
		signatures := make([][]byte, keyCount)
		publicKeys := make([][]byte, keyCount)
		for i := range keyCount {
			privateKey, err := GenerateKey()
			require.NoError(t, err)
			signatures[i] = privateKey.Sign(message).Bytes()
			publicKeys[i] = CompressPublicKey(privateKey.PublicKey())
		}
		signature, err := AggregateSignatures(signatures)
		require.NoError(t, err)

		for range cap(publicKeyDecodeSlots) {
			publicKeyDecodeSlots <- struct{}{}
		}
		var valid bool
		done := make(chan error, 1)
		go func() {
			var err error
			valid, err = VerifyAggregate(signature, message, publicKeys)
			done <- err
		}()
		time.Sleep(100 * time.Millisecond)
		returnedWithoutSlot := len(done) > 0
		for range cap(publicKeyDecodeSlots) {
			<-publicKeyDecodeSlots
		}
		require.False(t, returnedWithoutSlot, "%d keys: a key was decoded while every slot was taken", keyCount)
		require.NoError(t, <-done, "%d keys", keyCount)
		require.True(t, valid, "%d keys", keyCount)
		require.Zero(t, len(publicKeyDecodeSlots), "%d keys", keyCount)

		badKeys := slices.Repeat([][]byte{make([]byte, publicKeyLength)}, keyCount)
		_, err = VerifyAggregate(signature, message, badKeys)
		require.ErrorIs(t, err, ErrDeserializePublicKey, "%d keys", keyCount)
		require.Zero(t, len(publicKeyDecodeSlots), "%d keys", keyCount)
	}
}
