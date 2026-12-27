package bls

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The decode slots are shared by all calls: with every slot taken, no key is decoded, and each key,
// bad or not, gives its slot back.
func TestVerifyAggregateWaitsForAFreeDecodeSlot(t *testing.T) {
	privateKey, err := GenerateKey()
	require.NoError(t, err)
	message := []byte("message")
	signature := privateKey.Sign(message).Bytes()
	publicKey := CompressPublicKey(privateKey.PublicKey())

	for range cap(publicKeyDecodeSlots) {
		publicKeyDecodeSlots <- struct{}{}
	}
	var valid bool
	done := make(chan error, 1)
	go func() {
		var err error
		valid, err = VerifyAggregate(signature, message, [][]byte{publicKey})
		done <- err
	}()
	time.Sleep(100 * time.Millisecond)
	returnedWithoutSlot := len(done) > 0
	for range cap(publicKeyDecodeSlots) {
		<-publicKeyDecodeSlots
	}
	require.False(t, returnedWithoutSlot, "a key was decoded while every slot was taken")
	require.NoError(t, <-done)
	require.True(t, valid)
	require.Zero(t, len(publicKeyDecodeSlots))

	_, err = VerifyAggregate(signature, message, [][]byte{make([]byte, publicKeyLength)})
	require.ErrorIs(t, err, ErrDeserializePublicKey)
	require.Zero(t, len(publicKeyDecodeSlots))
}
