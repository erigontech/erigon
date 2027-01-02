package bls_test

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/stretchr/testify/require"
	blst "github.com/supranational/blst/bindings/go"
)

func convertHexToPublicKey(h string) []byte {
	b, err := hex.DecodeString(h)
	if err != nil {
		panic(err)
	}
	pk := make([]byte, 48)
	copy(pk, b)
	return pk
}

func convertHexToSignature(h string) []byte {
	b, err := hex.DecodeString(h)
	if err != nil {
		panic(err)
	}
	pk := make([]byte, 96)
	copy(pk, b)
	return pk
}

func convertHexToPrivateKey(h string) []byte {
	b, err := hex.DecodeString(h)
	if err != nil {
		panic(err)
	}
	pk := make([]byte, 32)
	copy(pk, b)
	return pk
}

func convertHexToMessage(h string) []byte {
	b, err := hex.DecodeString(h)
	if err != nil {
		panic(err)
	}
	return b
}

var aggregateMessage = []byte("aggregate verification message")

var aggregateInputs struct {
	publicKeys     []bls.PublicKey
	publicKeyBytes [][]byte
	signatures     [][]byte
}

// generateAggregateInputs returns the first count keys and their signatures over aggregateMessage.
// The inputs are shared across tests and benchmarks, because signing thousands of keys takes seconds.
func generateAggregateInputs(t testing.TB, count int) ([]bls.PublicKey, [][]byte, [][]byte) {
	t.Helper()
	inputs := &aggregateInputs
	for i := len(inputs.publicKeys); i < count; i++ {
		var ikm [32]byte
		binary.LittleEndian.PutUint64(ikm[:], uint64(i+1))
		privateKey, err := bls.NewPrivateKeyFromIKM(ikm[:])
		require.NoError(t, err)
		publicKey := privateKey.PublicKey()
		inputs.publicKeys = append(inputs.publicKeys, publicKey)
		inputs.publicKeyBytes = append(inputs.publicKeyBytes, bls.CompressPublicKey(publicKey))
		inputs.signatures = append(inputs.signatures, privateKey.Sign(aggregateMessage).Bytes())
	}
	return inputs.publicKeys[:count:count], inputs.publicKeyBytes[:count:count], inputs.signatures[:count:count]
}

func aggregateSignature(t testing.TB, signatures [][]byte) *bls.Signature {
	t.Helper()
	aggregated, err := bls.AggregateSignatures(signatures)
	require.NoError(t, err)
	signature, err := bls.NewSignatureFromBytes(aggregated)
	require.NoError(t, err)
	return signature
}

func negativeSignature(t testing.TB, signature []byte) []byte {
	t.Helper()
	affine := new(blst.P2Affine).Uncompress(signature)
	require.NotNil(t, affine)
	return new(blst.P2).Sub(affine).ToAffine().Compress()
}

func TestAggregateSignature(t *testing.T) {
	valid, err := bls.VerifyAggregate(
		convertHexToSignature("9712c3edd73a209c742b8250759db12549b3eaf43b5ca61376d9f30e2747dbcf842d8b2ac0901d2a093713e20284a7670fcf6954e9ab93de991bb9b313e664785a075fc285806fa5224c82bde146561b446ccfc706a64b8579513cfc4ff1d930"),
		convertHexToMessage("abababababababababababababababababababababababababababababababab"),
		[][]byte{
			convertHexToPublicKey("a491d1b0ecd9bb917989f0e74f0dea0422eac4a873e5e2644f368dffb9a6e20fd6e10c1b77654d067c0618f6e5a7f79a"),
			convertHexToPublicKey("b301803f8b5ac4a1133581fc676dfedc60d891dd5fa99028805e5ea5b08d3491af75d0707adab3b70c6a6a580217bf81"),
			convertHexToPublicKey("b53d21a4cfd562c469cc81514d4ce5a6b577d8403d32a394dc265dd190b47fa9f829fdd7963afdf972e5e77854051f6f"),
		},
	)
	require.NoError(t, err)
	require.True(t, valid)
}

func TestSignatureVerifyAggregate(t *testing.T) {
	const (
		smallCount     = 16
		beforeChunk    = 511
		fullChunk      = 512
		afterChunk     = 513
		twoChunks      = 1024
		afterTwoChunks = 1025
		largeAggregate = 4096
	)
	message := aggregateMessage
	wrongMessage := []byte("wrong aggregate verification message")
	publicKeys, _, signatures := generateAggregateInputs(t, largeAggregate)
	singleSignature := aggregateSignature(t, signatures[:1])
	smallSignature := aggregateSignature(t, signatures[:smallCount])
	beforeChunkSignature := aggregateSignature(t, signatures[:beforeChunk])
	fullChunkSignature := aggregateSignature(t, signatures[:fullChunk])
	afterChunkSignature := aggregateSignature(t, signatures[:afterChunk])
	twoChunksSignature := aggregateSignature(t, signatures[:twoChunks])
	afterTwoChunksSignature := aggregateSignature(t, signatures[:afterTwoChunks])
	largeSignature := aggregateSignature(t, signatures[:largeAggregate])
	publicKeysWithNil := append([]bls.PublicKey(nil), publicKeys[:afterTwoChunks]...)
	publicKeysWithNil[afterTwoChunks/2] = nil

	tests := []struct {
		name       string
		signature  *bls.Signature
		message    []byte
		publicKeys []bls.PublicKey
		want       bool
	}{
		{name: "single key", signature: singleSignature, message: message, publicKeys: publicKeys[:1], want: true},
		{name: "small aggregate", signature: smallSignature, message: message, publicKeys: publicKeys[:smallCount], want: true},
		{name: "before chunk boundary", signature: beforeChunkSignature, message: message, publicKeys: publicKeys[:beforeChunk], want: true},
		{name: "at chunk boundary", signature: fullChunkSignature, message: message, publicKeys: publicKeys[:fullChunk], want: true},
		{name: "after chunk boundary", signature: afterChunkSignature, message: message, publicKeys: publicKeys[:afterChunk], want: true},
		{name: "two chunks", signature: twoChunksSignature, message: message, publicKeys: publicKeys[:twoChunks], want: true},
		{name: "after two chunks", signature: afterTwoChunksSignature, message: message, publicKeys: publicKeys[:afterTwoChunks], want: true},
		{name: "large aggregate", signature: largeSignature, message: message, publicKeys: publicKeys[:largeAggregate], want: true},
		{name: "wrong message", signature: afterTwoChunksSignature, message: wrongMessage, publicKeys: publicKeys[:afterTwoChunks]},
		{name: "missing key", signature: afterTwoChunksSignature, message: message, publicKeys: publicKeys[:afterTwoChunks-1]},
		{name: "extra key", signature: afterTwoChunksSignature, message: message, publicKeys: publicKeys[:afterTwoChunks+1]},
		{name: "nil key", signature: afterTwoChunksSignature, message: message, publicKeys: publicKeysWithNil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, test.signature.VerifyAggregate(test.message, test.publicKeys))
		})
	}
}

func TestSignatureVerifyAggregateWorkerBufferReuse(t *testing.T) {
	previousMaxProcs := runtime.GOMAXPROCS(2)
	t.Cleanup(func() { runtime.GOMAXPROCS(previousMaxProcs) })

	message := aggregateMessage
	wrongMessage := []byte("wrong aggregate verification message")
	publicKeys, _, signatures := generateAggregateInputs(t, 2049)
	for _, count := range []int{1025, 2049} {
		t.Run(fmt.Sprintf("keys=%d", count), func(t *testing.T) {
			signature := aggregateSignature(t, signatures[:count])
			require.True(t, signature.VerifyAggregate(message, publicKeys[:count]))
			require.False(t, signature.VerifyAggregate(wrongMessage, publicKeys[:count]))
			require.False(t, signature.VerifyAggregate(message, publicKeys[:count-1]))
		})
	}
}

func TestSignatureVerifyAggregateBatchInputs(t *testing.T) {
	message := aggregateMessage
	publicKeys, _, signatures := generateAggregateInputs(t, 513)
	negativePublicKey := bls.PublicKey(new(blst.P1).Sub((*blst.P1Affine)(publicKeys[0])).ToAffine())
	negatedSignature := negativeSignature(t, signatures[0])

	duplicateKeys := append([]bls.PublicKey{publicKeys[0], publicKeys[0]}, publicKeys[1:17]...)
	duplicateSignatures := append([][]byte{signatures[0], signatures[0]}, signatures[1:17]...)
	adjacentCancellingKeys := append([]bls.PublicKey{publicKeys[0], negativePublicKey}, publicKeys[1:17]...)
	adjacentCancellingSignatures := append([][]byte{signatures[0], negatedSignature}, signatures[1:17]...)
	infinityInputKeys := append([]bls.PublicKey{publicKeys[0], negativePublicKey}, publicKeys[1:31]...)
	infinityInputSignatures := append([][]byte{signatures[0], negatedSignature}, signatures[1:31]...)
	boundaryCancellingKeys := append([]bls.PublicKey(nil), publicKeys[1:512]...)
	boundaryCancellingKeys = append(boundaryCancellingKeys, publicKeys[0], negativePublicKey)
	boundaryCancellingSignatures := append([][]byte(nil), signatures[1:512]...)
	boundaryCancellingSignatures = append(boundaryCancellingSignatures, signatures[0], negatedSignature)

	tests := []struct {
		name       string
		publicKeys []bls.PublicKey
		signatures [][]byte
	}{
		{name: "adjacent duplicate", publicKeys: duplicateKeys, signatures: duplicateSignatures},
		{name: "adjacent cancelling pair", publicKeys: adjacentCancellingKeys, signatures: adjacentCancellingSignatures},
		{name: "cancelled pair feeds the next batch round", publicKeys: infinityInputKeys, signatures: infinityInputSignatures},
		{name: "cancelling pair across chunk boundary", publicKeys: boundaryCancellingKeys, signatures: boundaryCancellingSignatures},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			signature := aggregateSignature(t, test.signatures)
			require.True(t, signature.VerifyAggregate(message, test.publicKeys))
		})
	}
}

func TestSignatureVerifyAggregatePreservesKeyMultiplicityAndOrder(t *testing.T) {
	message := aggregateMessage
	publicKeys, _, signatures := generateAggregateInputs(t, 2)
	aggregated := aggregateSignature(t, [][]byte{signatures[0], signatures[0], signatures[1]})

	repeatedKeys := []bls.PublicKey{publicKeys[0], publicKeys[0], publicKeys[1]}
	reorderedKeys := []bls.PublicKey{publicKeys[1], publicKeys[0], publicKeys[0]}
	require.True(t, aggregated.VerifyAggregate(message, repeatedKeys))
	require.True(t, aggregated.VerifyAggregate(message, reorderedKeys))
}

func TestVerifyAggregateRejectsCancellingPublicKeys(t *testing.T) {
	message := aggregateMessage
	publicKeys, publicKeyBytes, _ := generateAggregateInputs(t, 1)
	negativePublicKey := new(blst.P1).Sub((*blst.P1Affine)(publicKeys[0])).ToAffine().Compress()

	valid, err := bls.VerifyAggregate(
		bls.InfiniteSignature[:],
		message,
		[][]byte{publicKeyBytes[0], negativePublicKey},
	)
	require.NoError(t, err)
	require.False(t, valid)
}

func TestVerifyAggregateEmptyPublicKeys(t *testing.T) {
	message := aggregateMessage
	_, publicKeyBytes, signatures := generateAggregateInputs(t, 1)

	valid, err := bls.VerifyAggregate(signatures[0], message, nil)
	require.NoError(t, err)
	require.False(t, valid)

	valid, err = bls.VerifyAggregate(bls.InfiniteSignature[:], message, nil)
	require.NoError(t, err)
	require.True(t, valid)

	valid, err = bls.VerifyAggregate(signatures[0], message, publicKeyBytes[:0])
	require.NoError(t, err)
	require.False(t, valid)
}

func TestVerifyAggregateReportsFirstBadKey(t *testing.T) {
	bls.SetEnabledCaching(true)
	t.Cleanup(func() { bls.SetEnabledCaching(false) })

	_, publicKeyBytes, signatures := generateAggregateInputs(t, 1)
	notDecodable := bytes.Repeat([]byte{0xff}, 48)
	infinity := append([]byte{0xc0}, make([]byte, 47)...)
	badKeys := []struct {
		name string
		key  []byte
		want string
	}{
		{name: "wrong length", key: publicKeyBytes[0][:47], want: "bls(public): invalid key length. should be 48"},
		{name: "not decodable", key: notDecodable, want: bls.ErrDeserializePublicKey.Error()},
		{name: "infinity", key: infinity, want: bls.ErrInfinitePublicKey.Error()},
	}
	for first, test := range badKeys {
		t.Run(test.name, func(t *testing.T) {
			// Random keys are not in the cache yet, so many goroutines decode them.
			keys := make([][]byte, 512)
			for i := range keys {
				privateKey, err := bls.GenerateKey()
				require.NoError(t, err)
				keys[i] = bls.CompressPublicKey(privateKey.PublicKey())
			}
			// Next to each other, so that they are decoded at the same time.
			for i := range badKeys {
				keys[100+i] = badKeys[(first+i)%len(badKeys)].key
			}
			valid, err := bls.VerifyAggregate(signatures[0], aggregateMessage, keys)
			require.EqualError(t, err, test.want)
			require.False(t, valid)
		})
	}
}

func TestVerifyAggregateConcurrentUncachedKeys(t *testing.T) {
	const keyCount, window, calls = 256, 128, 16
	bls.SetEnabledCaching(true)
	t.Cleanup(func() { bls.SetEnabledCaching(false) })

	// Random keys, so that no earlier test or run has cached them.
	publicKeyBytes := make([][]byte, keyCount)
	signatures := make([][]byte, keyCount)
	for i := range keyCount {
		privateKey, err := bls.GenerateKey()
		require.NoError(t, err)
		publicKeyBytes[i] = bls.CompressPublicKey(privateKey.PublicKey())
		signatures[i] = privateKey.Sign(aggregateMessage).Bytes()
	}
	var aggregates [calls][]byte
	for i := range calls {
		start := i * (keyCount - window) / (calls - 1)
		aggregated, err := bls.AggregateSignatures(signatures[start : start+window])
		require.NoError(t, err)
		aggregates[i] = aggregated
	}

	// Cache some keys of every window, so that the calls mix cached and uncached keys.
	for i := 0; i < keyCount; i += 8 {
		_, err := bls.NewPublicKeyFromBytes(publicKeyBytes[i])
		require.NoError(t, err)
	}

	var valid [calls]bool
	var errs [calls]error
	var workers sync.WaitGroup
	for i := range calls {
		workers.Go(func() {
			start := i * (keyCount - window) / (calls - 1)
			message := aggregateMessage
			if i%2 == 1 {
				message = []byte("wrong aggregate verification message")
			}
			valid[i], errs[i] = bls.VerifyAggregate(aggregates[i], message, publicKeyBytes[start:start+window])
		})
	}
	workers.Wait()
	for i := range calls {
		require.NoError(t, errs[i])
		require.Equal(t, i%2 == 0, valid[i], "call %d", i)
	}
}

func TestSigningAndVerifying(t *testing.T) {
	// Create privatekey
	privateKey, err := bls.NewPrivateKeyFromBytes(convertHexToPrivateKey("328388aff0d4a5b7dc9205abd374e7e98f3cd9f3418edb4eafda5fb16473d216"))
	require.NoError(t, err)
	msg := convertHexToMessage("5656565656565656565656565656565656565656565656565656565656565656")
	signature := privateKey.Sign(msg)
	require.True(t, signature.Verify(msg, privateKey.PublicKey()))
	require.NoError(t, err)
}

func TestAggregateVerifyInfinity(t *testing.T) {
	valid, err := bls.VerifyMultipleSignatures(
		[][]byte{
			convertHexToSignature("9104e74b9dfd3ad502f25d6a5ef57db0ed7d9a0e00f3500586d8ce44231212542fcfaf87840539b398bf07626705cf1105d246ca1062c6c2e1a53029a0f790ed5e3cb1f52f8234dc5144c45fc847c0cd37a92d68e7c5ba7c648a8a339f171244"),
			convertHexToSignature("9712c3edd73a209c742b8250759db12549b3eaf43b5ca61376d9f30e2747dbcf842d8b2ac0901d2a093713e20284a7670fcf6954e9ab93de991bb9b313e664785a075fc285806fa5224c82bde146561b446ccfc706a64b8579513cfc4ff1d930"),
			convertHexToSignature("9104e74b9dfd3ad502f25d6a5ef57db0ed7d9a0e00f3500586d8ce44231212542fcfaf87840539b398bf07626705cf1105d246ca1062c6c2e1a53029a0f790ed5e3cb1f52f8234dc5144c45fc847c0cd37a92d68e7c5ba7c648a8a339f171244"),
		}, [][]byte{
			convertHexToMessage("0000000000000000000000000000000000000000000000000000000000000000"),
			convertHexToMessage("5656565656565656565656565656565656565656565656565656565656565656"),
			convertHexToMessage("abababababababababababababababababababababababababababababababab"),
		},
		[][]byte{
			convertHexToPublicKey("a491d1b0ecd9bb917989f0e74f0dea0422eac4a873e5e2644f368dffb9a6e20fd6e10c1b77654d067c0618f6e5a7f79a"),
			convertHexToPublicKey("b301803f8b5ac4a1133581fc676dfedc60d891dd5fa99028805e5ea5b08d3491af75d0707adab3b70c6a6a580217bf81"),
			convertHexToPublicKey("b53d21a4cfd562c469cc81514d4ce5a6b577d8403d32a394dc265dd190b47fa9f829fdd7963afdf972e5e77854051f6f"),
		},
	)
	require.NoError(t, err)
	require.False(t, valid)
}

func TestRandomPrivateKey(t *testing.T) {
	// Create privatekey
	privateKey, err := bls.GenerateKey()
	require.NoError(t, err)
	msg := convertHexToMessage("5656565656565656565656565656565656565656565656565656565656565656")
	signature := privateKey.Sign(msg)
	require.True(t, signature.Verify(msg, privateKey.PublicKey()))
	require.NoError(t, err)
}

func TestVerify(t *testing.T) {
	// Create privatekey
	valid, err := bls.Verify(convertHexToSignature("af1390c3c47acdb37131a51216da683c509fce0e954328a59f93aebda7e4ff974ba208d9a4a2a2389f892a9d418d618418dd7f7a6bc7aa0da999a9d3a5b815bc085e14fd001f6a1948768a3f4afefc8b8240dda329f984cb345c6363272ba4fe"),
		convertHexToMessage("5656565656565656565656565656565656565656565656565656565656565656"),
		convertHexToPublicKey("b301803f8b5ac4a1133581fc676dfedc60d891dd5fa99028805e5ea5b08d3491af75d0707adab3b70c6a6a580217bf81"))
	require.NoError(t, err)
	require.True(t, valid)
}

func TestAggregateSignatures(t *testing.T) {
	msg := convertHexToMessage("5656565656565656565656565656565656565656565656565656565656565656")

	privateKey1, err := bls.GenerateKey()
	require.NoError(t, err)
	privateKey2, err := bls.GenerateKey()
	require.NoError(t, err)

	signature1 := privateKey1.Sign(msg)
	signature2 := privateKey2.Sign(msg)

	publicKey1 := privateKey1.PublicKey()
	publicKey2 := privateKey2.PublicKey()

	aggregatedPublicKey, err := bls.AggregatePublickKeys([][]byte{bls.CompressPublicKey(publicKey1), bls.CompressPublicKey(publicKey2)})
	require.NoError(t, err)

	aggregatedSignature, err := bls.AggregateSignatures([][]byte{signature1.Bytes(), signature2.Bytes()})
	require.NoError(t, err)

	valid, err := bls.Verify(aggregatedSignature, msg, aggregatedPublicKey)
	require.NoError(t, err)
	require.True(t, valid)
}

func TestSignatureAggregatorMatchesAggregateSignatures(t *testing.T) {
	var sigs [][]byte
	var aggregator bls.SignatureAggregator
	for i := range 5 {
		key, err := bls.GenerateKey()
		require.NoError(t, err)
		sig := key.Sign([]byte{byte(i)}).Bytes()
		sigs = append(sigs, sig)
		require.NoError(t, aggregator.AddValidated(sig))
	}
	expected, err := bls.AggregateSignatures(sigs)
	require.NoError(t, err)

	got := aggregator.Compressed()
	require.Equal(t, expected, got[:])
}

func TestSignatureAggregatorRejectsMalformedSignature(t *testing.T) {
	var aggregator bls.SignatureAggregator
	require.ErrorIs(t, aggregator.AddValidated(make([]byte, 96)), bls.ErrDeserializeSignature)
	require.Error(t, aggregator.AddValidated(make([]byte, 95)))
}

// sharedMessageBatch returns n signatures where signer i signs messages[i%len(messages)], as gossip batches mostly do.
func sharedMessageBatch(t *testing.T, n int, messages ...[]byte) (sigs, msgs, pks [][]byte) {
	t.Helper()
	_, publicKeys, _ := generateAggregateInputs(t, n)
	for i := range n {
		var ikm [32]byte
		binary.LittleEndian.PutUint64(ikm[:], uint64(i+1))
		privateKey, err := bls.NewPrivateKeyFromIKM(ikm[:])
		require.NoError(t, err)
		msg := messages[i%len(messages)]
		sigs = append(sigs, privateKey.Sign(msg).Bytes())
		msgs = append(msgs, msg)
		pks = append(pks, publicKeys[i])
	}
	return sigs, msgs, pks
}

// order13PointHex is a point of order 13 on the G2 curve, so it is not in G2. The random 64-bit weight of a batch
// verification cancels it whenever 13 divides the weight, so without a group check a valid signature plus this point
// is accepted about once in 13 verifications.
const order13PointHex = "816921c9b317c92cea639a5169a77dd05a86c582075c929f84d5a4364b10fa5e85d9c32cb918bb410a3f7b1779fe4d1b18cde05d1a0c83bf062e4c9b9c820bb89ee64874860ff8eedd7c1323ca86c1f449ba4845097301eaea81f0d992a06be6"

func addOrder13Point(t *testing.T, signature []byte) []byte {
	t.Helper()
	raw, err := hex.DecodeString(order13PointHex)
	require.NoError(t, err)
	var point, sum blst.P2
	point.FromAffine(new(blst.P2Affine).Uncompress(raw))
	require.NotEqual(t, bls.InfiniteSignature[:], point.Compress())
	require.Equal(t, bls.InfiniteSignature[:], point.Mult([]byte{13}).Compress())
	sum.FromAffine(new(blst.P2Affine).Uncompress(signature))
	return sum.AddAssign(&point).Compress()
}

func TestVerifyMultipleSignaturesSharedMessages(t *testing.T) {
	first, second := []byte("first message"), []byte("second message")
	sigs, msgs, pks := sharedMessageBatch(t, 8, first, second)

	valid, err := bls.VerifyMultipleSignatures(sigs, msgs, pks)
	require.NoError(t, err)
	require.True(t, valid)
}

// Signers of the same message can swap their signatures without changing the plain sum, so only the random
// weights catch it.
func TestVerifyMultipleSignaturesRejectsSwappedSignaturesOfOneMessage(t *testing.T) {
	sigs, msgs, pks := sharedMessageBatch(t, 4, []byte("shared message"))
	sigs[0], sigs[1] = sigs[1], sigs[0]

	valid, err := bls.VerifyMultipleSignatures(sigs, msgs, pks)
	require.NoError(t, err)
	require.False(t, valid)
}

func TestVerifyMultipleSignaturesRejectsOneBadSignatureInAGroup(t *testing.T) {
	sigs, msgs, pks := sharedMessageBatch(t, 6, []byte("first message"), []byte("second message"))
	sigs[3] = negativeSignature(t, sigs[3])

	valid, err := bls.VerifyMultipleSignatures(sigs, msgs, pks)
	require.NoError(t, err)
	require.False(t, valid)
}

func TestVerifyMultipleSignaturesRejectsSignatureOutsideG2(t *testing.T) {
	sigs, msgs, pks := sharedMessageBatch(t, 2, []byte("shared message"))
	sigs[0] = addOrder13Point(t, sigs[0])
	for name, n := range map[string]int{"alone": 1, "with a valid signature of the same message": 2} {
		t.Run(name, func(t *testing.T) {
			for range 200 {
				valid, err := bls.VerifyMultipleSignatures(sigs[:n], msgs[:n], pks[:n])
				require.NoError(t, err)
				require.False(t, valid)
			}
		})
	}
}

func TestVerifyMultipleSignaturesRejectsInfiniteSignatureInAGroup(t *testing.T) {
	sigs, msgs, pks := sharedMessageBatch(t, 4, []byte("shared message"))
	sigs[1] = bls.InfiniteSignature[:]

	valid, err := bls.VerifyMultipleSignatures(sigs, msgs, pks)
	require.NoError(t, err)
	require.False(t, valid)
}

func TestVerifyMultipleSignaturesRejectsDifferingLengths(t *testing.T) {
	sigs, msgs, pks := sharedMessageBatch(t, 4, []byte("shared message"))

	valid, err := bls.VerifyMultipleSignatures(sigs, msgs[:3], pks)
	require.Error(t, err)
	require.False(t, valid)
}

func TestVerifyMultipleSignaturesDecompressedReturnsTheVerifiedSignatures(t *testing.T) {
	distinct := make([][]byte, 8)
	for i := range distinct {
		distinct[i] = []byte{byte(i)}
	}
	for name, messages := range map[string][][]byte{"grouped": {[]byte("a"), []byte("b")}, "distinct": distinct} {
		t.Run(name, func(t *testing.T) {
			sigs, msgs, pks := sharedMessageBatch(t, 8, messages...)
			valid, decompressed, err := bls.VerifyMultipleSignaturesDecompressed(sigs, msgs, pks, nil)
			require.NoError(t, err)
			require.True(t, valid)
			require.Len(t, decompressed, len(sigs))
			for i := range sigs {
				require.Equal(t, sigs[i], decompressed[i].Bytes())
			}

			sigs[0], sigs[1] = sigs[1], sigs[0]
			valid, decompressed, err = bls.VerifyMultipleSignaturesDecompressed(sigs, msgs, pks, nil)
			require.NoError(t, err)
			require.False(t, valid)
			require.Nil(t, decompressed)
		})
	}
}

func TestAggregateSignaturesRejectsInfiniteAggregate(t *testing.T) {
	privateKey, err := bls.GenerateKey()
	require.NoError(t, err)
	signature := privateKey.Sign([]byte("cancelling signatures"))

	_, err = bls.AggregateSignatures([][]byte{signature.Bytes(), negativeSignature(t, signature.Bytes())})
	require.ErrorIs(t, err, bls.ErrInfiniteAggregate)
}

func TestAggregateValidatedPublicKeysMatchesAggregatePublickKeys(t *testing.T) {
	publicKeys, publicKeyBytes, _ := generateAggregateInputs(t, 1025)
	cases := map[string]struct {
		keys  []bls.PublicKey
		bytes [][]byte
	}{
		"1":        {publicKeys[:1], publicKeyBytes[:1]},
		"2":        {publicKeys[:2], publicKeyBytes[:2]},
		"128":      {publicKeys[:128], publicKeyBytes[:128]},
		"513":      {publicKeys[:513], publicKeyBytes[:513]},
		"1025":     {publicKeys[:1025], publicKeyBytes[:1025]},
		"repeated": {[]bls.PublicKey{publicKeys[0], publicKeys[0], publicKeys[1]}, [][]byte{publicKeyBytes[0], publicKeyBytes[0], publicKeyBytes[1]}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			want, err := bls.AggregatePublickKeys(c.bytes)
			require.NoError(t, err)
			got, err := bls.AggregateValidatedPublicKeys(c.keys)
			require.NoError(t, err)
			require.Equal(t, want, bls.CompressPublicKey(got))
		})
	}
}

func TestAggregateValidatedPublicKeysRejectsInvalidInput(t *testing.T) {
	publicKeys, _, _ := generateAggregateInputs(t, 1)
	negative := bls.PublicKey(new(blst.P1).Sub((*blst.P1Affine)(publicKeys[0])).ToAffine())

	_, err := bls.AggregateValidatedPublicKeys(nil)
	require.Error(t, err)
	_, err = bls.AggregateValidatedPublicKeys([]bls.PublicKey{publicKeys[0], nil})
	require.Error(t, err)
	_, err = bls.AggregateValidatedPublicKeys([]bls.PublicKey{publicKeys[0], negative})
	require.ErrorIs(t, err, bls.ErrInfinitePublicKey)
}

func TestVerifyMultipleSignaturesDecompressedUsesValidatedKeys(t *testing.T) {
	const signers = 8
	privateKeys := make([]*bls.PrivateKey, signers)
	affines := make([]*blst.P1Affine, signers)
	for i := range privateKeys {
		var ikm [32]byte
		binary.LittleEndian.PutUint64(ikm[:], uint64(1000+i))
		key, err := bls.NewPrivateKeyFromIKM(ikm[:])
		require.NoError(t, err)
		privateKeys[i] = key
		affines[i] = (*blst.P1Affine)(key.PublicKey())
	}
	agg := new(blst.P1Aggregate)
	require.True(t, agg.Aggregate(affines, false))
	aggregateKey := bls.PublicKey(agg.ToAffine())
	aggregateMsg := []byte("aggregate entry message")
	signaturesOf := func(n int) []byte {
		sigs := make([][]byte, n)
		for i := range sigs {
			sigs[i] = privateKeys[i].Sign(aggregateMsg).Bytes()
		}
		aggregated, err := bls.AggregateSignatures(sigs)
		require.NoError(t, err)
		return aggregated
	}

	for name, singleMessages := range map[string][][]byte{
		"grouped":  {aggregateMsg, aggregateMsg, aggregateMsg, aggregateMsg},
		"distinct": {[]byte("a"), []byte("b"), []byte("c"), []byte("d")},
	} {
		t.Run(name, func(t *testing.T) {
			var sigs, msgs, pks [][]byte
			var validated []bls.PublicKey
			for i, msg := range singleMessages {
				sigs = append(sigs, privateKeys[i].Sign(msg).Bytes())
				msgs = append(msgs, msg)
				pks = append(pks, bls.CompressPublicKey(privateKeys[i].PublicKey()))
				validated = append(validated, nil)
			}
			msgs = append(msgs, aggregateMsg)
			pks = append(pks, []byte{1})
			validated = append(validated, aggregateKey)

			valid, _, err := bls.VerifyMultipleSignaturesDecompressed(append(slices.Clone(sigs), signaturesOf(signers)), msgs, pks, validated)
			require.NoError(t, err)
			require.True(t, valid)

			valid, _, err = bls.VerifyMultipleSignaturesDecompressed(append(slices.Clone(sigs), signaturesOf(signers-1)), msgs, pks, validated)
			require.NoError(t, err)
			require.False(t, valid)

			for i := range pks {
				pks[i] = bls.CompressPublicKey(privateKeys[0].PublicKey())
			}
			_, _, err = bls.VerifyMultipleSignaturesDecompressed(append(slices.Clone(sigs), signaturesOf(signers)), msgs, pks, validated[1:])
			require.Error(t, err)
		})
	}

	_, _, err := bls.VerifyMultipleSignaturesDecompressed(nil, nil, nil, []bls.PublicKey{aggregateKey})
	require.Error(t, err)
}

func TestVerifyAggregateManyCachedKeys(t *testing.T) {
	bls.SetEnabledCaching(true)
	t.Cleanup(func() { bls.SetEnabledCaching(false) })

	const count = 5000
	_, distinctKeys, distinctSignatures := generateAggregateInputs(t, 5)
	keys := make([][]byte, count)
	signatures := make([][]byte, count)
	for i := range count {
		keys[i], signatures[i] = distinctKeys[i%4], distinctSignatures[i%4]
	}
	signature := aggregateSignature(t, signatures).Bytes()

	valid, err := bls.VerifyAggregate(signature, aggregateMessage, keys)
	require.NoError(t, err)
	require.True(t, valid)

	// Now every key comes from the cache.
	valid, err = bls.VerifyAggregate(signature, aggregateMessage, keys)
	require.NoError(t, err)
	require.True(t, valid)

	keys[count/2+1] = distinctKeys[4]
	valid, err = bls.VerifyAggregate(signature, aggregateMessage, keys)
	require.NoError(t, err)
	require.False(t, valid)

	keys[count/2+1] = bytes.Repeat([]byte{0xff}, 48)
	valid, err = bls.VerifyAggregate(signature, aggregateMessage, keys)
	require.EqualError(t, err, bls.ErrDeserializePublicKey.Error())
	require.False(t, valid)
}
