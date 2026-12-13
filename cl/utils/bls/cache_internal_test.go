package bls

import (
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	keyA   = "a491d1b0ecd9bb917989f0e74f0dea0422eac4a873e5e2644f368dffb9a6e20fd6e10c1b77654d067c0618f6e5a7f79a"
	keyB   = "b301803f8b5ac4a1133581fc676dfedc60d891dd5fa99028805e5ea5b08d3491af75d0707adab3b70c6a6a580217bf81"
	keyC   = "b53d21a4cfd562c469cc81514d4ce5a6b577d8403d32a394dc265dd190b47fa9f829fdd7963afdf972e5e77854051f6f"
	sigABC = "9712c3edd73a209c742b8250759db12549b3eaf43b5ca61376d9f30e2747dbcf842d8b2ac0901d2a093713e20284a7670fcf6954e9ab93de991bb9b313e664785a075fc285806fa5224c82bde146561b446ccfc706a64b8579513cfc4ff1d930"
	msgAB  = "abababababababababababababababababababababababababababababababab"
)

func mustHex(tb testing.TB, s string) []byte {
	tb.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(tb, err)
	return b
}

// forceCacheCollision leaves victim's 64-bit cache slot holding owner's entry, the state a hash collision produces.
func forceCacheCollision(t *testing.T, owner, victim []byte) {
	prev := enabledCache
	SetEnabledCaching(true)
	t.Cleanup(func() { pkCache.Delete(owner); pkCache.Delete(victim); SetEnabledCaching(prev) })
	pkCache.Delete(owner)
	pkCache.Delete(victim)
	require.NoError(t, LoadPublicKeyIntoCache(owner, true))
	entry, ok := pkCache.Get(owner)
	require.True(t, ok)
	pkCache.Set(victim, entry)
}

func ownerVictimPairs(t *testing.T) map[string][2][]byte {
	a, b := mustHex(t, keyA), mustHex(t, keyB)
	return map[string][2][]byte{"AOverB": {a, b}, "BOverA": {b, a}}
}

func TestPublicKeyCacheResolvesEachKeyToItsOwnPointAfterACollision(t *testing.T) {
	for name, pair := range ownerVictimPairs(t) {
		t.Run(name, func(t *testing.T) {
			owner, victim := pair[0], pair[1]
			forceCacheCollision(t, owner, victim)
			pk, err := NewPublicKeyFromBytes(victim)
			require.NoError(t, err)
			require.Equal(t, victim, CompressPublicKey(pk))
		})
	}
}

func TestVerifyAggregateAcceptsAValidSignatureAfterACacheCollision(t *testing.T) {
	a, b, c := mustHex(t, keyA), mustHex(t, keyB), mustHex(t, keyC)
	forceCacheCollision(t, a, b)
	valid, err := VerifyAggregate(mustHex(t, sigABC), mustHex(t, msgAB), [][]byte{a, b, c})
	require.NoError(t, err)
	require.True(t, valid)
}

func TestLoadPublicKeyIntoCacheReplacesACollidingEntry(t *testing.T) {
	for name, pair := range ownerVictimPairs(t) {
		t.Run(name, func(t *testing.T) {
			owner, victim := pair[0], pair[1]
			forceCacheCollision(t, owner, victim)
			require.NoError(t, LoadPublicKeyIntoCache(victim, true))
			p := getAffineFromCache(victim)
			require.NotNil(t, p)
			require.Equal(t, victim, p.Compress())
		})
	}
}

func TestPublicKeyCacheMissesWhenAnyOneByteDiffers(t *testing.T) {
	a := mustHex(t, keyA)
	for i := range publicKeyLength {
		t.Run(fmt.Sprintf("byte%02d", i), func(t *testing.T) {
			victim := append([]byte(nil), a...)
			victim[i] ^= 1
			forceCacheCollision(t, a, victim)
			require.Nil(t, getAffineFromCache(victim))
		})
	}
}
