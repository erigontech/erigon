package bls

import (
	blst "github.com/supranational/blst/bindings/go"

	"github.com/erigontech/erigon/common/maphash"
)

type cachedPublicKey struct {
	compressed [publicKeyLength]byte
	affine     blst.P1Affine
}

var (
	pkCache      *maphash.Map[*cachedPublicKey]
	enabledCache bool
)

func init() {
	pkCache = maphash.NewMap[*cachedPublicKey]()
}

func SetEnabledCaching(caching bool) {
	enabledCache = caching
}

func LoadPublicKeyIntoCache(publicKey []byte, validate bool) error {
	if !enabledCache {
		return ErrCacheNotEnabled
	}
	if len(publicKey) != publicKeyLength {
		return ErrDeserializePublicKey
	}
	if getAffineFromCache(publicKey) != nil {
		return nil
	}
	// Subgroup check NOT done when decompressing pubkey.
	publicKeyDecompressed := new(blst.P1Affine).Uncompress(publicKey)
	if publicKeyDecompressed == nil {
		return ErrDeserializePublicKey
	}
	// Subgroup and infinity check
	if validate && !publicKeyDecompressed.KeyValidate() {
		return ErrInfinitePublicKey
	}
	loadAffineIntoCache(publicKey, publicKeyDecompressed)
	return nil
}

func loadAffineIntoCache(key []byte, affine *blst.P1Affine) {
	if !enabledCache {
		return
	}
	pkCache.Set(key, &cachedPublicKey{compressed: [publicKeyLength]byte(key), affine: *affine})
}

func getAffineFromCache(key []byte) *blst.P1Affine {
	if !enabledCache || len(key) != publicKeyLength {
		return nil
	}
	// maphash.Map keys entries by a 64-bit hash only, so a hit must match the full key.
	e, ok := pkCache.Get(key)
	if !ok || e.compressed != [publicKeyLength]byte(key) {
		return nil
	}
	return &e.affine
}
