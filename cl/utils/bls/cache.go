package bls

import (
	"github.com/puzpuzpuz/xsync/v4"
	blst "github.com/supranational/blst/bindings/go"
)

var (
	pkCache      = xsync.NewMap[[publicKeyLength]byte, *blst.P1Affine]()
	enabledCache bool
)

func SetEnabledCaching(caching bool) {
	enabledCache = caching
}

func loadAffineIntoCache(key []byte, affine *blst.P1Affine) {
	if !enabledCache || len(key) != publicKeyLength {
		return
	}
	pkCache.Store([publicKeyLength]byte(key), affine)
}

func getAffineFromCache(key []byte) *blst.P1Affine {
	if !enabledCache || len(key) != publicKeyLength {
		return nil
	}
	v, _ := pkCache.Load([publicKeyLength]byte(key))
	return v
}
