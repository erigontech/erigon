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
