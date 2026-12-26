package vm

import (
	"bytes"
	"fmt"
	"math/big"
	"testing"

	evmone "github.com/erigontech/evmone_precompiles"
)

func BenchmarkModExpSizes(b *testing.B) {
	for _, s := range []struct{ mod, exp int }{{128, 32}, {192, 32}, {256, 1024}, {512, 1024}, {1024, 1024}} {
		base := bytes.Repeat([]byte{0xa7}, s.mod)
		exp := bytes.Repeat([]byte{0x9b}, s.exp)
		mod := bytes.Repeat([]byte{0xc5}, s.mod)
		out := make([]byte, s.mod)
		name := fmt.Sprintf("m%d_e%d", s.mod, s.exp)
		b.Run("evmone/"+name, func(b *testing.B) {
			for b.Loop() {
				evmone.ModExp(out, base, exp, mod)
			}
		})
		b.Run("big/"+name, func(b *testing.B) {
			x, e, m := new(big.Int).SetBytes(base), new(big.Int).SetBytes(exp), new(big.Int).SetBytes(mod)
			for b.Loop() {
				new(big.Int).Exp(x, e, m).FillBytes(out)
			}
		})
	}
}
