package pqcrypto

import (
	"fmt"
	"testing"
)

// BenchmarkProveAggregates proves one signature per statement from a single key: key generation takes
// seconds per key, and the prove cost depends on the signature count.
func BenchmarkProveAggregates(b *testing.B) {
	key := newSigner(b, 1)
	for _, count := range []int{1, 32, 128} {
		statements := make([]Statement, count)
		signatures := make([][][]byte, count)
		for i := range statements {
			signatures[i] = signStatement(b, []signer{key}, &statements[i], [32]byte{byte(i), byte(i >> 8)}, AttestationLeafIndex(1))
		}
		b.Run(fmt.Sprintf("signatures=%d", count), func(b *testing.B) {
			for b.Loop() {
				if _, err := ProveAggregates(statements, signatures); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
