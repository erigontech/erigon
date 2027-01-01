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
	"encoding/binary"
	"fmt"
	"math/rand"
	"sync"
	"testing"

	blst "github.com/supranational/blst/bindings/go"
)

// BenchmarkVerifyAggregateScatteredKeys verifies 30,000 attesters out of 1,000,000 cached keys, with another set on
// each call. The signature does not match, which costs the same as a match.
func BenchmarkVerifyAggregateScatteredKeys(b *testing.B) {
	const validators, attesters, setCount = 1_000_000, 30_000, 64
	SetEnabledCaching(true)
	b.Cleanup(func() {
		SetEnabledCaching(false)
		pkCache.Clear()
	})

	points := make([]*blst.P1Affine, 1024)
	for i := range points {
		var ikm [32]byte
		binary.LittleEndian.PutUint64(ikm[:], uint64(i)+1)
		privateKey, err := NewPrivateKeyFromIKM(ikm[:])
		if err != nil {
			b.Fatal(err)
		}
		points[i] = privateKey.PublicKey()
	}
	// The keys are only cache keys, so they need not decode.
	keys := make([][publicKeyLength]byte, validators)
	for i := range keys {
		binary.LittleEndian.PutUint64(keys[i][:], uint64(i))
		keys[i][publicKeyLength-1] = 0xff
		point := *points[i%len(points)]
		pkCache.Store(keys[i], &point)
	}
	privateKey, err := GenerateKey()
	if err != nil {
		b.Fatal(err)
	}
	message := []byte("message")
	signature := privateKey.Sign(message).Bytes()

	rng := rand.New(rand.NewSource(1))
	sets := make([][][]byte, setCount)
	for s := range sets {
		sets[s] = make([][]byte, attesters)
		for i, v := range rng.Perm(validators)[:attesters] {
			sets[s][i] = keys[v][:]
		}
	}

	for _, concurrent := range []int{1, 8} {
		b.Run(fmt.Sprintf("concurrent=%d", concurrent), func(b *testing.B) {
			next := 0
			for b.Loop() {
				var wg sync.WaitGroup
				for range concurrent {
					set := sets[next%len(sets)]
					next++
					wg.Go(func() {
						if _, err := VerifyAggregate(signature, message, set); err != nil {
							b.Error(err)
						}
					})
				}
				wg.Wait()
			}
		})
	}
}
