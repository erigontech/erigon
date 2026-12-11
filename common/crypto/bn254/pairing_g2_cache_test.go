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

package bn254

import (
	"math/big"
	"sync"
	"testing"

	"github.com/consensys/gnark-crypto/ecc/bn254"
	"github.com/stretchr/testify/require"
)

func TestUnmarshalPairingG2RejectsShortInput(t *testing.T) {
	_, _, err := UnmarshalPairingG2(make([]byte, 127))
	require.Error(t, err)
}

// More points than the cache holds, from several goroutines: every call returns the point and, when cached, its lines.
func TestUnmarshalPairingG2Concurrent(t *testing.T) {
	_, _, _, g2 := bn254.Generators()
	points := make([]bn254.G2Affine, 2*g2CacheSize+50)
	inputs := make([][]byte, len(points))
	for k := range points {
		points[k].ScalarMultiplication(&g2, big.NewInt(int64(k+2)))
		b := points[k].RawBytes()
		inputs[k] = b[:]
	}
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := range 2 * len(points) {
				j := (i*7 + w*101) % len(points)
				got, lines, err := UnmarshalPairingG2(inputs[j])
				if err != nil || got != points[j] || lines != nil && *lines != bn254.PrecomputeLines(points[j]) {
					t.Errorf("point %d: err %v", j, err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// Concurrent hits on one entry share the lines it publishes.
func TestUnmarshalPairingG2SharedLines(t *testing.T) {
	_, _, _, g2 := bn254.Generators()
	for k := range int64(16) {
		var q bn254.G2Affine
		q.ScalarMultiplication(&g2, big.NewInt(60001+k))
		input := q.RawBytes()
		_, _, err := UnmarshalPairingG2(input[:])
		require.NoError(t, err)
		var results [32]*G2Lines
		start := make(chan struct{})
		var wg sync.WaitGroup
		for w := range results {
			wg.Go(func() {
				<-start
				_, results[w], _ = UnmarshalPairingG2(input[:])
			})
		}
		close(start)
		wg.Wait()
		for _, lines := range results {
			require.NotNil(t, lines)
			require.Same(t, results[0], lines, "point %d", k)
		}
	}
}
