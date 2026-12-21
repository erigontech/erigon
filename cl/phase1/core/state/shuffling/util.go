// Copyright 2024 The Erigon Authors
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

package shuffling

import (
	"encoding/binary"
	"fmt"
	"runtime"
	"sync"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/utils/eth2shuffle"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
)

func ComputeShuffledIndex(conf *clparams.BeaconChainConfig, ind, ind_count uint64, seed [32]byte, preInputs [][32]byte, hashFunc crypto.HashFunc) (uint64, error) {
	if ind >= ind_count {
		return 0, fmt.Errorf("index=%d must be less than the index count=%d", ind, ind_count)
	}
	if len(preInputs) == 0 {
		preInputs = ComputeShuffledIndexPreInputs(conf, seed)
	}
	input2 := make([]byte, 32+1+4)
	for i := uint64(0); i < conf.ShuffleRoundCount; i++ {
		// Read hash value.
		hashValue := binary.LittleEndian.Uint64(preInputs[i][:8])

		// Calculate pivot and flip.
		pivot := hashValue % ind_count
		flip := (pivot + ind_count - ind) % ind_count

		// No uint64 max function in go standard library.
		position := max(flip, ind)
		// Construct the second hash input.
		copy(input2, seed[:])
		input2[32] = byte(i)
		binary.LittleEndian.PutUint32(input2[33:], uint32(position>>8))
		hashedInput2 := hashFunc(input2)
		// Read hash value.
		byteVal := hashedInput2[(position%256)/8]
		bitVal := (byteVal >> (position % 8)) % 2
		if bitVal == 1 {
			ind = flip
		}
	}
	return ind, nil
}

func ComputeShuffledIndexPreInputs(conf *clparams.BeaconChainConfig, seed [32]byte) [][32]byte {
	ret := make([][32]byte, conf.ShuffleRoundCount)
	var buf [33]byte
	copy(buf[:32], seed[:])
	for i := range ret {
		buf[32] = byte(i)
		ret[i] = crypto.Sha256(buf[:])
	}
	return ret
}

func GetSeed(mix common.Hash, epoch uint64, domain [4]byte) common.Hash {
	epochByteArray := make([]byte, 8)
	binary.LittleEndian.PutUint64(epochByteArray, epoch)
	input := append(domain[:], epochByteArray...)
	input = append(input, mix[:]...)
	return crypto.Sha256(input)
}

func ComputeShuffledIndicies[T uint32 | uint64](beaconConfig *clparams.BeaconChainConfig, mix common.Hash, out, indicies []T, slot uint64) []T {
	copy(out, indicies)
	epoch := slot / beaconConfig.SlotsPerEpoch
	seed := GetSeed(mix, epoch, beaconConfig.DomainBeaconAttester)
	workers := min(runtime.GOMAXPROCS(0), len(out)/32_768)
	if workers > 1 {
		unshuffleRanges(out, uint8(beaconConfig.ShuffleRoundCount), seed, workers)
		return out
	}
	var hashed common.Hash
	eth2ShuffleHashFunc := func(data []byte) []byte {
		hashed = crypto.Sha256(data)
		return hashed[:]
	}
	eth2shuffle.UnshuffleList(eth2ShuffleHashFunc, out, uint8(beaconConfig.ShuffleRoundCount), seed)
	return out
}

func unshuffleRanges[T uint32 | uint64](out []T, rounds uint8, seed [32]byte, workers int) {
	n := len(out)
	var input [33]byte
	copy(input[:], seed[:])
	var wg sync.WaitGroup
	for r := rounds; r > 0; r-- {
		input[32] = r - 1
		h := crypto.Sha256(input[:])
		pivot := int(binary.LittleEndian.Uint64(h[:8]) % uint64(n))
		for k := range workers {
			wg.Go(func() {
				var buf [37]byte
				copy(buf[:], input[:])
				unshuffleRange(out, 0, pivot+1, k, workers, buf)
				unshuffleRange(out, pivot+1, n, k, workers, buf)
			})
		}
		wg.Wait()
	}
}

func unshuffleRange[T uint32 | uint64](out []T, lo, hi, k, workers int, buf [37]byte) {
	pairs := (hi - lo) / 2
	start := int(uint64(pairs) * uint64(k) / uint64(workers))
	stop := int(uint64(pairs) * uint64(k+1) / uint64(workers))
	i, j := lo+start, hi-1-start
	for i < lo+stop {
		binary.LittleEndian.PutUint32(buf[33:], uint32(j>>8))
		bits := crypto.Sha256(buf[:])
		end := i + min(lo+stop-i, (j&255)+1)
		for ; i < end; i, j = i+1, j-1 {
			v, u := out[i], out[j]
			if bits[(j>>3)&31]&(1<<uint(j&7)) != 0 {
				v, u = u, v
			}
			out[i], out[j] = v, u
		}
	}
}
