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

package solid

import (
	"encoding/json"
	"fmt"
	"math/bits"
	"runtime"
	"slices"
	"strconv"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
)

// ParticipationBitList is like a dynamic binary string. It's like a flipbook of 1s and 0s!
// And just like a flipbook, we can add (Append), remove (Pop), or look at any bit (Get) we want.
type ParticipationBitList struct {
	// the underlying bytes that store the data
	u []byte
	// cap, or max size of the bitlist
	c int
	// current length of the bitlist
	l int

	hashBuf
}

// NewBitList creates a brand new BitList, just like when Zordon created the Power Rangers!
// We make sure to set its length and capacity first.
func NewParticipationBitList(l int, c int) *ParticipationBitList {
	return &ParticipationBitList{
		u: make([]byte, l+32),
		l: l,
		c: c,
	}
}

// BitlistFromBytes is like getting a new Power Ranger from a civilian - we already have the bits!
func ParticipationBitListFromBytes(xs []byte, c int) *ParticipationBitList {
	return &ParticipationBitList{
		u: xs,
		l: len(xs),
		c: c,
	}
}

func (u *ParticipationBitList) Bytes() []byte {
	return u.u[:u.l]
}

// Clear wipes the BitList clean, just like the memory wipe spell from a particularly forgetful wizard.
func (u *ParticipationBitList) Clear() {
	u.u = u.u[:0]
	u.l = 0
}

// Static returns false, because BitLists, like Power Rangers, are dynamic!
func (*ParticipationBitList) Static() bool {
	return false
}

// CopyTo is like a Power Rangers team up episode - we get the bits from another list!
func (u *ParticipationBitList) CopyTo(target IterableSSZ[byte]) {
	if participation, ok := target.(*ParticipationBitList); ok {
		participation.u = append(participation.u[:0], u.u[:u.l]...)
		participation.l = u.l
		return
	}
	target.Clear()
	for i := 0; i < u.l; i++ {
		target.Append(u.u[i])
	}
}

func (u *ParticipationBitList) Copy() *ParticipationBitList {
	return &ParticipationBitList{u: slices.Clone(u.u), l: u.l, c: u.c}
}

// Range allows us to do something to each bit in the list, just like a Power Rangers roll call.
func (u *ParticipationBitList) Range(fn func(index int, value byte, length int) bool) {
	for i, v := range u.u {
		fn(i, v, len(u.u))
	}
}

// Pop removes the first bit from the list, like when the Red Ranger takes the first hit.
func (u *ParticipationBitList) Pop() (x byte) {
	x, u.u = u.u[0], u.u[1:]
	u.l--
	return x
}

// Append is like adding a new Power Ranger to the team - the bitlist gets bigger!
func (u *ParticipationBitList) Append(v byte) {
	if len(u.u) <= u.l {
		u.u = append(u.u, 0)
	}
	u.u[u.l] = v
	u.l++
}

// Get lets us peek at a bit in the list, like when the team uses their sensors to spot the monster.
func (u *ParticipationBitList) Get(index int) byte {
	return u.u[index]
}

// Set is like the Red Ranger giving an order - we set a bit to a certain value.
func (u *ParticipationBitList) Set(index int, v byte) {
	u.u[index] = v
}

// Length gives us the length of the bitlist, just like a roll call tells us how many Rangers there are.
func (u *ParticipationBitList) Length() int {
	return u.l
}

// Cap gives capacity of the bitlist
func (u *ParticipationBitList) Cap() int {
	return u.c
}

func (u *ParticipationBitList) checkLimit(length int) error {
	if length > u.c {
		return fmt.Errorf("participation list length exceeds limit: %d > %d", length, u.c)
	}
	return nil
}

func (u *ParticipationBitList) HashSSZ() ([32]byte, error) {
	if err := u.checkLimit(u.l); err != nil {
		return [32]byte{}, err
	}
	depth := merkle_tree.GetDepth((uint64(u.c) + 31) / 32)
	baseRoot := [32]byte{}
	if u.l == 0 {
		copy(baseRoot[:], merkle_tree.ZeroHashes[depth][:])
	} else {
		err := u.getBaseHash(baseRoot[:], u.Bytes(), depth)
		if err != nil {
			return baseRoot, err
		}
	}
	lengthRoot := merkle_tree.Uint64Root(uint64(u.l))
	return crypto.Sha256(baseRoot[:], lengthRoot[:]), nil
}

// HashSSZProgressive merkleizes each subtree of 1, 4, 16, ... chunks and chains their roots from the last one.
func (u *ParticipationBitList) HashSSZProgressive() ([32]byte, error) {
	var subtreeRoots [][32]byte
	data := u.Bytes()
	for depth := uint8(0); len(data) > 0; depth += 2 {
		size := min(len(data), length.Hash<<depth)
		var root [32]byte
		if err := u.getBaseHash(root[:], data[:size], depth); err != nil {
			return [32]byte{}, err
		}
		subtreeRoots = append(subtreeRoots, root)
		data = data[size:]
	}
	var root [32]byte
	for _, left := range slices.Backward(subtreeRoots) {
		root = crypto.Sha256(left[:], root[:])
	}
	lengthRoot := merkle_tree.Uint64Root(uint64(u.l))
	return crypto.Sha256(root[:], lengthRoot[:]), nil
}

// participationSubtreeChunks is the number of chunks one goroutine hashes. Larger subtrees lower the
// parallelism; down to 1024 chunks, smaller ones only add goroutines.
const participationSubtreeChunks = 4096

// getBaseHash writes to out the root of the tree of the given depth over data.
func (u *ParticipationBitList) getBaseHash(out, data []byte, depth uint8) error {
	u.makeBuf((len(data) + length.Hash - 1) / length.Hash * length.Hash)
	subtreeDepth := min(depth, merkle_tree.GetDepth(participationSubtreeChunks))
	subtreeSize := (1 << subtreeDepth) * length.Hash
	subtrees := (len(u.buf) + subtreeSize - 1) / subtreeSize
	roots := make([]byte, subtrees*length.Hash)
	var g errgroup.Group
	g.SetLimit(runtime.GOMAXPROCS(0))
	for i := range subtrees {
		g.Go(func() error {
			start := i * subtreeSize
			// Full regions hold a power-of-two chunk count and never pad, so only the last region can append past its end.
			region := u.buf[start:min(start+subtreeSize, len(u.buf))]
			clear(region[copy(region, data[start:]):])
			return merkleizeLayers(region, roots[i*length.Hash:], 0, subtreeDepth)
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	return merkleizeLayers(roots, out, subtreeDepth, depth)
}

// merkleizeLayers overwrites layer while hashing it, and its zero-hash padding may append past len(layer).
func merkleizeLayers(layer, out []byte, fromDepth, toDepth uint8) error {
	for depth := fromDepth; depth < toDepth; depth++ {
		if len(layer)%64 == length.Hash {
			layer = append(layer, merkle_tree.ZeroHashes[depth][:]...)
		}
		if err := merkle_tree.HashByteSlice(layer, layer); err != nil {
			return err
		}
		layer = layer[:len(layer)/2]
	}
	copy(out, layer[:length.Hash])
	return nil
}

// EncodeSSZ appends the underlying byte slice of the BitList to the destination byte slice.
// It returns the resulting byte slice.
func (u *ParticipationBitList) EncodeSSZ(dst []byte) ([]byte, error) {
	if err := u.checkLimit(u.l); err != nil {
		return nil, err
	}
	return append(dst, u.u[:u.l]...), nil
}

// DecodeSSZ replaces the underlying byte slice of the BitList with a copy of the input byte slice.
// It then updates the length of the BitList to match the length of the new byte slice.
func (u *ParticipationBitList) DecodeSSZ(dst []byte, _ int) error {
	if err := u.checkLimit(len(dst)); err != nil {
		return err
	}
	u.u = make([]byte, len(dst))
	copy(u.u, dst)
	u.l = len(dst)
	return nil
}

// EncodingSizeSSZ returns the current length of the BitList.
// This is the number of bytes that would be written out when EncodeSSZ is called.
func (u *ParticipationBitList) EncodingSizeSSZ() int {
	return u.l
}

// Clone creates a new BitList with the same length and capacity as the original.
// Note that the underlying byte slice is not copied.
func (u *ParticipationBitList) Clone() clonable.Clonable {
	return NewParticipationBitList(u.l, u.c)
}

// getBitlistLength return the amount of bits in given bitlist.
func (u *ParticipationBitList) Bits() int {
	if len(u.u) == 0 {
		return 0
	}
	// The most significant bit is present in the last byte in the array.
	last := u.u[u.l-1]

	// Determine the position of the most significant bit.
	msb := bits.Len8(last)
	if msb == 0 {
		return 0
	}

	// The absolute position of the most significant bit will be the number of
	// bits in the preceding bytes plus the position of the most significant
	// bit. Subtract this value by 1 to determine the length of the bitlist.
	return 8*(u.l-1) + msb - 1
}

func (u *ParticipationBitList) MarshalJSON() ([]byte, error) {
	// Beacon API spec: List[ParticipationFlags] is an array of decimal strings.
	list := make([]string, u.l)
	for i := 0; i < u.l; i++ {
		list[i] = strconv.FormatUint(uint64(u.u[i]), 10)
	}
	return json.Marshal(list)
}

func (u *ParticipationBitList) UnmarshalJSON(input []byte) error {
	// Try spec-compliant format first: array of decimal strings.
	var list []string
	if err := json.Unmarshal(input, &list); err == nil {
		values := make([]byte, len(list))
		for i, s := range list {
			val, err := strconv.ParseUint(s, 10, 8)
			if err != nil {
				return err
			}
			values[i] = byte(val)
		}
		return u.DecodeSSZ(values, 0)
	}
	// Fallback: legacy hex-encoded SSZ format.
	var hex hexutil.Bytes
	if err := json.Unmarshal(input, &hex); err != nil {
		return err
	}
	return u.DecodeSSZ(hex, 0)
}
