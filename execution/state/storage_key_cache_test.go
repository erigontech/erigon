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

package state

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// internMemoWords exercises every limb of the source word, alone and together,
// repeats one word so a second round has something to hit, and ends with a word
// carrying dirt above the low 20 bytes an address occupies.
var internMemoWords = []uint256.Int{
	{},
	*uint256.NewInt(1),
	{0, 1, 0, 0},
	{0, 0, 1, 0},
	{0, 0, 0, 1},
	{1, 1, 1, 1},
	*uint256.NewInt(1),
	{1, 0, 0xffffffff00000000, 0xdeadbeefdeadbeef},
}

// assertMemoMatches runs a memo past the op count that allocates its table and
// pins every result to the handle the interning function returns. Handles are
// compared by identity: the codebase keys maps and access lists on the pointer
// inside, so a value-equal handle from another allocation is a different
// account.
func assertMemoMatches[H comparable](t *testing.T, rounds int, memo func(*uint256.Int) H, intern func(*uint256.Int) H) {
	t.Helper()
	for round := range rounds {
		for i := range internMemoWords {
			word := internMemoWords[i]
			require.True(t, intern(&word) == memo(&word), "round %d word %s", round, &word)
		}
	}
}

func TestInternStorageKeyMatchesInternKey(t *testing.T) {
	ibs := &TransactionState{}
	assertMemoMatches(t, storageKeyCacheMinOps+10, ibs.InternStorageKey,
		func(w *uint256.Int) accounts.StorageKey { return accounts.InternKey(w.Bytes32()) })
}

func TestInternAddressMatchesInternAddress(t *testing.T) {
	ibs := &TransactionState{}
	assertMemoMatches(t, addressCacheMinOps+10, ibs.InternAddress,
		func(w *uint256.Int) accounts.Address { return accounts.InternAddress(w.Bytes20()) })
}

func TestStorageKeyCacheNotAllocatedForShortLivedState(t *testing.T) {
	ibs := &TransactionState{}
	word := uint256.NewInt(7)
	for range storageKeyCacheMinOps {
		ibs.InternStorageKey(word)
	}
	assert.Nil(t, ibs.internCache)

	ibs.InternStorageKey(word)
	assert.NotNil(t, ibs.internCache)
}

func TestAddressCacheNotAllocatedForShortLivedState(t *testing.T) {
	ibs := &TransactionState{}
	word := uint256.NewInt(7)
	for range addressCacheMinOps {
		ibs.InternAddress(word)
	}
	assert.Nil(t, ibs.addrCache)

	ibs.InternAddress(word)
	assert.NotNil(t, ibs.addrCache)
}

// poisonEntry replaces the table entry holding want with sentinel and returns
// how many entries it hit. A later call that returns sentinel proves the handle
// came out of the table rather than from unique.Make again.
func poisonEntry[H comparable](handles []H, want, sentinel H) int {
	poisoned := 0
	for i := range handles {
		if handles[i] == want {
			handles[i] = sentinel
			poisoned++
		}
	}
	return poisoned
}

func TestInternAddressServesHitsFromTheTable(t *testing.T) {
	ibs := &TransactionState{}
	word := uint256.Int{0x1122334455667788, 0x99aabbccddeeff00, 0x12345678, 0}
	for range addressCacheMinOps + 1 {
		ibs.InternAddress(&word)
	}
	require.NotNil(t, ibs.addrCache)

	sentinel := accounts.InternAddress(common.HexToAddress("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"))
	require.Equal(t, 1, poisonEntry(ibs.addrCache.handles[:], accounts.InternAddress(word.Bytes20()), sentinel),
		"the warmed word must occupy exactly one entry")

	require.True(t, sentinel == ibs.InternAddress(&word),
		"a repeat word must be served from the table, not interned again")
}

// TestInternAddressSharesOneEntryPerAddress pins the table's key: the same
// address must hit from any word carrying it, whatever the bits above the low 20
// bytes hold. Keying on the whole word would leave the two forms fighting over
// one bucket, each evicting the other.
func TestInternAddressSharesOneEntryPerAddress(t *testing.T) {
	ibs := &TransactionState{}
	clean := uint256.Int{0x1122334455667788, 0x99aabbccddeeff00, 0x12345678, 0}
	dirty := clean
	dirty[2] |= 0xffffffff00000000
	dirty[3] = 0xdeadbeefdeadbeef

	for range addressCacheMinOps + 1 {
		ibs.InternAddress(&clean)
	}
	sentinel := accounts.InternAddress(common.HexToAddress("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"))
	require.Equal(t, 1, poisonEntry(ibs.addrCache.handles[:], accounts.InternAddress(clean.Bytes20()), sentinel))

	require.True(t, sentinel == ibs.InternAddress(&dirty),
		"a word with dirt above the address must hit the entry its clean form filled")
}

// TestInternAddressFillClearsBitsAboveTheAddress pins what fill stores, the
// other half of the shared entry: a word filled through its dirty form must
// serve a probe with the clean form. Storing the raw word still passes
// TestInternAddressSharesOneEntryPerAddress and misses here.
func TestInternAddressFillClearsBitsAboveTheAddress(t *testing.T) {
	ibs := &TransactionState{}
	clean := uint256.Int{0x1122334455667788, 0x99aabbccddeeff00, 0x12345678, 0}
	dirty := clean
	dirty[2] |= 0xffffffff00000000
	dirty[3] = 0xdeadbeefdeadbeef

	for range addressCacheMinOps + 1 {
		ibs.InternAddress(&dirty)
	}
	sentinel := accounts.InternAddress(common.HexToAddress("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"))
	require.Equal(t, 1, poisonEntry(ibs.addrCache.handles[:], accounts.InternAddress(dirty.Bytes20()), sentinel))

	require.True(t, sentinel == ibs.InternAddress(&clean),
		"a clean word must hit the entry its dirty form filled")
}

// TestInternAddressSeparatesAddressesSharingABucket pins every limb of the
// probe. Each pair differs only inside the 20 bytes Bytes20 keeps, so they are
// different accounts, and each lands in the same bucket — a compare that
// dropped that limb would hand the second one the first one's handle. The
// index masks the low 8 bits, so a difference above them collides by
// construction.
func TestInternAddressSeparatesAddressesSharingABucket(t *testing.T) {
	first := uint256.Int{0x1122334455667788, 0x99aabbccddeeff00, 0x12345678, 0}
	for _, tc := range []struct {
		limb   string
		second uint256.Int
	}{
		{"0", uint256.Int{first[0] ^ 0x100, first[1], first[2], 0}},
		{"1", uint256.Int{first[0], first[1] ^ 0x100, first[2], 0}},
		{"2", uint256.Int{first[0], first[1], 0x12345778, 0}},
	} {
		t.Run("limb_"+tc.limb, func(t *testing.T) {
			ibs := &TransactionState{}
			second := tc.second
			require.Equal(t, addrIndex(&first), addrIndex(&second), "the pair must collide to test the compare")
			require.NotEqual(t, first.Bytes20(), second.Bytes20())

			for range addressCacheMinOps + 1 {
				ibs.InternAddress(&first)
			}
			sentinel := accounts.InternAddress(common.HexToAddress("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"))
			require.Equal(t, 1, poisonEntry(ibs.addrCache.handles[:], accounts.InternAddress(first.Bytes20()), sentinel))

			require.True(t, accounts.InternAddress(second.Bytes20()) == ibs.InternAddress(&second),
				"a different address in the same bucket must not be served the resident entry")
		})
	}
}

// TestInternAddressInternsTheZeroAddressOnAnEmptyBucket pins the handle guard.
// An empty entry holds the zero word, so a zero-word probe matches it on every
// limb: without the guard the caller is handed the zero handle, which means "no
// address" rather than address 0x0.
func TestInternAddressInternsTheZeroAddressOnAnEmptyBucket(t *testing.T) {
	ibs := &TransactionState{}
	var zero uint256.Int

	// Warm past the delay with words that leave the zero word's bucket empty.
	for i := range uint64(addressCacheMinOps + 1) {
		word := uint256.Int{i + 1, 0, 0, 0}
		require.NotEqual(t, addrIndex(&zero), addrIndex(&word))
		ibs.InternAddress(&word)
	}
	require.NotNil(t, ibs.addrCache)
	require.Equal(t, accounts.NilAddress, ibs.addrCache.handles[addrIndex(&zero)],
		"the zero word must probe an entry nothing has filled")

	require.True(t, accounts.InternAddress(common.Address{}) == ibs.InternAddress(&zero),
		"the zero address must intern, not read as the empty entry it collides with")
}

// TestInternStorageKeyInternsTheZeroKeyOnAnEmptyBucket is the same guard on the
// key table: slot 0 is a legitimate key, and an empty entry holds its word.
func TestInternStorageKeyInternsTheZeroKeyOnAnEmptyBucket(t *testing.T) {
	ibs := &TransactionState{}
	var zero uint256.Int

	for i := range uint64(storageKeyCacheMinOps + 1) {
		word := uint256.Int{i + 1, 0, 0, 0}
		require.NotEqual(t, slotIndex(&zero), slotIndex(&word))
		ibs.InternStorageKey(&word)
	}
	require.NotNil(t, ibs.internCache)
	require.Equal(t, accounts.NilKey, ibs.internCache.handles[slotIndex(&zero)],
		"the zero word must probe an entry nothing has filled")

	require.True(t, accounts.InternKey(common.Hash{}) == ibs.InternStorageKey(&zero),
		"slot 0 must intern, not read as the empty entry it collides with")
}

// TestInternAddressSurvivesPooling pins what makes the memo worth having on a
// pooled or reused state: interning is pure, so a warmed entry stays valid across
// calls and clearing it would throw away exactly the reuse the table exists for.
func TestInternAddressSurvivesPooling(t *testing.T) {
	withSlotPool(t)
	ibs := NewPooled(NewNoopReader())
	word := uint256.Int{0x1122334455667788, 0x99aabbccddeeff00, 0x12345678, 0}
	for range addressCacheMinOps + 1 {
		ibs.InternAddress(&word)
	}
	sentinel := accounts.InternAddress(common.HexToAddress("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"))
	require.Equal(t, 1, poisonEntry(ibs.addrCache.handles[:], accounts.InternAddress(word.Bytes20()), sentinel))

	ibs.Reset()
	require.True(t, sentinel == ibs.InternAddress(&word), "a warmed address must still hit after Reset")

	ReleasePooled(ibs)
	next := NewPooled(NewNoopReader())
	require.Same(t, ibs, next)
	require.True(t, sentinel == next.InternAddress(&word),
		"a warmed address must still hit in the next call on the pooled state")
}

func TestInternStorageKeySurvivesPooling(t *testing.T) {
	withSlotPool(t)
	ibs := NewPooled(NewNoopReader())
	word := uint256.Int{0x1122334455667788, 0x99aabbccddeeff00, 0x12345678, 0x9abcdef0}
	for range storageKeyCacheMinOps + 1 {
		ibs.InternStorageKey(&word)
	}
	sentinel := accounts.InternKey(common.HexToHash("0xdeadbeef"))
	require.Equal(t, 1, poisonEntry(ibs.internCache.handles[:], accounts.InternKey(word.Bytes32()), sentinel))

	ibs.Reset()
	require.True(t, sentinel == ibs.InternStorageKey(&word), "a warmed key must still hit after Reset")

	ReleasePooled(ibs)
	next := NewPooled(NewNoopReader())
	require.Same(t, ibs, next)
	require.True(t, sentinel == next.InternStorageKey(&word),
		"a warmed key must still hit in the next call on the pooled state")
}
