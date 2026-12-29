package types

import (
	"bytes"
	"encoding/binary"
	"errors"
	"maps"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"
	"weak"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestBlockAccessListCopy(t *testing.T) {
	bal := BlockAccessList{{
		Address: common.Address{1},
		StorageChanges: []SlotChanges{{
			Slot:    accounts.InternKey(common.Hash{2}),
			Changes: []*StorageChange{{Index: 1, Value: *uint256.NewInt(3)}},
		}},
		StorageReads:   []common.Hash{{4}},
		BalanceChanges: []*BalanceChange{{Index: 2, Value: *uint256.NewInt(5)}},
		NonceChanges:   []*NonceChange{{Index: 3, Value: 6}},
		CodeChanges:    []*CodeChange{{Index: 4, Bytecode: []byte{7}}},
	}}

	cpy := bal.Copy()
	if !reflect.DeepEqual(bal, cpy) {
		t.Fatalf("copy differs: got %v, want %v", cpy, bal)
	}
	if &bal[0] == &cpy[0] || &bal[0].StorageChanges[0] == &cpy[0].StorageChanges[0] ||
		bal[0].StorageChanges[0].Changes[0] == cpy[0].StorageChanges[0].Changes[0] ||
		bal[0].BalanceChanges[0] == cpy[0].BalanceChanges[0] ||
		bal[0].NonceChanges[0] == cpy[0].NonceChanges[0] ||
		bal[0].CodeChanges[0] == cpy[0].CodeChanges[0] {
		t.Fatal("copy shares mutable entries")
	}

	bal[0].StorageChanges[0].Changes[0].Index = 10
	bal[0].StorageReads[0] = common.Hash{11}
	bal[0].BalanceChanges[0].Index = 12
	bal[0].NonceChanges[0].Index = 13
	bal[0].CodeChanges[0].Bytecode[0] = 14
	if reflect.DeepEqual(bal, cpy) {
		t.Fatal("mutating the original changed the copy")
	}
}

func TestDecodeBlockAccessListSidecarForHeaderRejectsDuplicateItems(t *testing.T) {
	for _, tt := range []struct {
		name string
		bal  BlockAccessList
	}{
		{name: "accounts", bal: BlockAccessList{{}, {}}},
		{name: "storage slots", bal: BlockAccessList{{StorageChanges: []SlotChanges{
			{Slot: accounts.ZeroKey, Changes: []*StorageChange{{}}},
			{Slot: accounts.ZeroKey, Changes: []*StorageChange{{}}},
		}}}},
		{name: "storage reads", bal: BlockAccessList{{StorageReads: []common.Hash{{}, {}}}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := EncodeBlockAccessListBytes(tt.bal)
			if err != nil {
				t.Fatal(err)
			}
			_, err = DecodeBlockAccessListSidecarForHeader(raw, 1_000_000_000, false)
			if !errors.Is(err, ErrInvalidBlockAccessList) || !strings.Contains(err.Error(), "strictly increasing") {
				t.Fatalf("decode BAL: got %v, want invalid ordering", err)
			}
		})
	}
}

func TestBlockAccessListSidecarPreservesRLP(t *testing.T) {
	bal := BlockAccessList{{Address: common.Address{1}}}
	raw, err := EncodeBlockAccessListBytes(bal)
	if err != nil {
		t.Fatalf("encode BAL: %v", err)
	}
	wantRaw := bytes.Clone(raw)

	sidecar, err := DecodeBlockAccessListSidecar(raw)
	if err != nil {
		t.Fatalf("decode BAL sidecar: %v", err)
	}
	raw[0] = 0
	gotRaw, err := sidecar.Bytes()
	if err != nil {
		t.Fatalf("sidecar bytes: %v", err)
	}
	if !bytes.Equal(gotRaw, wantRaw) {
		t.Fatalf("sidecar RLP changed: got %x, want %x", gotRaw, wantRaw)
	}
	if !reflect.DeepEqual(sidecar.BlockAccessList(), bal) {
		t.Fatalf("sidecar BAL differs: got %v, want %v", sidecar.BlockAccessList(), bal)
	}
}

func TestDecodeBlockAccessListSidecarOwnedRetainsRLP(t *testing.T) {
	raw, err := EncodeBlockAccessListBytes(BlockAccessList{{
		Address: common.Address{1},
	}})
	if err != nil {
		t.Fatalf("encode BAL: %v", err)
	}
	sidecar, err := DecodeBlockAccessListSidecarOwned(raw)
	if err != nil {
		t.Fatalf("decode owned BAL sidecar: %v", err)
	}
	gotRaw, err := sidecar.Bytes()
	if err != nil {
		t.Fatalf("sidecar bytes: %v", err)
	}
	if &gotRaw[0] != &raw[0] {
		t.Fatal("owned BAL sidecar copied its RLP bytes")
	}
}

func TestBlockAccessListSidecarMemoizesRLP(t *testing.T) {
	sidecar := NewBlockAccessListSidecar(BlockAccessList{{
		Address: common.Address{1},
	}})
	first, err := sidecar.Bytes()
	if err != nil {
		t.Fatalf("encode sidecar: %v", err)
	}
	second, err := sidecar.Bytes()
	if err != nil {
		t.Fatalf("encode sidecar again: %v", err)
	}
	if &first[0] != &second[0] {
		t.Fatal("sidecar did not memoize its RLP bytes")
	}
}

func TestBlockAccessListSidecarMemoizesValidation(t *testing.T) {
	sidecar := NewBlockAccessListSidecar(BlockAccessList{{
		Address:      common.Address{1},
		NonceChanges: []*NonceChange{{Index: 2}},
	}})
	if sidecar.validatedMaxItems.Load() != nil || sidecar.validatedTxCount.Load() != nil {
		t.Fatal("new sidecar is already validated")
	}
	if err := sidecar.ValidateForBlock(BalItemCost, 1, false); err != nil {
		t.Fatalf("validate sidecar: %v", err)
	}
	if got := sidecar.validatedMaxItems.Load(); got == nil || *got != 1 {
		t.Fatalf("validated max items = %v, want 1", got)
	}
	if got := sidecar.validatedTxCount.Load(); got == nil || *got != 1 {
		t.Fatalf("validated tx count = %v, want 1", got)
	}
	if err := sidecar.ValidateForBlock(BalItemCost-1, 1, false); !errors.Is(err, ErrInvalidBlockAccessList) {
		t.Fatalf("validation with a different gas limit returned %v, want ErrInvalidBlockAccessList", err)
	}
	if err := sidecar.ValidateForBlock(BalItemCost, 0, false); !errors.Is(err, ErrInvalidBlockAccessList) {
		t.Fatalf("validation with a different tx count returned %v, want ErrInvalidBlockAccessList", err)
	}
}

func TestBlockAccessListSidecarValidationCacheKeyIncludesFork(t *testing.T) {
	const gasLimit = BalItemCost - 1
	sidecar := NewBlockAccessListSidecar(BlockAccessList{{Address: common.Address{1}}})
	if err := sidecar.ValidateForBlock(gasLimit, 0, true); err != nil {
		t.Fatalf("validate under Bogota: %v", err)
	}
	if err := sidecar.ValidateForBlock(gasLimit, 0, false); !errors.Is(err, ErrInvalidBlockAccessList) {
		t.Fatalf("validation before Bogota returned %v, want ErrInvalidBlockAccessList", err)
	}
}

func TestBlockAccessListValidateForBlockBoundsIndices(t *testing.T) {
	const txCount = 2
	const gasLimit = 10 * BalItemCost
	accountWith := map[string]func(index uint32) AccountChanges{
		"storage change": func(index uint32) AccountChanges {
			return AccountChanges{Address: common.Address{1}, StorageChanges: []SlotChanges{{
				Slot:    accounts.InternKey(common.Hash{1}),
				Changes: []*StorageChange{{Index: index}},
			}}}
		},
		"balance change": func(index uint32) AccountChanges {
			return AccountChanges{Address: common.Address{1}, BalanceChanges: []*BalanceChange{{Index: index}}}
		},
		"nonce change": func(index uint32) AccountChanges {
			return AccountChanges{Address: common.Address{1}, NonceChanges: []*NonceChange{{Index: index}}}
		},
		"code change": func(index uint32) AccountChanges {
			return AccountChanges{Address: common.Address{1}, CodeChanges: []*CodeChange{{Index: index, Bytecode: []byte{1}}}}
		},
	}
	for name, account := range accountWith {
		t.Run(name, func(t *testing.T) {
			if err := NewBlockAccessListSidecar(BlockAccessList{account(txCount + 1)}).ValidateForBlock(gasLimit, txCount, false); err != nil {
				t.Fatalf("post-execution index rejected: %v", err)
			}
			outOfRange := NewBlockAccessListSidecar(BlockAccessList{account(txCount + 2)})
			if err := outOfRange.ValidateForHeader(gasLimit, false); err != nil {
				t.Fatalf("header-only validation cannot know the transaction count: %v", err)
			}
			err := outOfRange.ValidateForBlock(gasLimit, txCount, false)
			if !errors.Is(err, ErrInvalidBlockAccessList) {
				t.Fatalf("ValidateForBlock() error = %v, want ErrInvalidBlockAccessList", err)
			}
			if !strings.Contains(err.Error(), "block access index") {
				t.Fatalf("ValidateForBlock() error = %v, want it to name the block access index", err)
			}
		})
	}
}

func TestDecodeBlockAccessListSidecarForBlockHashesLargeBAL(t *testing.T) {
	bal := make(BlockAccessList, 2000)
	for i := range bal {
		binary.BigEndian.PutUint32(bal[i].Address[:], uint32(i+1))
		bal[i].StorageReads = []common.Hash{{1}}
	}
	raw, err := EncodeBlockAccessListBytes(bal)
	if err != nil {
		t.Fatalf("encode BAL: %v", err)
	}
	if len(raw) < balHashWhileDecodingBytes {
		t.Fatalf("BAL of %d bytes does not reach the concurrent hash", len(raw))
	}
	sidecar, err := DecodeBlockAccessListSidecarForBlock(raw, 60_000_000, 1, false)
	if err != nil {
		t.Fatalf("decode BAL sidecar: %v", err)
	}
	if cached := sidecar.hash.Load(); cached == nil || *cached != crypto.Keccak256Hash(raw) {
		t.Fatalf("cached hash = %v, want %s", cached, crypto.Keccak256Hash(raw))
	}
	if _, err := DecodeBlockAccessListSidecarForBlock(raw[:len(raw)-1], 60_000_000, 1, false); err == nil {
		t.Fatal("decoded a truncated BAL")
	}
}

func TestBlockAccessListSidecarMemoizesHash(t *testing.T) {
	raw, err := EncodeBlockAccessListBytes(BlockAccessList{{
		Address: common.Address{1},
	}})
	if err != nil {
		t.Fatalf("encode BAL: %v", err)
	}
	sidecar, err := DecodeBlockAccessListSidecar(raw)
	if err != nil {
		t.Fatalf("decode BAL sidecar: %v", err)
	}
	if sidecar.hash.Load() != nil {
		t.Fatal("new sidecar already has a cached hash")
	}

	got, err := sidecar.Hash()
	if err != nil {
		t.Fatalf("hash sidecar: %v", err)
	}
	if want := crypto.Keccak256Hash(raw); got != want {
		t.Fatalf("sidecar hash = %s, want %s", got, want)
	}
	cached := sidecar.hash.Load()
	if cached == nil {
		t.Fatal("sidecar hash was not cached")
	}
	gotRaw, err := sidecar.Bytes()
	if err != nil {
		t.Fatalf("get sidecar bytes: %v", err)
	}
	if !bytes.Equal(gotRaw, raw) {
		t.Fatalf("sidecar RLP changed: got %x, want %x", gotRaw, raw)
	}
	gotHash, err := sidecar.Hash()
	if err != nil {
		t.Fatalf("get sidecar hash: %v", err)
	}
	if gotHash != got {
		t.Fatalf("sidecar cached hash = %s, want %s", gotHash, got)
	}
	if sidecar.hash.Load() != cached {
		t.Fatal("sidecar replaced its cached hash")
	}
}

func TestBlockAccessListValidateOrdering(t *testing.T) {
	var addrA, addrB common.Address
	addrA[19] = 0x02
	addrB[19] = 0x01

	list := BlockAccessList{
		{Address: addrA},
		{Address: addrB},
	}
	if err := list.Validate(); err == nil {
		t.Fatalf("expected ordering error, got nil")
	}
}

func TestBlockAccessListCodecLeavesSemanticValidationToValidateForBlock(t *testing.T) {
	tests := []struct {
		name      string
		bal       BlockAccessList
		wantError string
	}{
		{
			name: "account address order",
			bal: BlockAccessList{
				{Address: common.Address{2}},
				{Address: common.Address{1}},
			},
			wantError: "account addresses must be strictly increasing",
		},
		{
			name: "storage read order",
			bal: BlockAccessList{{
				Address: common.Address{1},
				StorageReads: []common.Hash{
					{2},
					{1},
				},
			}},
			wantError: "storage reads must be strictly increasing",
		},
		{
			name: "balance change order",
			bal: BlockAccessList{{
				Address: common.Address{1},
				BalanceChanges: []*BalanceChange{
					{Index: 2, Value: *uint256.NewInt(1)},
					{Index: 1, Value: *uint256.NewInt(1)},
				},
			}},
			wantError: "balance_changes: indices must be strictly increasing",
		},
		{
			name: "nonce change order",
			bal: BlockAccessList{{
				Address: common.Address{1},
				NonceChanges: []*NonceChange{
					{Index: 2, Value: 1},
					{Index: 1, Value: 2},
				},
			}},
			wantError: "nonce_changes: indices must be strictly increasing",
		},
		{
			name: "code change order",
			bal: BlockAccessList{{
				Address: common.Address{1},
				CodeChanges: []*CodeChange{
					{Index: 2, Bytecode: []byte{1}},
					{Index: 1, Bytecode: []byte{2}},
				},
			}},
			wantError: "code_changes: indices must be strictly increasing",
		},
		{
			name: "empty slot changes",
			bal: BlockAccessList{{
				Address: common.Address{1},
				StorageChanges: []SlotChanges{{
					Slot: accounts.InternKey(common.Hash{1}),
				}},
			}},
			wantError: "empty slot changes",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded, err := EncodeBlockAccessListBytes(tt.bal)
			if err != nil {
				t.Fatalf("encode semantically invalid BAL: %v", err)
			}
			decoded, err := DecodeBlockAccessListBytes(encoded)
			if err != nil {
				t.Fatalf("decode semantically invalid BAL: %v", err)
			}
			if !reflect.DeepEqual(decoded, tt.bal) {
				t.Fatalf("round trip differs: got %v, want %v", decoded, tt.bal)
			}
			err = NewBlockAccessListSidecar(decoded).ValidateForBlock(^uint64(0), 1, false)
			if !errors.Is(err, ErrInvalidBlockAccessList) {
				t.Fatalf("ValidateForBlock() error = %v, want ErrInvalidBlockAccessList", err)
			}
			if !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("ValidateForBlock() error = %v, want it to contain %q", err, tt.wantError)
			}
		})
	}
}

func TestEncodeBlockAccessListRejectsNestedNil(t *testing.T) {
	tests := []struct {
		name string
		bal  BlockAccessList
	}{
		{
			name: "storage change",
			bal: BlockAccessList{{
				Address: common.Address{1},
				StorageChanges: []SlotChanges{{
					Slot:    accounts.InternKey(common.Hash{1}),
					Changes: []*StorageChange{nil},
				}},
			}},
		},
		{
			name: "balance change",
			bal: BlockAccessList{{
				Address:        common.Address{1},
				BalanceChanges: []*BalanceChange{nil},
			}},
		},
		{
			name: "nonce change",
			bal: BlockAccessList{{
				Address:      common.Address{1},
				NonceChanges: []*NonceChange{nil},
			}},
		},
		{
			name: "code change",
			bal: BlockAccessList{{
				Address:     common.Address{1},
				CodeChanges: []*CodeChange{nil},
			}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := EncodeBlockAccessListBytes(test.bal); err == nil {
				t.Fatal("expected nested nil encoding error")
			}
		})
	}
}

func TestBlockAccessListRLPEncoding(t *testing.T) {
	bal := BlockAccessList{
		{
			Address: common.HexToAddress("0x00000000000000000000000000000000000000aa"),
			StorageChanges: []SlotChanges{
				{
					Slot: accounts.InternKey(common.HexToHash("0x01")),
					Changes: []*StorageChange{
						{Index: 1, Value: *uint256.NewInt(2)},
						{Index: 5, Value: *uint256.NewInt(3)},
					},
				},
			},
			StorageReads: []common.Hash{
				common.HexToHash("0x02"),
			},
			BalanceChanges: []*BalanceChange{
				{Index: 1, Value: *uint256.NewInt(4)},
			},
			NonceChanges: []*NonceChange{
				{Index: 9, Value: 7},
			},
			CodeChanges: []*CodeChange{
				{Index: 2, Bytecode: []byte{0xbe, 0xef}},
			},
		},
	}

	encoded, err := rlp.EncodeToBytes(bal)
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}

	// Fixed-size encoding: slot keys and storage values are 32-byte strings,
	// storage reads are 32-byte strings, balances are 16-byte strings.
	expected := common.FromHex("0xf0ef9400000000000000000000000000000000000000aac9c801c6c20102c20503c102c3c20104c3c20907c5c40282beef")
	if !bytes.Equal(encoded, expected) {
		t.Fatalf("unexpected encoding\nhave: %x\nwant: %x", encoded, expected)
	}

	var decoded BlockAccessList
	if err := rlp.DecodeBytes(encoded, &decoded); err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	if !reflect.DeepEqual(decoded, bal) {
		t.Fatalf("decoded BAL mismatch\nhave: %#v\nwant: %#v", decoded, bal)
	}
}

func TestCodeChangeRLP(t *testing.T) {
	hash := common.Hash{31: 1}
	for _, tc := range []struct {
		name   string
		fields []any
		want   *CodeChange
	}{
		{"32 bytes of code", []any{uint64(1), hash[:]}, &CodeChange{Index: 1, Bytecode: hash[:]}},
		{"clear code", []any{uint64(1), []byte{}}, &CodeChange{Index: 1}},
		{"hash only", []any{uint64(1), []byte{}, hash[:]}, nil},
		{"code and hash", []any{uint64(1), []byte{1}, hash[:]}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := rlp.EncodeToBytes(tc.fields)
			if err != nil {
				t.Fatal(err)
			}
			var got CodeChange
			err = rlp.DecodeBytes(raw, &got)
			if tc.want == nil {
				if err == nil {
					t.Fatal("invalid code change decoded successfully")
				}
				return
			}
			if err != nil || got.Index != tc.want.Index || !bytes.Equal(got.Bytecode, tc.want.Bytecode) {
				t.Fatalf("decoded %+v, error %v", got, err)
			}
			encoded, err := rlp.EncodeToBytes(tc.want)
			if err != nil || !bytes.Equal(raw, encoded) {
				t.Fatalf("encoded %x, want %x, error %v", encoded, raw, err)
			}
		})
	}
}

// EIP-7928 bounds the BAL by the block gas limit only, not by its encoded size.
func TestBlockAccessListAbove10MiB(t *testing.T) {
	code := make([]byte, 10<<20)
	bal := BlockAccessList{{CodeChanges: []*CodeChange{{Index: 1, Bytecode: code}}}}
	raw, err := EncodeBlockAccessListBytes(bal)
	if err != nil {
		t.Fatalf("encode BAL: %v", err)
	}
	sidecar, err := DecodeBlockAccessListSidecarForBlock(raw, 60_000_000, len(bal), false)
	if err != nil {
		t.Fatalf("decode BAL: %v", err)
	}
	if err := sidecar.ValidateForBlock(60_000_000, len(bal), false); err != nil {
		t.Fatalf("validate BAL: %v", err)
	}
	if !reflect.DeepEqual(sidecar.BlockAccessList(), bal) {
		t.Fatal("decoded BAL differs")
	}
}

func TestBlockAccessListLargeLists(t *testing.T) {
	tests := []struct {
		name string
		bal  func() BlockAccessList
	}{
		{
			name: "storage reads",
			bal: func() BlockAccessList {
				reads := make([]common.Hash, 1<<18+1)
				for i := range reads {
					key := common.Hash{0: 1}
					binary.BigEndian.PutUint64(key[24:], uint64(i))
					reads[i] = key
				}
				return BlockAccessList{{StorageReads: reads}}
			},
		},
		{
			name: "storage slots",
			bal: func() BlockAccessList {
				slots := make([]SlotChanges, 1<<18+1)
				for i := range slots {
					key := common.Hash{0: 1}
					binary.BigEndian.PutUint64(key[24:], uint64(i))
					slots[i] = SlotChanges{
						Slot:    accounts.InternKey(key),
						Changes: []*StorageChange{{Index: 1, Value: *uint256.NewInt(1)}},
					}
				}
				return BlockAccessList{{StorageChanges: slots}}
			},
		},
		{
			name: "storage changes",
			bal: func() BlockAccessList {
				changes := make([]*StorageChange, 1<<18+1)
				for i := range changes {
					changes[i] = &StorageChange{
						Index: uint32(i + 1),
						Value: uint256.Int{uint64(i + 1), 0, 0, 1 << 63},
					}
				}
				return BlockAccessList{{StorageChanges: []SlotChanges{{
					Slot:    accounts.InternKey(common.Hash{1}),
					Changes: changes,
				}}}}
			},
		},
		{
			name: "balance changes",
			bal: func() BlockAccessList {
				changes := make([]*BalanceChange, 1<<18+1)
				for i := range changes {
					changes[i] = &BalanceChange{Index: uint32(i + 1), Value: *uint256.NewInt(uint64(i + 1))}
				}
				return BlockAccessList{{BalanceChanges: changes}}
			},
		},
		{
			name: "nonce changes",
			bal: func() BlockAccessList {
				changes := make([]*NonceChange, 1<<18+1)
				for i := range changes {
					changes[i] = &NonceChange{Index: uint32(i + 1), Value: uint64(i + 1)}
				}
				return BlockAccessList{{NonceChanges: changes}}
			},
		},
		{
			name: "code changes",
			bal: func() BlockAccessList {
				changes := make([]*CodeChange, 1<<18+1)
				for i := range changes {
					address := accounts.InternAddress(common.Address{0: 1, 19: byte(i)})
					changes[i] = &CodeChange{Index: uint32(i + 1), Bytecode: AddressToDelegation(address)}
				}
				return BlockAccessList{{CodeChanges: changes}}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bal := tt.bal()
			raw, err := EncodeBlockAccessListBytes(bal)
			if err != nil {
				t.Fatalf("encode BAL: %v", err)
			}
			sidecar, err := DecodeBlockAccessListSidecarForHeader(raw, 10_000_000_000, false)
			if err != nil {
				t.Fatalf("decode BAL: %v", err)
			}
			decoded := sidecar.BlockAccessList()
			if err := decoded.ValidateForHeader(10_000_000_000, false); err != nil {
				t.Fatalf("validate BAL: %v", err)
			}
			if !slices.EqualFunc(decoded, bal, func(a, b AccountChanges) bool { return a.Equal(&b) }) {
				t.Fatal("decoded BAL differs")
			}
		})
	}
}

func TestBlockAccessListValidateForHeaderRejectsOversizedEarly(t *testing.T) {
	slots := make([]SlotChanges, 100_000)
	for i := range slots {
		var key common.Hash
		binary.BigEndian.PutUint64(key[24:], uint64(i+1))
		slots[i] = SlotChanges{
			Slot:    accounts.InternKey(key),
			Changes: []*StorageChange{{Index: 1}},
		}
	}
	bal := BlockAccessList{{StorageChanges: slots, StorageReads: []common.Hash{{}}}}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	err := bal.ValidateForHeader(BalItemCost, false)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrInvalidBlockAccessList) || !strings.Contains(err.Error(), "block access list too large") {
		t.Fatalf("validate BAL: got %v, want item limit error", err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated >= 1024*1024 {
		t.Fatalf("validation allocated %d bytes for an oversized BAL", allocated)
	}
}

func TestBlockAccessListValidateMaxItems(t *testing.T) {
	makeBAL := func(numAccounts, slotsPerAccount int) BlockAccessList {
		bal := make(BlockAccessList, numAccounts)
		for i := range bal {
			var addr common.Address
			addr[18] = byte(i >> 8)
			addr[19] = byte(i)
			reads := make([]common.Hash, slotsPerAccount)
			for j := range reads {
				var h common.Hash
				h[30] = byte(j >> 8)
				h[31] = byte(j)
				reads[j] = h
			}
			bal[i] = AccountChanges{
				Address:      addr,
				StorageReads: reads,
			}
		}
		return bal
	}

	// 10 accounts + 5 slots each = 60 items; gasLimit 120000 → max 60 items → exactly at limit
	bal := makeBAL(10, 5)
	if err := bal.ValidateMaxItems(120_000, false); err != nil {
		t.Fatalf("expected valid at limit, got: %v", err)
	}

	// Same BAL with lower gas limit → over limit
	if err := bal.ValidateMaxItems(119_999, false); err == nil {
		t.Fatal("expected error for over-limit BAL")
	}

	// Empty BAL always valid
	if err := (BlockAccessList{}).ValidateMaxItems(0, false); err != nil {
		t.Fatalf("expected empty BAL valid, got: %v", err)
	}
}

func TestBlockAccessListItemLimitFromBogota(t *testing.T) {
	const gasLimit = 10 * BalItemCost
	addressOnlyBAL := func(items int) BlockAccessList {
		bal := make(BlockAccessList, items)
		for i := range bal {
			binary.BigEndian.PutUint32(bal[i].Address[16:], uint32(i+1))
		}
		return bal
	}
	for _, tc := range []struct {
		name   string
		items  int
		bogota bool
		wantOK bool
	}{
		{"pre-Bogota at the limit", 10, false, true},
		{"pre-Bogota over the limit", 11, false, false},
		{"Bogota over the gas limit rule", 11, true, true},
		{"Bogota at the limit", 12_010, true, true},
		{"Bogota over the limit", 12_011, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bal := addressOnlyBAL(tc.items)
			raw, err := EncodeBlockAccessListBytes(bal)
			if err != nil {
				t.Fatal(err)
			}
			for name, err := range map[string]error{
				"ValidateMaxItems":          bal.ValidateMaxItems(gasLimit, tc.bogota),
				"ValidateForHeader":         bal.ValidateForHeader(gasLimit, tc.bogota),
				"sidecar ValidateForHeader": NewBlockAccessListSidecar(bal).ValidateForHeader(gasLimit, tc.bogota),
				"sidecar ValidateForBlock":  NewBlockAccessListSidecar(bal).ValidateForBlock(gasLimit, 0, tc.bogota),
				"decode for header": func() error {
					_, err := DecodeBlockAccessListSidecarForHeader(bytes.Clone(raw), gasLimit, tc.bogota)
					return err
				}(),
				"decode for block": func() error {
					_, err := DecodeBlockAccessListSidecarForBlock(bytes.Clone(raw), gasLimit, 0, tc.bogota)
					return err
				}(),
			} {
				if (err == nil) != tc.wantOK {
					t.Errorf("%s: err = %v, want ok = %v", name, err, tc.wantOK)
				}
			}
		})
	}
}

func TestBlockAccessListSlotUniqueness(t *testing.T) {
	var addr common.Address
	addr[19] = 0x01
	slot := common.HexToHash("0x01")

	ac := &AccountChanges{
		Address: addr,
		StorageChanges: []SlotChanges{
			{
				Slot:    accounts.InternKey(slot),
				Changes: []*StorageChange{{Index: 0, Value: *uint256.NewInt(1)}},
			},
		},
		StorageReads: []common.Hash{slot},
	}
	bal := BlockAccessList{*ac}
	if err := bal.Validate(); err == nil {
		t.Fatal("expected error for slot in both changes and reads")
	}
}

func TestBlockAccessListHashEmpty(t *testing.T) {
	var bal BlockAccessList
	if h := bal.Hash(); h != common.HexToHash("0x1dcc4de8dec75d7aab85b567b6ccd41ad312451b948a7413f0a142fd40d49347") {
		t.Fatalf("unexpected empty BAL hash: %s", h)
	}

	if err := bal.Validate(); err != nil {
		t.Fatalf("empty BAL should be valid: %v", err)
	}
}

func TestHeaderHasBAL(t *testing.T) {
	nonEmptyBALHash := common.Hash{1}
	tests := []struct {
		name string
		hash *common.Hash
		want bool
	}{
		{name: "missing", want: false},
		{name: "empty", hash: &empty.BlockAccessListHash, want: true},
		{name: "non-empty", hash: &nonEmptyBALHash, want: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			header := Header{BlockAccessListHash: test.hash}
			if got := header.HasBAL(); got != test.want {
				t.Fatalf("HasBAL() = %t, want %t", got, test.want)
			}
		})
	}
}

func TestHeaderHasNonEmptyBAL(t *testing.T) {
	nonEmptyBALHash := common.Hash{1}
	tests := []struct {
		name string
		hash *common.Hash
		want bool
	}{
		{name: "missing", want: false},
		{name: "empty", hash: &empty.BlockAccessListHash, want: false},
		{name: "non-empty", hash: &nonEmptyBALHash, want: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			header := Header{BlockAccessListHash: test.hash}
			if got := header.HasNonEmptyBAL(); got != test.want {
				t.Fatalf("HasNonEmptyBAL() = %t, want %t", got, test.want)
			}
		})
	}
}

// TestBlockAccessListEmptyRoundTrip verifies that an empty BAL encodes to the
// canonical empty RLP list (0xc0) and decodes back to a non-nil empty slice.
// EIP-7928 requires: "When no state changes are present, this field is the
// empty RLP list 0xc0, i.e. rlp.encode([])."
func TestBlockAccessListEmptyRoundTrip(t *testing.T) {
	// Encode nil BAL — must produce 0xc0.
	encoded, err := EncodeBlockAccessListBytes(nil)
	if err != nil {
		t.Fatalf("encode nil BAL: %v", err)
	}
	if !bytes.Equal(encoded, []byte{0xc0}) {
		t.Fatalf("nil BAL encoding: got %x, want c0", encoded)
	}

	// Encode empty (non-nil) BAL — must also produce 0xc0.
	encoded2, err := EncodeBlockAccessListBytes(make(BlockAccessList, 0))
	if err != nil {
		t.Fatalf("encode empty BAL: %v", err)
	}
	if !bytes.Equal(encoded2, []byte{0xc0}) {
		t.Fatalf("empty BAL encoding: got %x, want c0", encoded2)
	}

	// Decode 0xc0 — must produce non-nil empty slice (not nil).
	decoded, err := DecodeBlockAccessListBytes(encoded)
	if err != nil {
		t.Fatalf("decode empty BAL: %v", err)
	}
	if decoded == nil {
		t.Fatal("decoded empty BAL must be non-nil")
	}
	if len(decoded) != 0 {
		t.Fatalf("decoded empty BAL length: got %d, want 0", len(decoded))
	}
}

// TestBlockAccessListRejectsEmptySlotChanges verifies that a BlockAccessList
// containing a storage slot with zero actual changes is strictly rejected.
// As per EIP-7928: "Each SlotChanges entry MUST contain at least one StorageChange."
func TestBlockAccessListRejectsEmptySlotChanges(t *testing.T) {
	var addr common.Address
	addr[19] = 0x01
	slot := common.HexToHash("0x01")

	ac := &AccountChanges{
		Address: addr,
		StorageChanges: []SlotChanges{
			{
				Slot:    accounts.InternKey(slot),
				Changes: []*StorageChange{}, // Intentionally empty list
			},
		},
	}

	bal := BlockAccessList{*ac}
	err := bal.Validate()

	if err == nil {
		t.Fatal("expected error for empty slot changes, but got nil")
	}
	if !strings.Contains(err.Error(), "empty slot changes") {
		t.Fatalf("expected 'empty slot changes' error, but got: %v", err)
	}
}

func TestDecodeBlockAccessListBytesRejectsMalformedRLP(t *testing.T) {
	malformed := map[string][]byte{
		"empty input":     {},
		"string not list": {0x80},
		"truncated list":  {0xc1},
		"trailing byte":   {0xc0, 0x00},
		"trailing list":   {0xc0, 0xc0},
	}
	for name, data := range malformed {
		_, err := DecodeBlockAccessListBytes(data)
		if err == nil {
			t.Fatalf("%s: expected error", name)
		}
		if errors.Is(err, ErrInvalidBlockAccessList) {
			t.Fatalf("%s: malformed RLP must not map to ErrInvalidBlockAccessList: %v", name, err)
		}
	}
}

// A reused AccountChanges receiver must not keep the previous decode's slots
// when the next payload carries none: every other field is overwritten
// unconditionally, so StorageChanges has to be too.
func TestAccountChangesDecodeRLPClearsStorageChanges(t *testing.T) {
	withSlots := AccountChanges{
		Address: common.Address{1},
		StorageChanges: []SlotChanges{{
			Slot:    accounts.InternKey(common.Hash{2}),
			Changes: []*StorageChange{{Index: 1, Value: *uint256.NewInt(3)}},
		}},
	}
	empty := AccountChanges{Address: common.Address{9}}

	var buf bytes.Buffer
	if err := empty.EncodeRLP(&buf); err != nil {
		t.Fatalf("encode: %v", err)
	}

	ac := withSlots // reuse a receiver that already holds slots
	if err := ac.DecodeRLP(rlp.NewStream(bytes.NewReader(buf.Bytes()), 0)); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(ac.StorageChanges) != 0 {
		t.Fatalf("decode kept %d storage changes from the previous payload", len(ac.StorageChanges))
	}
}

func TestAccountChangesEqualComparesAddressAndCode(t *testing.T) {
	base := func() *AccountChanges {
		return &AccountChanges{
			Address:        common.Address{1},
			StorageChanges: []SlotChanges{{Slot: accounts.InternKey(common.Hash{1}), Changes: []*StorageChange{{Index: 1, Value: *uint256.NewInt(7)}}}},
			NonceChanges:   []*NonceChange{{Index: 1, Value: 7}},
			CodeChanges:    []*CodeChange{{Index: 1, Bytecode: []byte{0x60}}},
		}
	}
	if !base().Equal(base()) {
		t.Fatal("identical changes must be equal")
	}
	for name, change := range map[string]func(*AccountChanges){
		"address":              func(ac *AccountChanges) { ac.Address = common.Address{2} },
		"storage change index": func(ac *AccountChanges) { ac.StorageChanges[0].Changes[0].Index = 2 },
		"nonce change index":   func(ac *AccountChanges) { ac.NonceChanges[0].Index = 2 },
		"code change index":    func(ac *AccountChanges) { ac.CodeChanges[0].Index = 2 },
		"code bytes":           func(ac *AccountChanges) { ac.CodeChanges[0].Bytecode = []byte{0x61} },
	} {
		other := base()
		change(other)
		if base().Equal(other) {
			t.Fatalf("a different %s must not be equal", name)
		}
	}
}

func TestBlockAccessListDecodeAcceptsOnlyCanonicalEncoding(t *testing.T) {
	encode := func(v any) rlp.RawValue {
		raw, err := rlp.EncodeToBytes(v)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	one := encode(uint64(1))
	build := func(extraIn string) []byte {
		list := func(name string, items ...rlp.RawValue) rlp.RawValue {
			if name == extraIn {
				items = append(items, one)
			}
			return encode(items)
		}
		slot := list("slot", one, list("", list("storage change", one, one)))
		account := list("account", encode(common.Address{1}), list("", slot), list("", encode(uint64(2))),
			list("", list("balance change", one, one)),
			list("", list("nonce change", one, one)),
			list("", list("code change", one, encode([]byte{0x60}))))
		return list("", account)
	}

	canonical := build("none")
	decoded, err := DecodeBlockAccessListBytes(canonical)
	if err != nil {
		t.Fatalf("canonical list: %v", err)
	}
	reencoded, err := EncodeBlockAccessListBytes(decoded)
	if err != nil {
		t.Fatal(err)
	}
	if err := decoded.Validate(); err != nil {
		t.Fatalf("the fixture is not a valid list: %v", err)
	}
	if !bytes.Equal(reencoded, canonical) {
		t.Fatalf("the fixture is not canonical: %x re-encodes to %x", canonical, reencoded)
	}
	if canonical[0] >= 0xf8 {
		t.Fatalf("the fixture outgrew a short list: %x", canonical)
	}
	if _, err := DecodeBlockAccessListBytes(append([]byte{0xf8, canonical[0] - 0xc0}, canonical[1:]...)); err == nil {
		t.Fatal("a list length in long form must be rejected")
	}
	for _, name := range []string{"account", "slot", "storage change", "balance change", "nonce change", "code change"} {
		if _, err := DecodeBlockAccessListBytes(build(name)); err == nil {
			t.Fatalf("an extra element in a %s list must be rejected", name)
		}
	}
}

func TestAccountChangesCount(t *testing.T) {
	bal := make(BlockAccessList, 3)
	for i := range bal {
		bal[i].Address[0] = byte(i + 1)
	}
	bal[0].CodeChanges = []*CodeChange{{Index: 1, Bytecode: make([]byte, 32)}}
	enc, err := EncodeBlockAccessListBytes(bal)
	if err != nil {
		t.Fatal(err)
	}
	_, body, _, err := rlp.Split(enc)
	if err != nil {
		t.Fatal(err)
	}
	if uint64(len(body))/minAccountChangesLen <= 3 {
		t.Fatal("the size limit must exceed the entry count, or the count is never checked")
	}
	if got := accountChangesCount(body, uint64(len(body)), nil); got != 3 {
		t.Fatalf("valid list: got %d entries, want 3", got)
	}
	if got := accountChangesCount(nil, uint64(len(body)), nil); got != 0 {
		t.Fatalf("no slice: got %d entries, want 0", got)
	}
	short := bytes.Repeat([]byte{0x01}, 10*minAccountChangesLen)
	if got := accountChangesCount(short, uint64(len(short)), nil); got != 10 {
		t.Fatalf("values shorter than an entry: got %d, want 10", got)
	}
}

func TestDecodeBlockAccessListAllocatesOnce(t *testing.T) {
	bal := make(BlockAccessList, 5)
	for i := range bal {
		bal[i].Address[0] = byte(i + 1)
	}
	enc, err := EncodeBlockAccessListBytes(bal)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeBlockAccessListBytes(enc)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 5 || cap(got) != 5 {
		t.Fatalf("decoded len %d cap %d, want 5 and 5", len(got), cap(got))
	}
}

func TestDecodeBlockAccessListReservesNoMoreThanTheBudget(t *testing.T) {
	body := bytes.Repeat([]byte{0x01}, 2_700_000)
	prefix := make([]byte, rlp.ListPrefixLen(len(body)))
	rlp.EncodeListPrefixToBuf(len(body), prefix)
	enc := bytes.Join([][]byte{prefix, body}, nil)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := DecodeBlockAccessListSidecarForHeader(enc, 0, false)
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("decoded a list the budget does not allow")
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 64*1024 {
		t.Fatalf("a zero budget reserved %d bytes for a malformed list", grew)
	}
}

func TestDecodeBlockAccessListAllocatesPerKindNotPerChange(t *testing.T) {
	bal := make(BlockAccessList, 100)
	for i := range bal {
		bal[i].Address[0] = byte(i + 1)
		bal[i].StorageChanges = []SlotChanges{
			{Slot: accounts.InternKey(common.Hash{1}), Changes: []*StorageChange{{Index: 1, Value: *uint256.NewInt(5)}}},
			{Slot: accounts.InternKey(common.Hash{2}), Changes: []*StorageChange{{Index: 1}, {Index: 2}}},
		}
		bal[i].StorageReads = []common.Hash{{3}, {4}}
		bal[i].BalanceChanges = []*BalanceChange{{Index: 1, Value: *uint256.NewInt(7)}}
		bal[i].NonceChanges = []*NonceChange{{Index: 1, Value: 1}}
		bal[i].CodeChanges = []*CodeChange{{Index: 1, Bytecode: []byte{0x60}}}
	}
	enc, err := EncodeBlockAccessListBytes(bal)
	if err != nil {
		t.Fatal(err)
	}
	var got BlockAccessList
	allocs := testing.AllocsPerRun(10, func() {
		if got, err = DecodeBlockAccessListBytes(enc); err != nil {
			t.Fatal(err)
		}
	})
	if !reflect.DeepEqual(got, bal) {
		t.Fatal("decoded BAL differs from the encoded one")
	}
	if allocs > float64(2*len(bal)) {
		t.Fatalf("decoding %d accounts allocated %v times, want per kind, not per change", len(bal), allocs)
	}
	got[0].BalanceChanges = append(got[0].BalanceChanges, &BalanceChange{Index: 2})
	if got[1].BalanceChanges[0].Index != 1 {
		t.Fatal("appending to one account's changes overwrote the next account")
	}
}

func TestDecodeBlockAccessListChangeArenaReservesNoMoreThanTheBudget(t *testing.T) {
	list := func(body []byte) []byte {
		prefix := make([]byte, rlp.ListPrefixLen(len(body)))
		rlp.EncodeListPrefixToBuf(len(body), prefix)
		return bytes.Join([][]byte{prefix, body}, nil)
	}
	balances := list(bytes.Repeat([]byte{0xc0}, 2_700_000))
	entry := list(bytes.Join([][]byte{{0x94}, make([]byte, 20), {0xc0, 0xc0}, balances, {0xc0, 0xc0}}, nil))
	enc := list(entry)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := DecodeBlockAccessListSidecarForHeader(enc, BalItemCost, false)
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("decoded a malformed balance change")
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 64*1024 {
		t.Fatalf("a one-item budget reserved %d bytes for a malformed change list", grew)
	}
}

// Slots and storage reads are charged to one decode budget, so a malformed list that fills both reserves no more
// than a valid list could hold in total.
func TestDecodeBlockAccessListArenaSlotsAndReadsShareTheBudget(t *testing.T) {
	const items = 100_000
	list := func(body []byte) []byte {
		prefix := make([]byte, rlp.ListPrefixLen(len(body)))
		rlp.EncodeListPrefixToBuf(len(body), prefix)
		return bytes.Join([][]byte{prefix, body}, nil)
	}
	slots := list(bytes.Repeat([]byte{0xc3, 0x80, 0xc1, 0xc0}, items)) // an empty slot key with one change each
	reads := list(bytes.Repeat([]byte{0xc0}, items))
	entry := list(bytes.Join([][]byte{{0x94}, make([]byte, 20), slots, reads, {0xc0, 0xc0, 0xc0}}, nil))
	enc := list(entry)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := DecodeBlockAccessListSidecarForHeader(enc, items*BalItemCost, false)
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("decoded a malformed slot list")
	}
	charged := uint64(max(unsafe.Sizeof(SlotChanges{}), unsafe.Sizeof(common.Hash{})))
	storage := uint64(unsafe.Sizeof(StorageChange{}) + unsafe.Sizeof(uintptr(0)))
	if grew, limit := after.TotalAlloc-before.TotalAlloc, items*(charged+storage)+64*1024; grew > limit {
		t.Fatalf("a %d-item budget reserved %d bytes for slots and reads, more than one budget of items (%d)", items, grew, limit)
	}
}

// A BAL at the budget limit gets every arena sized up front: change records are not charged to the budget, so the
// charged slots and reads must not use up the capacity of the balance and nonce changes.
func TestBlockAccessListArenaAtTheBudgetLimitHoldsEveryChange(t *testing.T) {
	const gasLimit = 60_000_000
	bal, txCount := budgetBlockAccessList(gasLimit)
	enc, err := EncodeBlockAccessListBytes(bal)
	if err != nil {
		t.Fatal(err)
	}
	body, _, err := rlp.SplitList(enc)
	if err != nil {
		t.Fatal(err)
	}
	var slots, reads, storage, balances, nonces int
	for _, a := range bal {
		slots += len(a.StorageChanges)
		reads += len(a.StorageReads)
		for _, sc := range a.StorageChanges {
			storage += len(sc.Changes)
		}
		balances += len(a.BalanceChanges)
		nonces += len(a.NonceChanges)
	}
	arena := newBlockAccessListArena(body, uint64(len(body)), &blockAccessListDecodeBudget{remaining: gasLimit / BalItemCost, maxIndex: uint64(txCount) + 1})
	for _, kind := range []struct {
		name      string
		have, got int
	}{
		{"slots", slots, cap(arena.slots)},
		{"reads", reads, cap(arena.reads)},
		{"storage changes", storage, cap(arena.storage)},
		{"balance changes", balances, cap(arena.balances)},
		{"nonce changes", nonces, cap(arena.nonces)},
	} {
		if kind.got < kind.have {
			t.Errorf("the arena holds %d of %d %s", kind.got, kind.have, kind.name)
		}
	}
}

// A decoded BAL's arenas are freed with the BAL, while the bytecode that the state cache keeps stays alive.
func TestDecodedBlockAccessListArenasAreFreedWithTheBAL(t *testing.T) {
	arenas, code := decodeBudgetBALKeepingCode(t)
	// Conservative stack scanning can keep a dead arena reachable for several GC cycles (https://go.dev/issue/67204).
	deadline := time.Now().Add(5 * time.Second)
	for len(arenas) > 0 {
		runtime.GC()
		maps.DeleteFunc(arenas, func(_ string, alive func() bool) bool { return !alive() })
		if time.Now().After(deadline) {
			break
		}
	}
	for name := range arenas {
		t.Errorf("the %s arena outlives its BAL", name)
	}
	if len(code) != 64 {
		t.Fatal("the kept bytecode changed")
	}
	runtime.KeepAlive(code)
}

// decodeBudgetBALKeepingCode decodes a budget-size BAL and returns weak checks on its arenas and the bytecode a
// consumer keeps; nothing else of the BAL outlives the call.
func decodeBudgetBALKeepingCode(t *testing.T) (map[string]func() bool, []byte) {
	const gasLimit = 60_000_000
	bal, txCount := budgetBlockAccessList(gasLimit)
	bal[0].CodeChanges = []*CodeChange{{Index: 1, Bytecode: bytes.Repeat([]byte{0x60}, 64)}}
	enc, err := EncodeBlockAccessListBytes(bal)
	if err != nil {
		t.Fatal(err)
	}
	sidecar, err := DecodeBlockAccessListSidecarForBlock(enc, gasLimit, txCount, false)
	if err != nil {
		t.Fatal(err)
	}
	decoded := sidecar.BlockAccessList()
	first := &decoded[0]
	return map[string]func() bool{
		"accounts":     weakAlive(unsafe.SliceData(decoded)),
		"slots":        weakAlive(unsafe.SliceData(first.StorageChanges)),
		"storage":      weakAlive(first.StorageChanges[0].Changes[0]),
		"storage ptrs": weakAlive(unsafe.SliceData(first.StorageChanges[0].Changes)),
		"reads":        weakAlive(unsafe.SliceData(first.StorageReads)),
		"balances":     weakAlive(first.BalanceChanges[0]),
		"balance ptrs": weakAlive(unsafe.SliceData(first.BalanceChanges)),
		"nonces":       weakAlive(first.NonceChanges[0]),
		"nonce ptrs":   weakAlive(unsafe.SliceData(first.NonceChanges)),
		"codes":        weakAlive(first.CodeChanges[0]),
		"code ptrs":    weakAlive(unsafe.SliceData(first.CodeChanges)),
	}, first.CodeChanges[0].Bytecode
}

func weakAlive[T any](p *T) func() bool {
	w := weak.Make(p)
	return func() bool { return w.Value() != nil }
}
