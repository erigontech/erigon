package trie

import (
	"bytes"
	"math/big"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/commitment/witness/opstream"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestBlockWitness(t *testing.T) {
	tr := newEmpty()
	tr.Update([]byte("ABCD0001"), []byte("val1"))
	tr.Update([]byte("ABCE0002"), []byte("val2"))

	rl := NewRetainList(2)
	rl.AddKey([]byte("ABCD0001"))

	bwb := NewWitnessBuilder(tr.RootNode, false)

	hr := newHasher(false)
	defer returnHasherToPool(hr)

	var w *opstream.Witness
	var err error
	if w, err = bwb.Build(&MerklePathLimiter{rl, hr.hash}); err != nil {
		t.Errorf("Could not make block witness: %v", err)
	}

	tr1, err := BuildTrieFromWitness(w, false)
	if err != nil {
		t.Errorf("Could not restore trie from the block witness: %v", err)
	}
	if tr.Hash() != tr1.Hash() {
		t.Errorf("Reconstructed block witness has different root hash than source trie")
	}

	expected := []byte("val1")
	got, _ := tr1.Get([]byte("ABCD0001"))
	if !bytes.Equal(got, expected) {
		t.Errorf("unexpected value: %x (expected %x)", got, expected)
	}
}

func TestBlockWitnessBlindedBranch(t *testing.T) {
	state := newEmpty()
	state.Update([]byte{0x10}, bytes.Repeat([]byte{0x01}, 40))
	state.Update([]byte{0x11}, []byte{0x02})
	state.Update([]byte{0x20}, []byte{0x99})
	// The extra shared nibbles put an extension above this blinded branch.
	state.Update([]byte{0x30, 0x00}, bytes.Repeat([]byte{0x03}, 40))
	state.Update([]byte{0x30, 0x01}, []byte{0x04})
	wantRoot := state.Hash()

	retain := NewRetainList(0)
	retain.AddKey([]byte{0x20})
	witness, err := state.ExtractWitness(false, retain)
	require.NoError(t, err)
	var extensionAboveHash bool
	for i := 1; i < len(witness.Operators); i++ {
		_, hash := witness.Operators[i-1].(*opstream.OperatorHash)
		_, extension := witness.Operators[i].(*opstream.OperatorExtension)
		if hash && extension {
			extensionAboveHash = true
			break
		}
	}
	require.True(t, extensionAboveHash, "expected an extension above a hash-only child")

	rebuilt, err := BuildTrieFromWitness(witness, false)
	require.NoError(t, err)

	_, found := rebuilt.Get([]byte{0x10})
	require.False(t, found)
	_, found = rebuilt.Get([]byte{0x30, 0x00})
	require.False(t, found)
	value, found := rebuilt.Get([]byte{0x20})
	require.True(t, found)
	require.Equal(t, []byte{0x99}, value)
	require.Equal(t, wantRoot, rebuilt.Hash())
	rebuilt.Reset()
	require.Equal(t, wantRoot, rebuilt.Hash())
}

func TestBlockWitnessEmbeddedRoot(t *testing.T) {
	state := newEmpty()
	state.Update([]byte{0x10}, []byte{0x01})
	state.Update([]byte{0x20}, []byte{0x02})
	wantRoot := state.Hash()

	witness, err := state.ExtractWitness(false, nil)
	require.NoError(t, err)
	rebuilt, err := BuildTrieFromWitness(witness, false)
	require.NoError(t, err)

	ref := rebuilt.RootNode.reference()
	require.NotEmpty(t, ref)
	require.Less(t, len(ref), length.Hash)
	require.Equal(t, wantRoot, rebuilt.Hash())
}

func TestBlockWitnessAccount(t *testing.T) {
	tr := newEmpty()

	account := accounts.NewAccount()
	account.Balance.SetUint64(1 * 1000 * 1000)

	tr.UpdateAccount([]byte("ABCD0001"), &account)

	rl := NewRetainList(2)
	rl.AddKey([]byte("ABCD0001"))

	bwb := NewWitnessBuilder(tr.RootNode, false)

	hr := newHasher(false)
	defer returnHasherToPool(hr)

	var w *opstream.Witness
	var err error
	if w, err = bwb.Build(&MerklePathLimiter{rl, hr.hash}); err != nil {
		t.Errorf("Could not make block witness: %v", err)
	}

	trBin1, err := BuildTrieFromWitness(w, false)
	if err != nil {
		t.Errorf("Could not restore trie from the block witness: %v", err)
	}
	if tr.Hash() != trBin1.Hash() {
		t.Errorf("Reconstructed block witness has different root hash than source trie")
	}

	got, _ := trBin1.GetAccount([]byte("ABCD0001"))
	if !account.Equals(got) {
		t.Errorf("received account is not equal to the initial one")
	}
}

func TestBlockWitnessEmbeddedStorageRoot(t *testing.T) {
	const accountKey = 0xab
	for name, tc := range map[string]struct {
		slots []byte
		code  []byte
	}{
		"leaf root":   {slots: []byte{0x10}},
		"branch root": {slots: []byte{0x10, 0xf0}, code: []byte{0x60, 0x00}},
	} {
		t.Run(name, func(t *testing.T) {
			state := newEmpty()
			account := accounts.NewAccount()
			account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(tc.code))
			state.UpdateAccount([]byte{accountKey}, &account)
			if tc.code != nil {
				require.NoError(t, state.UpdateAccountCode([]byte{accountKey}, tc.code))
			}
			for i, slot := range tc.slots {
				state.Update([]byte{accountKey, slot}, []byte{byte(i + 1)})
			}
			wantStateRoot := state.Hash()
			wantAccount, _ := state.GetAccount([]byte{accountKey})
			nodes, err := state.RLPEncode()
			require.NoError(t, err)
			require.True(t, slices.ContainsFunc(nodes, func(node []byte) bool {
				return len(node) < length.Hash && crypto.Keccak256Hash(node) == wantAccount.Root
			}), "expected the storage root to encode to fewer than 32 bytes")

			witness, err := state.ExtractWitness(false, nil)
			if err != nil {
				t.Fatal(err)
			}
			rebuilt, err := BuildTrieFromWitness(witness, false)
			if err != nil {
				t.Fatal(err)
			}

			gotAccount, ok := rebuilt.GetAccount([]byte{accountKey})
			if !ok || gotAccount == nil {
				t.Fatal("missing account in rebuilt trie")
			}
			if gotAccount.Root != wantAccount.Root {
				t.Errorf("storage root = %x, want %x", gotAccount.Root, wantAccount.Root)
			}
			if got := rebuilt.Hash(); got != wantStateRoot {
				t.Errorf("state root = %x, want %x", got, wantStateRoot)
			}
			for i, slot := range tc.slots {
				value, found := rebuilt.Get([]byte{accountKey, slot})
				require.True(t, found, "slot %x", slot)
				require.Equal(t, []byte{byte(i + 1)}, value, "slot %x", slot)
			}
			code, found := rebuilt.GetAccountCode([]byte{accountKey})
			require.True(t, found)
			require.Equal(t, tc.code, code)
		})
	}
}

func TestBlockWitnessCodeWithoutStorage(t *testing.T) {
	accountKey := []byte{0xab}
	code := []byte{0x60, 0x00}
	state := newEmpty()
	account := accounts.NewAccount()
	account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(code))
	state.UpdateAccount(accountKey, &account)
	require.NoError(t, state.UpdateAccountCode(accountKey, code))
	wantRoot := state.Hash()

	retain := NewRetainList(0)
	retain.AddKey(accountKey)
	for _, tc := range []struct {
		name     string
		retain   RetainDecider
		wantCode []byte
	}{
		{"full code", nil, code},
		{"blinded code", retain, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			witness, err := state.ExtractWitness(false, tc.retain)
			require.NoError(t, err)
			rebuilt, err := BuildTrieFromWitness(witness, false)
			require.NoError(t, err)
			require.Equal(t, wantRoot, rebuilt.Hash())

			gotCode, resolved := rebuilt.GetAccountCode(accountKey)
			require.Equal(t, tc.wantCode != nil, resolved)
			require.Equal(t, tc.wantCode, gotCode)
			size, resolved := rebuilt.GetAccountCodeSize(accountKey)
			require.True(t, resolved)
			require.Equal(t, len(code), size)
			slot, resolved := rebuilt.Get(append(accountKey, 0x10))
			require.True(t, resolved)
			require.Nil(t, slot)
		})
	}
}

func TestBlockWitnessEmptyTrie(t *testing.T) {
	witness, err := newEmpty().ExtractWitness(false, nil)
	require.NoError(t, err)
	require.Empty(t, witness.Operators)
	rebuilt, err := BuildTrieFromWitness(witness, false)
	require.NoError(t, err)
	require.Equal(t, empty.RootHash, rebuilt.Hash())
	value, resolved := rebuilt.Get([]byte{0x10})
	require.True(t, resolved)
	require.Nil(t, value)
}

func TestBuildTrieFromWitnessRejectsMalformedOperators(t *testing.T) {
	for name, operators := range map[string][]opstream.WitnessOperator{
		"unknown operator":  {nil},
		"empty branch mask": {&opstream.OperatorBranch{}},
		"branch missing one of two children": {
			&opstream.OperatorHash{},
			&opstream.OperatorBranch{Mask: 0b11},
		},
		"extension without a child": {&opstream.OperatorExtension{Key: []byte{1}}},
		"extension above a leaf": {
			&opstream.OperatorLeafValue{Key: []byte{1, 16}, Value: []byte{1}},
			&opstream.OperatorExtension{Key: []byte{1}},
		},
		"account missing code": {
			&opstream.OperatorEmptyRoot{},
			&opstream.OperatorLeafAccount{Key: []byte{1, 16}, Balance: new(big.Int), HasCode: true, HasStorage: true},
		},
		"account with a leaf in the code slot": {
			&opstream.OperatorLeafValue{Key: []byte{1, 16}, Value: []byte{1}},
			&opstream.OperatorEmptyRoot{},
			&opstream.OperatorLeafAccount{Key: []byte{1, 16}, Balance: new(big.Int), HasCode: true, HasStorage: true},
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := BuildTrieFromWitness(opstream.NewWitness(operators), false)
			require.Error(t, err)
		})
	}
}
