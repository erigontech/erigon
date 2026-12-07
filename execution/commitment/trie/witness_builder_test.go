package trie

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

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
	wantRoot := state.Hash()

	retain := NewRetainList(0)
	retain.AddKey([]byte{0x20})
	witness, err := state.ExtractWitness(false, retain)
	require.NoError(t, err)
	rebuilt, err := BuildTrieFromWitness(witness, false)
	require.NoError(t, err)

	_, found := rebuilt.Get([]byte{0x10})
	require.False(t, found)
	value, found := rebuilt.Get([]byte{0x20})
	require.True(t, found)
	require.Equal(t, []byte{0x99}, value)
	require.Equal(t, wantRoot, rebuilt.Hash())
	rebuilt.Reset()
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
	for name, slots := range map[string][]byte{"leaf root": {0x10}, "branch root": {0x10, 0x20}} {
		t.Run(name, func(t *testing.T) {
			state := newEmpty()
			account := accounts.NewAccount()
			state.UpdateAccount([]byte{accountKey}, &account)
			for i, slot := range slots {
				state.Update([]byte{accountKey, slot}, []byte{byte(i + 1)})
			}
			wantStateRoot := state.Hash()
			wantAccount, _ := state.GetAccount([]byte{accountKey})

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
		})
	}
}
