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

package pbtfixtures

import (
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
)

type TrieVector struct {
	Name    string `json:"name"`
	Entries []struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	} `json:"entries"`
	Root string `json:"root"`
}

type SpecVectors struct {
	TrieVectors     []TrieVector `json:"trie_vectors"`
	SequenceVectors []struct {
		Seed int `json:"seed"`
		Ops  []struct {
			Op    string `json:"op"`
			Key   string `json:"key"`
			Value string `json:"value"`
		} `json:"ops"`
		RootsAfter []string `json:"roots_after"`
	} `json:"sequence_vectors"`
}

func Spec(t testing.TB) SpecVectors {
	t.Helper()
	v := Load[SpecVectors](t, "eip8297_vectors.json")
	if len(v.TrieVectors) == 0 || len(v.SequenceVectors) == 0 {
		t.Fatal("missing trie or sequence vectors")
	}
	return v
}

type BinaryVectors struct {
	SourceCommit string       `json:"source_commit"`
	TrieRoots    []TrieVector `json:"trie_roots"`
	PBTState     []struct {
		Name     string `json:"name"`
		Accounts map[string]struct {
			Nonce    uint64            `json:"nonce"`
			Balance  string            `json:"balance"`
			Code     string            `json:"code"`
			CodeHash string            `json:"code_hash"`
			Storage  map[string]string `json:"storage"`
		} `json:"accounts"`
		Root string `json:"root"`
	} `json:"pbt_state"`

	Embedding struct {
		Address20       string            `json:"address20"`
		Address32       string            `json:"address32"`
		BasicDataKey    string            `json:"basic_data_key"`
		CodeHashKey     string            `json:"code_hash_key"`
		DelegationKey   string            `json:"delegation_key"`
		StorageSlotKeys map[string]string `json:"storage_slot_keys"`
		CodeChunkKeys   map[string]string `json:"code_chunk_keys"`
		CodeHash        string            `json:"code_hash"`
	} `json:"embedding"`

	ChunkifyCode []struct {
		Name   string   `json:"name"`
		Code   string   `json:"code"`
		Chunks []string `json:"chunks"`
	} `json:"chunkify_code"`

	EncodeBasicData []struct {
		CodeSize uint64 `json:"code_size"`
		Nonce    uint64 `json:"nonce"`
		Balance  string `json:"balance"`
		Encoded  string `json:"encoded"`
	} `json:"encode_basic_data"`
}

func Binary(t testing.TB) BinaryVectors {
	t.Helper()
	v := Load[BinaryVectors](t, "binary_trie_vectors.json")
	if err := v.Validate(); err != nil {
		t.Fatal(err)
	}
	return v
}

func (v *BinaryVectors) Validate() error {
	if v == nil || v.SourceCommit == "" {
		return fmt.Errorf("conformance vectors have no source commit")
	}
	if v.Embedding.Address20 == "" || v.Embedding.Address32 == "" || v.Embedding.BasicDataKey == "" ||
		v.Embedding.CodeHashKey == "" || v.Embedding.DelegationKey == "" || v.Embedding.CodeHash == "" {
		return fmt.Errorf("conformance embedding is empty")
	}
	if len(v.Embedding.StorageSlotKeys) == 0 || len(v.Embedding.CodeChunkKeys) == 0 {
		return fmt.Errorf("conformance embedding collections are empty")
	}
	if len(v.ChunkifyCode) == 0 {
		return fmt.Errorf("conformance chunkify collection is empty")
	}
	if len(v.EncodeBasicData) == 0 {
		return fmt.Errorf("conformance basic-data collection is empty")
	}
	if len(v.TrieRoots) == 0 {
		return fmt.Errorf("conformance trie-roots collection is empty")
	}
	if len(v.PBTState) == 0 {
		return fmt.Errorf("conformance PBT states are empty")
	}
	return nil
}

func Hex(t testing.TB, value string) []byte {
	t.Helper()
	decoded, err := hex.DecodeString(strings.TrimPrefix(value, "0x"))
	if err != nil {
		t.Fatal(err)
	}
	return decoded
}
