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

package sszspecs

import (
	"encoding/json"
	"errors"
	"math/bits"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

type proofCase struct {
	Valid          bool           `json:"valid"`
	TypeDescriptor typeDescriptor `json:"typeDescriptor"`
	Serialized     string         `json:"serialized"`
	Root           string         `json:"root"`
	Path           []pathStep     `json:"path"`
	Index          string         `json:"index"`
	Leaf           *string        `json:"leaf"`
	Branch         []string       `json:"branch"`
}

type pathStep struct {
	Field    *string `json:"field"`
	Position *int    `json:"position"`
	Mixin    *string `json:"mixin"`
}

var errNoErigonProofBuilder = errors.New("no Erigon proof builder for this step")

// maxElementProofLimit keeps ListSSZ.ElementProof, which allocates one leaf per list slot, cheap.
const maxElementProofLimit = 1 << 16

func TestProofFormat(t *testing.T) {
	root := fixturesDir(t)
	proofDir := filepath.Join(root, "proof")
	files, err := filepath.Glob(filepath.Join(proofDir, "*", "*", "*.json"))
	require.NoError(t, err)
	require.Equal(t, 37, len(files), "proof vector count")
	var ran, verified, proved int
	for _, file := range files {
		rel, _ := filepath.Rel(proofDir, file)
		t.Run(filepath.ToSlash(strings.TrimSuffix(rel, ".json")), func(t *testing.T) {
			ran++
			raw, err := os.ReadFile(file)
			require.NoError(t, err)
			var c proofCase
			require.NoError(t, json.Unmarshal(raw, &c))
			v, p := runProofCase(t, &c)
			if v {
				verified++
			}
			if p {
				proved++
			}
		})
	}
	if ran == len(files) {
		require.Equal(t, 32, verified, "cases checked with utils.IsValidMerkleBranch")
		require.Equal(t, 4, proved, "branches rebuilt with Erigon proof builders")
	}
}

func runProofCase(t *testing.T, c *proofCase) (verified, proved bool) {
	n, err := newNode(&c.TypeDescriptor)
	require.NoError(t, err)
	require.NoError(t, n.DecodeSSZStrict(decodeHex(t, c.Serialized), 0))
	root, err := n.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, c.Root, hexValue(root[:]))

	if c.Leaf == nil {
		return false, false
	}
	index, err := strconv.ParseUint(c.Index, 10, 64)
	require.NoError(t, err)

	require.Equal(t, c.Valid, verifyBranch(t, *c.Leaf, c.Branch, index, root), "verifier verdict")
	if !c.Valid {
		return true, false
	}

	branch, err := erigonBranch(n, c.Path)
	if errors.Is(err, errNoErigonProofBuilder) {
		return true, false
	}
	require.NoError(t, err)
	want := make([]string, len(branch))
	for i := range branch {
		want[i] = hexValue(branch[i][:])
	}
	require.Equal(t, c.Branch, want, "Erigon branch")
	return true, true
}

// verifyBranch applies this suite's input checks and leaves the hashing to utils.IsValidMerkleBranch.
func verifyBranch(t *testing.T, leafHex string, branchHex []string, index uint64, root [32]byte) bool {
	depth := bits.Len64(index) - 1
	if depth < 1 || depth != len(branchHex) {
		return false
	}
	leaf, ok := decodeNode(t, leafHex)
	if !ok {
		return false
	}
	branch := make([]common.Hash, len(branchHex))
	for i, s := range branchHex {
		if branch[i], ok = decodeNode(t, s); !ok {
			return false
		}
	}
	return utils.IsValidMerkleBranch(leaf, branch, uint64(depth), index, root)
}

func decodeNode(t *testing.T, s string) (common.Hash, bool) {
	b := decodeHex(t, s)
	if len(b) != 32 {
		return common.Hash{}, false
	}
	return common.Hash(b), true
}

// erigonBranch rebuilds the branch for path, leaf first, using only the proof builders Caplin calls.
func erigonBranch(n node, path []pathStep) ([][32]byte, error) {
	if len(path) == 0 {
		return nil, nil
	}
	step := path[0]
	switch n := n.(type) {
	case *containerNode:
		if step.Field == nil {
			return nil, errNoErigonProofBuilder
		}
		i := fieldIndex(n.desc, *step.Field)
		if i < 0 {
			return nil, errors.New("unknown field " + *step.Field)
		}
		below, err := erigonBranch(n.fields[i], path[1:])
		if err != nil {
			return nil, err
		}
		roots := make([]any, len(n.fields))
		for j, field := range n.fields {
			root, err := field.HashSSZ()
			if err != nil {
				return nil, err
			}
			roots[j] = root[:]
		}
		var level [][32]byte
		if n.desc.Kind == "ProgressiveContainer" {
			for _, bit := range n.desc.ActiveFields {
				if bit != 1 {
					return nil, errNoErigonProofBuilder
				}
			}
			level, err = merkle_tree.ProgressiveContainerProofAll(i, roots...)
		} else {
			level, err = merkle_tree.MerkleProof(int(merkle_tree.GetDepth(uint64(len(roots)))), i, roots...)
		}
		if err != nil {
			return nil, err
		}
		return append(below, level...), nil
	case *listNode:
		if n.progressive || n.elem.isBasic() || step.Position == nil || n.limit > maxElementProofLimit {
			return nil, errNoErigonProofBuilder
		}
		pos := *step.Position
		var below [][32]byte
		if pos < len(n.items) {
			var err error
			if below, err = erigonBranch(n.items[pos], path[1:]); err != nil {
				return nil, err
			}
		} else if len(path) > 1 {
			return nil, errors.New("path continues below a padded element")
		}
		list := solid.NewDynamicListSSZFromList(n.items, int(n.limit))
		return append(below, list.ElementProof(pos)...), nil
	}
	return nil, errNoErigonProofBuilder
}

func fieldIndex(d *typeDescriptor, name string) int {
	for i := range d.Fields {
		if d.Fields[i].Name == name {
			return i
		}
	}
	return -1
}
