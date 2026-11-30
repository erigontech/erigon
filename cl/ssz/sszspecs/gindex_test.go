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
	"github.com/erigontech/erigon/common/clonable"
	"github.com/erigontech/erigon/common/crypto"
)

type gindexCase struct {
	Valid          bool              `json:"valid"`
	TypeDescriptor typeDescriptor    `json:"typeDescriptor"`
	Path           []json.RawMessage `json:"path"`
	Gindex         string            `json:"gindex"`
}

// TestGindexFormatWithErigonProvers checks that the branches Caplin's proof builders build sit at the
// generalized index the vectors give. Every node gets a distinct root, so a branch built for
// another position cannot verify.
func TestGindexFormatWithErigonProvers(t *testing.T) {
	root := fixturesDir(t)
	gindexDir := filepath.Join(root, "ssz_gindex")
	files, err := filepath.Glob(filepath.Join(gindexDir, "*", "valid", "*.json"))
	require.NoError(t, err)
	require.Equal(t, 50, len(files), "gindex vector count")
	var ran, proved int
	for _, file := range files {
		rel, _ := filepath.Rel(gindexDir, file)
		t.Run(filepath.ToSlash(strings.TrimSuffix(rel, ".json")), func(t *testing.T) {
			ran++
			raw, err := os.ReadFile(file)
			require.NoError(t, err)
			var c gindexCase
			require.NoError(t, json.Unmarshal(raw, &c))
			gindex, err := strconv.ParseUint(c.Gindex, 10, 64)
			require.NoError(t, err)
			leaf, branch, root, err := syntheticBranch(&c.TypeDescriptor, c.Path, 1)
			if errors.Is(err, errNoErigonProofBuilder) {
				return
			}
			require.NoError(t, err)
			proved++
			require.Len(t, branch, bits.Len64(gindex)-1, "branch length")
			hashes := make([]common.Hash, len(branch))
			for i := range branch {
				hashes[i] = branch[i]
			}
			require.True(t, utils.IsValidMerkleBranch(leaf, hashes, uint64(len(branch)), gindex, root), "branch does not verify at gindex %d", gindex)
		})
	}
	if ran == len(files) {
		require.Equal(t, 11, proved, "cases checked with Erigon proof builders")
	}
}

func syntheticRoot(seed uint64, i int) [32]byte {
	var b [16]byte
	copy(b[:8], strconv.AppendUint(nil, seed, 16))
	copy(b[8:], strconv.AppendInt(nil, int64(i), 16))
	return crypto.Sha256(b[:])
}

// syntheticBranch returns the leaf at path, its branch and the root of d, with every node
// below the path replaced by a distinct synthetic root.
func syntheticBranch(d *typeDescriptor, path []json.RawMessage, seed uint64) (leaf [32]byte, branch [][32]byte, root [32]byte, err error) {
	if len(path) == 0 {
		leaf = syntheticRoot(seed, -1)
		return leaf, nil, leaf, nil
	}
	switch d.Kind {
	case "Container", "ProgressiveContainer":
		var name string
		if json.Unmarshal(path[0], &name) != nil {
			return leaf, nil, root, errNoErigonProofBuilder
		}
		i := fieldIndex(d, name)
		if i < 0 {
			return leaf, nil, root, errors.New("unknown field " + name)
		}
		var childRoot [32]byte
		if leaf, branch, childRoot, err = syntheticBranch(&d.Fields[i].Type, path[1:], seed*64+uint64(i)+1); err != nil {
			return leaf, nil, root, err
		}
		roots := make([]any, len(d.Fields))
		for j := range roots {
			r := syntheticRoot(seed, j)
			if j == i {
				r = childRoot
			}
			roots[j] = r[:]
		}
		var level [][32]byte
		if d.Kind == "ProgressiveContainer" {
			for _, bit := range d.ActiveFields {
				if bit != 1 {
					return leaf, nil, root, errNoErigonProofBuilder
				}
			}
			if level, err = merkle_tree.ProgressiveContainerProofAll(i, roots...); err != nil {
				return leaf, nil, root, err
			}
			root, err = merkle_tree.ProgressiveContainerRootAll(roots...)
		} else {
			if level, err = merkle_tree.MerkleProof(int(merkle_tree.GetDepth(uint64(len(roots)))), i, roots...); err != nil {
				return leaf, nil, root, err
			}
			root, err = merkle_tree.HashTreeRoot(roots...)
		}
		return leaf, append(branch, level...), root, err
	case "List":
		var pos int
		if json.Unmarshal(path[0], &pos) != nil || d.ElementType.isBasic() || d.Limit == nil || *d.Limit > maxElementProofLimit {
			return leaf, nil, root, errNoErigonProofBuilder
		}
		var childRoot [32]byte
		if leaf, branch, childRoot, err = syntheticBranch(d.ElementType, path[1:], seed*64+1); err != nil {
			return leaf, nil, root, err
		}
		items := make([]fixedRoot, pos+1)
		for j := range items {
			items[j] = fixedRoot(syntheticRoot(seed, j))
		}
		items[pos] = fixedRoot(childRoot)
		list := solid.NewDynamicListSSZFromList(items, int(*d.Limit))
		if root, err = list.HashSSZ(); err != nil {
			return leaf, nil, root, err
		}
		return leaf, append(branch, list.ElementProof(pos)...), root, nil
	}
	return leaf, nil, root, errNoErigonProofBuilder
}

// fixedRoot is a list element that hashes to a given root.
type fixedRoot [32]byte

func (r fixedRoot) HashSSZ() ([32]byte, error)            { return r, nil }
func (r fixedRoot) EncodeSSZ(dst []byte) ([]byte, error)  { return append(dst, r[:]...), nil }
func (fixedRoot) EncodingSizeSSZ() int                    { return 32 }
func (fixedRoot) Static() bool                            { return true }
func (fixedRoot) Clone() clonable.Clonable                { return fixedRoot{} }
func (fixedRoot) DecodeSSZ(buf []byte, version int) error { return errors.New("not decodable") }
