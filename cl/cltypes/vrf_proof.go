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

package cltypes

import (
	"encoding/json"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common/hexutil"
)

// VRFProof is a VRF secret followed by its Merkle branch. From PQ it takes the randao_reveal position of the body.
type VRFProof [clparams.VRFProofSize]byte

func (p *VRFProof) HashSSZ() ([32]byte, error) {
	const size = clparams.VRFProofChunkSize
	const count = clparams.VRFProofSize / size
	roots := make([][32]byte, count, count+1)
	for i := range roots {
		root, err := merkle_tree.BytesRoot(p[i*size : (i+1)*size])
		if err != nil {
			return [32]byte{}, err
		}
		roots[i] = root
	}
	return merkle_tree.MerkleizeVector(roots, count)
}

// MarshalJSON writes the proof as a list of hex chunks, as the spec type is a vector of chunks.
func (p *VRFProof) MarshalJSON() ([]byte, error) {
	chunks := make([]hexutil.Bytes, len(p)/clparams.VRFProofChunkSize)
	for i := range chunks {
		chunks[i] = p[i*clparams.VRFProofChunkSize : (i+1)*clparams.VRFProofChunkSize]
	}
	return json.Marshal(chunks)
}

func (p *VRFProof) UnmarshalJSON(buf []byte) error {
	var chunks []hexutil.Bytes
	if err := json.Unmarshal(buf, &chunks); err != nil {
		return err
	}
	if len(chunks) != len(p)/clparams.VRFProofChunkSize {
		return fmt.Errorf("VRF proof has %d chunks, want %d", len(chunks), len(p)/clparams.VRFProofChunkSize)
	}
	for i, chunk := range chunks {
		if len(chunk) != clparams.VRFProofChunkSize {
			return fmt.Errorf("VRF proof chunk %d has %d bytes, want %d", i, len(chunk), clparams.VRFProofChunkSize)
		}
		copy(p[i*clparams.VRFProofChunkSize:], chunk)
	}
	return nil
}
