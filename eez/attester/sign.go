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

// Package attester validates a settlement window a composer streams and signs
// its batch's public-inputs hash for a single-signer ECDSA proof system
// (proof-signer SPEC).
package attester

import (
	"crypto/ecdsa"
	"errors"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// signer signs public-inputs hashes for one attester address.
type signer struct {
	key     *ecdsa.PrivateKey
	address common.Address
}

// newSigner returns the signer of key, which must be the attester's and must
// not be the system address: attestation and system transactions are
// separate authorities.
func newSigner(key *ecdsa.PrivateKey, attester common.Address) (*signer, error) {
	if key == nil {
		return nil, errors.New("no attester key")
	}
	address := crypto.PubkeyToAddress(key.PublicKey)
	switch {
	case systemtx.IsSystemSender(accounts.InternAddress(address)):
		return nil, errors.New("the attester key is the system address's")
	case address != attester:
		return nil, fmt.Errorf("the attester key is %x's, not the attester %x's", address, attester)
	}
	return &signer{key: key, address: address}, nil
}

// sign returns r‖s‖v over the raw hash, s in the lower half of the curve
// order and v 27 or 28, as ECDSAProofSystem recovers it.
func (s *signer) sign(hash common.Hash) ([]byte, error) {
	sig, err := crypto.Sign(hash[:], s.key)
	if err != nil {
		return nil, err
	}
	sig[64] += 27
	return sig, nil
}

// publicInputsHash is the hash the one proof system of b verifies for
// rollupID under vkey, the manager's custom data of b being custom: keccak256
// of the shared input and keccak256(abi.encode(0, rollupID, vkey)).
func publicInputsHash(b *protocol.ProofSystemBatch, rollupID uint64, vkey common.Hash, custom []byte) (common.Hash, error) {
	if len(b.ProofSystems) != 1 || len(b.RollupIDsWithProofSystems) != 1 || b.RollupIDsWithProofSystems[0].RollupID != rollupID ||
		!slices.Equal(b.RollupIDsWithProofSystems[0].ProofSystemIndexes, []uint64{0}) {
		return common.Hash{}, errors.New("not a batch of one rollup under one proof system")
	}
	p, err := protocol.NewPublicInputs(b, nil, [][]byte{custom}, [][]common.Hash{{vkey}}, common.Address{})
	if err != nil {
		return common.Hash{}, err
	}
	hashes, err := p.ProofSystemHashes(1)
	if err != nil {
		return common.Hash{}, err
	}
	return hashes[0], nil
}
