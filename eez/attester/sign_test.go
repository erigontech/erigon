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

package attester

import (
	"bytes"
	"crypto/ecdsa"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/eez/protocol"
)

// devnetAttesterKey is Hardhat development account 1, the proof signer key
// of the eez-rollup0 Kurtosis devnet (testing/kurtosis/ci-args.yaml); for
// private networks only.
const devnetAttesterKey = "59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d"

func devnetKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := crypto.HexToECDSA(devnetAttesterKey)
	require.NoError(t, err)
	return key
}

func devnetSigner(t *testing.T) *signer {
	t.Helper()
	key := devnetKey(t)
	s, err := newSigner(key, common.HexToAddress("0x70997970C51812dc3A010C7d01b50e0d17dc79C8"))
	require.NoError(t, err)
	return s
}

// TestSignMinedProofs recomputes the public-inputs hash of every recorded
// settlement and signs it with the devnet attester key: the hash must be the
// reference signer's, the shared input L1's BatchPosted one where recorded,
// and the signature the mined proof byte for byte (both signers use RFC 6979
// nonces).
func TestSignMinedProofs(t *testing.T) {
	s := devnetSigner(t)
	for _, name := range settledWindows {
		t.Run(name, func(t *testing.T) {
			w := loadWindow(t, name)
			b := w.batch(t)
			custom, err := protocol.SettlementCustomData(b.BlockNumber, w.terminal().Time, w.oracle.L1ParentHash)
			require.NoError(t, err)
			p, err := protocol.NewPublicInputs(b, nil, [][]byte{custom}, [][]common.Hash{{w.vkey()}}, common.Address{})
			require.NoError(t, err)
			if w.shared != (common.Hash{}) {
				require.Equal(t, w.shared, p.SharedHash(), "BatchPosted.sharedPublicInput")
			}
			hash, err := publicInputsHash(b, w.oracle.RollupID, w.vkey(), custom)
			require.NoError(t, err)
			require.Equal(t, w.publicInputsHash, hash)
			sig, err := s.sign(hash)
			require.NoError(t, err)
			require.Equal(t, common.Bytes2Hex(w.minedProof), common.Bytes2Hex(sig))
		})
	}
}

func TestNewSignerRefusesForeignKeys(t *testing.T) {
	key := devnetKey(t)
	_, err := newSigner(key, common.HexToAddress("0x3C44CdDdB6a900fa2b585dd299e03d12FA4293BC"))
	require.ErrorContains(t, err, "not the attester")
	_, err = newSigner(nil, common.Address{})
	require.Error(t, err)
}

func TestSignIsLowS(t *testing.T) {
	s := devnetSigner(t)
	for i := range 64 {
		hash := crypto.Keccak256Hash([]byte{byte(i)})
		sig, err := s.sign(hash)
		require.NoError(t, err)
		require.Len(t, sig, 65)
		require.Contains(t, []byte{27, 28}, sig[64])
		r, sv := new(uint256.Int).SetBytes(sig[:32]), new(uint256.Int).SetBytes(sig[32:64])
		require.True(t, crypto.TransactionSignatureIsValid(sig[64]-27, r, sv, false))
		pub, err := crypto.SigToPub(hash[:], append(bytes.Clone(sig[:64]), sig[64]-27))
		require.NoError(t, err)
		require.Equal(t, s.address, crypto.PubkeyToAddress(*pub))
	}
}
