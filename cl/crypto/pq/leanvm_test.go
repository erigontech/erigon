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

package pq

import (
	_ "embed"
	"encoding/binary"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"
)

func TestProtocolVersion(t *testing.T) {
	require.Equal(t, uint32(9), leanpq.ProtocolVersion())
}

func signXMSS(t *testing.T, seed byte, message [MessageSize]byte, leaf uint32) ([XMSSPublicKeySize]byte, leanpq.XmssSignature) {
	t.Helper()
	key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{seed}, leaf, leaf)
	require.NoError(t, err)
	defer key.Close()
	publicKey, err := key.PublicKey()
	require.NoError(t, err)
	signature, err := key.Sign(message, leaf)
	require.NoError(t, err)
	return publicKey, signature
}

func TestXMSSVerify(t *testing.T) {
	const leaf = 0x01020304
	message := [MessageSize]byte{42}
	key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{1}, leaf, leaf+1)
	require.NoError(t, err)
	defer key.Close()
	publicKey, err := key.PublicKey()
	require.NoError(t, err)
	for _, l := range []uint32{leaf, leaf + 1} {
		sig, err := key.Sign(message, l)
		require.NoError(t, err)
		require.NoError(t, XMSSVerify(publicKey, message, sig[:]))
	}
}

type xmssReferenceCase struct {
	name   string
	accept bool
	leaf   uint32
	fields [3][]byte
}

//go:embed testdata/xmss_reference.hex
var xmssReference string

func readXMSSReference(t *testing.T, reference string) []xmssReferenceCase {
	t.Helper()
	var cases []xmssReferenceCase
	reference = strings.ReplaceAll(reference, "\r\n", "\n")
	for lineNumber, line := range strings.Split(reference, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.Split(line, " ")
		fieldCount := 6
		if len(parts) > 3 {
			_, isPatch := strings.CutPrefix(parts[3], "@")
			if isPatch {
				fieldCount = 7
			}
		}
		require.Len(t, parts, fieldCount, "line %d", lineNumber+1)
		leaf, err := strconv.ParseUint(parts[2], 10, 32)
		require.NoError(t, err, "line %d", lineNumber+1)

		fields := [3][]byte{}
		if baseName, isPatch := strings.CutPrefix(parts[3], "@"); isPatch {
			base := -1
			for i := range cases {
				if cases[i].name == baseName {
					base = i
					break
				}
			}
			require.NotEqual(t, -1, base, "line %d", lineNumber+1)
			for i := range fields {
				fields[i] = slices.Clone(cases[base].fields[i])
			}
			for i, patch := range parts[4:] {
				if patch == "-" {
					continue
				}
				for change := range strings.SplitSeq(patch, ",") {
					changeParts := strings.SplitN(change, ":", 2)
					require.Len(t, changeParts, 2, "line %d", lineNumber+1)
					offset, err := strconv.ParseUint(changeParts[0], 16, 64)
					require.NoError(t, err, "line %d", lineNumber+1)
					patchBytes, err := hex.DecodeString(changeParts[1])
					require.NoError(t, err, "line %d", lineNumber+1)
					require.LessOrEqual(t, int(offset)+len(patchBytes), len(fields[i]), "line %d", lineNumber+1)
					copy(fields[i][int(offset):], patchBytes)
				}
			}
		} else {
			for i := range fields {
				fields[i], err = hex.DecodeString(parts[3+i])
				require.NoError(t, err, "line %d", lineNumber+1)
			}
		}

		cases = append(cases, xmssReferenceCase{
			name:   parts[0],
			accept: parts[1] == "accept",
			leaf:   uint32(leaf),
			fields: fields,
		})
	}
	return cases
}

func TestXMSSReferenceLineEndings(t *testing.T) {
	lf := strings.ReplaceAll(xmssReference, "\r\n", "\n")
	crlf := strings.ReplaceAll(lf, "\n", "\r\n")
	require.Equal(t, readXMSSReference(t, lf), readXMSSReference(t, crlf))
}

func TestXMSSVerifyReference(t *testing.T) {
	cases := readXMSSReference(t, xmssReference)
	accepts := 0
	for _, tc := range cases {
		if tc.accept {
			accepts++
		}
		t.Run(tc.name, func(t *testing.T) {
			var publicKey [XMSSPublicKeySize]byte
			var message [MessageSize]byte
			require.Len(t, tc.fields[0], len(publicKey))
			require.Len(t, tc.fields[1], len(message))
			require.Len(t, tc.fields[2], XMSSSignatureSize-4)
			copy(publicKey[:], tc.fields[0])
			copy(message[:], tc.fields[1])

			signature := make([]byte, 4+len(tc.fields[2]))
			binary.LittleEndian.PutUint32(signature, tc.leaf)
			copy(signature[4:], tc.fields[2])
			if tc.accept {
				require.NoError(t, XMSSVerify(publicKey, message, signature))
			} else {
				require.Error(t, XMSSVerify(publicKey, message, signature))
			}
		})
	}
	require.Equal(t, 32, len(cases))
	require.Equal(t, 5, accepts)
	require.Equal(t, 27, len(cases)-accepts)
}

func TestXMSSRejects(t *testing.T) {
	message := [MessageSize]byte{42}
	publicKey, sig := signXMSS(t, 1, message, 7)
	otherKey := publicKey
	otherKey[0] ^= 1
	otherLeaf := sig
	otherLeaf[0] ^= 1

	for _, tc := range []struct {
		name      string
		publicKey [XMSSPublicKeySize]byte
		message   [MessageSize]byte
		signature []byte
	}{
		{"wrong message", publicKey, [MessageSize]byte{43}, sig[:]},
		{"wrong public key", otherKey, message, sig[:]},
		{"changed leaf index", publicKey, message, otherLeaf[:]},
		{"short signature", publicKey, message, sig[:len(sig)-1]},
		{"long signature", publicKey, message, append(sig[:], 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, XMSSVerify(tc.publicKey, tc.message, tc.signature))
		})
	}
}

func TestVRFVerify(t *testing.T) {
	key, err := leanpq.VrfKeyFromSeedPruned([32]byte{2}, 0, 4)
	require.NoError(t, err)
	defer key.Close()

	root, err := key.Root()
	require.NoError(t, err)
	proof, err := key.Proof(2)
	require.NoError(t, err)
	require.NoError(t, VRFVerify(root, 2, proof[:]))
	require.Error(t, VRFVerify(root, 3, proof[:]))
	require.Error(t, VRFVerify(root, 2, proof[:len(proof)-1]))
	require.Error(t, VRFVerify(root, 2, append(proof[:], 0)))

	otherRoot := root
	otherRoot[0] ^= 1
	require.Error(t, VRFVerify(otherRoot, 2, proof[:]))

	tampered := slices.Clone(proof[:])
	tampered[len(tampered)-1] ^= 1
	require.Error(t, VRFVerify(root, 2, tampered))
}

func TestVRFVerifySpecVector(t *testing.T) {
	proof := make([]byte, VRFProofSize)
	for i := range proof {
		proof[i] = byte(i/VRFRootSize + 1)
	}
	rootBytes, err := hex.DecodeString("bd7df4a4bc473e5b811ecadeaa4dd615394328f8f3690125265f82bd35a1961d08a1b8bec49ad510")
	require.NoError(t, err)
	root := [VRFRootSize]byte(rootBytes)
	require.NoError(t, VRFVerify(root, 0x2AAAAAAB, proof))
	require.Error(t, VRFVerify(root, 0x2AAAAAAA, proof))
}

func TestAggregateVerify(t *testing.T) {
	messages := [][MessageSize]byte{{1}, {2}, {3}}
	signed := make([]leanpq.XmssSignedMessage, len(messages))
	claims := make([]Claim, len(messages))
	for i, message := range messages {
		publicKey, signature := signXMSS(t, byte(i+1), message, 0)
		signed[i] = leanpq.XmssSignedMessage{PublicKey: publicKey, Message: message, Signature: signature}
		claims[i] = Claim{PublicKey: publicKey, Message: message}
	}

	aggregate, err := leanpq.AggregateSignatures(nil, signed, nil)
	require.NoError(t, err)
	defer aggregate.Close()
	proof, err := aggregate.Bytes()
	require.NoError(t, err)

	require.NoError(t, AggregateVerify(claims, proof))

	t.Run("trailing byte", func(t *testing.T) {
		require.Error(t, AggregateVerify(claims, append(proof, 0)))
	})

	tampered := slices.Clone(proof)
	tampered[len(tampered)/2] ^= 1
	require.Error(t, AggregateVerify(claims, tampered))

	differentClaims := slices.Clone(claims)
	differentClaims[0].Message[MessageSize-1]++
	require.Error(t, AggregateVerify(differentClaims, proof))

	t.Run("changed public key", func(t *testing.T) {
		changed := slices.Clone(claims)
		changed[0].PublicKey[0] ^= 1
		require.Error(t, AggregateVerify(changed, proof))
	})
	t.Run("repeated claim counts once", func(t *testing.T) {
		repeatedClaims := slices.Concat(claims, claims[:1])
		require.NoError(t, AggregateVerify(repeatedClaims, proof))
	})
	t.Run("missing claim", func(t *testing.T) {
		require.Error(t, AggregateVerify(claims[:len(claims)-1], proof))
	})
	t.Run("extra claim", func(t *testing.T) {
		seed := byte(len(messages) + 1)
		message := [MessageSize]byte{seed}
		publicKey, _ := signXMSS(t, seed, message, 0)
		extra := Claim{PublicKey: publicKey, Message: message}
		require.Error(t, AggregateVerify(slices.Concat(claims, []Claim{extra}), proof))
	})

	overSize := make([]byte, 1048576+1)
	err = AggregateVerify(claims, overSize)
	require.ErrorContains(t, err, "aggregate proof length")

	t.Run("proof at the size limit", func(t *testing.T) {
		err := AggregateVerify(claims, make([]byte, MaxSTARKProofSize))
		require.Error(t, err)
		require.NotContains(t, err.Error(), "aggregate proof length")
	})

	t.Run("no claims and empty proof", func(t *testing.T) {
		require.NoError(t, AggregateVerify(nil, nil))
		require.NoError(t, AggregateVerify([]Claim{}, []byte{}))
	})
	t.Run("no claims and a proof", func(t *testing.T) {
		require.Error(t, AggregateVerify(nil, proof))
	})
	t.Run("claims and empty proof", func(t *testing.T) {
		require.Error(t, AggregateVerify(claims, nil))
	})
}
