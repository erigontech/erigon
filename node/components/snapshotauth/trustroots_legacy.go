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

package snapshotauth

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/p2p/enode"
)

// legacyFingerprint reproduces the datadir pin as it was computed when a
// trust root was a key rather than an identity: roots sorted by key,
// each emitted as kind(1) || len(key)(1) || key, with kind 0 for did:key
// and 1 for every other spelling.
//
// It exists only so a datadir written under that scheme still opens.
// Nothing new consults it, and it goes when no such datadir remains.
func legacyFingerprint(spec string) ([32]byte, error) {
	type legacyRoot struct {
		kind byte
		pub  []byte
	}
	var roots []legacyRoot
	for raw := range strings.SplitSeq(spec, ",") {
		elem := strings.TrimSpace(raw)
		if elem == "" {
			continue
		}
		switch {
		case strings.HasPrefix(elem, "did:key:"):
			pub, err := didKeyPubkey(elem)
			if err != nil {
				return [32]byte{}, err
			}
			roots = append(roots, legacyRoot{kind: 0, pub: pub})
		case strings.HasPrefix(elem, "did:"):
			return [32]byte{}, fmt.Errorf("no legacy pin covers %q", elem)
		case strings.HasPrefix(elem, "enr:"), strings.HasPrefix(elem, "enode://"):
			n, err := enode.Parse(enode.ValidSchemes, elem)
			if err != nil {
				return [32]byte{}, err
			}
			pub := n.Pubkey()
			if pub == nil {
				return [32]byte{}, fmt.Errorf("node record carries no secp256k1 key")
			}
			roots = append(roots, legacyRoot{kind: 1, pub: crypto.CompressPubkey(pub)})
		default:
			pub, err := hex.DecodeString(strings.TrimPrefix(elem, "0x"))
			if err != nil {
				return [32]byte{}, err
			}
			if err := validateCompressedPubkey(pub); err != nil {
				return [32]byte{}, err
			}
			roots = append(roots, legacyRoot{kind: 1, pub: pub})
		}
	}
	sort.Slice(roots, func(i, j int) bool {
		if c := bytes.Compare(roots[i].pub, roots[j].pub); c != 0 {
			return c < 0
		}
		return roots[i].kind < roots[j].kind
	})
	h := sha256.New()
	for _, r := range roots {
		h.Write([]byte{r.kind, byte(len(r.pub))})
		h.Write(r.pub)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out, nil
}
