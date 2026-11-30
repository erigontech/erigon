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
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	"github.com/mr-tron/base58"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/p2p/enode"
)

// didKeySecp256k1Prefix is the secp256k1-pub multicodec (0xe7) in
// unsigned-varint form, the leading bytes of a did:key payload for a
// secp256k1 public key.
var didKeySecp256k1Prefix = []byte{0xe7, 0x01}

// ParseTrustRoots parses the --snapshot.trust-roots specification (a
// comma-separated list) into TrustRoots. Each element is one of:
//
//   - "enr:..." / "enode://..." — a node record; the embedded
//     secp256k1 pubkey becomes a RootENR.
//   - "did:key:z..."            — a base58btc did:key carrying a
//     secp256k1 pubkey; becomes a RootDID (the DID string is retained
//     for diagnostics).
//   - "did:scid:vh:1:..."       — an append-only log; becomes a
//     RootSCID, which authorises nothing until ResolveTrustRoots
//     expands it into the authorities the log names.
//   - 66 hex chars               — a raw 33-byte compressed secp256k1
//     pubkey; becomes a RootENR.
//
// Whitespace around elements and empty elements are ignored; an empty
// spec yields a nil slice and no error.
func ParseTrustRoots(spec string) ([]TrustRoot, error) {
	var roots []TrustRoot
	for raw := range strings.SplitSeq(spec, ",") {
		elem := strings.TrimSpace(raw)
		if elem == "" {
			continue
		}
		root, err := parseTrustRoot(elem)
		if err != nil {
			return nil, fmt.Errorf("trust root %q: %w", elem, err)
		}
		roots = append(roots, root)
	}
	return roots, nil
}

func parseTrustRoot(elem string) (TrustRoot, error) {
	switch {
	case strings.HasPrefix(elem, scid.DIDPrefix):
		id, ok := scid.ParseDID(elem)
		if !ok {
			return TrustRoot{}, fmt.Errorf("did:scid does not carry a base58 sha256 identifier")
		}
		return TrustRoot{Kind: RootSCID, DID: elem, SCID: id}, nil
	case strings.HasPrefix(elem, "did:web:"):
		return TrustRoot{}, fmt.Errorf("did:web trust roots are not yet supported")
	case strings.HasPrefix(elem, "did:"):
		return parseDIDKeyRoot(elem)
	case strings.HasPrefix(elem, "enr:"), strings.HasPrefix(elem, "enode://"):
		n, err := enode.Parse(enode.ValidSchemes, elem)
		if err != nil {
			return TrustRoot{}, fmt.Errorf("parse node record: %w", err)
		}
		pub := n.Pubkey()
		if pub == nil {
			return TrustRoot{}, fmt.Errorf("node record carries no secp256k1 key")
		}
		return TrustRoot{Kind: RootENR, Pubkey: crypto.CompressPubkey(pub)}, nil
	default:
		pub, err := hex.DecodeString(strings.TrimPrefix(elem, "0x"))
		if err != nil {
			return TrustRoot{}, fmt.Errorf("not an enr:, did:key:, or hex pubkey")
		}
		if err := validateCompressedPubkey(pub); err != nil {
			return TrustRoot{}, err
		}
		return TrustRoot{Kind: RootENR, Pubkey: pub}, nil
	}
}

func parseDIDKeyRoot(did string) (TrustRoot, error) {
	const prefix = "did:key:z"
	if !strings.HasPrefix(did, prefix) {
		return TrustRoot{}, fmt.Errorf("only did:key with base58btc multibase (z...) is supported")
	}
	decoded, err := base58.Decode(strings.TrimPrefix(did, prefix))
	if err != nil {
		return TrustRoot{}, fmt.Errorf("base58 decode: %w", err)
	}
	if !bytes.HasPrefix(decoded, didKeySecp256k1Prefix) {
		return TrustRoot{}, fmt.Errorf("did:key is not a secp256k1 key")
	}
	pub := decoded[len(didKeySecp256k1Prefix):]
	if err := validateCompressedPubkey(pub); err != nil {
		return TrustRoot{}, err
	}
	return TrustRoot{Kind: RootDID, Pubkey: pub, DID: did}, nil
}

func validateCompressedPubkey(pub []byte) error {
	if len(pub) != 33 {
		return fmt.Errorf("compressed secp256k1 pubkey must be 33 bytes, got %d", len(pub))
	}
	if _, err := crypto.DecompressPubkey(pub); err != nil {
		return fmt.Errorf("invalid compressed secp256k1 pubkey: %w", err)
	}
	return nil
}

// TrustRootsFingerprint returns a stable 32-byte sha256 over the
// canonical encoding of the trust-root set: roots sorted by Pubkey,
// each emitted as Kind(1 byte) || len(Pubkey)(1 byte) || Pubkey.
// Empty input yields the sha256 of the empty string.
//
// Kind is included so that swapping an ENR root for a DID root with the
// same Pubkey changes the fingerprint (the trust-evaluation path treats
// them differently). DID strings are NOT in the fingerprint — they are
// diagnostic, and a did:key's authority IS its Pubkey, so the input is
// already covered.
//
// A RootSCID is the exception: it has no Pubkey, so the SCID itself is
// what distinguishes two of them. Callers must fingerprint the
// configured roots, never the resolved ones — resolving an SCID yields
// the keys it currently names, and those move on every rotation, which
// is precisely what an SCID exists to hide.
func TrustRootsFingerprint(roots []TrustRoot) [32]byte {
	cp := make([]TrustRoot, len(roots))
	copy(cp, roots)
	sort.Slice(cp, func(i, j int) bool {
		if c := bytes.Compare(cp[i].Pubkey, cp[j].Pubkey); c != 0 {
			return c < 0
		}
		if cp[i].Kind != cp[j].Kind {
			return cp[i].Kind < cp[j].Kind
		}
		return cp[i].SCID < cp[j].SCID
	})
	h := sha256.New()
	for _, r := range cp {
		h.Write([]byte{byte(r.Kind), byte(len(r.Pubkey))})
		h.Write(r.Pubkey)
		if r.Kind == RootSCID {
			var n [2]byte
			binary.BigEndian.PutUint16(n[:], uint16(len(r.SCID)))
			h.Write(n[:])
			h.Write([]byte(r.SCID))
		}
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// LogResolver fetches the entries of an append-only log by the SCID it
// belongs to. Where the log comes from — disk, a peer, a web host — is
// the caller's concern; ResolveTrustRoots binds the result back to the
// requested SCID, so a resolver cannot answer with another identity.
type LogResolver func(scidID string) (entries []map[string]any, err error)

// ResolveTrustRoots turns every RootSCID into the authorities its log
// currently names, leaving roots of other kinds untouched. One SCID
// yields one root per authority, each keeping the did:scid it came
// from so diagnostics still say which identity endorsed a peer.
//
// A log that names no authority is an error rather than an empty set:
// silently resolving to nothing would leave the operator with a
// configured root that can never match.
func ResolveTrustRoots(roots []TrustRoot, resolve LogResolver) ([]TrustRoot, error) {
	out := make([]TrustRoot, 0, len(roots))
	for _, r := range roots {
		if r.Kind != RootSCID {
			out = append(out, r)
			continue
		}
		if resolve == nil {
			return nil, fmt.Errorf("trust root %s: no log resolver supplied", r.DID)
		}
		entries, err := resolve(r.SCID)
		if err != nil {
			return nil, fmt.Errorf("trust root %s: resolve log: %w", r.DID, err)
		}
		state, err := scid.VerifyLog(entries)
		if err != nil {
			return nil, fmt.Errorf("trust root %s: %w", r.DID, err)
		}
		if state.SCID != r.SCID {
			return nil, fmt.Errorf("trust root %s: resolved log does not identify it (got %s)", r.DID, state.SCID)
		}
		if len(state.Authorities) == 0 {
			return nil, fmt.Errorf("trust root %s: log names no authority", r.DID)
		}
		for _, pub := range state.Authorities {
			if err := validateCompressedPubkey(pub); err != nil {
				return nil, fmt.Errorf("trust root %s: %w", r.DID, err)
			}
			out = append(out, TrustRoot{Kind: RootDID, Pubkey: pub, DID: r.DID, SCID: r.SCID})
		}
	}
	return out, nil
}
