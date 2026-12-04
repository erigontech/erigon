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

package swarmauth

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	"github.com/fxamacker/cbor/v2"

	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

const helloVersion = 1

// signingDomain separates a hello signature from every other use of the node
// key. The TLS exporter signed alongside it binds the hello to one session,
// so a hello captured from another connection proves nothing here.
const signingDomain = "erigon-swarm-hello-v1:"

// Member is a peer the gate let in.
type Member struct {
	DID   string
	Voter string
	Root  string
}

// Gate decides which peers may speak BitTorrent to this node.
//
// A swarm with a gate is a closed one: a peer that cannot show a chain to a
// configured root never reaches the BitTorrent handshake, so knowing an
// info-hash stops being enough to read a fork's data.
type Gate struct {
	Roots       []string
	RootLogs    snapshotauth.LogResolver
	Command     string
	Revocations *snapshotauth.RevocationStore
	Ratchet     *snapshotauth.LogRatchet
}

// body is a hello without its signature: who the peer claims to be, the key
// it speaks with, and the chain saying a root agrees.
type body struct {
	Version uint8  `cbor:"v"`
	DID     string `cbor:"did"`
	Key     []byte `cbor:"key"`
	Bundle  []byte `cbor:"bdl"`
}

func canonicalEncode(v any) ([]byte, error) {
	enc, err := cbor.CanonicalEncOptions().EncMode()
	if err != nil {
		return nil, err
	}
	return enc.Marshal(v)
}

func signingDigest(bodyBytes, exporter []byte) [32]byte {
	h := sha256.New()
	h.Write([]byte(signingDomain))
	h.Write(exporter)
	h.Write(bodyBytes)
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest
}

// Greet is the hello a peer sends on the first stream of a connection.
//
// bundle is what the node already publishes beside its manifests, so being
// admitted to the swarm asks the operator for nothing it has not issued.
func Greet(ctx context.Context, did string, signer scid.Signer, bundle, exporter []byte) ([]byte, error) {
	if len(exporter) == 0 {
		return nil, fmt.Errorf("swarm hello: no channel binding, so the hello would fit any session")
	}
	if len(bundle) == 0 {
		return nil, fmt.Errorf("swarm hello: no proof bundle to present")
	}
	bodyBytes, err := canonicalEncode(body{
		Version: helloVersion,
		DID:     did,
		Key:     signer.PublicKey(),
		Bundle:  bundle,
	})
	if err != nil {
		return nil, fmt.Errorf("swarm hello: %w", err)
	}
	digest := signingDigest(bodyBytes, exporter)
	sig, err := signer.Sign(ctx, digest[:])
	if err != nil {
		return nil, fmt.Errorf("swarm hello: %w", err)
	}
	sig, ok := scid.Secp256k1.SignatureDroppingRecoveryByte(sig)
	if !ok {
		return nil, fmt.Errorf("swarm hello: the devp2p key did not produce a secp256k1 signature")
	}
	return canonicalEncode([][]byte{bodyBytes, sig})
}

// Admit settles whether the peer that sent this hello may join the swarm.
//
// Three things have to hold and none of them implies another: the signature
// says the sender holds the key, the sender's own log says the identity binds
// that key, and the chain says a configured root granted that identity the
// command.
func (g Gate) Admit(raw, exporter []byte, at time.Time) (*Member, error) {
	if len(g.Roots) == 0 {
		return nil, fmt.Errorf("swarm gate: no trust root configured, so nothing can be admitted")
	}
	if len(exporter) == 0 {
		return nil, fmt.Errorf("swarm gate: no channel binding to check the hello against")
	}
	var parts [][]byte
	if err := cbor.Unmarshal(raw, &parts); err != nil {
		return nil, fmt.Errorf("swarm gate: hello: %w", err)
	}
	if len(parts) != 2 {
		return nil, fmt.Errorf("swarm gate: hello has %d parts, want a body and a signature", len(parts))
	}
	bodyBytes, sig := parts[0], parts[1]

	var b body
	if err := cbor.Unmarshal(bodyBytes, &b); err != nil {
		return nil, fmt.Errorf("swarm gate: hello body: %w", err)
	}
	if b.Version != helloVersion {
		return nil, fmt.Errorf("swarm gate: hello version %d, this node speaks %d", b.Version, helloVersion)
	}
	id, ok := scid.ParseDID(b.DID)
	if !ok {
		return nil, fmt.Errorf("swarm gate: %q is not an identity", b.DID)
	}
	digest := signingDigest(bodyBytes, exporter)
	// The devp2p key is secp256k1 by protocol, so it is checked as that and
	// not against the chain's identity suites.
	if !scid.Secp256k1.Verify(b.Key, digest[:], sig) {
		return nil, fmt.Errorf("swarm gate: %s does not hold the key it signed with, or signed for another session", b.DID)
	}

	bundle, err := snapshotauth.ParseBundle(b.Bundle)
	if err != nil {
		return nil, fmt.Errorf("swarm gate: %s: %w", b.DID, err)
	}
	resolve, err := bundle.Resolver(g.RootLogs)
	if err != nil {
		return nil, fmt.Errorf("swarm gate: %s: %w", b.DID, err)
	}
	if g.Ratchet != nil {
		resolve = snapshotauth.Ratcheted(resolve, g.Ratchet)
	}
	entries, err := resolve(id)
	if err != nil {
		return nil, fmt.Errorf("swarm gate: %s carries no log of its own: %w", b.DID, err)
	}
	if _, verifyPeerClaimErr := snapshotauth.VerifyPeerClaim(entries, id, b.Key, at); verifyPeerClaimErr != nil {
		return nil, fmt.Errorf("swarm gate: %w", verifyPeerClaimErr)
	}
	accepted, err := snapshotauth.AcceptBundle(bundle.Delegations, g.Roots, b.DID, g.Command, at, resolve, g.Revocations)
	if err != nil {
		return nil, fmt.Errorf("swarm gate: %w", err)
	}
	return &Member{DID: b.DID, Voter: accepted.Voter, Root: accepted.Root}, nil
}
