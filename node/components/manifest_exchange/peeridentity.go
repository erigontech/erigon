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

package manifest_exchange

import (
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"fmt"
	"net"
	"time"

	"github.com/mr-tron/base58"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/cidstore"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/p2p/enr"
)

// identityLogFetcher is the one call the identity check needs, kept
// narrow so the check does not depend on the whole sidecar surface.
type identityLogFetcher interface {
	FetchPeerIdentityLog(ctx context.Context, peerID string, infoHash [20]byte, peerIP net.IP, peerPort uint16) ([]byte, error)
}

// attestationFetcher pulls the word a publisher published about its own
// manifest bytes.
type attestationFetcher interface {
	FetchPeerContentUCAN(ctx context.Context, peerID string, infoHash [20]byte, peerIP net.IP, peerPort uint16) ([]byte, error)
}

// verifyPeerIdentity settles whether a peer is the identity its record
// claims, by fetching the log the manifest points at.
//
// A peer that claims nothing is inert here and is decided by the gate
// that follows, as before. A peer that claims an identity it cannot
// back is refused: advertising needs the binding, and an unbacked claim
// is worse than none.
func verifyPeerIdentity(
	ctx context.Context,
	fetcher identityLogFetcher,
	peerID string,
	claimed enr.SCID,
	logHashHex string,
	logCID string,
	store *cidstore.Store,
	peerIP net.IP,
	peerPort uint16,
	peerPub *ecdsa.PublicKey,
	now time.Time,
) ([]map[string]any, error) {
	if claimed == (enr.SCID{}) {
		return nil, nil
	}
	if peerPub == nil {
		return nil, fmt.Errorf("peer %s claims an identity but offers no key", peerID)
	}
	if fetcher == nil {
		return nil, fmt.Errorf("peer %s claims an identity but nothing here can fetch a log", peerID)
	}
	if logHashHex == "" {
		return nil, fmt.Errorf("peer %s claims an identity but its manifest carries no identity log", peerID)
	}
	raw, err := hex.DecodeString(logHashHex)
	if err != nil || len(raw) != 20 {
		return nil, fmt.Errorf("peer %s: malformed identity log hash %q", peerID, logHashHex)
	}
	var logHash [20]byte
	copy(logHash[:], raw)

	logBytes, err := sidecar(store, "identity log", logCID, func() ([]byte, error) {
		return fetcher.FetchPeerIdentityLog(ctx, peerID, logHash, peerIP, peerPort)
	})
	if err != nil {
		return nil, fmt.Errorf("peer %s: %w", peerID, err)
	}
	entries, err := scid.ParseLog(logBytes)
	if err != nil {
		return nil, fmt.Errorf("peer %s: %w", peerID, err)
	}
	if _, err := snapshotauth.VerifyPeerClaim(entries, base58.Encode(claimed[:]),
		crypto.CompressPubkey(peerPub), now); err != nil {
		return nil, fmt.Errorf("peer %s: %w", peerID, err)
	}
	return entries, nil
}

// verifyManifestAttestation checks the publisher's own word about these exact
// bytes.
//
// The record that named the manifest is signed, so a wrong info-hash is
// already caught before anything is downloaded. That check is as good as the
// transport that carried the record; this one is not, because it travels with
// the bytes and is checked against them. A peer that claims an identity must
// carry it, or the transport would be the only thing left saying what the
// bytes are.
func verifyManifestAttestation(
	ctx context.Context,
	fetcher attestationFetcher,
	peerID string,
	claimed enr.SCID,
	attestationHash [20]byte,
	manifestBytes []byte,
	peerLog []map[string]any,
	peerIP net.IP,
	peerPort uint16,
	now time.Time,
) error {
	if claimed == (enr.SCID{}) {
		return nil
	}
	if attestationHash == ([20]byte{}) {
		return fmt.Errorf("peer %s names no attestation over its manifest", peerID)
	}
	if fetcher == nil {
		return fmt.Errorf("peer %s names an attestation but nothing here can fetch it", peerID)
	}
	raw, err := fetcher.FetchPeerContentUCAN(ctx, peerID, attestationHash, peerIP, peerPort)
	if err != nil {
		return fmt.Errorf("peer %s: fetch attestation: %w", peerID, err)
	}
	did := scid.DIDPrefix + base58.Encode(claimed[:])
	resolve := func(string) ([]map[string]any, error) { return peerLog, nil }
	if err := snapshotauth.VerifyAttestation(raw, manifestBytes, did, now, resolve); err != nil {
		return fmt.Errorf("peer %s: %w", peerID, err)
	}
	return nil
}
