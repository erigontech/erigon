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
	"net"
	"sync"
	"time"

	"github.com/erigontech/erigon/node/components/cidstore"
	"github.com/erigontech/erigon/node/components/snapshotauth"
)

// SidecarFetcher fetches the sidecars the consumer's gate needs: the
// Authority UCAN, which says what the publisher may do, and the identity log,
// which says who it is — both named by hashes in the manifest. Production
// wires downloader.Provider; tests substitute a stub.
type SidecarFetcher interface {
	FetchPeerUCAN(ctx context.Context, peerID string, infoHash [20]byte, peerIP net.IP, peerPort uint16) ([]byte, error)
	FetchPeerIdentityLog(ctx context.Context, peerID string, infoHash [20]byte, peerIP net.IP, peerPort uint16) ([]byte, error)
}

// DefaultBlacklistDuration is the time a peer stays on the blacklist
// after a failed UCAN verification when TrustConfig.BlacklistDuration
// is zero.
const DefaultBlacklistDuration = time.Hour

// TrustConfig pulls together the trust roots, the verifier, the UCAN
// fetcher, and the policy knobs that govern manifest_exchange's UCAN
// gate. A nil *TrustConfig (the zero-value of Provider.trust) means
// "trust everyone" — preserves the pre-UCAN behaviour.
type TrustConfig struct {
	// Verifier evaluates a peer's delegation chain against the
	// configured roots. Required when TrustConfig is non-nil.
	Verifier *snapshotauth.Verifier

	// Fetcher pulls the UCAN sidecar bytes for a peer. Required when
	// TrustConfig is non-nil. Production: downloader.Provider.
	Fetcher SidecarFetcher

	// RequiredCommand is the authority a peer's chain must confer for its
	// advertisement to count. Commands are paths, so a chain granting
	// /snapshot covers /snapshot/advertise and never /snapshotting. Empty
	// rejects every peer; callers always populate this.
	RequiredCommand string

	// ServeCommand, when set, admits a peer whose chain confers it but not
	// RequiredCommand: its manifest is used for what it can serve and never
	// counted as a vote.
	ServeCommand string

	// TrackCommand, when set, is the authority a peer's chain must confer
	// for this node to announce to the tracker it advertises. It is checked
	// separately from admission: a peer worth downloading from is not
	// thereby worth telling what we hold. Empty permits no tracker.
	TrackCommand string

	// Documents is where sidecars named by content are kept, so one is
	// fetched once ever rather than once per peer referring it. Nil keeps
	// nothing, and every fetch then goes to the swarm.
	Documents *cidstore.Store

	// Revocations holds the revocations this node has accepted. A chain
	// whose link has been revoked by its own issuer is refused even though
	// it still verifies. Nil means nothing has been revoked.
	Revocations *snapshotauth.RevocationStore

	// CutBlock is the block this node's archive cuts at — zero on a root
	// chain. Any identity vouching for a peer that names a parent is a chain
	// in the tree, and must have been created at this same block: the archive
	// range and the granted range are the same range, and a peer whose two
	// disagree is publishing outside what it was ever granted.
	CutBlock uint64

	// Ratchet refuses a log that goes backwards, whichever bundle carried
	// it. Without one, a peer replaying an older copy of an issuer's log
	// can present a delegation that issuer has since rotated away from.
	// Nil leaves carried logs unguarded.
	Ratchet *snapshotauth.LogRatchet

	// Transition admits a peer whose credentials do not verify as a supplier
	// of canonical files, never as a voter. Bytes are checked against the
	// canonical info-hash, so where they come from needs no trust.
	Transition bool

	// ReverifyOnReconnect, when true, evicts a peer's cached trust on
	// every disconnect so the next reconnect re-verifies the UCAN.
	// Off by default (cheaper) but operators in adversarial
	// environments can flip this to defend against node-takeover —
	// a key rotation between original issuance and a hostile takeover
	// of the node would slip past the expiry-honour path otherwise.
	ReverifyOnReconnect bool

	// BlacklistDuration is the period a peer ID stays untrusted after
	// a failed UCAN verification. Zero defers to
	// DefaultBlacklistDuration (1h). The blacklist is in-memory only;
	// process restart clears it.
	BlacklistDuration time.Duration
}

func (c *TrustConfig) blacklistDuration() time.Duration {
	if c == nil || c.BlacklistDuration <= 0 {
		return DefaultBlacklistDuration
	}
	return c.BlacklistDuration
}

// trustState is the in-memory cache of per-peer trust verdicts. Two
// kinds of entries:
//
//   - verified[peerID] = when the peer's UCAN expires, plus the identity
//     its vote counts under. A peer with a valid entry is trusted without
//     re-verification on subsequent reconnects (unless ReverifyOnReconnect
//     is set, which evicts on disconnect — see
//     Provider.onPeerDisconnected). The identity is cached with it so a
//     reconnect that skips re-verification still votes.
//
//   - blacklistedUntil[peerID] = wall-clock time after which a failed
//     verification is forgotten and the peer can re-attempt.
//
// Both maps are guarded by mu. Entries are not auto-expired in the
// background; expired entries are observed lazily on the next access.
// This keeps trustState dependency-free (no goroutine, no timer
// fan-out) at the cost of a stale entry consuming memory until the
// next access — bounded in practice by sentry's churn shape.
type trustState struct {
	mu               sync.Mutex
	verified         map[string]verifiedPeer
	blacklistedUntil map[string]time.Time
}

// verifiedPeer is a peer's cached trust verdict: when it lapses, and the
// authority its advertisements vote under.
type verifiedPeer struct {
	until    time.Time
	identity []byte
	// mayTrack is whether the peer's chain confers TrackCommand, so this
	// node may announce to the tracker the peer advertises.
	mayTrack bool
}

func newTrustState() *trustState {
	return &trustState{
		verified:         map[string]verifiedPeer{},
		blacklistedUntil: map[string]time.Time{},
	}
}

// trusted reports whether peerID has a cached verdict that has not yet
// expired, and the identity its vote counts under.
func (s *trustState) trusted(peerID string, now time.Time) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.verified[peerID]
	if !ok {
		return nil, false
	}
	if !v.until.IsZero() && now.After(v.until) {
		delete(s.verified, peerID)
		return nil, false
	}
	return v.identity, true
}

// mayTrack reports whether peerID's live verdict confers the tracker
// command. An expired or absent verdict confers nothing.
func (s *trustState) mayTrack(peerID string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.verified[peerID]
	if !ok {
		return false
	}
	if !v.until.IsZero() && now.After(v.until) {
		delete(s.verified, peerID)
		return false
	}
	return v.mayTrack
}

// markVerified caches peerID as trusted until expiresAt, voting under
// identity. A zero expiresAt is treated as "indefinite" — never expires
// (matches the snapshotauth indefinite-expiry sentinel).
func (s *trustState) markVerified(peerID string, expiresAt time.Time, identity []byte, mayTrack bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.verified[peerID] = verifiedPeer{until: expiresAt, identity: identity, mayTrack: mayTrack}
	delete(s.blacklistedUntil, peerID) // a fresh accept clears any prior blacklist
}

// blacklisted reports whether peerID is currently denylisted. The
// entry is auto-evicted on first observation past its expiry.
func (s *trustState) blacklisted(peerID string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	until, ok := s.blacklistedUntil[peerID]
	if !ok {
		return false
	}
	if now.After(until) {
		delete(s.blacklistedUntil, peerID)
		return false
	}
	return true
}

// markBlacklisted records peerID as denied until `until`.
func (s *trustState) markBlacklisted(peerID string, until time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blacklistedUntil[peerID] = until
	delete(s.verified, peerID) // can't be both
}

// forgetVerified evicts peerID's verified-until entry. Used by
// onPeerDisconnected when ReverifyOnReconnect is set.
func (s *trustState) forgetVerified(peerID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.verified, peerID)
}

// Trusted satisfies the flow.TrustFilter interface so the orchestrator
// can gate DownloadRequested on the manifest-exchange trust state. A
// peer is trusted if (a) it has a verified-until entry that has not
// expired, AND (b) it is not currently blacklisted. Returns false if
// no trust state is configured (caller should treat that as
// trust-everyone via a nil filter rather than a non-nil filter that
// rejects all peers).
func (p *Provider) Trusted(peerID string) bool {
	p.mu.Lock()
	state := p.trustState
	now := p.nowFn
	p.mu.Unlock()
	if state == nil {
		return false
	}
	t := time.Now()
	if now != nil {
		t = now()
	}
	if state.blacklisted(peerID, t) {
		return false
	}
	_, ok := state.trusted(peerID, t)
	return ok
}
