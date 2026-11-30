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
	"crypto/elliptic"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/node/components/sentry"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

// mockSidecarFetcher returns canned UCAN bytes by infohash. Same shape as
// mockFetcher (manifest side); they share none of their state.
type mockSidecarFetcher struct {
	mu      sync.Mutex
	sources map[[20]byte][]byte
	calls   int
}

func newMockSidecarFetcher() *mockSidecarFetcher {
	return &mockSidecarFetcher{sources: make(map[[20]byte][]byte)}
}

func (m *mockSidecarFetcher) register(hash [20]byte, ucanBytes []byte) {
	m.mu.Lock()
	m.sources[hash] = ucanBytes
	m.mu.Unlock()
}

func (m *mockSidecarFetcher) FetchPeerUCAN(_ context.Context, _ string, infoHash [20]byte, _ net.IP, _ uint16) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	bytes, ok := m.sources[infoHash]
	if !ok {
		return nil, fmt.Errorf("UCAN hash %x not registered", infoHash)
	}
	return bytes, nil
}

// FetchPeerContentUCAN resolves from the same registry as FetchPeerUCAN
// — both are "fetch bytes by info-hash"; the test registers the
// Authority and Content UCANs under distinct fake hashes.
func (m *mockSidecarFetcher) FetchPeerIdentityLog(_ context.Context, _ string, infoHash [20]byte, _ net.IP, _ uint16) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	bytes, ok := m.sources[infoHash]
	if !ok {
		return nil, fmt.Errorf("identity log hash %x not registered", infoHash)
	}
	return bytes, nil
}

func (m *mockSidecarFetcher) FetchPeerContentUCAN(_ context.Context, _ string, infoHash [20]byte, _ net.IP, _ uint16) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	bytes, ok := m.sources[infoHash]
	if !ok {
		return nil, fmt.Errorf("Content UCAN hash %x not registered", infoHash)
	}
	return bytes, nil
}

func (m *mockSidecarFetcher) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

var _ SidecarFetcher = (*mockSidecarFetcher)(nil)

// trustHarness owns the keys + verifier for trust-gated tests.
type trustHarness struct {
	rootKey  *ecdsa.PrivateKey
	verifier *snapshotauth.Verifier
}

func newTrustHarness(t *testing.T) *trustHarness {
	t.Helper()
	rk, err := crypto.GenerateKey()
	require.NoError(t, err)
	root, err := snapshotauth.TrustRootForKey(compressedPub(&rk.PublicKey))
	require.NoError(t, err)
	resolved, err := snapshotauth.ResolveTrustRoots([]snapshotauth.TrustRoot{root}, nil)
	require.NoError(t, err)
	v := snapshotauth.NewVerifier(resolved)
	return &trustHarness{rootKey: rk, verifier: v}
}

// issueDelegation returns CBOR bytes of a root-issued delegation to
// audienceKey. Indefinite expiry; depth 1.
func (h *trustHarness) issueDelegation(t *testing.T, audienceKey *ecdsa.PrivateKey, caps []string) []byte {
	t.Helper()
	d, err := snapshotauth.New(
		&h.rootKey.PublicKey, &audienceKey.PublicKey,
		caps, time.Time{}, time.Time{}, 1, nil,
	)
	require.NoError(t, err)
	require.NoError(t, d.Sign(h.rootKey))
	enc, err := d.Encode()
	require.NoError(t, err)
	return enc
}

// makeSignedPeer constructs an enode.Node signed by peerKey.
func makeSignedPeer(t *testing.T, peerKey *ecdsa.PrivateKey, ct enr.ChainToml) *enode.Node {
	t.Helper()
	var r enr.Record
	r.Set(ct)
	require.NoError(t, enode.SignV4(&r, peerKey))
	n, err := enode.New(enode.ValidSchemes, &r)
	require.NoError(t, err)
	return n
}

func compressedPub(p *ecdsa.PublicKey) []byte {
	return elliptic.MarshalCompressed(p.Curve, p.X, p.Y)
}

// writeV2WithAuthorityUCANHash writes a V2 manifest TOML carrying the given
// AuthorityUCANHash into dir and returns the path. dir is supplied by the caller
// so its lifetime is controlled (avoids cleanup-vs-fetch races at test
// teardown). The manifest body is the standard makeInventory shape.
func writeV2WithAuthorityUCANHash(t *testing.T, dir string, name string, ucanHashHex string) string {
	t.Helper()
	v2 := downloader.ChainTomlV2{
		Version:           2,
		AuthorityUCANHash: ucanHashHex,
		Domains: map[string]*downloader.DomainManifest{
			"accounts": {
				Coverage: [2]uint64{0, 2048},
				Files: []downloader.DomainFileEntry{{
					Name:  "v1.0-accounts.0-2048.kv",
					Range: [2]uint64{0, 2048},
					Kind:  "kv",
					Hash:  "1122334400000000000000000000000000000000",
					Trust: "verified",
				}},
			},
		},
		Blocks: []downloader.BlockFileEntry{{
			Name:  "v1.0-000000-000500-headers.seg",
			Range: [2]uint64{0, 500},
			Hash:  "aabbccdd00000000000000000000000000000000",
		}},
	}
	path := filepath.Join(dir, name)
	data, err := toml.Marshal(&v2)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}

// fakeHash builds a deterministic 20-byte hash from a label so tests
// can wire (V2 hash, UCAN hash) by name.
func fakeHash(label string) [20]byte {
	var h [20]byte
	copy(h[:], label)
	return h
}

// trustEnv composes a manifest_exchange Provider wired with a
// TrustConfig. dir is the test's working directory — owned by the
// trustEnv so its cleanup runs AFTER the Provider's UnbindBus drains
// the in-flight fetch goroutines (avoids "no such file" warnings at
// teardown when the goroutine reads from disk).
type trustEnv struct {
	*env
	ucanFetcher *mockSidecarFetcher
	harness     *trustHarness
	dir         string
}

func newTrustEnv(t *testing.T, cfgMutate func(*TrustConfig)) *trustEnv {
	t.Helper()
	// Allocate the tempdir BEFORE registering the Provider's cleanup so
	// the Provider's UnbindBus runs first (LIFO) and the fetch
	// goroutine has its files until it returns.
	dir := t.TempDir()

	bus := newTestBus()
	manifestFetcher := newMockFetcher()
	ucanFetcher := newMockSidecarFetcher()
	harness := newTrustHarness(t)

	sp := &sentry.Provider{}
	require.NoError(t, sp.BindBus(bus))

	p := &Provider{}
	cfg := &TrustConfig{
		Verifier: harness.verifier,
		Fetcher:  ucanFetcher,
		RequiredCapabilities: []string{
			string(snapshotauth.CapAdvertise),
			string(snapshotauth.CapServe),
		},
	}
	if cfgMutate != nil {
		cfgMutate(cfg)
	}
	require.NoError(t, p.SetTrust(cfg))
	require.NoError(t, p.BindBus(context.Background(), bus, manifestFetcher, nil))

	e := &env{bus: bus, p: p, sentry: sp, fetcher: manifestFetcher}
	require.NoError(t, bus.Subscribe(func(evt flow.PeerManifestReceived) {
		e.recvMu.Lock()
		e.received = append(e.received, evt)
		e.recvMu.Unlock()
	}))
	require.NoError(t, bus.Subscribe(func(evt flow.PeerDeparted) {
		e.departMu.Lock()
		e.departed = append(e.departed, evt)
		e.departMu.Unlock()
	}))
	t.Cleanup(func() {
		_ = e.p.UnbindBus()
		_ = sp.UnbindBus()
		bus.WaitAsync()
	})
	return &trustEnv{env: e, ucanFetcher: ucanFetcher, harness: harness, dir: dir}
}

// seedPair builds a full two-UCAN generation for peerKey: an Authority
// UCAN (root→peer, granting caps), a V2 manifest that references it,
// and a Content UCAN minted over the V2 bytes and parented to the
// Authority UCAN. All three are registered with the mock fetchers
// under deterministic fake hashes — the test exercises the gate logic,
// not real torrent infohash computation. Returns the V2 info-hash and
// the Content UCAN info-hash to wire into the peer's ENR chain-toml
// entry (InfoHash and ContentUCANHash respectively).
func (te *trustEnv) seedPair(t *testing.T, peerKey *ecdsa.PrivateKey, caps []string) (v2Hash, contentUCANHash [20]byte) {
	t.Helper()
	tag := fmt.Sprintf("%x", peerKey.PublicKey.X.Bytes()[:4])

	// Authority UCAN: the trust root delegates to the peer.
	authBytes := te.harness.issueDelegation(t, peerKey, caps)
	authHash := fakeHash("auth-" + tag)
	te.ucanFetcher.register(authHash, authBytes)

	// V2 manifest referencing the Authority UCAN by info-hash.
	v2Path := writeV2WithAuthorityUCANHash(t, te.dir, "v2-"+tag+".toml", hex.EncodeToString(authHash[:]))
	v2Bytes, err := os.ReadFile(v2Path)
	require.NoError(t, err)
	v2Hash = fakeHash("v2-" + tag)
	te.fetcher.register(v2Hash, v2Path)

	// Content UCAN: the peer self-issues it, attesting the V2 bytes,
	// parented to the Authority UCAN.
	cuBytes, err := snapshotauth.MintContentUCAN(v2Bytes, peerKey, authBytes, time.Now())
	require.NoError(t, err)
	contentUCANHash = fakeHash("content-" + tag)
	te.ucanFetcher.register(contentUCANHash, cuBytes)
	return v2Hash, contentUCANHash
}

func TestUCANGate_NilTrustPreservesOldBehaviour(t *testing.T) {
	// Without SetTrust, the manifest_exchange Provider behaves as
	// before. (Standard env from provider_test.go.)
	e := newEnv(t)

	seedPath, hash := seedPeerManifest(t, t.TempDir(), makeInventory(t))
	e.fetcher.register(hash, seedPath)

	peer := makePeerNode(t, &enr.ChainToml{InfoHash: hash})
	e.sentry.PublishPeerConnected(peer)

	waitFor(t, func() bool { return e.receivedCount() == 1 },
		2*time.Second, "PeerManifestReceived published with no trust gate")
}

func TestUCANGate_ValidUCANIsAccepted(t *testing.T) {
	te := newTrustEnv(t, nil)

	peerKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	v2Hash, cuHash := te.seedPair(t, peerKey, []string{
		string(snapshotauth.CapAdvertise),
		string(snapshotauth.CapServe),
	})

	peer := makeSignedPeer(t, peerKey, enr.ChainToml{InfoHash: v2Hash, ContentUCANHash: cuHash})
	te.sentry.PublishPeerConnected(peer)

	waitFor(t, func() bool { return te.receivedCount() == 1 },
		2*time.Second, "valid UCAN admits PeerManifestReceived")
}

func TestUCANGate_InvalidUCANIsRejectedAndPeerBlacklisted(t *testing.T) {
	te := newTrustEnv(t, func(c *TrustConfig) {
		c.BlacklistDuration = 50 * time.Millisecond
	})

	// Issue a delegation under an UNTRUSTED root key. Signature
	// verifies but the chain has no matching trust root.
	rogueRoot, err := crypto.GenerateKey()
	require.NoError(t, err)
	peerKey, err := crypto.GenerateKey()
	require.NoError(t, err)

	// Authority UCAN under an UNTRUSTED root — signature verifies but
	// the chain has no matching trust root. depthCap 1 so it is a
	// well-formed (if untrusted) authority.
	bogusAuth, err := snapshotauth.New(
		&rogueRoot.PublicKey, &peerKey.PublicKey,
		[]string{string(snapshotauth.CapAdvertise), string(snapshotauth.CapServe)},
		time.Time{}, time.Time{}, 1, nil,
	)
	require.NoError(t, err)
	require.NoError(t, bogusAuth.Sign(rogueRoot))
	authBytes, err := bogusAuth.Encode()
	require.NoError(t, err)
	authHash := fakeHash("rogue-auth")
	te.ucanFetcher.register(authHash, authBytes)

	v2Path := writeV2WithAuthorityUCANHash(t, te.dir, "rogue.toml", hex.EncodeToString(authHash[:]))
	v2Bytes, err := os.ReadFile(v2Path)
	require.NoError(t, err)
	v2Hash := fakeHash("rogue-v2")
	te.fetcher.register(v2Hash, v2Path)

	// The Content UCAN is well-formed — the peer self-issues it and it
	// attests the V2 bytes. The rejection must come from the Authority
	// UCAN's untrusted root, not from the Content UCAN.
	cuBytes, err := snapshotauth.MintContentUCAN(v2Bytes, peerKey, authBytes, time.Now())
	require.NoError(t, err)
	cuHash := fakeHash("rogue-content")
	te.ucanFetcher.register(cuHash, cuBytes)

	peer := makeSignedPeer(t, peerKey, enr.ChainToml{InfoHash: v2Hash, ContentUCANHash: cuHash})
	te.sentry.PublishPeerConnected(peer)
	te.bus.WaitAsync()

	require.Equal(t, 0, te.receivedCount(),
		"untrusted UCAN must not produce PeerManifestReceived")

	// Peer is now blacklisted. A second connect must NOT trigger a
	// fresh UCAN fetch.
	callsBefore := te.ucanFetcher.callCount()
	te.sentry.PublishPeerConnected(peer)
	te.bus.WaitAsync()
	require.Equal(t, callsBefore, te.ucanFetcher.callCount(),
		"blacklisted peer must not re-trigger UCAN fetch")
}

func TestUCANGate_MissingAuthorityUCANHashRejects(t *testing.T) {
	te := newTrustEnv(t, nil)

	peerKey, err := crypto.GenerateKey()
	require.NoError(t, err)

	// V2 manifest has NO AuthorityUCANHash field. The Content UCAN is
	// well-formed — the rejection must come from the missing
	// AuthorityUCANHash, reached only after the Content UCAN passes.
	v2Path := writeV2WithAuthorityUCANHash(t, te.dir, "no-auth.toml", "")
	v2Bytes, err := os.ReadFile(v2Path)
	require.NoError(t, err)
	v2Hash := fakeHash("no-auth-v2")
	te.fetcher.register(v2Hash, v2Path)

	authBytes := te.harness.issueDelegation(t, peerKey, []string{string(snapshotauth.CapAdvertise)})
	cuBytes, err := snapshotauth.MintContentUCAN(v2Bytes, peerKey, authBytes, time.Now())
	require.NoError(t, err)
	cuHash := fakeHash("no-auth-content")
	te.ucanFetcher.register(cuHash, cuBytes)

	peer := makeSignedPeer(t, peerKey, enr.ChainToml{InfoHash: v2Hash, ContentUCANHash: cuHash})
	te.sentry.PublishPeerConnected(peer)
	te.bus.WaitAsync()

	require.Equal(t, 0, te.receivedCount(),
		"manifest with no AuthorityUCANHash must be rejected when trust is configured")
}

// TestUCANGate_MissingContentUCANRejects pins that a peer whose ENR
// carries no ContentUCANHash is rejected — the two-UCAN gate requires
// the Content UCAN, fetched by that hash, as its first step.
func TestUCANGate_MissingContentUCANRejects(t *testing.T) {
	te := newTrustEnv(t, nil)

	peerKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	v2Hash, _ := te.seedPair(t, peerKey, []string{
		string(snapshotauth.CapAdvertise),
		string(snapshotauth.CapServe),
	})

	// ENR carries the V2 info-hash but no ContentUCANHash.
	peer := makeSignedPeer(t, peerKey, enr.ChainToml{InfoHash: v2Hash})
	te.sentry.PublishPeerConnected(peer)
	te.bus.WaitAsync()

	require.Equal(t, 0, te.receivedCount(),
		"peer advertising no Content UCAN must be rejected when trust is configured")
}

func TestUCANGate_CachedTrustSkipsReverify(t *testing.T) {
	te := newTrustEnv(t, nil)

	peerKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	v2Hash, cuHash := te.seedPair(t, peerKey, []string{
		string(snapshotauth.CapAdvertise),
		string(snapshotauth.CapServe),
	})

	peer := makeSignedPeer(t, peerKey, enr.ChainToml{InfoHash: v2Hash, ContentUCANHash: cuHash})

	te.sentry.PublishPeerConnected(peer)
	waitFor(t, func() bool { return te.receivedCount() == 1 },
		2*time.Second, "first publish")
	firstCalls := te.ucanFetcher.callCount()

	// Disconnect, then reconnect. With ReverifyOnReconnect=false (the
	// default), trust cache survives — UCAN is NOT re-fetched.
	te.sentry.PublishPeerDisconnected(peer.ID().String())
	te.bus.WaitAsync()
	te.sentry.PublishPeerConnected(peer)
	waitFor(t, func() bool { return te.receivedCount() == 2 },
		2*time.Second, "reconnect publishes again")
	require.Equal(t, firstCalls, te.ucanFetcher.callCount(),
		"cached trust must short-circuit UCAN re-fetch")
}

// gateCaps is the standard advertise+serve capability set the trust
// gate's RequiredCapabilities expects.
var gateCaps = []string{
	string(snapshotauth.CapAdvertise),
	string(snapshotauth.CapServe),
}

// seedAuthAndV2 registers an Authority UCAN (root→peer, granting caps)
// and a V2 manifest that references it, returning the V2 info-hash plus
// the Authority and V2 bytes. Unlike seedPair it does NOT mint a
// Content UCAN — the negative tests below each supply a deliberately
// broken one.
func (te *trustEnv) seedAuthAndV2(t *testing.T, peerKey *ecdsa.PrivateKey, caps []string, tag string) (v2Hash [20]byte, authBytes, v2Bytes []byte) {
	t.Helper()
	authBytes = te.harness.issueDelegation(t, peerKey, caps)
	authHash := fakeHash("auth-" + tag)
	te.ucanFetcher.register(authHash, authBytes)

	v2Path := writeV2WithAuthorityUCANHash(t, te.dir, "v2-"+tag+".toml", hex.EncodeToString(authHash[:]))
	v2Bytes, err := os.ReadFile(v2Path)
	require.NoError(t, err)
	v2Hash = fakeHash("v2-" + tag)
	te.fetcher.register(v2Hash, v2Path)
	return v2Hash, authBytes, v2Bytes
}

// connectWithContentUCAN registers cuBytes as the peer's Content UCAN
// and fires a PeerConnected for an ENR carrying both info-hashes.
func (te *trustEnv) connectWithContentUCAN(t *testing.T, peerKey *ecdsa.PrivateKey, v2Hash [20]byte, cuBytes []byte, tag string) {
	t.Helper()
	cuHash := fakeHash("content-" + tag)
	te.ucanFetcher.register(cuHash, cuBytes)
	peer := makeSignedPeer(t, peerKey, enr.ChainToml{InfoHash: v2Hash, ContentUCANHash: cuHash})
	te.sentry.PublishPeerConnected(peer)
	te.bus.WaitAsync()
}

// TestUCANGate_ContentUCANBadSignatureRejects: a Content UCAN whose
// signature does not verify against its embedded issuer must be
// rejected.
func TestUCANGate_ContentUCANBadSignatureRejects(t *testing.T) {
	te := newTrustEnv(t, nil)

	peerKey, err := crypto.GenerateKey()
	require.NoError(t, err)

	v2Hash, authBytes, v2Bytes := te.seedAuthAndV2(t, peerKey, gateCaps, "badsig")

	// Mint a valid Content UCAN, then corrupt its signature so it no
	// longer verifies against the (still-correct) issuer pubkey.
	cuBytes, err := snapshotauth.MintContentUCAN(v2Bytes, peerKey, authBytes, time.Now())
	require.NoError(t, err)
	cu, err := snapshotauth.Decode(cuBytes)
	require.NoError(t, err)
	cu.Signature[10] ^= 0xff
	tampered, err := cu.Encode()
	require.NoError(t, err)

	te.connectWithContentUCAN(t, peerKey, v2Hash, tampered, "badsig")
	require.Equal(t, 0, te.receivedCount(),
		"Content UCAN with a bad signature must be rejected")
}

// TestUCANGate_ContentUCANNotSelfIssuedRejects: a Content UCAN issued
// by a key other than the connecting peer — a replay of some other
// operator's attestation — must be rejected even though its own
// signature is valid.
func TestUCANGate_ContentUCANNotSelfIssuedRejects(t *testing.T) {
	te := newTrustEnv(t, nil)

	peerKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	otherOperator, err := crypto.GenerateKey()
	require.NoError(t, err)

	v2Hash, authBytes, v2Bytes := te.seedAuthAndV2(t, peerKey, gateCaps, "notself")

	// Minted (and validly self-signed) by otherOperator, not the peer.
	cuBytes, err := snapshotauth.MintContentUCAN(v2Bytes, otherOperator, authBytes, time.Now())
	require.NoError(t, err)

	te.connectWithContentUCAN(t, peerKey, v2Hash, cuBytes, "notself")
	require.Equal(t, 0, te.receivedCount(),
		"Content UCAN not self-issued by the connecting peer must be rejected")
}

// TestUCANGate_ContentUCANWrongManifestRejects: a Content UCAN whose
// content-hash capability attests a different manifest than the one
// fetched must be rejected — the core anti-tamper check.
func TestUCANGate_ContentUCANWrongManifestRejects(t *testing.T) {
	te := newTrustEnv(t, nil)

	peerKey, err := crypto.GenerateKey()
	require.NoError(t, err)

	v2Hash, authBytes, _ := te.seedAuthAndV2(t, peerKey, gateCaps, "wrongman")

	// Content UCAN minted over unrelated bytes — its chain.v2:hash:<H>
	// capability will not match sha256(fetched manifest).
	cuBytes, err := snapshotauth.MintContentUCAN([]byte("a different manifest"), peerKey, authBytes, time.Now())
	require.NoError(t, err)

	te.connectWithContentUCAN(t, peerKey, v2Hash, cuBytes, "wrongman")
	require.Equal(t, 0, te.receivedCount(),
		"Content UCAN attesting a different manifest must be rejected")
}

// TestUCANGate_ContentUCANOutsideValidityRejects: a Content UCAN that
// is expired, or not yet valid, must be rejected.
func TestUCANGate_ContentUCANOutsideValidityRejects(t *testing.T) {
	for name, mintAt := range map[string]time.Time{
		"expired":       time.Now().Add(-2 * snapshotauth.ContentUCANValidity),
		"not yet valid": time.Now().Add(2 * snapshotauth.ContentUCANValidity),
	} {
		t.Run(name, func(t *testing.T) {
			te := newTrustEnv(t, nil)

			peerKey, err := crypto.GenerateKey()
			require.NoError(t, err)
			v2Hash, authBytes, v2Bytes := te.seedAuthAndV2(t, peerKey, gateCaps, "time-"+name)

			cuBytes, err := snapshotauth.MintContentUCAN(v2Bytes, peerKey, authBytes, mintAt)
			require.NoError(t, err)

			te.connectWithContentUCAN(t, peerKey, v2Hash, cuBytes, "time-"+name)
			require.Equal(t, 0, te.receivedCount(),
				"Content UCAN outside its validity window must be rejected")
		})
	}
}

// TestUCANGate_AuthorityParentMismatchRejects: a Content UCAN parented
// to a different Authority UCAN than the one the manifest's
// AuthorityUCANHash resolves to must be rejected — the ParentHash bind
// is what stops a valid Content UCAN being re-pointed at an unrelated
// authority.
func TestUCANGate_AuthorityParentMismatchRejects(t *testing.T) {
	te := newTrustEnv(t, nil)

	peerKey, err := crypto.GenerateKey()
	require.NoError(t, err)

	// The manifest references Authority UCAN A (advertise+serve).
	v2Hash, _, v2Bytes := te.seedAuthAndV2(t, peerKey, gateCaps, "parent")

	// The Content UCAN is parented to a DIFFERENT Authority UCAN B
	// (advertise-only → distinct bytes → distinct hash).
	authBytesB := te.harness.issueDelegation(t, peerKey, []string{string(snapshotauth.CapAdvertise)})
	cuBytes, err := snapshotauth.MintContentUCAN(v2Bytes, peerKey, authBytesB, time.Now())
	require.NoError(t, err)

	te.connectWithContentUCAN(t, peerKey, v2Hash, cuBytes, "parent")
	require.Equal(t, 0, te.receivedCount(),
		"Content UCAN parented to an Authority other than the manifest's must be rejected")
}

func TestUCANGate_ReverifyOnReconnectEvictsCache(t *testing.T) {
	te := newTrustEnv(t, func(c *TrustConfig) {
		c.ReverifyOnReconnect = true
	})

	peerKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	v2Hash, cuHash := te.seedPair(t, peerKey, []string{
		string(snapshotauth.CapAdvertise),
		string(snapshotauth.CapServe),
	})

	peer := makeSignedPeer(t, peerKey, enr.ChainToml{InfoHash: v2Hash, ContentUCANHash: cuHash})

	te.sentry.PublishPeerConnected(peer)
	waitFor(t, func() bool { return te.receivedCount() == 1 },
		2*time.Second, "first publish")
	firstCalls := te.ucanFetcher.callCount()

	te.sentry.PublishPeerDisconnected(peer.ID().String())
	te.bus.WaitAsync()
	te.sentry.PublishPeerConnected(peer)
	waitFor(t, func() bool { return te.receivedCount() == 2 },
		2*time.Second, "reconnect publishes again")

	require.Greater(t, te.ucanFetcher.callCount(), firstCalls,
		"ReverifyOnReconnect=true must re-fetch the UCAN after disconnect")
}

// The quorum floor counts authorities, so the identity a vote is counted
// under is the principal the trust root delegated to — not each node key
// below it. An operator running several nodes is one voter; otherwise the
// floor buys nothing.
func TestVoterIdentity_IsTheRootDelegatedPrincipal(t *testing.T) {
	operator := []byte{0x02, 0x0f, 0x0e}
	nodeA := []byte{0x03, 0x0a, 0x0a}
	nodeB := []byte{0x03, 0x0b, 0x0b}
	root := []byte{0x02, 0x01, 0x01}

	// root → operator → nodeA, and the same operator → nodeB.
	chainA := &snapshotauth.VerifyResult{Chain: []*snapshotauth.Delegation{
		{Issuer: root, Audience: operator},
		{Issuer: operator, Audience: nodeA},
	}}
	chainB := &snapshotauth.VerifyResult{Chain: []*snapshotauth.Delegation{
		{Issuer: root, Audience: operator},
		{Issuer: operator, Audience: nodeB},
	}}
	require.Equal(t, operator, voterIdentity(chainA))
	require.Equal(t, voterIdentity(chainA), voterIdentity(chainB),
		"two nodes under one operator are one voter")

	// A root that delegates straight to a node makes that node the authority.
	direct := &snapshotauth.VerifyResult{Chain: []*snapshotauth.Delegation{
		{Issuer: root, Audience: nodeA},
	}}
	require.Equal(t, nodeA, voterIdentity(direct))

	require.Nil(t, voterIdentity(nil))
	require.Nil(t, voterIdentity(&snapshotauth.VerifyResult{}))
}

// The vote is counted under the verified credential, so a reconnect that
// short-circuits re-verification must still carry the identity. Losing it
// on a cache hit silently drops the peer's vote.
func TestUCANGate_CachedTrustKeepsTheVoterIdentity(t *testing.T) {
	var (
		mu      sync.Mutex
		issuers [][]byte
	)
	te := newTrustEnv(t, nil)
	te.p.SetCanonicalValidator(func(issuer []byte, adv *downloader.ChainTomlV2) *downloader.ChainTomlV2 {
		mu.Lock()
		issuers = append(issuers, issuer)
		mu.Unlock()
		return adv
	})

	peerKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	v2Hash, cuHash := te.seedPair(t, peerKey, gateCaps)
	peer := makeSignedPeer(t, peerKey, enr.ChainToml{InfoHash: v2Hash, ContentUCANHash: cuHash})

	te.sentry.PublishPeerConnected(peer)
	waitFor(t, func() bool { return te.receivedCount() == 1 }, 2*time.Second, "first publish")

	te.sentry.PublishPeerDisconnected(peer.ID().String())
	te.bus.WaitAsync()
	te.sentry.PublishPeerConnected(peer)
	waitFor(t, func() bool { return te.receivedCount() == 2 }, 2*time.Second, "reconnect publishes again")

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, issuers, 2)
	require.NotEmpty(t, issuers[0], "first pass carries the verified identity")
	require.Equal(t, issuers[0], issuers[1], "the cached pass votes under the same identity")
	require.Equal(t, compressedPub(&peerKey.PublicKey), issuers[0],
		"the root delegated straight to this peer, so it is the authority")
}

// --snapshot.trust-roots=any turns credential checking off. The ledger still
// needs an identity to count votes under, and the only one left is the peer's
// own key — Sybil-open, which is what the operator asked for. Counting
// nothing instead would leave the canonical view stuck at genesis with no
// error anywhere.
func TestUnauthenticatedVoting_CountsThePeerAsItsOwnAuthority(t *testing.T) {
	e := newEnv(t)
	e.p.SetUnauthenticatedVoting(true)

	var (
		mu      sync.Mutex
		issuers [][]byte
	)
	e.p.SetCanonicalValidator(func(issuer []byte, adv *downloader.ChainTomlV2) *downloader.ChainTomlV2 {
		mu.Lock()
		issuers = append(issuers, issuer)
		mu.Unlock()
		return adv
	})

	peerKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	dir := t.TempDir()
	v2Path := writeV2WithAuthorityUCANHash(t, dir, "v2-unauth.toml", "")
	v2Hash := fakeHash("v2-unauth")
	e.fetcher.register(v2Hash, v2Path)

	peer := makeSignedPeer(t, peerKey, enr.ChainToml{InfoHash: v2Hash})
	e.sentry.PublishPeerConnected(peer)
	waitFor(t, func() bool { return e.receivedCount() == 1 }, 2*time.Second, "manifest published without a trust gate")

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, issuers, 1)
	require.Equal(t, compressedPub(&peerKey.PublicKey), issuers[0])
}
