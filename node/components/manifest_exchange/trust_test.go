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
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mr-tron/base58"
	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/node/components/cidstore"
	"github.com/erigontech/erigon/node/components/sentry"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

// mockSidecarFetcher returns canned sidecar bytes by infohash. Same shape as
// mockFetcher (manifest side); they share none of their state.
type mockSidecarFetcher struct {
	mu      sync.Mutex
	sources map[[20]byte][]byte
	calls   int
}

func newMockSidecarFetcher() *mockSidecarFetcher {
	return &mockSidecarFetcher{sources: make(map[[20]byte][]byte)}
}

func (m *mockSidecarFetcher) register(hash [20]byte, raw []byte) {
	m.mu.Lock()
	m.sources[hash] = raw
	m.mu.Unlock()
}

func (m *mockSidecarFetcher) FetchPeerUCAN(_ context.Context, _ string, infoHash [20]byte, _ net.IP, _ uint16) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	raw, ok := m.sources[infoHash]
	if !ok {
		return nil, fmt.Errorf("bundle hash %x not registered", infoHash)
	}
	return raw, nil
}

func (m *mockSidecarFetcher) FetchPeerContentUCAN(_ context.Context, _ string, infoHash [20]byte, _ net.IP, _ uint16) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	raw, ok := m.sources[infoHash]
	if !ok {
		return nil, fmt.Errorf("attestation hash %x not registered", infoHash)
	}
	return raw, nil
}

func (m *mockSidecarFetcher) FetchPeerIdentityLog(_ context.Context, _ string, infoHash [20]byte, _ net.IP, _ uint16) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	raw, ok := m.sources[infoHash]
	if !ok {
		return nil, fmt.Errorf("identity log hash %x not registered", infoHash)
	}
	return raw, nil
}

func (m *mockSidecarFetcher) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

var _ SidecarFetcher = (*mockSidecarFetcher)(nil)

// trustHarness owns the trust root: the identity a peer's chain has to reach,
// and the key that identity currently signs with.
type trustHarness struct {
	genesis  *scid.Genesis
	key      *ecdsa.PrivateKey
	verifier *snapshotauth.Verifier
}

func newTrustHarness(t *testing.T) *trustHarness {
	t.Helper()
	g, key := mintChainIdentity(t)
	roots, err := snapshotauth.ParseTrustRoots(g.DID)
	require.NoError(t, err)
	resolved, err := snapshotauth.ResolveTrustRoots(roots,
		func(string) ([]map[string]any, error) { return []map[string]any{g.Doc}, nil })
	require.NoError(t, err)
	return &trustHarness{genesis: g, key: key, verifier: snapshotauth.NewVerifier(resolved)}
}

func mintChainIdentity(t *testing.T) (*scid.Genesis, *ecdsa.PrivateKey) {
	t.Helper()
	cur, err := crypto.GenerateKey()
	require.NoError(t, err)
	next, err := crypto.GenerateKey()
	require.NoError(t, err)
	g, err := scid.NewChainGenesis(scid.GenesisParams{
		Chain:         scid.ChainRef{Name: "hoodi", GenesisHash: common.HexToHash("0xbe1a")},
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&cur.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&next.PublicKey))},
		Time:          time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)
	return g, cur
}

// peerIdentity is a peer as the gate sees it: an identity whose log binds the
// devp2p key it connects with.
type peerIdentity struct {
	key       *ecdsa.PrivateKey
	authority *ecdsa.PrivateKey
	genesis   *scid.Genesis
	logBytes  []byte
}

// identity is the peer as its own producer sees it, for driving the real
// BundleSource rather than a hand-built bundle.
func (p *peerIdentity) identity() *snapshotauth.NodeIdentity {
	return &snapshotauth.NodeIdentity{
		SCID: p.genesis.SCID,
		DID:  p.genesis.DID,
		Log:  []map[string]any{p.genesis.Doc},
	}
}

// anchor is what a consumer pins to trust this peer directly: its identity
// and how far its log had run.
func (p *peerIdentity) anchor(t *testing.T) string {
	t.Helper()
	spelling, err := snapshotauth.AnchorSpelling([]map[string]any{p.genesis.Doc})
	require.NoError(t, err)
	return spelling
}

func newPeerIdentity(t *testing.T) *peerIdentity {
	t.Helper()
	peerKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	authority, err := crypto.GenerateKey()
	require.NoError(t, err)
	successor, err := crypto.GenerateKey()
	require.NoError(t, err)
	g, err := scid.NewNodeGenesis(scid.NodeParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&authority.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&successor.PublicKey))},
		NodeKeys:      [][]byte{crypto.CompressPubkey(&peerKey.PublicKey)},
		Time:          time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)
	raw, err := scid.MarshalLog([]map[string]any{g.Doc})
	require.NoError(t, err)
	return &peerIdentity{key: peerKey, authority: authority, genesis: g, logBytes: raw}
}

func (p *peerIdentity) enrSCID(t *testing.T) enr.SCID {
	t.Helper()
	raw, err := base58.Decode(p.genesis.SCID)
	require.NoError(t, err)
	require.Len(t, raw, 32)
	var out enr.SCID
	copy(out[:], raw)
	return out
}

// grantTo seals one hop: the harness's root delegates command to audience.
func (h *trustHarness) grantTo(t *testing.T, audienceDID, command string) []byte {
	t.Helper()
	exp := time.Now().Add(24 * time.Hour).Unix()
	raw, err := ucan.Seal(t.Context(), &ucan.Delegation{
		Issuer:   h.genesis.DID,
		Audience: audienceDID,
		Subject:  h.genesis.DID,
		Command:  command,
		Nonce:    []byte(command + audienceDID),
		Expires:  &exp,
	}, scid.LocalSigner(h.key))
	require.NoError(t, err)
	return raw
}

// bundleFor builds what a peer publishes alongside its manifest: the chain
// from the root to it, and the log that chain's audience is checked against.
func (h *trustHarness) bundleFor(t *testing.T, peer *peerIdentity, command string) []byte {
	t.Helper()
	raw, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
		Delegations: [][]byte{h.grantTo(t, peer.genesis.DID, command)},
		Logs:        [][]byte{peer.logBytes},
	})
	require.NoError(t, err)
	return raw
}

// makeSignedPeer constructs an enode.Node signed by peerKey.
func makeSignedPeer(t *testing.T, peerKey *ecdsa.PrivateKey, ct enr.Manifest, entries ...enr.Entry) *enode.Node {
	t.Helper()
	var r enr.Record
	r.Set(ct)
	for _, e := range entries {
		r.Set(e)
	}
	require.NoError(t, enode.SignV4(&r, peerKey))
	n, err := enode.New(enode.ValidSchemes, &r)
	require.NoError(t, err)
	return n
}

// writeV2Manifest writes a V2 manifest TOML naming its sidecars into dir and
// returns the path. dir is supplied by the caller so its lifetime is
// controlled (avoids cleanup-vs-fetch races at test teardown).
func writeV2Manifest(t *testing.T, dir, name, bundleHashHex, logHashHex string) string {
	return writeV2ManifestNaming(t, dir, name, bundleHashHex, logHashHex, "", "")
}

// writeV2ManifestNaming also names the sidecars by content, which is what a
// current publisher does. Empty CIDs stand for a publisher that predates them.
func writeV2ManifestNaming(t *testing.T, dir, name, bundleHashHex, logHashHex, bundleCID, logCID string) string {
	t.Helper()
	v2 := downloader.ChainTomlV2{
		Version:           2,
		AuthorityUCANHash: bundleHashHex,
		AuthorityUCANCID:  bundleCID,
		IdentityLogHash:   logHashHex,
		IdentityLogCID:    logCID,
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
// can wire sidecars by name.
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
	ucanFetcher  *mockSidecarFetcher
	harness      *trustHarness
	dir          string
	mu           sync.Mutex
	attestations map[string][20]byte
}

func newTrustEnv(t *testing.T, cfgMutate func(*TrustConfig, *trustHarness)) *trustEnv {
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
		Verifier:        harness.verifier,
		Fetcher:         ucanFetcher,
		RequiredCommand: snapshotauth.CommandAdvertise,
	}
	if cfgMutate != nil {
		cfgMutate(cfg, harness)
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
	return &trustEnv{
		env: e, ucanFetcher: ucanFetcher, harness: harness, dir: dir,
		attestations: map[string][20]byte{},
	}
}

// seed registers everything a peer publishes — its proof bundle, its identity
// log, and the manifest naming both — and returns the manifest's info-hash.
func (te *trustEnv) seed(t *testing.T, peer *peerIdentity, tag string, bundle []byte) (v2Hash [20]byte) {
	t.Helper()
	bundleHash := fakeHash("bundle-" + tag)
	te.ucanFetcher.register(bundleHash, bundle)

	logHash := fakeHash("log-" + tag)
	te.fetcher.registerSidecar(logHash, peer.logBytes)

	v2Path := writeV2ManifestNaming(t, te.dir, "v2-"+tag+".toml",
		hex.EncodeToString(bundleHash[:]), hex.EncodeToString(logHash[:]),
		contentID(t, bundle), contentID(t, peer.logBytes))
	v2Hash = fakeHash("v2-" + tag)
	te.fetcher.register(v2Hash, v2Path)
	te.attest(t, peer, tag, v2Path)
	return v2Hash
}

// attest mints the peer's word over exactly the bytes the consumer will
// receive, and registers it where the record will point.
func (te *trustEnv) attest(t *testing.T, peer *peerIdentity, tag, v2Path string) {
	t.Helper()
	manifestBytes, err := os.ReadFile(v2Path)
	require.NoError(t, err)
	raw, err := snapshotauth.MintAttestation(t.Context(), peer.genesis.DID,
		scid.LocalSigner(peer.authority), manifestBytes, time.Now().Add(time.Hour))
	require.NoError(t, err)

	hash := fakeHash("attest-" + tag)
	te.fetcher.registerSidecar(hash, raw)
	te.mu.Lock()
	te.attestations[peer.genesis.SCID] = hash
	te.mu.Unlock()
}

// settled waits for a peer's pipeline goroutine to finish. Without it a test
// that asserts nothing was published is only asking before the answer exists.
func (te *trustEnv) settled(t *testing.T, node *enode.Node) {
	t.Helper()
	te.bus.WaitAsync()
	id := node.ID().String()
	waitFor(t, func() bool {
		te.p.mu.Lock()
		defer te.p.mu.Unlock()
		_, busy := te.p.inflight[id]
		return !busy
	}, 2*time.Second, "peer pipeline finished")
	te.bus.WaitAsync()
}

// connect fires a PeerConnected for a record claiming the peer's identity.
func (te *trustEnv) connect(t *testing.T, peer *peerIdentity, v2Hash [20]byte) *enode.Node {
	t.Helper()
	te.mu.Lock()
	attestHash := te.attestations[peer.genesis.SCID]
	te.mu.Unlock()
	node := makeSignedPeer(t, peer.key,
		enr.Manifest{InfoHash: v2Hash, AttestationHash: attestHash}, peer.enrSCID(t))
	te.sentry.PublishPeerConnected(node)
	return node
}

func TestTrustGate_NilTrustPreservesOldBehaviour(t *testing.T) {
	// Without SetTrust, the manifest_exchange Provider behaves as
	// before. (Standard env from provider_test.go.)
	e := newEnv(t)

	seedPath, hash := seedPeerManifest(t, t.TempDir(), makeInventory(t))
	e.fetcher.register(hash, seedPath)

	peer := makePeerNode(t, &enr.Manifest{InfoHash: hash})
	e.sentry.PublishPeerConnected(peer)

	waitFor(t, func() bool { return e.receivedCount() == 1 },
		2*time.Second, "PeerManifestReceived published with no trust gate")
}

// The peer publishes a chain from the configured root to its own identity,
// and the log that identity is proved by. Nothing has to be fetched from the
// root for the consumer to decide.
func TestTrustGate_ValidBundleIsAccepted(t *testing.T) {
	te := newTrustEnv(t, nil)
	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "ok", te.harness.bundleFor(t, peer, snapshotauth.CommandSnapshot))

	te.connect(t, peer, v2Hash)
	waitFor(t, func() bool { return te.receivedCount() == 1 },
		2*time.Second, "a chain reaching the configured root admits PeerManifestReceived")
}

// A bundle is addressed to an identity. A peer that claims none offers no
// audience to match, and an advertisement nobody can be held to is not one.
func TestTrustGate_PeerClaimingNoIdentityIsRejected(t *testing.T) {
	te := newTrustEnv(t, nil)
	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "noclaim", te.harness.bundleFor(t, peer, snapshotauth.CommandSnapshot))

	node := makeSignedPeer(t, peer.key, enr.Manifest{InfoHash: v2Hash})
	te.sentry.PublishPeerConnected(node)
	te.settled(t, node)

	require.Equal(t, 0, te.receivedCount(),
		"a peer under trust must say which identity its grant was issued to")
}

// A grant issued to someone else is not this peer's to present, however well
// it verifies. Without the audience check a bundle would be bearer paper.
func TestTrustGate_BundleAddressedToAnotherIdentityIsRejected(t *testing.T) {
	te := newTrustEnv(t, nil)
	peer := newPeerIdentity(t)
	other := newPeerIdentity(t)

	stolen, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
		Delegations: [][]byte{te.harness.grantTo(t, other.genesis.DID, snapshotauth.CommandSnapshot)},
		Logs:        [][]byte{peer.logBytes, other.logBytes},
	})
	require.NoError(t, err)

	v2Hash := te.seed(t, peer, "stolen", stolen)
	te.settled(t, te.connect(t, peer, v2Hash))

	require.Equal(t, 0, te.receivedCount(),
		"a grant issued to another identity must not admit this peer")
}

// Commands are paths: a grant of /activate/snapshot does not confer
// /snapshot/advertise, which is what the gate asks for.
func TestTrustGate_BundleGrantingAnotherCommandIsRejected(t *testing.T) {
	te := newTrustEnv(t, nil)
	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "wrongcmd", te.harness.bundleFor(t, peer, snapshotauth.CommandActivateSnapshot))

	te.settled(t, te.connect(t, peer, v2Hash))

	require.Equal(t, 0, te.receivedCount(),
		"a grant that does not cover the required command must be rejected")
}

func TestTrustGate_BundleUnderAnotherRootIsRejectedAndPeerBlacklisted(t *testing.T) {
	te := newTrustEnv(t, func(c *TrustConfig, _ *trustHarness) {
		c.BlacklistDuration = 50 * time.Millisecond
	})
	rogue := newTrustHarness(t)
	peer := newPeerIdentity(t)

	bundle, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
		Delegations: [][]byte{rogue.grantTo(t, peer.genesis.DID, snapshotauth.CommandSnapshot)},
		Logs:        [][]byte{peer.logBytes, logBytesOf(t, rogue.genesis)},
	})
	require.NoError(t, err)

	v2Hash := te.seed(t, peer, "rogue", bundle)
	node := te.connect(t, peer, v2Hash)
	te.settled(t, node)

	require.Equal(t, 0, te.receivedCount(),
		"a chain reaching no configured root must not produce PeerManifestReceived")

	callsBefore := te.ucanFetcher.callCount()
	te.sentry.PublishPeerConnected(node)
	te.settled(t, node)
	require.Equal(t, callsBefore, te.ucanFetcher.callCount(),
		"blacklisted peer must not re-trigger a bundle fetch")
}

func logBytesOf(t *testing.T, g *scid.Genesis) []byte {
	t.Helper()
	raw, err := scid.MarshalLog([]map[string]any{g.Doc})
	require.NoError(t, err)
	return raw
}

func TestTrustGate_MissingBundleHashRejects(t *testing.T) {
	te := newTrustEnv(t, nil)
	peer := newPeerIdentity(t)

	logHash := fakeHash("log-nobundle")
	te.fetcher.registerSidecar(logHash, peer.logBytes)
	v2Path := writeV2Manifest(t, te.dir, "no-bundle.toml", "", hex.EncodeToString(logHash[:]))
	v2Hash := fakeHash("v2-nobundle")
	te.fetcher.register(v2Hash, v2Path)

	te.settled(t, te.connect(t, peer, v2Hash))

	require.Equal(t, 0, te.receivedCount(),
		"a manifest naming no proof bundle must be rejected when trust is configured")
}

func TestTrustGate_CachedTrustSkipsReverify(t *testing.T) {
	te := newTrustEnv(t, nil)
	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "cached", te.harness.bundleFor(t, peer, snapshotauth.CommandSnapshot))

	node := te.connect(t, peer, v2Hash)
	waitFor(t, func() bool { return te.receivedCount() == 1 }, 2*time.Second, "first publish")
	firstCalls := te.ucanFetcher.callCount()

	te.sentry.PublishPeerDisconnected(node.ID().String())
	te.bus.WaitAsync()
	te.sentry.PublishPeerConnected(node)
	waitFor(t, func() bool { return te.receivedCount() == 2 },
		2*time.Second, "reconnect publishes again")
	require.Equal(t, firstCalls, te.ucanFetcher.callCount(),
		"cached trust must short-circuit the bundle re-fetch")
}

func TestTrustGate_ReverifyOnReconnectEvictsCache(t *testing.T) {
	te := newTrustEnv(t, func(c *TrustConfig, _ *trustHarness) { c.ReverifyOnReconnect = true })
	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "reverify", te.harness.bundleFor(t, peer, snapshotauth.CommandSnapshot))

	node := te.connect(t, peer, v2Hash)
	waitFor(t, func() bool { return te.receivedCount() == 1 }, 2*time.Second, "first publish")
	firstCalls := te.ucanFetcher.callCount()

	te.sentry.PublishPeerDisconnected(node.ID().String())
	te.bus.WaitAsync()
	te.sentry.PublishPeerConnected(node)
	waitFor(t, func() bool { return te.receivedCount() == 2 },
		2*time.Second, "reconnect publishes again")

	require.Greater(t, te.ucanFetcher.callCount(), firstCalls,
		"ReverifyOnReconnect=true must re-fetch the bundle after disconnect")
}

// The vote is counted under the principal the root named, so a reconnect that
// short-circuits re-verification must still carry it. Losing it on a cache
// hit silently drops the peer's vote.
func TestTrustGate_CachedTrustKeepsTheVoterIdentity(t *testing.T) {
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

	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "voter", te.harness.bundleFor(t, peer, snapshotauth.CommandSnapshot))
	node := te.connect(t, peer, v2Hash)

	waitFor(t, func() bool { return te.receivedCount() == 1 }, 2*time.Second, "first publish")
	te.sentry.PublishPeerDisconnected(node.ID().String())
	te.bus.WaitAsync()
	te.sentry.PublishPeerConnected(node)
	waitFor(t, func() bool { return te.receivedCount() == 2 }, 2*time.Second, "reconnect publishes again")

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, issuers, 2)
	require.Equal(t, issuers[0], issuers[1], "the cached pass votes under the same identity")
	require.Equal(t, []byte(peer.genesis.DID), issuers[0],
		"the root delegated straight to this peer, so it is the authority")
}

// The development root replaces the old "any": every check still runs, and
// what makes it a test root is that its key is published, so any node can be
// granted authority under it without the operator wiring its DID anywhere.
func TestTrustGate_DevRootedPeerIsAccepted(t *testing.T) {
	devRoot, err := snapshotauth.DevRoot()
	require.NoError(t, err)
	resolved, err := snapshotauth.ResolveTrustRoots([]snapshotauth.TrustRoot{devRoot}, nil)
	require.NoError(t, err)

	te := newTrustEnv(t, func(c *TrustConfig, _ *trustHarness) {
		c.Verifier = snapshotauth.NewVerifier(resolved)
	})
	peer := newPeerIdentity(t)

	bundleBytes, err := (&snapshotauth.BundleSource{
		Identity: &snapshotauth.NodeIdentity{
			SCID: peer.genesis.SCID,
			DID:  peer.genesis.DID,
			Log:  []map[string]any{peer.genesis.Doc},
		},
		Grantor: snapshotauth.DevGrantor(),
		Grants:  []snapshotauth.GrantSpec{{Command: snapshotauth.CommandAdvertise, Validity: time.Hour}},
	}).Bundle(t.Context(), time.Now())
	require.NoError(t, err)

	v2Hash := te.seed(t, peer, "dev", bundleBytes)
	te.connect(t, peer, v2Hash)
	waitFor(t, func() bool { return te.receivedCount() == 1 },
		2*time.Second, "a grant under the development root admits the peer")
}

// Configuring a real root keeps development-rooted nodes out, which is the
// only thing that makes the published key safe to ship.
func TestTrustGate_DevRootedPeerIsRejectedUnderARealRoot(t *testing.T) {
	te := newTrustEnv(t, nil)
	peer := newPeerIdentity(t)

	bundleBytes, err := (&snapshotauth.BundleSource{
		Identity: &snapshotauth.NodeIdentity{
			SCID: peer.genesis.SCID,
			DID:  peer.genesis.DID,
			Log:  []map[string]any{peer.genesis.Doc},
		},
		Grantor: snapshotauth.DevGrantor(),
		Grants:  []snapshotauth.GrantSpec{{Command: snapshotauth.CommandAdvertise, Validity: time.Hour}},
	}).Bundle(t.Context(), time.Now())
	require.NoError(t, err)

	v2Hash := te.seed(t, peer, "devreject", bundleBytes)
	te.settled(t, te.connect(t, peer, v2Hash))

	require.Equal(t, 0, te.receivedCount(),
		"a development grant must not reach a configured real root")
}

func TestTrustGate_ARefusalIsReportedWithItsReason(t *testing.T) {
	te := newTrustEnv(t, nil)
	refused := make(chan flow.PeerManifestRefused, 4)
	require.NoError(t, te.bus.Subscribe(func(e flow.PeerManifestRefused) { refused <- e }))
	peer := newPeerIdentity(t)
	bundleBytes, err := (&snapshotauth.BundleSource{
		Identity: &snapshotauth.NodeIdentity{
			SCID: peer.genesis.SCID,
			DID:  peer.genesis.DID,
			Log:  []map[string]any{peer.genesis.Doc},
		},
		Grantor: snapshotauth.DevGrantor(),
		Grants:  []snapshotauth.GrantSpec{{Command: snapshotauth.CommandAdvertise, Validity: time.Hour}},
	}).Bundle(t.Context(), time.Now())
	require.NoError(t, err)

	node := te.connect(t, peer, te.seed(t, peer, "refused", bundleBytes))
	te.settled(t, node)

	select {
	case e := <-refused:
		require.Equal(t, node.ID().String(), e.PeerID)
		require.Contains(t, e.Reason, "no configured trust root")
	case <-time.After(2 * time.Second):
		t.Fatal("the refusal was not reported")
	}
}

// flooredRoot reconfigures a gate to know this root only by its anchor: its
// SCID and how far its log had run, with no local copy of the log at all.
func flooredRoot(t *testing.T, c *TrustConfig, h *trustHarness, depth int) {
	t.Helper()
	version, err := scid.VersionIDOf(h.genesis.Doc)
	require.NoError(t, err)

	roots, err := snapshotauth.ParseTrustRoots(
		fmt.Sprintf("%s@%d:%s", h.genesis.DID, depth, version))
	require.NoError(t, err)
	resolved, err := snapshotauth.ResolveTrustRoots(roots, nil)
	require.NoError(t, err)
	require.Nil(t, resolved[0].State, "the anchor alone proves nothing yet")

	ratchet := snapshotauth.NewLogRatchet()
	require.NoError(t, snapshotauth.SeedFloors(ratchet, resolved))
	c.Verifier = snapshotauth.NewVerifier(resolved)
	c.Ratchet = ratchet
}

// coldBundle is what a peer granted by a cold root publishes: the grant, its
// own log, and the root's log, because nothing else here holds a copy.
func (h *trustHarness) coldBundle(t *testing.T, peer *peerIdentity) []byte {
	t.Helper()
	raw, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
		Delegations: [][]byte{h.grantTo(t, peer.genesis.DID, snapshotauth.CommandSnapshot)},
		Logs:        [][]byte{peer.logBytes, logBytesOf(t, h.genesis)},
	})
	require.NoError(t, err)
	return raw
}

// A trust root kept cold is never a peer, so the node starts knowing only its
// anchor. The log arrives in the bundle of whoever advertises under it, and
// the chain is walked against that.
func TestTrustGate_ColdRootIsLearnedFromTheBundle(t *testing.T) {
	te := newTrustEnv(t, func(c *TrustConfig, h *trustHarness) {
		flooredRoot(t, c, h, 1)
	})

	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "cold", te.harness.coldBundle(t, peer))
	te.connect(t, peer, v2Hash)

	waitFor(t, func() bool { return te.receivedCount() == 1 },
		2*time.Second, "a cold root's log travels with the bundle that claims it")
}

// The same bundle, against an anchor that says the root's log had already run
// further: the copy carried is a truncation and must not be believed.
func TestTrustGate_ColdRootRefusesALogShortOfItsAnchor(t *testing.T) {
	te := newTrustEnv(t, func(c *TrustConfig, h *trustHarness) {
		flooredRoot(t, c, h, 2)
	})

	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "coldshort", te.harness.coldBundle(t, peer))
	te.settled(t, te.connect(t, peer, v2Hash))

	require.Equal(t, 0, te.receivedCount(),
		"a carried log short of the anchor's floor is a truncation")
}

// The deployment with no operator in it: a node vouches for itself, and a
// consumer that has decided to trust that node pins its anchor. The node's
// log travels in its own bundle, so the consumer needs no copy of it and the
// node never has to be asked for one.
func TestTrustGate_PublisherPinnedByItsOwnAnchorIsAccepted(t *testing.T) {
	peer := newPeerIdentity(t)

	te := newTrustEnv(t, func(c *TrustConfig, _ *trustHarness) {
		roots, err := snapshotauth.ParseTrustRoots(peer.anchor(t))
		require.NoError(t, err)
		resolved, err := snapshotauth.ResolveTrustRoots(roots, nil)
		require.NoError(t, err)
		ratchet := snapshotauth.NewLogRatchet()
		require.NoError(t, snapshotauth.SeedFloors(ratchet, resolved))
		c.Verifier = snapshotauth.NewVerifier(resolved)
		c.Ratchet = ratchet
	})

	bundle, err := (&snapshotauth.BundleSource{
		Identity: peer.identity(),
		Signer:   scid.LocalSigner(peer.authority),
		Grants:   []snapshotauth.GrantSpec{{Command: snapshotauth.CommandAdvertise, Validity: time.Hour}},
	}).Bundle(t.Context(), time.Now())
	require.NoError(t, err)

	v2Hash := te.seed(t, peer, "selfpinned", bundle)
	te.connect(t, peer, v2Hash)
	waitFor(t, func() bool { return te.receivedCount() == 1 },
		2*time.Second, "a node pinned by its own anchor is accepted on its own bundle")
}

// The same node, pinned by a consumer that trusts somebody else: a
// self-signed credential reaches no root but its own, which is what makes it
// harmless to publish one by default.
func TestTrustGate_SelfVouchingPublisherReachesNoOtherRoot(t *testing.T) {
	te := newTrustEnv(t, nil)
	peer := newPeerIdentity(t)

	bundle, err := (&snapshotauth.BundleSource{
		Identity: peer.identity(),
		Signer:   scid.LocalSigner(peer.authority),
		Grants:   []snapshotauth.GrantSpec{{Command: snapshotauth.CommandAdvertise, Validity: time.Hour}},
	}).Bundle(t.Context(), time.Now())
	require.NoError(t, err)

	v2Hash := te.seed(t, peer, "selfstranger", bundle)
	te.settled(t, te.connect(t, peer, v2Hash))

	require.Equal(t, 0, te.receivedCount(),
		"vouching for yourself proves nothing to someone who trusts another root")
}

// The record is signed, so a wrong info-hash is caught before anything is
// downloaded — but that check is only as good as the transport that carried
// the record. The attestation is checked against the bytes themselves, so a
// manifest that arrives any other way is still held to the publisher's word.
func TestTrustGate_ManifestWithoutAnAttestationIsRejected(t *testing.T) {
	te := newTrustEnv(t, nil)
	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "noattest", te.harness.bundleFor(t, peer, snapshotauth.CommandSnapshot))

	// The peer's record names no attestation, as a publisher that never
	// minted one would.
	node := makeSignedPeer(t, peer.key, enr.Manifest{InfoHash: v2Hash}, peer.enrSCID(t))
	te.sentry.PublishPeerConnected(node)
	te.settled(t, node)

	require.Equal(t, 0, te.receivedCount(),
		"a peer that says who it is must stand behind the bytes it publishes")
}

// An attestation over some other generation's bytes is not an attestation
// over these, however well it verifies on its own.
func TestTrustGate_AttestationOverOtherBytesIsRejected(t *testing.T) {
	te := newTrustEnv(t, nil)
	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "wrongbytes", te.harness.bundleFor(t, peer, snapshotauth.CommandSnapshot))

	stale, err := snapshotauth.MintAttestation(t.Context(), peer.genesis.DID,
		scid.LocalSigner(peer.authority), []byte("some other generation"),
		time.Now().Add(time.Hour))
	require.NoError(t, err)
	te.fetcher.registerSidecar(fakeHash("attest-wrongbytes"), stale)

	te.settled(t, te.connect(t, peer, v2Hash))

	require.Equal(t, 0, te.receivedCount(),
		"the attestation has to be over the bytes that arrived")
}

// A stranger's attestation over this peer's bytes says nothing about this
// peer, which is the whole point of binding it to the publisher's identity.
func TestTrustGate_AttestationByAnotherIdentityIsRejected(t *testing.T) {
	te := newTrustEnv(t, nil)
	peer := newPeerIdentity(t)
	stranger := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "stranger", te.harness.bundleFor(t, peer, snapshotauth.CommandSnapshot))

	manifestBytes, err := os.ReadFile(filepath.Join(te.dir, "v2-stranger.toml"))
	require.NoError(t, err)
	forged, err := snapshotauth.MintAttestation(t.Context(), stranger.genesis.DID,
		scid.LocalSigner(stranger.authority), manifestBytes, time.Now().Add(time.Hour))
	require.NoError(t, err)
	te.fetcher.registerSidecar(fakeHash("attest-stranger"), forged)

	te.settled(t, te.connect(t, peer, v2Hash))

	require.Equal(t, 0, te.receivedCount(),
		"only the publisher's own word counts for its own bytes")
}

func recordIssuers(te *trustEnv) func() [][]byte {
	var (
		mu      sync.Mutex
		issuers [][]byte
	)
	te.p.SetCanonicalValidator(func(issuer []byte, adv *downloader.ChainTomlV2) *downloader.ChainTomlV2 {
		mu.Lock()
		issuers = append(issuers, issuer)
		mu.Unlock()
		return adv
	})
	return func() [][]byte {
		mu.Lock()
		defer mu.Unlock()
		return append([][]byte(nil), issuers...)
	}
}

func serving(c *TrustConfig, _ *trustHarness) { c.ServeCommand = snapshotauth.CommandActivateSnapshot }

// A supplier holds copies. Its manifest says what it can serve, and must not
// count as a witness to what is canonical, or a fleet of caches could carry
// a quorum.
func TestTrustGate_ASupplierIsAdmittedWithoutAVote(t *testing.T) {
	te := newTrustEnv(t, serving)
	issuers := recordIssuers(te)
	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "supplier", te.harness.bundleFor(t, peer, snapshotauth.CommandActivateSnapshot))

	te.connect(t, peer, v2Hash)
	waitFor(t, func() bool { return te.receivedCount() == 1 }, 2*time.Second, "a supplier's manifest is used")
	require.Equal(t, [][]byte{nil}, issuers(), "and it votes under no identity")
}

func TestTrustGate_AnAdvertiserStillVotesWhenSuppliersAreAdmitted(t *testing.T) {
	te := newTrustEnv(t, serving)
	issuers := recordIssuers(te)
	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "voter", te.harness.bundleFor(t, peer, snapshotauth.CommandSnapshot))

	te.connect(t, peer, v2Hash)
	waitFor(t, func() bool { return te.receivedCount() == 1 }, 2*time.Second, "an advertiser's manifest is used")
	require.Equal(t, [][]byte{[]byte(peer.genesis.DID)}, issuers())
}

func TestTrustGate_AGrantCoveringNeitherIsRejectedWhenSuppliersAreAdmitted(t *testing.T) {
	te := newTrustEnv(t, serving)
	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "mapper", te.harness.bundleFor(t, peer, "/activate/map"))

	te.settled(t, te.connect(t, peer, v2Hash))
	require.Equal(t, 0, te.receivedCount())
}

// contentID is what a publisher stamps beside a sidecar's info-hash.
func contentID(t *testing.T, body []byte) string {
	t.Helper()
	if len(body) == 0 {
		return ""
	}
	id, err := cidstore.CIDOf(body)
	require.NoError(t, err)
	return id.String()
}

// A bundle's info-hash is a SHA-1 digest and only a locator, so the gate
// refuses bytes the manifest's CID does not name — whatever they verify as on
// their own.
func TestTrustGate_RefusesABundleTheCIDDoesNotName(t *testing.T) {
	te := newTrustEnv(t, nil)
	peer := newPeerIdentity(t)
	bundle := te.harness.bundleFor(t, peer, snapshotauth.CommandSnapshot)

	bundleHash := fakeHash("bundle-wrongcid")
	te.ucanFetcher.register(bundleHash, bundle)
	logHash := fakeHash("log-wrongcid")
	te.fetcher.registerSidecar(logHash, peer.logBytes)

	v2Path := writeV2ManifestNaming(t, te.dir, "v2-wrongcid.toml",
		hex.EncodeToString(bundleHash[:]), hex.EncodeToString(logHash[:]),
		contentID(t, []byte("a bundle this peer never published")), contentID(t, peer.logBytes))
	v2Hash := fakeHash("v2-wrongcid")
	te.fetcher.register(v2Hash, v2Path)
	te.attest(t, peer, "wrongcid", v2Path)

	te.settled(t, te.connect(t, peer, v2Hash))
	require.Equal(t, 0, te.receivedCount(),
		"a bundle the manifest's CID does not name must be refused")
}

// A peer admitted for snapshots is not thereby a tracker: telling it what we
// hold is a separate grant, so the verdict carries the two answers apart.
func TestMayTrackIsSeparateFromAdmission(t *testing.T) {
	s := newTrustState()
	now := time.Now()

	s.markVerified("admitted-only", now.Add(time.Hour), []byte("did:scid:x"), false)
	s.markVerified("may-track", now.Add(time.Hour), []byte("did:scid:y"), true)

	_, trusted := s.trusted("admitted-only", now)
	require.True(t, trusted, "admission is unaffected by the tracker grant")
	require.False(t, s.mayTrack("admitted-only", now))
	require.True(t, s.mayTrack("may-track", now))

	require.False(t, s.mayTrack("never-seen", now), "an unknown peer confers nothing")
}

// A lapsed verdict confers no tracker, or a grant would outlive its chain.
func TestMayTrackExpiresWithTheVerdict(t *testing.T) {
	s := newTrustState()
	now := time.Now()
	s.markVerified("peer", now.Add(-time.Second), []byte("did:scid:y"), true)
	require.False(t, s.mayTrack("peer", now))
}

func inTransition(c *TrustConfig, _ *trustHarness) { c.Transition = true }

// In transition the shipped preverified set is canonical without votes, so a
// peer that cannot prove a grant is still worth downloading from.
func TestTrustGate_InTransitionAnUnprovenPeerSuppliesWithoutAVote(t *testing.T) {
	te := newTrustEnv(t, inTransition)
	issuers := recordIssuers(te)
	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "anon", te.harness.bundleFor(t, peer, snapshotauth.CommandSnapshot))

	node := makeSignedPeer(t, peer.key, enr.Manifest{InfoHash: v2Hash})
	te.sentry.PublishPeerConnected(node)
	waitFor(t, func() bool { return te.receivedCount() == 1 }, 2*time.Second, "an unproven peer's manifest is used")
	require.Equal(t, [][]byte{nil}, issuers(), "and it votes under no identity")
}

func TestTrustGate_InTransitionAProvenPeerStillVotes(t *testing.T) {
	te := newTrustEnv(t, inTransition)
	issuers := recordIssuers(te)
	peer := newPeerIdentity(t)
	v2Hash := te.seed(t, peer, "voter", te.harness.bundleFor(t, peer, snapshotauth.CommandSnapshot))

	te.connect(t, peer, v2Hash)
	waitFor(t, func() bool { return te.receivedCount() == 1 }, 2*time.Second, "a proven peer's manifest is used")
	require.Equal(t, [][]byte{[]byte(peer.genesis.DID)}, issuers())
}
