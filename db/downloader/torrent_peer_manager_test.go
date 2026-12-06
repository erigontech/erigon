package downloader

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

func TestTorrentPeerManager_TracksPeersWithBT(t *testing.T) {
	client, err := torrent.NewClient(newTestClientConfig(t, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	// Create two peers: one with BT port, one without.
	key1, _ := crypto.GenerateKey()
	key2, _ := crypto.GenerateKey()

	peerWithBT := makeNodeWithBT(t, key1, []byte{127, 0, 0, 1},
		&enr.Manifest{KnownBlocks: 100}, enr.BT(42069))
	peerWithoutBT := makeTestNode(t, key2, &enr.Manifest{KnownBlocks: 50})

	source := &mockNodeSource{nodes: []*enode.Node{peerWithBT, peerWithoutBT}}

	logger := log.New()

	m := NewTorrentPeerManager(client, func() NodeSource { return source }, logger)

	// First sync: tracks only the peer with a BT port. Nothing listens on it, so it is not added to the torrents.
	m.sync(t.Context())
	assert.Equal(t, 1, m.PeerCount())

	// Second sync with same peers: no change.
	m.sync(t.Context())
	assert.Equal(t, 1, m.PeerCount())

	// Remove the BT peer from the source.
	source.nodes = []*enode.Node{peerWithoutBT}
	m.sync(t.Context())
	assert.Equal(t, 0, m.PeerCount(), "peer should be forgotten when it leaves DevP2P")

	// Add it back.
	source.nodes = []*enode.Node{peerWithBT, peerWithoutBT}
	m.sync(t.Context())
	assert.Equal(t, 1, m.PeerCount(), "peer should be tracked again when it rejoins DevP2P")
}

// TestTorrentPeerManager_LateSetSelfIPUpgradesAddrs pins Bug D's fix: a
// peer discovered before SetSelfIP arrives only carries its ENR-IP in
// addrs (no 127.0.0.1 loopback fallback). On a subsequent sync after
// SetSelfIP records a matching self-IP, the peer's addrs must be
// recomputed and grow the loopback candidate — otherwise the same-host
// case (two erigon instances on one box, no hairpin NAT) never
// recovers.
func TestTorrentPeerManager_LateSetSelfIPUpgradesAddrs(t *testing.T) {
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = t.TempDir()
	cfg.ListenPort = 0
	cfg.NoDHT = true
	client, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	peerIP := []byte{198, 51, 100, 7} // a non-loopback IP
	key, _ := crypto.GenerateKey()
	peer := makeNodeWithBT(t, key, peerIP,
		&enr.Manifest{KnownBlocks: 100}, enr.BT(42069))
	source := &mockNodeSource{nodes: []*enode.Node{peer}}

	m := NewTorrentPeerManager(client, func() NodeSource { return source }, log.New())

	// Discovery sync runs BEFORE SetSelfIP — addrs has just the peer IP.
	m.sync(t.Context())
	assert.Equal(t, 1, m.PeerCount())
	got := m.knownPeers[peer.ID()].candidates
	assert.Len(t, got, 1, "pre-SetSelfIP: addrs should contain only the ENR-IP")

	// SetSelfIP arrives late with a matching self-IP. Next sync must
	// recompute addrs and add the 127.0.0.1 fallback.
	m.SetSelfIP(peerIP)
	m.sync(t.Context())
	got = m.knownPeers[peer.ID()].candidates
	assert.Len(t, got, 2, "post-SetSelfIP: addrs should contain ENR-IP plus 127.0.0.1 fallback")
}

func TestTorrentPeerManager_NilNodeSource(t *testing.T) {
	client, err := torrent.NewClient(newTestClientConfig(t, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	logger := log.New()
	m := NewTorrentPeerManager(client, func() NodeSource { return nil }, logger)

	// Should not panic when node source returns nil.
	m.sync(t.Context())
	assert.Equal(t, 0, m.PeerCount())
}

func TestTorrentAddedBetweenSyncsStartsWithTheKnownPeers(t *testing.T) {
	d := newDownloaderTest(t).downloader
	key, _ := crypto.GenerateKey()
	peer := makeNodeWithBT(t, key, []byte{198, 51, 100, 7}, &enr.Manifest{KnownBlocks: 100}, enr.BT(42069))
	pm := NewTorrentPeerManager(d.torrentClient, func() NodeSource { return &mockNodeSource{nodes: []*enode.Node{peer}} }, log.New())
	// Only reachable peers are handed out, and nothing is listening on the
	// fixture's address.
	pm.probe = func(context.Context, string) bool { return true }
	d.peerManager.Store(pm)
	pm.sync(t.Context())

	tor, isNew, err := d.addTorrent("v1.1-000000-000500-headers.seg", metainfo.Hash{1})
	require.NoError(t, err)
	require.True(t, isNew)
	var addrs []string
	for _, p := range tor.KnownSwarm() {
		addrs = append(addrs, p.Addr.String())
	}
	require.Contains(t, addrs, "198.51.100.7:42069")
}

// fakeReachability drives a TorrentPeerManager without dialing: it answers reachability per address and
// records probes and injections.
type fakeReachability struct {
	mu        sync.Mutex // the manager checks endpoints concurrently
	reachable map[string]bool
	probes    map[string]int
	injected  []string
	reoffered []string
	now       time.Time
}

func newFakeReachabilityManager(t *testing.T, source *mockNodeSource) (*TorrentPeerManager, *fakeReachability) {
	t.Helper()
	f := &fakeReachability{reachable: map[string]bool{}, probes: map[string]int{}, now: time.Now()}
	m := NewTorrentPeerManager(nil, func() NodeSource { return source }, log.New())
	m.probe = func(_ context.Context, addr string) bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.probes[addr]++
		return f.reachable[addr]
	}
	m.inject = func(pi torrent.PeerInfo) { f.injected = append(f.injected, pi.Addr.String()) }
	m.reoffer = func(pi torrent.PeerInfo) { f.reoffered = append(f.reoffered, pi.Addr.String()) }
	m.now = func() time.Time { return f.now }
	return m, f
}

func btNode(t *testing.T, port enr.BT) *enode.Node {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	return makeNodeWithBT(t, key, []byte{127, 0, 0, 1}, &enr.Manifest{KnownBlocks: 1}, port)
}

// A peer is added to the torrents only once its endpoint answered: an unreachable one would be dialed
// once per torrent, and every dial would wait for its timeout.
func TestTorrentPeerManagerAddsOnlyReachablePeers(t *testing.T) {
	source := &mockNodeSource{nodes: []*enode.Node{btNode(t, 1001), btNode(t, 1002)}}
	m, f := newFakeReachabilityManager(t, source)
	f.reachable["127.0.0.1:1002"] = true

	m.sync(t.Context())
	require.Equal(t, []string{"127.0.0.1:1002"}, f.injected)
	require.Equal(t, 2, m.PeerCount())

	m.sync(t.Context())
	require.Equal(t, []string{"127.0.0.1:1002"}, f.injected, "a reachable peer is added once")
	require.Equal(t, 1, f.probes["127.0.0.1:1002"], "a reachable peer is not checked again")
}

// The torrent client forgets a peer after one failed dial, so a torrent whose
// dial lost a race would never see a reachable peer again. Each later sync
// offers it once more to the torrents that are still being served by nobody.
func TestTorrentPeerManagerOffersAReachablePeerAgainOnEachSync(t *testing.T) {
	source := &mockNodeSource{nodes: []*enode.Node{btNode(t, 1001), btNode(t, 1002)}}
	m, f := newFakeReachabilityManager(t, source)
	f.reachable["127.0.0.1:1002"] = true

	m.sync(t.Context())
	require.Empty(t, f.reoffered, "a peer just added needs no second offer")

	m.sync(t.Context())
	require.Equal(t, []string{"127.0.0.1:1002"}, f.reoffered, "only the reachable peer")
	require.Equal(t, []string{"127.0.0.1:1002"}, f.injected)
	require.Equal(t, 1, f.probes["127.0.0.1:1002"], "and without checking it again")
}

// An unreachable peer is checked again after a growing wait, and added once it answers.
func TestTorrentPeerManagerRetriesAnUnreachablePeerWithBackoff(t *testing.T) {
	source := &mockNodeSource{nodes: []*enode.Node{btNode(t, 1001)}}
	m, f := newFakeReachabilityManager(t, source)
	const addr = "127.0.0.1:1001"

	wait := btPeerRetryMin
	m.sync(t.Context())
	for range 8 {
		f.now = f.now.Add(wait - time.Second)
		m.sync(t.Context())
		require.Equal(t, 1, f.probes[addr], "checked again before %v", wait)
		f.now = f.now.Add(time.Second)
		m.sync(t.Context())
		require.Equal(t, 2, f.probes[addr], "not checked again after %v", wait)
		f.probes[addr] = 1
		wait = min(2*wait, btPeerRetryMax)
	}
	require.Empty(t, f.injected)

	f.reachable[addr] = true
	f.now = f.now.Add(btPeerRetryMax)
	m.sync(t.Context())
	require.Equal(t, []string{addr}, f.injected)
}

// A peer that moves its endpoint is checked again at the new one.
func TestTorrentPeerManagerChecksAChangedEndpoint(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	source := &mockNodeSource{nodes: []*enode.Node{makeNodeWithBT(t, key, []byte{127, 0, 0, 1}, &enr.Manifest{KnownBlocks: 1}, 1001)}}
	m, f := newFakeReachabilityManager(t, source)
	f.reachable["127.0.0.1:1001"], f.reachable["127.0.0.1:1002"] = true, true

	m.sync(t.Context())
	source.nodes = []*enode.Node{makeNodeWithBT(t, key, []byte{127, 0, 0, 1}, &enr.Manifest{KnownBlocks: 1}, 1002)}
	m.sync(t.Context())
	require.Equal(t, []string{"127.0.0.1:1001", "127.0.0.1:1002"}, f.injected)
}

// The default check dials over the client's own sockets: a listening torrent client answers, a closed port
// does not.
func TestTorrentPeerManagerDefaultCheckDialsWithTheClientSockets(t *testing.T) {
	client, err := torrent.NewClient(newTestClientConfig(t, t.TempDir()))
	require.NoError(t, err)
	defer client.Close()
	remote, err := torrent.NewClient(newTestClientConfig(t, t.TempDir()))
	require.NoError(t, err)
	defer remote.Close()
	closed, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	closedAddr := closed.Addr().String()
	require.NoError(t, closed.Close())

	m := NewTorrentPeerManager(client, func() NodeSource { return nil }, log.New())
	require.True(t, m.probe(t.Context(), fmt.Sprintf("127.0.0.1:%d", remote.LocalPort())))
	require.False(t, m.probe(t.Context(), closedAddr))
}

// The wait before a check again starts when the failed check ends: listing the peers resolves them over
// the network, and a check can take up to its timeout.
func TestTorrentPeerManagerCountsTheWaitFromTheFailedCheck(t *testing.T) {
	source := &mockNodeSource{nodes: []*enode.Node{btNode(t, 1001)}}
	m, f := newFakeReachabilityManager(t, source)
	const addr = "127.0.0.1:1001"
	probe := m.probe
	m.probe = func(ctx context.Context, a string) bool {
		f.mu.Lock()
		f.now = f.now.Add(btPeerProbeTimeout) // a check that runs into its timeout
		f.mu.Unlock()
		return probe(ctx, a)
	}

	m.sync(t.Context())
	f.now = f.now.Add(btPeerRetryMin - time.Second)
	m.sync(t.Context())
	require.Equal(t, 1, f.probes[addr], "checked again before the wait after the failed check ended")
}

// A peer whose client accepts only uTP (--torrent.disable-tcp) must be found reachable over uTP.
func TestTorrentPeerManagerDefaultCheckReachesAUTPOnlyPeer(t *testing.T) {
	utpOnly := func() *torrent.Client {
		cfg := newTestClientConfig(t, t.TempDir())
		// One UDP socket on a port the OS picks: no second bind on a chosen port, which Windows can refuse.
		cfg.DisableUTP, cfg.DisableTCP, cfg.DisableIPv6 = false, true, true
		// The uTP socket drops a connection unless some torrent wants one; these clients have no torrents.
		cfg.AlwaysWantConns = true
		client, err := torrent.NewClient(cfg)
		require.NoError(t, err)
		t.Cleanup(func() { client.Close() })
		return client
	}
	client, remote := utpOnly(), utpOnly()

	m := NewTorrentPeerManager(client, func() NodeSource { return nil }, log.New())
	require.True(t, m.probe(t.Context(), fmt.Sprintf("127.0.0.1:%d", remote.LocalPort())))
}

// With dialing disabled (a zero download rate), the client never dials a peer, so the peer manager does not run: its
// reachability check would otherwise open outbound connections over the client's sockets.
func TestStartTorrentPeerManagerRespectsDisabledDialing(t *testing.T) {
	for _, dial := range []bool{false, true} {
		t.Run(fmt.Sprintf("dial=%v", dial), func(t *testing.T) {
			cfg := newTestClientConfig(t, t.TempDir())
			cfg.DialForPeerConns = dial
			client, err := torrent.NewClient(cfg)
			require.NoError(t, err)
			defer client.Close()
			d := &Downloader{
				cfg:           &downloadercfg.Cfg{ClientConfig: cfg},
				torrentClient: client,
				logger:        log.New(),
				nodeSourceFn:  func() NodeSource { return &mockNodeSource{} },
			}
			ctx, cancel := context.WithCancel(t.Context())

			d.StartTorrentPeerManager(ctx)
			cancel()
			d.wg.Wait()

			require.Equal(t, dial, d.peerManager.Load() != nil)
		})
	}
}

func TestDownloadedTorrentGetsKnownReachablePeers(t *testing.T) {
	d := newDownloaderTest(t).downloader
	source := &mockNodeSource{nodes: []*enode.Node{btNode(t, 1001), btNode(t, 1002)}}
	m := NewTorrentPeerManager(d.torrentClient, func() NodeSource { return source }, log.New())
	m.probe = func(_ context.Context, addr string) bool { return addr == "127.0.0.1:1002" }
	m.inject = func(torrent.PeerInfo) {} // the torrents below show only the peers the download path adds
	m.reoffer = func(torrent.PeerInfo) {}
	d.peerManager.Store(m)
	add := func(name string, hash byte) *torrent.Torrent {
		tor, _, _, _, err := d.addPreverifiedSnapshotForDownload([20]byte{hash}, name)
		require.NoError(t, err)
		return tor.Unwrap()
	}

	early := add("v1.0-000000-000500-headers.seg", 1)
	m.sync(t.Context())
	m.sync(t.Context()) // nothing new: the known peers stay available
	late := add("v1.0-000500-001000-headers.seg", 2)

	peers := late.KnownSwarm()
	require.Len(t, peers, 1)
	require.Equal(t, "127.0.0.1:1002", peers[0].Addr.String())

	d.afterAddForDownload(early)
	require.Empty(t, early.KnownSwarm(), "sync already added the peer to this torrent; a second add would dial it again")
}
