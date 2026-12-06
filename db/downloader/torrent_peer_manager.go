package downloader

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

// TorrentPeerManager synchronizes the torrent client's peer set with the
// DevP2P peer set. It periodically scans known DevP2P peers for "bt" ENR
// entries and adds a peer to every torrent once its BT endpoint answers; an
// endpoint that does not answer is checked again later. When a DevP2P peer
// disconnects (disappears from the NodeSource), the torrent client handles the
// connection drop naturally — there is no explicit "remove peer" in the torrent API.
type TorrentPeerManager struct {
	client       *torrent.Client
	nodeSourceFn func() NodeSource
	logger       log.Logger

	// probe, inject and now default to dialing over the client's sockets, adding the peer to every
	// torrent and the wall clock; tests replace them.
	probe   func(ctx context.Context, addr string) bool
	inject  func(torrent.PeerInfo)
	reoffer func(torrent.PeerInfo)
	now     func() time.Time

	// knownPeers holds the DevP2P peers with a BT endpoint, reachable or not. Only sync touches it, from Run's one
	// goroutine, so it needs no lock.
	knownPeers map[enode.ID]btPeerInfo

	reachablePeers atomic.Pointer[[]torrent.PeerInfo]

	// selfIP is this node's externally-advertised IP, set from outside sync's goroutine.
	selfIP atomic.Pointer[net.IP]

	// trackerPermit resolves the predicate deciding which discovered nodes
	// may serve as trackers. Nil, or a nil result, permits none.
	trackerPermit func() TrackerPermit
}

const (
	// btPeerProbeTimeout bounds the one dial that checks a peer's BT endpoint.
	btPeerProbeTimeout = 10 * time.Second
	// An unreachable endpoint is checked again after btPeerRetryMin, doubling up to btPeerRetryMax.
	btPeerRetryMin = time.Minute
	btPeerRetryMax = 30 * time.Minute
)

type btPeerInfo struct {
	// candidates are the addresses to try, in order: the ENR's, plus a loopback one
	// when the peer shares our host, which a setup without hairpin NAT cannot reach
	// through the external IP.
	candidates []torrent.PeerInfo
	addr       torrent.PeerInfo // the candidate that answered
	reachable  bool             // added to the torrents
	retry      time.Duration    // wait before the next check of an unreachable endpoint
	retryAt    time.Time
}

// SetSelfIP records this node's externally-advertised IP, so a peer advertising the
// same IP also gets a loopback dial candidate. Pass nil to clear.
func (m *TorrentPeerManager) SetSelfIP(ip net.IP) {
	m.selfIP.Store(&ip)
}

func (m *TorrentPeerManager) self() net.IP {
	if ip := m.selfIP.Load(); ip != nil {
		return *ip
	}
	return nil
}

func peerCandidates(peerIP, selfIP net.IP, port enr.BT) []torrent.PeerInfo {
	ips := PeerDialIPs(peerIP, selfIP)
	out := make([]torrent.PeerInfo, 0, len(ips))
	for _, ip := range ips {
		out = append(out, torrent.PeerInfo{Addr: ipPortAddr{IP: ip, Port: int(port)}, Trusted: true})
	}
	return out
}

func sameCandidates(a, b []torrent.PeerInfo) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Addr.String() != b[i].Addr.String() {
			return false
		}
	}
	return true
}

// probeCandidates returns the index of the first candidate that answers, or -1.
func (m *TorrentPeerManager) probeCandidates(ctx context.Context, candidates []torrent.PeerInfo) int {
	for i, c := range candidates {
		if m.probe(ctx, c.Addr.String()) {
			return i
		}
	}
	return -1
}

func NewTorrentPeerManager(client *torrent.Client, nodeSourceFn func() NodeSource, logger log.Logger) *TorrentPeerManager {
	m := &TorrentPeerManager{
		client:       client,
		nodeSourceFn: nodeSourceFn,
		logger:       logger,
		knownPeers:   make(map[enode.ID]btPeerInfo),
		now:          time.Now,
	}
	m.probe = m.dialable
	m.inject = m.addPeerToAllTorrents
	m.reoffer = m.addPeerToUnservedTorrents
	return m
}

// Run starts the peer management loop. It should be called in a goroutine.
func (m *TorrentPeerManager) Run(ctx context.Context) {
	// Initial delay to let P2P establish connections.
	select {
	case <-ctx.Done():
		return
	case <-time.After(10 * time.Second):
	}

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		m.sync(ctx)

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// sync scans the current DevP2P peer set and adds the peers whose BT endpoint answers to every torrent.
// The torrent client dials a peer once per torrent and keeps no memory of failures across torrents, so an
// endpoint that does not answer (NAT, firewall) would cost thousands of dials, each waiting for its timeout.
// Each endpoint is checked with one dial first; an unreachable one is checked again later.
// syncTrackers hands the swarm's own trackers to every torrent.
//
// Trackers go on completed torrents too, unlike peers: a peer is a dial
// target and re-dialling one that has everything is wasted, but a tracker is
// how someone else finds what we have finished.
func (m *TorrentPeerManager) syncTrackers(nodes []*enode.Node) {
	if m.trackerPermit == nil || m.client == nil {
		return
	}
	permit := m.trackerPermit()
	n := publishDiscoveredTrackers(nodes, permit, func(announce [][]string) {
		for _, t := range m.client.Torrents() {
			t.AddTrackers(announce)
		}
	})
	if n > 0 {
		m.logger.Debug("[bt-peers] announcing to the swarm's trackers", "count", n)
	}
}

func (m *TorrentPeerManager) sync(ctx context.Context) {
	ns := m.nodeSourceFn()
	if ns == nil {
		return
	}

	nodes := ns.AllNodes() // may resolve each peer over the network, so the clock is read after it
	now := m.now()
	m.syncTrackers(nodes)
	currentPeers := make(map[enode.ID]struct{})
	var due []enode.ID

	for _, node := range nodes {
		var bt enr.BT
		if err := node.Record().Load(&bt); err != nil || bt == 0 {
			continue
		}
		ip := node.IP()
		if ip == nil {
			continue
		}
		id := node.ID()
		currentPeers[id] = struct{}{}
		candidates := peerCandidates(ip, m.self(), bt)
		p, known := m.knownPeers[id]
		if !known || !sameCandidates(p.candidates, candidates) {
			m.knownPeers[id] = btPeerInfo{candidates: candidates}
			due = append(due, id)
		} else if !p.reachable && !now.Before(p.retryAt) {
			due = append(due, id)
		}
	}
	// Forget peers that left the DevP2P peer set; they are checked again if they come back.
	for id := range m.knownPeers {
		if _, exists := currentPeers[id]; !exists {
			delete(m.knownPeers, id)
			m.logger.Debug("[bt-peers] peer left DevP2P, removed from tracking", "node", id.TerminalString())
		}
	}
	answered := make([]int, len(due))
	var probes sync.WaitGroup
	for i := range due {
		probes.Go(func() { answered[i] = m.probeCandidates(ctx, m.knownPeers[due[i]].candidates) }) // reads only
	}
	probes.Wait()
	checked := m.now() // a failed check can take its whole timeout; the wait starts after it

	var toInject []torrent.PeerInfo
	for i, id := range due {
		p := m.knownPeers[id]
		if answered[i] >= 0 {
			p.reachable = true
			p.addr = p.candidates[answered[i]]
			toInject = append(toInject, p.addr)
			m.logger.Debug("[bt-peers] added torrent peer from ENR", "node", id.TerminalString(), "addr", p.addr.Addr)
		} else {
			p.retry = min(max(2*p.retry, btPeerRetryMin), btPeerRetryMax)
			p.retryAt = checked.Add(p.retry)
			m.logger.Debug("[bt-peers] no BT endpoint from ENR answers", "node", id.TerminalString(), "candidates", len(p.candidates), "retryIn", p.retry)
		}
		m.knownPeers[id] = p
	}
	reachablePeers := make([]torrent.PeerInfo, 0, len(m.knownPeers))
	var toReoffer []torrent.PeerInfo
	justDue := make(map[enode.ID]struct{}, len(due))
	for _, id := range due {
		justDue[id] = struct{}{}
	}
	for id := range m.knownPeers {
		p := m.knownPeers[id]
		if !p.reachable {
			continue
		}
		reachablePeers = append(reachablePeers, p.addr)
		if _, added := justDue[id]; !added {
			toReoffer = append(toReoffer, p.addr)
		}
	}
	m.reachablePeers.Store(&reachablePeers) // before inject, so a torrent added meanwhile misses no peer
	for _, pi := range toInject {
		m.inject(pi)
	}
	for _, pi := range toReoffer {
		m.reoffer(pi)
	}
}

// Peers returns the peers whose BT endpoint answered, so a torrent added between
// syncs starts with them instead of waiting for the next one.
func (m *TorrentPeerManager) Peers() []torrent.PeerInfo {
	if p := m.reachablePeers.Load(); p != nil {
		return *p
	}
	return nil
}

// dialable reports whether addr accepts a connection over the torrent client's own sockets (uTP and TCP,
// as configured), the way the client would dial it.
func (m *TorrentPeerManager) dialable(ctx context.Context, addr string) bool {
	var dialers []torrent.Dialer
	for _, l := range m.client.Listeners() {
		if d, ok := l.(torrent.Dialer); ok {
			dialers = append(dialers, d)
		}
	}
	// torrent.DialFirst cannot be used: it never makes its result channel, so it blocks forever.
	ctx, cancel := context.WithTimeout(ctx, btPeerProbeTimeout)
	defer cancel()
	conns := make(chan net.Conn, len(dialers))
	for _, d := range dialers {
		go func() {
			conn, err := d.Dial(ctx, addr)
			if err != nil {
				conn = nil
			}
			conns <- conn
		}()
	}
	answered := false
	for range dialers {
		if conn := <-conns; conn != nil {
			answered = true
			cancel() // the other dials are no longer needed
			_ = conn.Close()
		}
	}
	return answered
}

// addPeerToAllTorrents adds the given peer to all currently active torrents.
func (m *TorrentPeerManager) addPeerToAllTorrents(pi torrent.PeerInfo) {
	for _, t := range m.client.Torrents() {
		t.AddPeers([]torrent.PeerInfo{pi})
	}
}

// addPeerToUnservedTorrents adds the peer to the incomplete torrents that no
// peer is serving: the client drops a peer after one failed dial and never
// dials it again, and a torrent already connected needs no second dial.
func (m *TorrentPeerManager) addPeerToUnservedTorrents(pi torrent.PeerInfo) {
	for _, t := range m.client.Torrents() {
		if t.Info() != nil && t.Complete().Bool() {
			continue
		}
		if len(t.PeerConns()) > 0 {
			continue
		}
		t.AddPeers([]torrent.PeerInfo{pi})
	}
}

// PeerCount returns the number of tracked torrent peers. Like sync, it must not run alongside Run.
func (m *TorrentPeerManager) PeerCount() int {
	return len(m.knownPeers)
}

// ipPortAddr is defined in chaintoml_consumer.go; adding a compile-time
// check to ensure it implements net.Addr (used by torrent.PeerInfo.Addr).
var _ net.Addr = ipPortAddr{}
