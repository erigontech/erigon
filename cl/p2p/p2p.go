package p2p

import (
	"context"
	"crypto/ecdsa"
	"fmt"
	"math"
	"net"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/OffchainLabs/go-bitfield"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/metrics"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"

	"github.com/erigontech/erigon/cl/clparams"
	peerdasstate "github.com/erigontech/erigon/cl/das/state"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	elp2p "github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/discover"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
	p2pnat "github.com/erigontech/erigon/p2p/nat"
)

type P2PConfig struct {
	NetworkConfig *clparams.NetworkConfig
	BeaconConfig  *clparams.BeaconChainConfig
	IpAddr        string
	Port          int
	TCPPort       uint
	QUICPort      uint
	DisableQUIC   bool

	// Optional
	LocalIP        string
	EnableUPnP     bool
	RelayNodeAddr  string
	HostAddress    string
	HostDNS        string
	NoDiscovery    bool
	TmpDir         string
	LocalDiscovery bool

	// NAT is the NAT interface used to resolve the external IP for discv5 ENR and
	// libp2p multiaddrs. When set, ExternalIP is populated at startup via ExternalIP().
	// Supports extip:<IP>, stun, upnp, pmp modes (same as devp2p --nat flag).
	NAT        p2pnat.Interface
	ExternalIP net.IP // resolved from NAT at startup; set by NewP2Pmanager

	MaxPeerCount uint64
	// TrustedCIDRs are exempt from every per-address and per-block cap; each shares one limit, except
	// loopback, which stays unlimited.
	TrustedCIDRs []string
	// DisableIPBlockLimits restores go-libp2p's default connection limits, as released.
	DisableIPBlockLimits bool
	SubscribeAllTopics   bool // When true, advertise all attnets/syncnets of the current fork in ENR

	DataDir string // persistent storage dir; used to save the node key so ENR is stable across restarts

	PubsubTracer pubsub.RawTracer
}

type p2pManager struct {
	cfg      *P2PConfig
	pubsub   *pubsub.PubSub
	bwc      *metrics.BandwidthCounter
	host     host.Host
	gater    *Gater
	useful   *peerUsefulness
	heads    *PeerHeads
	deduper  *connDeduper
	udpv5    *discover.UDPv5
	ethClock eth_clock.EthereumClock

	enrMu     sync.Mutex
	enrEpoch  uint64
	cancelENR context.CancelFunc
	enrWG     sync.WaitGroup
	attnets   bitfield.Bitvector64
	syncnets  bitfield.Bitvector4
}

func loadOrGenerateKey(dataDir string) (*ecdsa.PrivateKey, error) {
	if dataDir == "" {
		return crypto.GenerateKey()
	}
	var cfg elp2p.NodeKeyConfig
	return cfg.LoadOrGenerateAndSave(filepath.Join(dataDir, "caplin-nodekey"))
}

func NewP2Pmanager(ctx context.Context, cfg *P2PConfig, logger log.Logger, ethClock eth_clock.EthereumClock) (P2PManager, error) {
	if discoveryAndQUICPortConflict(cfg) {
		return nil, fmt.Errorf("discovery and QUIC ports must differ: %d", cfg.Port)
	}

	// Resolve external IP from NAT once so both discv5 ENR and libp2p multiaddrs use
	// the same public address. ExtIP resolves immediately; STUN/UPnP make network calls.
	if cfg.NAT != nil {
		if extIP, err := cfg.NAT.ExternalIP(); err == nil {
			cfg.ExternalIP = extIP
			logger.Info("[Caplin] NAT external IP resolved", "ip", extIP, "nat", cfg.NAT)
		} else {
			logger.Warn("[Caplin] NAT external IP resolution failed — incoming peers may not reach this node", "nat", cfg.NAT, "err", err)
		}
	}

	// Setup discovery
	enodes := make([]*enode.Node, len(cfg.NetworkConfig.BootNodes))
	for i, bootnode := range cfg.NetworkConfig.BootNodes {
		newNode, err := enode.Parse(enode.ValidSchemes, bootnode)
		if err != nil {
			return nil, err
		}
		enodes[i] = newNode
	}

	privateKey, err := loadOrGenerateKey(cfg.DataDir)
	if err != nil {
		return nil, err
	}

	gater, err := NewGater(cfg)
	if err != nil {
		return nil, err
	}
	opts, err := buildOptions(cfg, privateKey)
	if err != nil {
		return nil, err
	}
	bwc := metrics.NewBandwidthCounter()
	opts = append(opts, libp2p.ConnectionGater(gater), libp2p.BandwidthReporter(bwc))
	host, err := libp2p.New(opts...)
	if err != nil {
		return nil, err
	}
	tcpPort := hostTCPPort(host)
	if tcpPort == 0 {
		host.Close()
		return nil, fmt.Errorf("failed to bind TCP listener on port %d", cfg.TCPPort)
	}
	cfg.TCPPort = tcpPort
	if cfg.DisableQUIC {
		cfg.QUICPort = 0
	} else {
		quicPort := hostQUICPort(host)
		if quicPort == 0 {
			host.Close()
			return nil, fmt.Errorf("failed to bind QUIC listener on port %d", cfg.QUICPort)
		}
		cfg.QUICPort = quicPort
	}

	p := p2pManager{
		cfg:      cfg,
		host:     host,
		gater:    gater,
		useful:   newPeerUsefulness(),
		heads:    NewPeerHeads(host.Network()),
		deduper:  newConnDeduper(host.ID(), host.Network()),
		bwc:      bwc,
		ethClock: ethClock,
	}
	host.Network().Notify(p.useful)
	p.useful.addConnected(host.Network())
	host.Network().Notify(p.heads)
	host.Network().Notify(p.deduper)
	p2pCtx, cancel := context.WithCancel(ctx)
	initialized := false
	defer func() {
		if initialized {
			return
		}
		cancel()
		if p.udpv5 != nil {
			p.udpv5.Close()
			if localNode := p.udpv5.LocalNode(); localNode != nil {
				localNode.Database().Close()
			}
		}
		host.Close()
	}()
	// pubsub
	psOpts, err := p.pubsubOptions(cfg.BeaconConfig)
	if err != nil {
		return nil, err
	}
	p.pubsub, err = pubsub.NewGossipSub(p2pCtx, host, psOpts...)
	if err != nil {
		return nil, err
	}

	// udpv5
	discCfg := discover.Config{
		PrivateKey: privateKey,
		Bootnodes:  enodes,
	}
	p.udpv5, err = NewUDPv5Listener(p2pCtx, cfg, discCfg, logger)
	if err != nil {
		return nil, err
	}

	// connect to bootnodes
	if err := p.connectToBootnodes(p2pCtx, discCfg); err != nil {
		return nil, err
	}

	// setup ENR
	if err := p.setupENR(); err != nil {
		return nil, err
	}
	enrQUIC := "unavailable"
	if endpoint, ok := p.udpv5.LocalNode().Node().QUICEndpoint(); ok {
		enrQUIC = endpoint.String()
	}
	logger.Info("[Caplin] P2P networking started",
		"tcp_port", cfg.TCPPort,
		"quic_enabled", !cfg.DisableQUIC,
		"quic_port", cfg.QUICPort,
		"enr_quic", enrQUIC,
		"advertised_addrs", host.Addrs())
	enrCtx, cancelENR := context.WithCancel(p2pCtx)
	p.cancelENR = cancelENR
	p.enrWG.Go(func() { p.updateENR(enrCtx) })
	go p.peerMonitor(p2pCtx)
	initialized = true
	return &p, nil
}

func discoveryAndQUICPortConflict(cfg *P2PConfig) bool {
	if cfg.DisableQUIC {
		return false
	}
	if cfg.Port <= 0 || uint(cfg.Port) != cfg.QUICPort {
		return false
	}
	discoveryIP := net.ParseIP(cfg.IpAddr)
	quicIP := discoveryIP
	if cfg.LocalIP != "" {
		quicIP = net.ParseIP(cfg.LocalIP)
	}
	if discoveryIP == nil || quicIP == nil {
		return false
	}
	sameFamily := discoveryIP.To4() != nil == (quicIP.To4() != nil)
	return discoveryIP.Equal(quicIP) || sameFamily && (discoveryIP.IsUnspecified() || quicIP.IsUnspecified())
}

func hostTCPPort(h host.Host) uint {
	return hostPort(h, multiaddr.P_TCP)
}

func hostQUICPort(h host.Host) uint {
	return hostPort(h, multiaddr.P_UDP)
}

func hostPort(h host.Host, protocol int) uint {
	for _, addr := range h.Network().ListenAddresses() {
		if protocol == multiaddr.P_UDP {
			if _, err := addr.ValueForProtocol(multiaddr.P_QUIC_V1); err != nil {
				continue
			}
		}
		v, err := addr.ValueForProtocol(protocol)
		if err != nil {
			continue
		}
		port, err := strconv.ParseUint(v, 10, 16)
		if err != nil || port == 0 {
			continue
		}
		return uint(port)
	}
	return 0
}

func (p *p2pManager) Pubsub() *pubsub.PubSub {
	return p.pubsub
}

func (p *p2pManager) Host() host.Host {
	return p.host
}

func (p *p2pManager) SetDialPolicy(dialable func(peer.ID) bool) {
	p.gater.SetDialPolicy(dialable)
}

func (p *p2pManager) MarkPeerUseful(pid peer.ID) {
	p.useful.mark(pid)
}

func (p *p2pManager) PeerLastUseful(pid peer.ID) (time.Time, bool) {
	return p.useful.lastUseful(pid)
}

func (p *p2pManager) PeerHeads() *PeerHeads {
	return p.heads
}

func (p *p2pManager) ConsumeDuplicateLoss(pid peer.ID) bool {
	return p.deduper.ConsumeDuplicateLoss(pid)
}

func (p *p2pManager) BandwidthCounter() *metrics.BandwidthCounter {
	return p.bwc
}

func (p *p2pManager) UDPv5Listener() *discover.UDPv5 {
	return p.udpv5
}

func (p *p2pManager) setupENR() error {
	node := p.udpv5.LocalNode()
	if node == nil {
		panic("local node is nil")
	}
	if p.cfg.QUICPort != 0 {
		ip := node.Node().IP()
		if ip == nil {
			ip = net.ParseIP(p.cfg.IpAddr)
		}
		if ip.To4() != nil {
			node.Set(enr.QUIC(p.cfg.QUICPort))
		} else if ip.To16() != nil {
			node.Set(enr.QUIC6(p.cfg.QUICPort))
		}
	}
	p.attnets = bitfield.NewBitvector64()
	p.syncnets = bitfield.NewBitvector4()
	if p.cfg.SubscribeAllTopics {
		// Advertise every attestation and sync committee subnet of the current fork
		// so that peers see us as a useful node and keep us connected.
		epoch := p.ethClock.GetCurrentEpoch()
		for i := range p.cfg.BeaconConfig.AttestationSubnetCountAtEpoch(epoch, p.cfg.NetworkConfig) {
			p.attnets.SetBitAt(i, true)
		}
		p.syncnets[0] = 0x0f
	}
	node.Set(enr.WithEntry(p.cfg.NetworkConfig.CgcKey, peerdasstate.EncodeCgc(p.cfg.BeaconConfig.CustodyRequirement)))
	p.enrEpoch = math.MaxUint64
	return p.publishENR()
}

func (p *p2pManager) StopENR() {
	p.cancelENR()
	p.enrWG.Wait()
}

func (p *p2pManager) LocalENR() *enode.Node {
	p.refreshENR()
	return p.udpv5.LocalNode().Node()
}

func (p *p2pManager) refreshENR() {
	p.enrMu.Lock()
	defer p.enrMu.Unlock()
	if p.enrEpoch != p.ethClock.GetCurrentEpoch() {
		if err := p.publishENR(); err != nil {
			log.Warn("[Sentinel] Could not refresh ENR", "err", err)
		}
	}
}

func (p *p2pManager) updateENR(ctx context.Context) {
	cfg := p.cfg.BeaconConfig
	genesis := p.ethClock.GenesisTime()
	maxUnix := uint64(math.MaxInt64 + time.Time{}.Unix())
	for ctx.Err() == nil {
		nextForkEpoch := p.ethClock.NextForkEpochIncludeBPO()
		p.refreshENR()
		delaySeconds := uint64(1)
		if nextForkEpoch == cfg.PQForkEpoch {
			delaySeconds = 0
		}
		if genesis > maxUnix-delaySeconds {
			return
		}
		lastWakeEpoch := (maxUnix - delaySeconds - genesis) / cfg.SecondsPerSlot / cfg.SlotsPerEpoch
		if nextForkEpoch > lastWakeEpoch {
			return
		}
		// sleep until next fork epoch
		wakeupTime := p.ethClock.GetSlotTime(nextForkEpoch * cfg.SlotsPerEpoch).Add(time.Duration(delaySeconds) * time.Second)
		log.Info("[Sentinel] Sleeping until next fork epoch", "nextForkEpoch", nextForkEpoch, "wakeupTime", wakeupTime)
		if common.Sleep(ctx, time.Until(wakeupTime)) != nil {
			return
		}
	}
}

func (p *p2pManager) SetENRAttSubnets(subnets []uint64) {
	p.enrMu.Lock()
	defer p.enrMu.Unlock()
	clear(p.attnets)
	for _, subnet := range subnets {
		p.attnets.SetBitAt(subnet, true)
	}
	if err := p.publishENR(); err != nil {
		log.Warn("[Sentinel] Could not publish attnets", "err", err)
	}
}

func (p *p2pManager) UpdateENRSyncNets(subnetIndex int, on bool) {
	p.enrMu.Lock()
	defer p.enrMu.Unlock()
	// Sync committee subnets use Bitvector4 (1 byte for 4 subnets).
	if subnetIndex < 0 || uint64(subnetIndex) >= p.syncnets.Len() {
		log.Error("[Sentinel] Sync subnet index out of range", "subnetIndex", subnetIndex)
		return
	}
	p.syncnets.SetBitAt(uint64(subnetIndex), on)
	if err := p.publishENR(); err != nil {
		log.Warn("[Sentinel] Could not publish syncnets", "err", err)
	}
	log.Debug("[Sentinel] Updated sync subnet", "subnetIndex", subnetIndex, "on", on)
}

func (p *p2pManager) publishENR() error {
	node := p.udpv5.LocalNode()
	cfg := p.cfg.NetworkConfig
	epoch := p.ethClock.GetCurrentEpoch()
	var entries, remove []enr.Entry
	for epoch != p.enrEpoch {
		id, err := p.ethClock.ForkId()
		if err != nil {
			return err
		}
		digest, err := p.ethClock.NextForkDigest()
		if err != nil {
			return err
		}
		if current := p.ethClock.GetCurrentEpoch(); epoch != current {
			epoch = current
			continue
		}
		entries = append(entries, enr.WithEntry(cfg.Eth2key, id), enr.WithEntry(cfg.NfdKey, digest))
		break
	}
	version := p.cfg.BeaconConfig.GetCurrentStateVersion(epoch)
	if version >= clparams.PQVersion {
		clear(p.syncnets)
		remove = append(remove, enr.WithEntry(cfg.SyncCommsSubnetKey, nil))
		LimitAttnets(p.attnets, p.cfg.BeaconConfig.AttestationSubnetCountPQ)
	} else {
		subnets := p.syncnets.Bytes()
		if !version.HasSyncCommittee() {
			subnets[0] = 0
		}
		entries = append(entries, enr.WithEntry(cfg.SyncCommsSubnetKey, subnets))
	}
	entries = append(entries, enr.WithEntry(cfg.AttSubnetKey, p.attnets.Bytes()))
	node.Update(entries, remove...)
	p.enrEpoch = epoch
	return nil
}

func LimitAttnets(attnets bitfield.Bitvector64, count uint64) {
	for i := count; i < attnets.Len(); i++ {
		attnets.SetBitAt(i, false)
	}
}
