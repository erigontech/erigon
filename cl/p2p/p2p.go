package p2p

import (
	"context"
	"crypto/ecdsa"
	"fmt"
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
	"github.com/erigontech/erigon/cl/lifecycle"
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
	SubscribeAllTopics   bool // When true, advertise all active attnets/syncnets in ENR

	DataDir string // persistent storage dir; used to save the node key so ENR is stable across restarts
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

	syncnetsMu sync.Mutex
	syncnets   bitfield.Bitvector4
}

func loadOrGenerateKey(dataDir string) (*ecdsa.PrivateKey, error) {
	if dataDir == "" {
		return crypto.GenerateKey()
	}
	var cfg elp2p.NodeKeyConfig
	return cfg.LoadOrGenerateAndSave(filepath.Join(dataDir, "caplin-nodekey"))
}

func NewP2Pmanager(ctx context.Context, cfg *P2PConfig, logger log.Logger, ethClock eth_clock.EthereumClock) (P2PManager, func(), error) {
	if discoveryAndQUICPortConflict(cfg) {
		return nil, nil, fmt.Errorf("discovery and QUIC ports must differ: %d", cfg.Port)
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
			return nil, nil, err
		}
		enodes[i] = newNode
	}

	privateKey, err := loadOrGenerateKey(cfg.DataDir)
	if err != nil {
		return nil, nil, err
	}

	gater, err := NewGater(cfg)
	if err != nil {
		return nil, nil, err
	}
	opts, err := buildOptions(cfg, privateKey)
	if err != nil {
		return nil, nil, err
	}
	bwc := metrics.NewBandwidthCounter()
	opts = append(opts, libp2p.ConnectionGater(gater), libp2p.BandwidthReporter(bwc))
	host, err := libp2p.New(opts...)
	if err != nil {
		return nil, nil, err
	}
	tcpPort := hostTCPPort(host)
	if tcpPort == 0 {
		host.Close()
		return nil, nil, fmt.Errorf("failed to bind TCP listener on port %d", cfg.TCPPort)
	}
	cfg.TCPPort = tcpPort
	if cfg.DisableQUIC {
		cfg.QUICPort = 0
	} else {
		quicPort := hostQUICPort(host)
		if quicPort == 0 {
			host.Close()
			return nil, nil, fmt.Errorf("failed to bind QUIC listener on port %d", cfg.QUICPort)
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
		return nil, nil, err
	}
	p.pubsub, err = pubsub.NewGossipSub(p2pCtx, host, psOpts...)
	if err != nil {
		return nil, nil, err
	}

	// udpv5
	discCfg := discover.Config{
		PrivateKey: privateKey,
		Bootnodes:  enodes,
	}
	p.udpv5, err = NewUDPv5Listener(p2pCtx, cfg, discCfg, logger)
	if err != nil {
		return nil, nil, err
	}

	// connect to bootnodes
	if err := p.connectToBootnodes(p2pCtx, discCfg); err != nil {
		return nil, nil, err
	}

	// setup ENR
	if err := p.setupENR(); err != nil {
		return nil, nil, err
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
	bundle := lifecycle.NewBundle()
	bundle.Start(p2pCtx)
	bundle.Go(p.updateENR)
	bundle.Go(p.peerMonitor)
	stop := func() {
		bundle.Stop()
		cancel()
		p.udpv5.Close()
		if localNode := p.udpv5.LocalNode(); localNode != nil {
			localNode.Database().Close()
		}
		if err := host.Close(); err != nil {
			logger.Warn("[Caplin] closing libp2p host", "err", err)
		}
	}
	initialized = true
	return &p, stop, nil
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

func (p *p2pManager) SetRefusePolicy(refused func(peer.ID) bool) {
	p.gater.SetRefusePolicy(refused)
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
	forkId, err := p.ethClock.ForkId()
	if err != nil {
		return err
	}
	nfd, err := p.ethClock.NextForkDigest()
	if err != nil {
		return err
	}
	initialAttnets := bitfield.NewBitvector64()
	p.syncnets = bitfield.NewBitvector4()
	if p.cfg.SubscribeAllTopics {
		// Advertise all 64 attestation subnets and all active sync committee subnets
		// so that peers see us as a useful node and keep us connected.
		for i := range 64 {
			initialAttnets.SetBitAt(uint64(i), true)
		}
		p.syncnets[0] = 0x0f
	}
	node.Set(enr.WithEntry(p.cfg.NetworkConfig.Eth2key, forkId))
	node.Set(enr.WithEntry(p.cfg.NetworkConfig.AttSubnetKey, initialAttnets.Bytes()))
	p.publishSyncnets()
	node.Set(enr.WithEntry(p.cfg.NetworkConfig.CgcKey, peerdasstate.EncodeCgc(p.cfg.BeaconConfig.CustodyRequirement)))
	node.Set(enr.WithEntry(p.cfg.NetworkConfig.NfdKey, nfd))
	return nil
}

func (p *p2pManager) updateENR(ctx context.Context) {
	node := p.udpv5.LocalNode()
	if node == nil {
		panic("local node is nil")
	}
	for {
		nextForkEpoch := p.ethClock.NextForkEpochIncludeBPO()
		if nextForkEpoch == p.cfg.BeaconConfig.FarFutureEpoch {
			break
		}
		wakeupTime := p.ethClock.GetSlotTime(nextForkEpoch * p.cfg.BeaconConfig.SlotsPerEpoch).Add(time.Second)
		log.Info("[Sentinel] Sleeping until next fork epoch", "nextForkEpoch", nextForkEpoch, "wakeupTime", wakeupTime)
		if err := common.Sleep(ctx, time.Until(wakeupTime)); err != nil {
			return
		}
		nfd, err := p.ethClock.NextForkDigest()
		if err != nil {
			log.Warn("[Sentinel] Could not get next fork digest", "err", err)
			break
		}
		node.Set(enr.WithEntry(p.cfg.NetworkConfig.NfdKey, nfd))
		forkId, err := p.ethClock.ForkId()
		if err != nil {
			log.Warn("[Sentinel] Could not get fork id", "err", err)
			break
		}
		node.Set(enr.WithEntry(p.cfg.NetworkConfig.Eth2key, forkId))
		p.syncnetsMu.Lock()
		p.publishSyncnets()
		p.syncnetsMu.Unlock()
		log.Info("[Sentinel] Updated fork id, nfd and syncnets")
	}
}

func (p *p2pManager) SetENRAttSubnets(subnets []uint64) {
	attnets := bitfield.NewBitvector64()
	for _, subnet := range subnets {
		attnets.SetBitAt(subnet, true)
	}
	p.udpv5.LocalNode().Set(enr.WithEntry(p.cfg.NetworkConfig.AttSubnetKey, attnets.Bytes()))
}

func (p *p2pManager) UpdateENRSyncNets(subnetIndex int, on bool) {
	p.syncnetsMu.Lock()
	defer p.syncnetsMu.Unlock()
	// Sync committee subnets use Bitvector4 (1 byte for 4 subnets).
	if subnetIndex < 0 || uint64(subnetIndex) >= p.syncnets.Len() {
		log.Error("[Sentinel] Sync subnet index out of range", "subnetIndex", subnetIndex)
		return
	}
	p.syncnets.SetBitAt(uint64(subnetIndex), on)
	p.publishSyncnets()
	log.Debug("[Sentinel] Updated sync subnet", "subnetIndex", subnetIndex, "on", on)
}

func (p *p2pManager) publishSyncnets() {
	subnets := p.syncnets.Bytes()
	if !p.cfg.BeaconConfig.GetCurrentStateVersion(p.ethClock.GetCurrentEpoch()).HasSyncCommittee() {
		subnets[0] = 0
	}
	p.udpv5.LocalNode().Set(enr.WithEntry(p.cfg.NetworkConfig.SyncCommsSubnetKey, subnets))
}
