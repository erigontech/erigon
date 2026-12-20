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

package eez

import (
	"crypto/ecdsa"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
	"github.com/urfave/cli/v3"
	"google.golang.org/grpc/credentials"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/eez/attester"
	"github.com/erigontech/erigon/eez/composer"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/post"
	"github.com/erigontech/erigon/eez/overlay"
	"github.com/erigontech/erigon/eez/prove"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
	"github.com/erigontech/erigon/p2p/enode"
)

// ErrConfig reports EEZ flags that do not make a configuration.
var ErrConfig = errors.New("invalid EEZ configuration")

var (
	L1RPCFlag = cli.StringFlag{
		Name:  "eez.l1.rpc",
		Usage: "JSON-RPC endpoint of the L1 node the follower reads",
	}
	L1KVFlag = cli.StringFlag{
		Name:  "eez.l1.kv",
		Usage: "Private API address (host:port) of the Erigon L1 node the follower reads",
	}
	L1BeaconFlag = cli.StringFlag{
		Name:  "eez.l1.beacon",
		Usage: "REST endpoint of the L1 beacon node that serves the blobs of blob-backed batches",
	}
	L1BlobsFlag = cli.StringFlag{
		Name:  "eez.l1.blobs",
		Usage: "Directory of blobs named by versioned hash, read before the beacon node; blobs the beacon node serves are stored in it",
	}
	L1PollFlag = cli.DurationFlag{
		Name:  "eez.l1.poll",
		Usage: "Interval between reads of the L1 head",
		Value: 2 * time.Second,
	}
	L1LogChunkFlag = cli.Uint64Flag{
		Name:  "eez.l1.logchunk",
		Usage: "Widest block range of one L1 log query, halved when the node refuses it",
		Value: l1.LogChunk,
	}
	L1ReorgDepthFlag = cli.IntFlag{
		Name:  "eez.l1.reorgdepth",
		Usage: "Deepest L1 reorg the follower survives",
		Value: l1.DefaultReorgDepth,
	}
	SequencerRPCFlag = cli.StringFlag{
		Name:  "eez.sequencer.rpc",
		Usage: "JSON-RPC endpoint of the sequencer, whose blocks the follower takes as its unsafe head",
	}
	SyncL1OnlyFlag = cli.BoolFlag{
		Name:  "eez.sync.l1only",
		Usage: "Derive the whole history from L1 rather than take the history below L1's finalized root from L2 peers; unset, true on rollupX networks and false on rollup0 networks",
	}
	P2PListenFlag = cli.StringFlag{
		Name:  "eez.p2p.listen",
		Usage: "TCP multiaddr with a fixed port on which the node joins the signed-head overlay, such as /ip4/0.0.0.0/tcp/9100",
	}
	P2PPeersFlag = cli.StringFlag{
		Name:  "eez.p2p.peers",
		Usage: "Comma-separated static overlay peers, each an IP multiaddr ending in /p2p/<peer id>",
	}
	SequencerAddressFlag = cli.StringFlag{
		Name:  "eez.sequencer.address",
		Usage: "Address of the sequencer, whose signed heads the overlay or a composer process accepts; on the sequencer, the address of --eez.sequencer.keyfile",
	}
	ChainFlag = cli.StringFlag{
		Name:  "eez.chain",
		Usage: "EEZ network to run in the same process as the L1 chain of --chain, whose database the follower reads",
	}
	HTTPPortFlag = cli.IntFlag{
		Name:  "eez.http.port",
		Usage: "HTTP-RPC port of the EEZ chain of --eez.chain",
		Value: 8645,
	}
	HTTPAPIFlag = cli.StringFlag{
		Name:  "eez.http.api",
		Usage: "API namespaces the HTTP-RPC of the EEZ chain of --eez.chain serves",
		Value: "eth,debug,eez",
	}
	PortFlag = cli.IntFlag{
		Name:  "eez.port",
		Usage: "devp2p listening port of the EEZ chain of --eez.chain",
		Value: 30403,
	}
	BootnodesFlag = cli.StringFlag{
		Name:  "eez.bootnodes",
		Usage: "Comma-separated enode URLs from which the EEZ chain of --eez.chain discovers its L2 peers; unset, it runs no discovery",
	}
	StaticPeersFlag = cli.StringFlag{
		Name:  "eez.staticpeers",
		Usage: "Comma-separated enode URLs of L2 peers the EEZ chain of --eez.chain keeps connected",
	}
	TrustedPeersFlag = cli.StringFlag{
		Name:  "eez.trustedpeers",
		Usage: "Comma-separated enode URLs of L2 peers the EEZ chain of --eez.chain keeps connected, even above its peer limit",
	}
	SequencerFlag = cli.BoolFlag{
		Name:  "eez.sequencer",
		Usage: "Produce the EEZ chain's blocks from the transaction pool ahead of settlement",
	}
	ProofTimeFlag = cli.DurationFlag{
		Name:  "eez.proof.time",
		Usage: "Worst-case time the prover takes for a slot; it sizes the blocks produced ahead of their timestamps",
	}
	SubmissionSlackFlag = cli.DurationFlag{
		Name:  "eez.submission.slack",
		Usage: "How early a slot's batch must reach L1 before the next L1 block",
		Value: 100 * time.Millisecond,
	}
	ComposeTimeFlag = cli.DurationFlag{
		Name:  "eez.compose.time",
		Usage: "Least time from a slot's Sync trigger to its proof start, for composing the Sync block; it adds blocks produced ahead of their timestamps",
	}
	SequencerMaxDepthFlag = cli.Uint64Flag{
		Name:  "eez.sequencer.maxdepth",
		Usage: "Blocks past the latest settlement at which a steady slot pauses, 0 for no cap; the catch-up that follows ignores it",
		Value: sequencer.DefaultMaxDepth,
	}
	SequencerFeeRecipientFlag = cli.StringFlag{
		Name:  "eez.sequencer.feerecipient",
		Usage: "Beneficiary of the produced blocks; the chain's fee collector when unset",
	}
	SequencerKeyFileFlag = cli.StringFlag{
		Name:  "eez.sequencer.keyfile",
		Usage: "File holding the sequencer's private key, 64 hex characters, accessible to its owner only; the key signs the sequencer's heads",
	}

	ComposerFlag = cli.BoolFlag{
		Name:  "eez.composer",
		Usage: "Settle the sequencer's blocks on L1, with the cross-chain transactions its composers take; with --eez.composer.sequencer, build a remote sequencer's blocks instead",
	}
	PosterKeyFileFlag = cli.StringFlag{
		Name:  "eez.poster.keyfile",
		Usage: "File holding the private key that posts the batches on L1, 64 hex characters, accessible to its owner only",
	}
	AttestersFlag = cli.StringFlag{
		Name:  "eez.attesters",
		Usage: "Provers attesting the batches: one http(s)://host:port with --eez.attester.address and --eez.proofsystem, or up to 16 comma-separated url=attester=proofsystem; local in place of a URL is the attester in this node (--eez.attester.keyfile)",
	}
	AttestersCACertFlag = cli.StringFlag{
		Name:  "eez.attesters.tls.cacert",
		Usage: "PEM file of the authorities signing the https attesters' certificates; the system's when unset",
	}
	AttestersCertFlag = cli.StringFlag{
		Name:  "eez.attesters.tls.cert",
		Usage: "PEM certificate the https attesters authenticate the composer by",
	}
	AttestersKeyFlag = cli.StringFlag{
		Name:  "eez.attesters.tls.key",
		Usage: "PEM private key of --eez.attesters.tls.cert",
	}
	AttesterAddressFlag = cli.StringFlag{
		Name:  "eez.attester.address",
		Usage: "Address whose signature attests the batches",
	}
	AttesterKeyFileFlag = cli.StringFlag{
		Name:  "eez.attester.keyfile",
		Usage: "File holding the private key of the attester in this node, 64 hex characters, accessible to its owner only. It replays and checks the batches, but is not independent of the node that composes them",
	}
	AttesterVKeyFlag = cli.StringFlag{
		Name:  "eez.attester.vkey",
		Usage: "Verification key, in the rollup manager, of the proof system the attester in this node attests for, 32 bytes hex",
	}
	AttesterListenFlag = cli.StringFlag{
		Name:  "eez.attester.listen",
		Usage: "host:port where the attester in this node also serves other composers, on a second service with sessions of its own beside the node's; beyond loopback it requires the --eez.attester.tls flags",
	}
	AttesterTLSCACertFlag = cli.StringFlag{
		Name:  "eez.attester.tls.cacert",
		Usage: "PEM file of the authorities signing the certificates --eez.attester.listen requires of composers",
	}
	AttesterTLSCertFlag = cli.StringFlag{
		Name:  "eez.attester.tls.cert",
		Usage: "PEM certificate --eez.attester.listen serves",
	}
	AttesterTLSKeyFlag = cli.StringFlag{
		Name:  "eez.attester.tls.key",
		Usage: "PEM private key of --eez.attester.tls.cert",
	}
	ProofSystemFlag = cli.StringFlag{
		Name:  "eez.proofsystem",
		Usage: "L1 address of the proof system verifying the batches",
	}
	L1BuilderFlag = cli.StringFlag{
		Name:  "eez.l1.builder",
		Usage: "eth_sendBundle endpoint the batches are sent to; --eez.l1.rpc when unset, or with --eez.chain the L1 chain of this node. An L1 node without bundles takes them in its pool, for development only",
	}
	L1PriorityFeeFlag = cli.Uint64Flag{
		Name:  "eez.l1.priorityfee",
		Usage: "Priority fee of a batch's L1 transaction, in wei",
		Value: post.DefaultPriorityFee,
	}
	BatchMaxBlocksFlag = cli.Uint64Flag{
		Name:  "eez.batch.maxblocks",
		Usage: "Most blocks a batch settles, rounded down to a multiple of the Sync interval",
		Value: 300,
	}
	BatchMaxTxsFlag = cli.IntFlag{
		Name:  "eez.batch.maxtxs",
		Usage: "Most held cross-chain transactions a Sync block takes",
		Value: 50,
	}
	ComposerL1FrontFlag = cli.StringFlag{
		Name:  "eez.composer.l1front",
		Usage: "host:port of the L1 front, where wallets send the L1 transactions that call into the chain; set, steady Sync blocks carry their effects. Forwards other requests to an http(s) --eez.l1.rpc, or with --eez.chain to the L1 chain of this node",
	}
	ComposerExpectExternalFlag = cli.BoolFlag{
		Name:  "eez.composer.expectexternal",
		Usage: "Expect other composers to settle the chain: their settlements are logged as information, not as errors",
	}
	ComposerL2FrontFlag = cli.StringFlag{
		Name:  "eez.composer.l2front",
		Usage: "host:port of the L2 front, where wallets send the chain's transactions that call L1; rollup0 chains only",
	}
	ComposeListenFlag = cli.StringFlag{
		Name:  "eez.compose.listen",
		Usage: "host:port where composer processes subscribe over compose.v1 and build the sequencer's blocks; requires --eez.sequencer.keyfile, whose heads they follow, beside its own composer, when that has a front",
	}
	ComposeTicketTimeoutFlag = cli.DurationFlag{
		Name:  "eez.compose.tickettimeout",
		Usage: "how long a Live, Future or plain Sync block waits for the composers' answers, from 100ms to below the L2 block time",
		Value: 500 * time.Millisecond,
	}
	ComposeTLSCACertFlag = cli.StringFlag{
		Name:  "eez.compose.tls.cacert",
		Usage: "PEM file of the authorities signing the composer processes' certificates; with --eez.compose.tls.cert and --eez.compose.tls.key, compose.v1 runs over mutual TLS and serves only the holders of such a certificate",
	}
	ComposeTLSCertFlag = cli.StringFlag{
		Name:  "eez.compose.tls.cert",
		Usage: "PEM certificate chain the compose.v1 listener serves",
	}
	ComposeTLSKeyFlag = cli.StringFlag{
		Name:  "eez.compose.tls.key",
		Usage: "PEM private key of --eez.compose.tls.cert",
	}
	ComposerSequencerFlag = cli.StringFlag{
		Name:  "eez.composer.sequencer",
		Usage: "http://host:port, or https://host:port with the --eez.composer.sequencer.tls flags, of a sequencer's compose.v1 listener (its --eez.compose.listen): the node is a composer process of that sequencer, building its blocks and following the heads --eez.sequencer.address signs",
	}
	ComposerSequencerTLSCACertFlag = cli.StringFlag{
		Name:  "eez.composer.sequencer.tls.cacert",
		Usage: "PEM file of the authorities signing the https sequencer's certificate",
	}
	ComposerSequencerTLSCertFlag = cli.StringFlag{
		Name:  "eez.composer.sequencer.tls.cert",
		Usage: "PEM certificate chain the composer process presents to the https sequencer",
	}
	ComposerSequencerTLSKeyFlag = cli.StringFlag{
		Name:  "eez.composer.sequencer.tls.key",
		Usage: "PEM private key of --eez.composer.sequencer.tls.cert",
	}
	ComposerNameFlag = cli.StringFlag{
		Name:  "eez.composer.name",
		Usage: "Name of the composer process in the sequencer's logs, which proves nothing; its instance when unset",
	}
	ComposerFeeRecipientFlag = cli.StringFlag{
		Name:  "eez.composer.feerecipient",
		Usage: "Beneficiary of the blocks the composer process builds; the chain's fee collector when unset",
	}
	ComposerL2RPCFlag = cli.StringFlag{
		Name:  "eez.composer.l2rpc",
		Usage: "http(s) URL of the chain's JSON-RPC, which the L2 front reads and forwards to; this node's own eth API when unset",
	}
	BatchMaxGasFlag = cli.Uint64Flag{
		Name:  "eez.batch.maxgas",
		Usage: "Gas limit of a batch's L1 transaction, between 1,521,000 and 16,777,216 (EIP-7825); on a composer process, the sequencer's, which sizes its blocks",
		Value: composer.MaxPostBatchGas,
	}

	// The l2 section of the chain config; init writes them into the
	// section, a running node checks them against it.
	L1ChainIDFlag = cli.Uint64Flag{
		Name:  "eez.l1.chainid",
		Usage: "Chain id of the L1 the EEZ chain settles on",
	}
	RegistryFlag = cli.StringFlag{
		Name:  "eez.registry",
		Usage: "Address of the EEZ registry on L1",
	}
	RegistryDeployBlockFlag = cli.Uint64Flag{
		Name:  "eez.registry.deployblock",
		Usage: "L1 block the EEZ registry was deployed in",
	}
	RollupIDFlag = cli.Uint64Flag{
		Name:  "eez.rollupid",
		Usage: "Rollup id of the EEZ chain in the registry",
	}
	L1BlockTimeFlag = cli.DurationFlag{
		Name:  "eez.l1.blocktime",
		Usage: "L1 block time, whole seconds",
	}
	L2BlockTimeFlag = cli.DurationFlag{
		Name:  "eez.l2.blocktime",
		Usage: "EEZ block time, whole seconds",
	}
)

// Flags lists the EEZ command-line flags.
var Flags = []cli.Flag{
	&EnabledFlag, &L1RPCFlag, &L1KVFlag, &L1BeaconFlag, &L1BlobsFlag, &L1PollFlag, &L1LogChunkFlag, &L1ReorgDepthFlag, &SequencerRPCFlag, &SyncL1OnlyFlag,
	&P2PListenFlag, &P2PPeersFlag, &SequencerAddressFlag,
	&ChainFlag, &HTTPPortFlag, &HTTPAPIFlag, &PortFlag, &BootnodesFlag, &StaticPeersFlag, &TrustedPeersFlag,
	&SequencerFlag, &ProofTimeFlag, &SubmissionSlackFlag, &ComposeTimeFlag, &SequencerMaxDepthFlag, &SequencerFeeRecipientFlag, &SequencerKeyFileFlag,
	&ComposerFlag, &PosterKeyFileFlag, &AttestersFlag, &AttestersCACertFlag, &AttestersCertFlag, &AttestersKeyFlag, &AttesterAddressFlag, &ProofSystemFlag,
	&AttesterKeyFileFlag, &AttesterVKeyFlag, &AttesterListenFlag, &AttesterTLSCACertFlag, &AttesterTLSCertFlag, &AttesterTLSKeyFlag, &L1BuilderFlag, &L1PriorityFeeFlag,
	&BatchMaxBlocksFlag, &BatchMaxTxsFlag, &BatchMaxGasFlag, &ComposerL1FrontFlag, &ComposerL2FrontFlag, &ComposerL2RPCFlag, &ComposerExpectExternalFlag,
	&ComposeListenFlag, &ComposeTicketTimeoutFlag, &ComposeTLSCACertFlag, &ComposeTLSCertFlag, &ComposeTLSKeyFlag,
	&ComposerSequencerFlag, &ComposerSequencerTLSCACertFlag, &ComposerSequencerTLSCertFlag, &ComposerSequencerTLSKeyFlag, &ComposerNameFlag, &ComposerFeeRecipientFlag,
	&L1ChainIDFlag, &RegistryFlag, &RegistryDeployBlockFlag, &RollupIDFlag, &L1BlockTimeFlag, &L2BlockTimeFlag,
}

// Config is a node's EEZ configuration.
type Config struct {
	L1RPC        string
	L1KV         string
	L1Beacon     string
	L1Blobs      string
	L1Poll       time.Duration
	L1LogChunk   uint64
	L1ReorgDepth int
	SequencerRPC string
	// SyncL1Only, when set, chooses L1-only derivation or the history below
	// L1's finalized root from L2 peers; unset, the rule set chooses.
	SyncL1Only *bool
	// P2PListen is where the node joins the signed-head overlay, nil for
	// none; P2PPeers are its static peers and SequencerAddress the signer of
	// the heads it accepts, on a sequencer its own key's address.
	P2PListen        ma.Multiaddr
	P2PPeers         []peer.AddrInfo
	SequencerAddress *common.Address
	// Chain is the EEZ network an all-in-one node runs beside its L1 chain,
	// served on HTTPPort with the namespaces HTTPAPI. Its devp2p listens on
	// Port, zero unless set, and takes its peers from Bootnodes, StaticPeers
	// and TrustedPeers.
	Chain        string
	HTTPPort     int
	HTTPAPI      []string
	Port         int
	Bootnodes    []*enode.Node
	StaticPeers  []*enode.Node
	TrustedPeers []*enode.Node
	// Sequencer, when set, produces the chain's blocks.
	Sequencer *SequencerConfig
	// Composer, when set, builds the blocks of a remote sequencer.
	Composer *ComposerProcessConfig
	// L2 holds the l2 section fields the flags set.
	L2 L2Flags
}

// SequencerConfig is the configuration of a node's sequencer.
type SequencerConfig struct {
	ProofTime, SubmissionSlack, ComposeTime time.Duration
	MaxDepth                                uint64
	// FeeRecipient is the produced blocks' beneficiary; zero selects the
	// chain's fee collector.
	FeeRecipient common.Address
	// Key, when set, signs the sequencer's heads or, where the rule set has
	// them, its unsafe-block announcements instead.
	Key *ecdsa.PrivateKey
	// Composer, when set, settles the produced blocks.
	Composer *ComposerConfig
}

// ComposerConfig is the configuration of a sequencer's composer.
type ComposerConfig struct {
	// Fronts' L1 node is also the one the composer posts through.
	Fronts
	PosterKey *ecdsa.PrivateKey
	// Attesters attest the batches, each for its proof system.
	Attesters []Attester
	// AttestersTLS reaches the https attesters.
	AttestersTLS *tls.Config
	// OwnAttester is the one of Attesters in this node, if any.
	OwnAttester *OwnAttester
	// Builder takes the bundles; PriorityFee is a posting's tip in wei.
	Builder     string
	PriorityFee uint64
	MaxBlocks   uint64
	MaxGas      uint64
	// ExpectExternal reports settlements from other posters as expected.
	ExpectExternal bool
	// MaxTxs bounds the held transactions one Sync block takes.
	MaxTxs int
	// ComposeListen, when set, is where composer processes subscribe over
	// compose.v1; TicketTimeout bounds the wait for a block's answers, this
	// node's own composer's included.
	ComposeListen string
	TicketTimeout time.Duration
	// ComposeTLS, when set, secures compose.v1 with mutual TLS.
	ComposeTLS credentials.TransportCredentials
}

// Composes reports whether composers build the sequencer's blocks: its own,
// which needs a front, or the composer processes it serves.
func (c *ComposerConfig) Composes() bool { return c.Takes() || c.ComposeListen != "" }

// Fronts is where a composer reads L1 and takes cross-chain transactions.
type Fronts struct {
	// L1 is the URL of the L1 node the composer reads, empty for the L1 chain
	// of an all-in-one node.
	L1 string
	// L1Front, when set, is where the L1 front listens.
	L1Front string
	// L2Front, when set, is where the L2 front listens; it reads and
	// forwards to the chain's JSON-RPC at L2RPC, or to this node's own.
	L2Front, L2RPC string
}

// Takes reports whether f takes cross-chain transactions, on either side.
func (f Fronts) Takes() bool { return f.L1Front != "" || f.L2Front != "" }

// fronts reads the fronts' flags, reading L1 at node.
func fronts(cmd *cli.Command, node string) Fronts {
	return Fronts{L1: node, L1Front: cmd.String(ComposerL1FrontFlag.Name), L2Front: cmd.String(ComposerL2FrontFlag.Name), L2RPC: cmd.String(ComposerL2RPCFlag.Name)}
}

// ComposerProcessConfig is the configuration of a composer process, which
// builds the blocks of a remote sequencer over compose.v1 and follows the
// heads it signs.
type ComposerProcessConfig struct {
	// Sequencer is the URL of the sequencer's compose.v1 listener; Name names
	// the process in its logs.
	Sequencer, Name string
	// SequencerTLS reaches an https Sequencer.
	SequencerTLS *tls.Config
	// FeeRecipient is the beneficiary of the blocks; zero selects the
	// chain's fee collector.
	FeeRecipient common.Address
	Fronts
	// MaxGas is the sequencer's --eez.batch.maxgas, which sizes a block.
	MaxGas uint64
}

// Attester is a prover at URL whose attestations recover to Address, for
// the proof system ProofSystem.
type Attester struct {
	URL                  string
	Address, ProofSystem common.Address
}

// local is the URL of the attester in this node.
const local = "local"

// Own reports the attester in this node.
func (a Attester) Own() bool { return a.URL == local }

// OwnAttester is the configuration of the attester in this node.
type OwnAttester struct {
	Attester
	Key *ecdsa.PrivateKey
	// VKey is the proof system's verification key in the rollup manager.
	VKey common.Hash
	// Endpoint, when set, serves other composers too.
	Endpoint *attester.Endpoint
}

// maxAttesters bounds a batch's proof systems.
const maxAttesters = 16

// attesters reads --eez.attesters: url=attester=proofsystem entries, or one
// URL whose attester and proof system have flags of their own.
func attesters(cmd *cli.Command) ([]Attester, error) {
	v := cmd.String(AttestersFlag.Name)
	listed := strings.Contains(v, "=")
	if !listed {
		for _, f := range []*cli.StringFlag{&AttesterAddressFlag, &ProofSystemFlag} {
			if !cmd.IsSet(f.Name) {
				return nil, fmt.Errorf("%w: --%s requires --%s", ErrConfig, ComposerFlag.Name, f.Name)
			}
		}
		v += "=" + cmd.String(AttesterAddressFlag.Name) + "=" + cmd.String(ProofSystemFlag.Name)
	} else {
		for _, f := range []*cli.StringFlag{&AttesterAddressFlag, &ProofSystemFlag} {
			if cmd.IsSet(f.Name) {
				return nil, fmt.Errorf("%w: --%s with --%s entries naming their attesters", ErrConfig, f.Name, AttestersFlag.Name)
			}
		}
	}
	entries := strings.Split(v, ",")
	if len(entries) > maxAttesters {
		return nil, fmt.Errorf("%w: --%s: %d attesters, at most %d", ErrConfig, AttestersFlag.Name, len(entries), maxAttesters)
	}
	var out []Attester
	for i, e := range entries {
		parts := strings.Split(e, "=")
		if len(parts) != 3 {
			return nil, fmt.Errorf("%w: --%s entry %d is not url=attester=proofsystem", ErrConfig, AttestersFlag.Name, i+1)
		}
		for i := range parts {
			parts[i] = strings.TrimSpace(parts[i])
		}
		a := Attester{URL: parts[0]}
		if !a.Own() {
			if _, _, err := prove.Target(a.URL); err != nil {
				return nil, fmt.Errorf("%w: --%s: %w", ErrConfig, AttestersFlag.Name, err)
			}
		} else if slices.ContainsFunc(out, Attester.Own) {
			return nil, fmt.Errorf("%w: --%s: more than one attester in this node", ErrConfig, AttestersFlag.Name)
		}
		for _, x := range []struct {
			flag *cli.StringFlag
			v    string
			out  *common.Address
		}{{&AttesterAddressFlag, parts[1], &a.Address}, {&ProofSystemFlag, parts[2], &a.ProofSystem}} {
			if !common.IsHexAddress(x.v) || common.HexToAddress(x.v) == (common.Address{}) {
				name := x.flag.Name
				if listed {
					name = AttestersFlag.Name
				}
				return nil, fmt.Errorf("%w: --%s: %q is not an address", ErrConfig, name, x.v)
			}
			*x.out = common.HexToAddress(x.v)
		}
		if slices.ContainsFunc(out, func(o Attester) bool { return o.ProofSystem == a.ProofSystem }) {
			return nil, fmt.Errorf("%w: --%s: proof system %x listed twice", ErrConfig, AttestersFlag.Name, a.ProofSystem)
		}
		out = append(out, a)
	}
	return out, nil
}

var ownAttesterFlags = []*cli.StringFlag{&AttesterKeyFileFlag, &AttesterVKeyFlag, &AttesterListenFlag, &AttesterTLSCACertFlag, &AttesterTLSCertFlag, &AttesterTLSKeyFlag}

// ownAttester reads the flags of the attester in this node, nil when none of
// attesters is.
func ownAttester(cmd *cli.Command, attesters []Attester) (*OwnAttester, error) {
	i := slices.IndexFunc(attesters, Attester.Own)
	if i < 0 {
		for _, f := range ownAttesterFlags {
			if cmd.IsSet(f.Name) {
				return nil, fmt.Errorf("%w: --%s without a %s attester in --%s", ErrConfig, f.Name, local, AttestersFlag.Name)
			}
		}
		return nil, nil
	}
	for _, f := range ownAttesterFlags[:2] {
		if !cmd.IsSet(f.Name) {
			return nil, fmt.Errorf("%w: the %s attester of --%s requires --%s", ErrConfig, local, AttestersFlag.Name, f.Name)
		}
	}
	a := &OwnAttester{Attester: attesters[i]}
	var err error
	if a.Key, err = loadKey(cmd.String(AttesterKeyFileFlag.Name)); err != nil {
		return nil, fmt.Errorf("%w: --%s: %w", ErrConfig, AttesterKeyFileFlag.Name, err)
	}
	if address := crypto.PubkeyToAddress(a.Key.PublicKey); address != a.Address {
		return nil, fmt.Errorf("%w: --%s holds the key of %x, not of the attester %x", ErrConfig, AttesterKeyFileFlag.Name, address, a.Address)
	}
	vkey, err := hexutil.Decode(cmd.String(AttesterVKeyFlag.Name))
	if err != nil || len(vkey) != length.Hash {
		return nil, fmt.Errorf("%w: --%s is not 32 bytes hex", ErrConfig, AttesterVKeyFlag.Name)
	}
	a.VKey = common.BytesToHash(vkey)
	files, err := tlsFiles(cmd, &AttesterTLSCACertFlag, &AttesterTLSCertFlag, &AttesterTLSKeyFlag)
	listen := cmd.String(AttesterListenFlag.Name)
	switch {
	case err != nil:
		return nil, err
	case files != nil && listen == "":
		return nil, fmt.Errorf("%w: --%s requires --%s", ErrConfig, AttesterTLSCertFlag.Name, AttesterListenFlag.Name)
	case listen == "":
		return a, nil
	}
	endpoint := attester.EndpointConfig{Listen: listen, Admission: attester.DefaultAdmission}
	if files != nil {
		endpoint.CACert, endpoint.Cert, endpoint.Key = files[0], files[1], files[2]
	}
	if a.Endpoint, err = attester.NewEndpoint(endpoint); err != nil {
		return nil, fmt.Errorf("%w: --%s: %w", ErrConfig, AttesterListenFlag.Name, err)
	}
	return a, nil
}

// attestersTLS reads the --eez.attesters.tls flags, which concern an https
// attester.
func attestersTLS(cmd *cli.Command, attesters []Attester) (*tls.Config, error) {
	files := []*cli.StringFlag{&AttestersCACertFlag, &AttestersCertFlag, &AttestersKeyFlag}
	secure := slices.ContainsFunc(attesters, func(a Attester) bool {
		_, secure, _ := prove.Target(a.URL)
		return secure
	})
	for _, f := range files {
		if cmd.String(f.Name) != "" && !secure {
			return nil, fmt.Errorf("%w: --%s without an https attester in --%s", ErrConfig, f.Name, AttestersFlag.Name)
		}
	}
	config, err := prove.ClientTLS(cmd.String(AttestersCACertFlag.Name), cmd.String(AttestersCertFlag.Name), cmd.String(AttestersKeyFlag.Name))
	if err != nil {
		return nil, fmt.Errorf("%w: --eez.attesters.tls: %w", ErrConfig, err)
	}
	return config, nil
}

// tlsFiles returns the files of the CA, certificate and key flags of one end
// of mutual TLS: all three set, or none, which returns nil.
func tlsFiles(cmd *cli.Command, flags ...*cli.StringFlag) ([]string, error) {
	var files, missing []string
	for _, f := range flags {
		if v := cmd.String(f.Name); v != "" {
			files = append(files, v)
		} else {
			missing = append(missing, "--"+f.Name)
		}
	}
	switch len(files) {
	case 0:
		return nil, nil
	case len(flags):
		return files, nil
	}
	return nil, fmt.Errorf("%w: %s not set: mutual TLS takes all of the CA, certificate and key flags, or none for plaintext", ErrConfig, strings.Join(missing, " and "))
}

// L2Flags are the l2 section fields set on the command line.
type L2Flags struct {
	L1ChainID           *uint64
	Registry            *common.Address
	RegistryDeployBlock *uint64
	RollupID            *uint64
	L1BlockTime         *uint64
	BlockInterval       *uint64
}

// ConfigFromCLI reads the EEZ flags of cmd; nil when EEZ is not enabled.
func ConfigFromCLI(cmd *cli.Command) (*Config, error) {
	if !cmd.Bool(EnabledFlag.Name) {
		for _, f := range Flags {
			if name := f.Names()[0]; name != EnabledFlag.Name && cmd.IsSet(name) {
				return nil, fmt.Errorf("%w: --%s requires --%s", ErrConfig, name, EnabledFlag.Name)
			}
		}
		return nil, nil
	}
	c := &Config{
		L1RPC:        cmd.String(L1RPCFlag.Name),
		L1KV:         cmd.String(L1KVFlag.Name),
		L1Beacon:     cmd.String(L1BeaconFlag.Name),
		L1Blobs:      cmd.String(L1BlobsFlag.Name),
		L1Poll:       cmd.Duration(L1PollFlag.Name),
		L1LogChunk:   cmd.Uint64(L1LogChunkFlag.Name),
		L1ReorgDepth: int(cmd.Int(L1ReorgDepthFlag.Name)),
		SequencerRPC: cmd.String(SequencerRPCFlag.Name),
		Chain:        cmd.String(ChainFlag.Name),
	}
	if cmd.IsSet(SyncL1OnlyFlag.Name) {
		l1Only := cmd.Bool(SyncL1OnlyFlag.Name)
		c.SyncL1Only = &l1Only
	}
	if c.Chain != "" {
		c.HTTPPort = int(cmd.Int(HTTPPortFlag.Name))
		c.HTTPAPI = common.CliString2Array(cmd.String(HTTPAPIFlag.Name))
		if cmd.IsSet(PortFlag.Name) {
			if c.Port = int(cmd.Int(PortFlag.Name)); c.Port < 1 || c.Port > 65535 {
				return nil, fmt.Errorf("%w: --%s %d is out of range", ErrConfig, PortFlag.Name, c.Port)
			}
		}
		for _, p := range []struct {
			flag *cli.StringFlag
			out  *[]*enode.Node
		}{{&BootnodesFlag, &c.Bootnodes}, {&StaticPeersFlag, &c.StaticPeers}, {&TrustedPeersFlag, &c.TrustedPeers}} {
			urls := common.CliString2Array(cmd.String(p.flag.Name))
			if len(urls) == 0 {
				continue
			}
			nodes, err := enode.ParseNodesFromURLs(urls)
			if err != nil {
				return nil, fmt.Errorf("%w: --%s: %w", ErrConfig, p.flag.Name, err)
			}
			*p.out = nodes
		}
	} else {
		for _, f := range []cli.Flag{&HTTPPortFlag, &HTTPAPIFlag, &PortFlag, &BootnodesFlag, &StaticPeersFlag, &TrustedPeersFlag} {
			if name := f.Names()[0]; cmd.IsSet(name) {
				return nil, fmt.Errorf("%w: --%s requires --%s", ErrConfig, name, ChainFlag.Name)
			}
		}
	}
	sequencer, err := sequencerConfig(cmd)
	if err != nil {
		return nil, err
	}
	c.Sequencer = sequencer
	if c.Composer, err = composerProcessConfig(cmd); err != nil {
		return nil, err
	}
	if err := c.readOverlay(cmd); err != nil {
		return nil, err
	}
	l2, err := L2FlagsFromCLI(cmd)
	if err != nil {
		return nil, err
	}
	c.L2 = *l2
	if c.L1Poll <= 0 || c.L1LogChunk == 0 || c.L1ReorgDepth <= 0 {
		return nil, fmt.Errorf("%w: --%s, --%s and --%s must be positive", ErrConfig, L1PollFlag.Name, L1LogChunkFlag.Name, L1ReorgDepthFlag.Name)
	}
	return c, nil
}

// readOverlay reads the flags of the signed-head overlay. A follower's overlay
// accepts the heads --eez.sequencer.address signs; a sequencer's publishes
// those its key signs.
func (c *Config) readOverlay(cmd *cli.Command) error {
	if c.Composer != nil {
		// Its heads come over the link.
		a, err := addressFlag(cmd, &SequencerAddressFlag)
		c.SequencerAddress = &a
		return err
	}
	var set []string
	for _, f := range []cli.Flag{&P2PListenFlag, &P2PPeersFlag, &SequencerAddressFlag} {
		if name := f.Names()[0]; cmd.IsSet(name) {
			set = append(set, name)
		}
	}
	listen, address := cmd.IsSet(P2PListenFlag.Name), cmd.IsSet(SequencerAddressFlag.Name)
	switch {
	case len(set) == 0:
		return nil
	case c.SequencerRPC != "":
		return fmt.Errorf("%w: --%s and --%s both set the unsafe head", ErrConfig, set[0], SequencerRPCFlag.Name)
	case c.Sequencer == nil && listen != address:
		return fmt.Errorf("%w: --%s and --%s require each other", ErrConfig, P2PListenFlag.Name, SequencerAddressFlag.Name)
	case !listen:
		return fmt.Errorf("%w: --%s requires --%s", ErrConfig, set[0], P2PListenFlag.Name)
	}
	var err error
	if c.P2PListen, err = overlay.ParseListen(cmd.String(P2PListenFlag.Name)); err != nil {
		return fmt.Errorf("%w: --%s: %w", ErrConfig, P2PListenFlag.Name, err)
	}
	if c.P2PPeers, err = overlay.ParsePeers(cmd.String(P2PPeersFlag.Name)); err != nil {
		return fmt.Errorf("%w: --%s: %w", ErrConfig, P2PPeersFlag.Name, err)
	}
	if address {
		a, err := addressFlag(cmd, &SequencerAddressFlag)
		if err != nil {
			return err
		}
		c.SequencerAddress = &a
	}
	if c.Sequencer == nil {
		return nil
	}
	if c.Sequencer.Key == nil {
		return fmt.Errorf("%w: --%s requires --%s on the sequencer, whose overlay publishes the heads it signs", ErrConfig, P2PListenFlag.Name, SequencerKeyFileFlag.Name)
	}
	signer := crypto.PubkeyToAddress(c.Sequencer.Key.PublicKey)
	if address && *c.SequencerAddress != signer {
		return fmt.Errorf("%w: --%s %s is not the address of --%s, %s", ErrConfig, SequencerAddressFlag.Name, c.SequencerAddress.Hex(), SequencerKeyFileFlag.Name, signer.Hex())
	}
	c.SequencerAddress = &signer
	return nil
}

// addressFlag reads the address flag f.
func addressFlag(cmd *cli.Command, f *cli.StringFlag) (common.Address, error) {
	s := cmd.String(f.Name)
	if !common.IsHexAddress(s) {
		return common.Address{}, fmt.Errorf("%w: --%s %q is not an address", ErrConfig, f.Name, s)
	}
	return common.HexToAddress(s), nil
}

// sequencerConfig reads the sequencer flags, nil without --eez.sequencer.
func sequencerConfig(cmd *cli.Command) (*SequencerConfig, error) {
	if !cmd.Bool(SequencerFlag.Name) {
		refused := []cli.Flag{&ProofTimeFlag, &SubmissionSlackFlag, &ComposeTimeFlag, &SequencerMaxDepthFlag, &SequencerFeeRecipientFlag, &SequencerKeyFileFlag}
		if !cmd.IsSet(ComposerSequencerFlag.Name) {
			refused = append(append(refused, &ComposerFlag), composerFlags...)
		}
		for _, f := range refused {
			if name := f.Names()[0]; cmd.IsSet(name) {
				return nil, fmt.Errorf("%w: --%s requires --%s", ErrConfig, name, SequencerFlag.Name)
			}
		}
		return nil, nil
	}
	s := &SequencerConfig{
		ProofTime:       cmd.Duration(ProofTimeFlag.Name),
		SubmissionSlack: cmd.Duration(SubmissionSlackFlag.Name),
		ComposeTime:     cmd.Duration(ComposeTimeFlag.Name),
		MaxDepth:        cmd.Uint64(SequencerMaxDepthFlag.Name),
	}
	if s.ProofTime <= 0 {
		return nil, fmt.Errorf("%w: --%s needs a positive --%s", ErrConfig, SequencerFlag.Name, ProofTimeFlag.Name)
	}
	if cmd.String(SequencerFeeRecipientFlag.Name) != "" {
		var err error
		if s.FeeRecipient, err = addressFlag(cmd, &SequencerFeeRecipientFlag); err != nil {
			return nil, err
		}
	}
	if file := cmd.String(SequencerKeyFileFlag.Name); file != "" {
		key, err := loadKey(file)
		if err != nil {
			return nil, fmt.Errorf("%w: --%s: %w", ErrConfig, SequencerKeyFileFlag.Name, err)
		}
		s.Key = key
	}
	composer, err := composerConfig(cmd)
	if err != nil {
		return nil, err
	}
	if composer != nil && composer.ComposeListen != "" && s.Key == nil {
		return nil, fmt.Errorf("%w: --%s requires --%s: composers follow only the heads the sequencer signs", ErrConfig, ComposeListenFlag.Name, SequencerKeyFileFlag.Name)
	}
	s.Composer = composer
	return s, nil
}

var composerFlags = []cli.Flag{&PosterKeyFileFlag, &AttestersFlag, &AttestersCACertFlag, &AttestersCertFlag, &AttestersKeyFlag, &AttesterAddressFlag, &ProofSystemFlag, &AttesterKeyFileFlag, &AttesterVKeyFlag, &AttesterListenFlag, &AttesterTLSCACertFlag, &AttesterTLSCertFlag, &AttesterTLSKeyFlag, &L1BuilderFlag, &L1PriorityFeeFlag, &BatchMaxBlocksFlag, &BatchMaxTxsFlag, &BatchMaxGasFlag, &ComposerL1FrontFlag, &ComposerL2FrontFlag, &ComposerL2RPCFlag, &ComposerExpectExternalFlag, &ComposeListenFlag, &ComposeTicketTimeoutFlag, &ComposeTLSCACertFlag, &ComposeTLSCertFlag, &ComposeTLSKeyFlag}

// composerConfig reads the composer flags, nil without --eez.composer.
func composerConfig(cmd *cli.Command) (*ComposerConfig, error) {
	if !cmd.Bool(ComposerFlag.Name) {
		for _, f := range composerFlags {
			if name := f.Names()[0]; cmd.IsSet(name) {
				return nil, fmt.Errorf("%w: --%s requires --%s", ErrConfig, name, ComposerFlag.Name)
			}
		}
		return nil, nil
	}
	// Beside its L1, the composer posts through that chain.
	node := cmd.String(L1RPCFlag.Name)
	if node == "" && cmd.String(ChainFlag.Name) == "" {
		return nil, fmt.Errorf("%w: --%s posts through the L1 node of --%s", ErrConfig, ComposerFlag.Name, L1RPCFlag.Name)
	}
	c := &ComposerConfig{
		Fronts:      fronts(cmd, node),
		Builder:     cmd.String(L1BuilderFlag.Name),
		PriorityFee: cmd.Uint64(L1PriorityFeeFlag.Name),
		MaxBlocks:   cmd.Uint64(BatchMaxBlocksFlag.Name),
		MaxTxs:      int(cmd.Int(BatchMaxTxsFlag.Name)),

		ExpectExternal: cmd.Bool(ComposerExpectExternalFlag.Name),
		ComposeListen:  cmd.String(ComposeListenFlag.Name),
		TicketTimeout:  cmd.Duration(ComposeTicketTimeoutFlag.Name),
	}
	if _, _, err := net.SplitHostPort(c.ComposeListen); c.ComposeListen != "" && err != nil {
		return nil, fmt.Errorf("%w: --%s %q is not host:port", ErrConfig, ComposeListenFlag.Name, c.ComposeListen)
	}
	if err := c.Fronts.check(); err != nil {
		return nil, err
	}
	switch {
	case !c.Composes() && cmd.IsSet(ComposeTicketTimeoutFlag.Name):
		return nil, fmt.Errorf("%w: --%s requires a composer to wait for: --%s, --%s or --%s", ErrConfig, ComposeTicketTimeoutFlag.Name, ComposeListenFlag.Name, ComposerL1FrontFlag.Name, ComposerL2FrontFlag.Name)
	case c.TicketTimeout < 100*time.Millisecond:
		return nil, fmt.Errorf("%w: --%s %s is under 100ms, the least time a ticket gets", ErrConfig, ComposeTicketTimeoutFlag.Name, c.TicketTimeout)
	}
	files, err := tlsFiles(cmd, &ComposeTLSCACertFlag, &ComposeTLSCertFlag, &ComposeTLSKeyFlag)
	switch {
	case err != nil:
		return nil, err
	case files != nil && c.ComposeListen == "":
		return nil, fmt.Errorf("%w: --%s requires --%s", ErrConfig, ComposeTLSCertFlag.Name, ComposeListenFlag.Name)
	case files != nil:
		if c.ComposeTLS, err = grpcutil.TLS(files[0], files[1], files[2]); err != nil {
			return nil, fmt.Errorf("%w: --eez.compose.tls: %w", ErrConfig, err)
		}
	}
	if c.Builder == "" {
		c.Builder = node
	}
	// eth_sendBundle goes over HTTP.
	if c.Builder != "" && !isHTTP(c.Builder) {
		return nil, fmt.Errorf("%w: --%s %q is not an http(s) URL; set it beside a websocket --%s", ErrConfig, L1BuilderFlag.Name, l1.RedactURL(c.Builder), L1RPCFlag.Name)
	}
	for _, f := range []*cli.StringFlag{&PosterKeyFileFlag, &AttestersFlag} {
		if !cmd.IsSet(f.Name) {
			return nil, fmt.Errorf("%w: --%s requires --%s", ErrConfig, ComposerFlag.Name, f.Name)
		}
	}
	if c.Attesters, err = attesters(cmd); err != nil {
		return nil, err
	}
	if c.OwnAttester, err = ownAttester(cmd, c.Attesters); err != nil {
		return nil, err
	}
	key, err := loadKey(cmd.String(PosterKeyFileFlag.Name))
	if err != nil {
		return nil, fmt.Errorf("%w: --%s: %w", ErrConfig, PosterKeyFileFlag.Name, err)
	}
	if c.AttestersTLS, err = attestersTLS(cmd, c.Attesters); err != nil {
		return nil, err
	}
	if poster := crypto.PubkeyToAddress(key.PublicKey); slices.ContainsFunc(c.Attesters, func(a Attester) bool { return a.Address == poster }) {
		return nil, fmt.Errorf("%w: --%s holds the attester's key; posting and attesting are separate authorities", ErrConfig, PosterKeyFileFlag.Name)
	}
	c.PosterKey = key
	if c.MaxBlocks == 0 {
		return nil, fmt.Errorf("%w: --%s must be positive", ErrConfig, BatchMaxBlocksFlag.Name)
	}
	if c.MaxTxs <= 0 {
		return nil, fmt.Errorf("%w: --%s must be positive", ErrConfig, BatchMaxTxsFlag.Name)
	}
	var ok bool
	if c.MaxGas, ok = composer.PostBatchGasCeiling(cmd.Uint64(BatchMaxGasFlag.Name)); !ok {
		return nil, fmt.Errorf("%w: --%s %d is not between %d and %d", ErrConfig, BatchMaxGasFlag.Name, cmd.Uint64(BatchMaxGasFlag.Name),
			composer.MinPostBatchGas, composer.MaxPostBatchGas)
	}
	return c, nil
}

// check checks the fronts' addresses and upstreams: the L1 front forwards
// to L1, the L2 front reads and forwards to L2RPC, each to the chain in this
// process when unset.
func (f Fronts) check() error {
	for _, a := range []struct {
		flag *cli.StringFlag
		addr string
	}{{&ComposerL1FrontFlag, f.L1Front}, {&ComposerL2FrontFlag, f.L2Front}} {
		if _, _, err := net.SplitHostPort(a.addr); a.addr != "" && err != nil {
			return fmt.Errorf("%w: --%s %q is not host:port", ErrConfig, a.flag.Name, a.addr)
		}
	}
	switch {
	case f.L2RPC != "" && f.L2Front == "":
		return fmt.Errorf("%w: --%s serves --%s", ErrConfig, ComposerL2RPCFlag.Name, ComposerL2FrontFlag.Name)
	case f.L2RPC != "" && !isHTTP(f.L2RPC):
		return fmt.Errorf("%w: --%s %q is not an http(s) URL", ErrConfig, ComposerL2RPCFlag.Name, l1.RedactURL(f.L2RPC))
	case f.L1Front != "" && f.L1 != "" && !isHTTP(f.L1):
		// The front forwards over HTTP.
		return fmt.Errorf("%w: --%s forwards to --%s over http(s), not %s", ErrConfig, ComposerL1FrontFlag.Name, L1RPCFlag.Name, l1.RedactURL(f.L1))
	}
	return nil
}

// processFlags are the composer flags a composer process takes; it leaves
// the other composer flags, which settle, to its sequencer.
var processFlags = []cli.Flag{&ComposerL1FrontFlag, &ComposerL2FrontFlag, &ComposerL2RPCFlag, &BatchMaxGasFlag}

// composerProcessConfig reads the flags of a composer process, nil without
// --eez.composer.sequencer.
func composerProcessConfig(cmd *cli.Command) (*ComposerProcessConfig, error) {
	if !cmd.IsSet(ComposerSequencerFlag.Name) {
		for _, f := range []cli.Flag{&ComposerNameFlag, &ComposerFeeRecipientFlag, &ComposerSequencerTLSCACertFlag, &ComposerSequencerTLSCertFlag, &ComposerSequencerTLSKeyFlag} {
			if name := f.Names()[0]; cmd.IsSet(name) {
				return nil, fmt.Errorf("%w: --%s requires --%s", ErrConfig, name, ComposerSequencerFlag.Name)
			}
		}
		return nil, nil
	}
	node := cmd.String(L1RPCFlag.Name)
	switch {
	case !cmd.Bool(ComposerFlag.Name):
		return nil, fmt.Errorf("%w: --%s requires --%s", ErrConfig, ComposerSequencerFlag.Name, ComposerFlag.Name)
	case cmd.Bool(SequencerFlag.Name):
		return nil, fmt.Errorf("%w: --%s names a remote sequencer; with --%s the composer runs in the sequencer's process", ErrConfig, ComposerSequencerFlag.Name, SequencerFlag.Name)
	case !cmd.IsSet(SequencerAddressFlag.Name):
		return nil, fmt.Errorf("%w: --%s requires --%s: the composer follows only the heads the sequencer signs", ErrConfig, ComposerSequencerFlag.Name, SequencerAddressFlag.Name)
	case node == "" && cmd.String(ChainFlag.Name) == "":
		return nil, fmt.Errorf("%w: --%s composes against the L1 node of --%s", ErrConfig, ComposerSequencerFlag.Name, L1RPCFlag.Name)
	}
	for _, f := range append(slices.Clone(composerFlags), &P2PListenFlag, &P2PPeersFlag, &SequencerRPCFlag) {
		if name := f.Names()[0]; cmd.IsSet(name) && !slices.Contains(processFlags, f) {
			return nil, fmt.Errorf("%w: --%s is the sequencer's: a composer process (--%s) takes its heads from the link and settles nothing", ErrConfig, name, ComposerSequencerFlag.Name)
		}
	}
	c := &ComposerProcessConfig{
		Sequencer: cmd.String(ComposerSequencerFlag.Name),
		Name:      strings.TrimSpace(cmd.String(ComposerNameFlag.Name)),
		Fronts:    fronts(cmd, node),
	}
	// gRPC sends no user info; credentials here would only reach the logs.
	_, secure, err := prove.Target(c.Sequencer)
	if u, _ := url.Parse(c.Sequencer); err != nil || u.User != nil {
		return nil, fmt.Errorf("%w: --%s %s is not http(s)://host:port", ErrConfig, ComposerSequencerFlag.Name, l1.RedactURL(c.Sequencer))
	}
	files, err := tlsFiles(cmd, &ComposerSequencerTLSCACertFlag, &ComposerSequencerTLSCertFlag, &ComposerSequencerTLSKeyFlag)
	switch {
	case err != nil:
		return nil, err
	case secure != (files != nil):
		return nil, fmt.Errorf("%w: an https --%s takes the --eez.composer.sequencer.tls flags, an http one none", ErrConfig, ComposerSequencerFlag.Name)
	case secure:
		if c.SequencerTLS, err = prove.ClientTLS(files[0], files[1], files[2]); err != nil {
			return nil, fmt.Errorf("%w: --eez.composer.sequencer.tls: %w", ErrConfig, err)
		}
	}
	if cmd.String(ComposerFeeRecipientFlag.Name) != "" {
		if c.FeeRecipient, err = addressFlag(cmd, &ComposerFeeRecipientFlag); err != nil {
			return nil, err
		}
	}
	if err := c.Fronts.check(); err != nil {
		return nil, err
	}
	var ok bool
	if c.MaxGas, ok = composer.PostBatchGasCeiling(cmd.Uint64(BatchMaxGasFlag.Name)); !ok {
		return nil, fmt.Errorf("%w: --%s %d is not between %d and %d", ErrConfig, BatchMaxGasFlag.Name, cmd.Uint64(BatchMaxGasFlag.Name),
			composer.MinPostBatchGas, composer.MaxPostBatchGas)
	}
	return c, nil
}

// L2FlagsFromCLI reads the l2 section fields set on cmd's command line.
func L2FlagsFromCLI(cmd *cli.Command) (*L2Flags, error) {
	var l2 L2Flags
	uintFlag := func(f *cli.Uint64Flag) *uint64 {
		if !cmd.IsSet(f.Name) {
			return nil
		}
		v := cmd.Uint64(f.Name)
		return &v
	}
	l2.L1ChainID = uintFlag(&L1ChainIDFlag)
	l2.RegistryDeployBlock = uintFlag(&RegistryDeployBlockFlag)
	l2.RollupID = uintFlag(&RollupIDFlag)
	if cmd.IsSet(RegistryFlag.Name) {
		a, err := addressFlag(cmd, &RegistryFlag)
		if err != nil {
			return nil, err
		}
		l2.Registry = &a
	}
	for _, d := range []struct {
		flag *cli.DurationFlag
		out  **uint64
	}{{&L1BlockTimeFlag, &l2.L1BlockTime}, {&L2BlockTimeFlag, &l2.BlockInterval}} {
		if !cmd.IsSet(d.flag.Name) {
			continue
		}
		v := cmd.Duration(d.flag.Name)
		if v <= 0 || v%time.Second != 0 {
			return nil, fmt.Errorf("%w: --%s %s is not a whole number of seconds", ErrConfig, d.flag.Name, v)
		}
		s := uint64(v / time.Second)
		*d.out = &s
	}
	return &l2, nil
}

// LoadKey reads the hex private key in file, which other users must not be
// able to access.
func LoadKey(file string) (*ecdsa.PrivateKey, error) { return loadKey(file) }

// loadKey reads the hex private key in file, which other users must not be
// able to access.
func loadKey(file string) (*ecdsa.PrivateKey, error) {
	fi, err := os.Stat(file)
	if err != nil {
		return nil, err
	}
	if perm := fi.Mode().Perm(); perm&0o077 != 0 && runtime.GOOS != "windows" {
		return nil, fmt.Errorf("%s is accessible to other users (mode %04o)", file, perm)
	}
	return crypto.LoadECDSA(file)
}

// InitGenesis writes the l2 section the EEZ flags set into the genesis init
// commits, which must then be an EEZ genesis. It requires --eez.enabled.
func InitGenesis(cmd *cli.Command, genesis *types.Genesis) error {
	cfg, err := ConfigFromCLI(cmd)
	if err != nil {
		return err
	}
	if cfg == nil {
		return fmt.Errorf("%w: --%s is not set", ErrConfig, EnabledFlag.Name)
	}
	if err := cfg.L2.ApplyGenesis(genesis.Config, genesis.GasLimit); err != nil {
		return err
	}
	l2, ok := genesis.Config.L2.(*config.L2Config)
	if !ok {
		return fmt.Errorf("%w: --%s needs a genesis with an EEZ l2 section, or the flags that write one", ErrConfig, EnabledFlag.Name)
	}
	if err := l2.CheckGenesisGasLimit(genesis.GasLimit); err != nil {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}
	return nil
}

// CheckNode reports what a running node lacks: its follower reads exactly
// one L1 source, an L1 node or the L1 chain of the same process.
func (c *Config) CheckNode() error {
	sources := 0
	for _, s := range []string{c.L1RPC, c.L1KV, c.Chain} {
		if s != "" {
			sources++
		}
	}
	if sources != 1 {
		return fmt.Errorf("%w: the follower needs one L1 source, --%s, --%s or --%s", ErrConfig, L1RPCFlag.Name, L1KVFlag.Name, ChainFlag.Name)
	}
	if c.Sequencer != nil && c.SequencerRPC != "" {
		return fmt.Errorf("%w: --%s produces the chain --%s would follow", ErrConfig, SequencerFlag.Name, SequencerRPCFlag.Name)
	}
	return nil
}

// L1Only reports whether the follower of chainConfig derives its whole
// history from L1.
func (c *Config) L1Only(chainConfig *chain.Config) (bool, error) {
	l2, ok := chainConfig.L2.(*config.L2Config)
	rollupX := ok && l2.RollupX != nil
	if c.SyncL1Only == nil {
		return rollupX, nil
	}
	if !*c.SyncL1Only && rollupX {
		return false, fmt.Errorf("%w: --%s=false: rollupX chains derive their history from L1 alone", ErrConfig, SyncL1OnlyFlag.Name)
	}
	return *c.SyncL1Only, nil
}

// CheckChain refuses the flags cc's rule set does not run with: a chain whose
// sequencer signs no heads has no overlay, and one other than rollup0's has
// no L2 front and no composer process.
func (c *Config) CheckChain(cc *chain.Config) error {
	l2, ok := cc.L2.(*config.L2Config)
	if !ok {
		return nil
	}
	return c.checkRuleSet(l2.RuleSet())
}

func (c *Config) checkRuleSet(ruleSet uint64) error {
	if c.Composer != nil && ruleSet != config.Rollup0 {
		return fmt.Errorf("%w: --%s: a composer process builds rollup0 blocks only", ErrConfig, ComposerSequencerFlag.Name)
	}
	if c.Sequencer != nil && c.Sequencer.Composer != nil && c.Sequencer.Composer.L2Front != "" && ruleSet != config.Rollup0 {
		return fmt.Errorf("%w: --%s: only the rollup0 rule set has top-level calls to L1", ErrConfig, ComposerL2FrontFlag.Name)
	}
	if c.P2PListen == nil || (!config.IsRollupX(ruleSet) && !config.Announces(ruleSet)) {
		return nil
	}
	return fmt.Errorf("%w: --%s, --%s and --%s: the chain's sequencer signs no heads", ErrConfig, P2PListenFlag.Name, P2PPeersFlag.Name, SequencerAddressFlag.Name)
}

// AllInOne reports whether the node runs its L1 chain in the same process.
func (c *Config) AllInOne() bool { return c.Chain != "" }

// fields pairs each flag-set field with its l2 section field.
func (f *L2Flags) fields(l2 *config.L2Config) []struct {
	flag string
	set  bool
	eq   func() bool
	put  func()
} {
	type field = struct {
		flag string
		set  bool
		eq   func() bool
		put  func()
	}
	u := func(flag string, v *uint64, dst *uint64) field {
		return field{flag, v != nil, func() bool { return *v == *dst }, func() { *dst = *v }}
	}
	return []field{
		u(L1ChainIDFlag.Name, f.L1ChainID, &l2.L1ChainID),
		{RegistryFlag.Name, f.Registry != nil, func() bool { return *f.Registry == l2.Registry }, func() { l2.Registry = *f.Registry }},
		u(RegistryDeployBlockFlag.Name, f.RegistryDeployBlock, &l2.RegistryDeployBlock),
		u(RollupIDFlag.Name, f.RollupID, &l2.RollupID),
		u(L1BlockTimeFlag.Name, f.L1BlockTime, &l2.L1BlockTime),
		u(L2BlockTimeFlag.Name, f.BlockInterval, &l2.BlockInterval),
	}
}

// ApplyGenesis writes the l2 section fields set on the command line into
// cfg, the config of a genesis about to be written, creating the section
// with gasLimit as block gas limit when cfg has none.
func (f *L2Flags) ApplyGenesis(cfg *chain.Config, gasLimit uint64) error {
	if err := cfg.ResolveL2(); err != nil {
		return err
	}
	var l2 config.L2Config
	switch cur := cfg.L2.(type) {
	case *config.L2Config:
		l2 = *cur
	case nil:
		l2.BlockGasLimit = gasLimit
	default:
		return fmt.Errorf("%w: the genesis carries a %q l2 section", ErrConfig, cur.Name())
	}
	fields := f.fields(&l2)
	var set bool
	for _, x := range fields {
		if x.set {
			x.put()
			set = true
		}
	}
	if !set {
		return nil
	}
	if err := l2.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}
	cfg.L2, cfg.L2JSON = &l2, nil
	return nil
}

// Check returns an error naming each flag that differs from cfg's l2
// section, which only a genesis sets.
func (f *L2Flags) Check(cfg *chain.Config) error {
	l2, ok := cfg.L2.(*config.L2Config)
	if !ok {
		return fmt.Errorf("%w: chain %s has no EEZ l2 section", ErrConfig, cfg.ChainName)
	}
	var differ []string
	for _, x := range f.fields(l2) {
		if x.set && !x.eq() {
			differ = append(differ, "--"+x.flag)
		}
	}
	if len(differ) > 0 {
		return fmt.Errorf("%w: %s differ from the chain's l2 section, which init writes", ErrConfig, strings.Join(differ, ", "))
	}
	return nil
}

// isHTTP reports whether raw is an http(s) URL with a host.
func isHTTP(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}
