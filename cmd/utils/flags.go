// Copyright 2015 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

// Package utils contains internal helper functions for go-ethereum commands.
package utils

import (
	"context"
	"crypto/ecdsa"
	"fmt"
	"math"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/missinggo/v2/panicif"
	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/urfave/cli/v3"
	"golang.org/x/time/rate"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/devgenesis"
	"github.com/erigontech/erigon/cl/clparams/forkexport"
	clp2p "github.com/erigontech/erigon/cl/p2p"
	"github.com/erigontech/erigon/cmd/downloader/downloadernat"
	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/cmd/utils/flags"
	"github.com/erigontech/erigon/common"
	libkzg "github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/iouring"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/mmap"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snaptype"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/builder/buildercfg"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	v2 "github.com/erigontech/erigon/execution/commitment/v2"
	v3 "github.com/erigontech/erigon/execution/commitment/v3"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash/ethashcfg"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/logging"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/node/paths"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/nat"
	"github.com/erigontech/erigon/p2p/netutil"
	"github.com/erigontech/erigon/rpc/gasprice/gaspricecfg"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/txnprovider/shutter/shuttercfg"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

// These are all the command line flags we support.
// If you add to this list, please remember to include the
// flag in the appropriate command definition.
//
// The flags are defined here so their names and help texts
// are the same for all commands.

var (
	// General settings
	DataDirFlag = flags.DirectoryFlag{
		Name:  "datadir",
		Usage: "Data directory for the databases",
		Value: paths.DefaultDataDir(),
	}
	NetworkIdFlag = cli.Uint64Flag{
		Name:  "networkid",
		Usage: "Explicitly set network id (integer)(For testnets: use --chain <testnet_name> instead)",
		Value: ethconfig.Defaults.NetworkID,
	}
	PersistReceiptsV2Flag = cli.BoolFlag{
		Name:    "prune.include-receipts",
		Aliases: []string{"experiment.persist.receipts.v2", "persist.receipts"},
		Usage:   "Download historical Receipts (stored on disk as the rcache domain: snapshots/history/*rcache*.v). If disabled: using state-history to re-exec transactions and generate Receipts - all RPC: eth_getLogs, eth_getBlockReceipts will work (just higher latency)",
		Value:   ethconfig.Defaults.PersistReceiptsCacheV2,
	}
	DevValidatorSeedFlag = cli.StringFlag{
		Name:  "dev-validator-seed",
		Usage: "Deterministic BLS key seed for embedded dev validator (enables PoS dev mode)",
		Value: "devnet",
	}
	DevValidatorCountFlag = cli.IntFlag{
		Name:  "dev-validator-count",
		Usage: "Number of validators this host runs",
		Value: 64,
	}
	DevValidatorOffsetFlag = cli.IntFlag{
		Name: "dev-validator-offset",
		Usage: "This host's first index into the validator set the seed defines. Hosts sharing one set " +
			"(a fork names its set in chain.json) must take disjoint ranges, or every duty is signed twice.",
	}
	DevSlotTimeFlag = cli.IntFlag{
		Name:  "dev.slot-time",
		Usage: "Slot duration in seconds for PoS dev mode (minimum: 2, maximum: 3600)",
		Value: 6,
	}
	ChainFlag = cli.StringFlag{
		Name:  "chain",
		Usage: "name of the network to join",
		// Can we remove this default? It can be destructive.
		// Giulio here after it broke CI: no, we cannot remove it.
		Value: networkname.Mainnet,
	}
	IdentityFlag = cli.StringFlag{
		Name:  "identity",
		Usage: "Custom node name",
	}
	WhitelistFlag = cli.StringFlag{
		Name:  "whitelist",
		Usage: "Comma separated block number-to-hash mappings to enforce (<number>=<hash>)",
	}
	OverrideOsakaFlag = cli.Uint64Flag{
		Name:  "override.osaka",
		Usage: "Manually specify the Osaka fork time, overriding the bundled setting",
	}
	OverrideAmsterdamFlag = cli.Uint64Flag{
		Name:  "override.amsterdam",
		Usage: "Manually specify the Amsterdam fork time, overriding the bundled setting",
	}
	OverrideGenesisFlag = cli.StringFlag{
		Name:  "override.genesis",
		Usage: "Load the genesis block and chain config from this JSON file instead of the --chain network's; written on first start like `erigon init`, and must match a genesis already in the datadir",
	}
	KeepStoredChainConfigFlag = cli.BoolFlag{
		Name:  "keep.stored.chain.config",
		Usage: "Avoid overriding chain config already stored in the DB",
	}
	TrustedSetupFile = cli.StringFlag{
		Name:  "trusted-setup-file",
		Usage: "Absolute path to trusted_setup.json file",
	}
	// Ethash settings
	EthashCachesInMemoryFlag = cli.IntFlag{
		Name:  "ethash.cachesinmem",
		Usage: "Number of recent ethash caches to keep in memory (16MB each)",
		Value: ethconfig.Defaults.Ethash.CachesInMem,
	}
	EthashCachesLockMmapFlag = cli.BoolFlag{
		Name:  "ethash.cacheslockmmap",
		Usage: "Lock memory maps of recent ethash caches",
	}
	EthashDatasetDirFlag = flags.DirectoryFlag{
		Name:  "ethash.dagdir",
		Usage: "Directory to store the ethash mining DAGs",
		Value: ethconfig.Defaults.Ethash.DatasetDir,
	}
	EthashDatasetsLockMmapFlag = cli.BoolFlag{
		Name:  "ethash.dagslockmmap",
		Usage: "Lock memory maps for recent ethash mining DAGs",
	}
	ExternalConsensusFlag = cli.BoolFlag{
		Name:  "externalcl",
		Usage: "Enables the external consensus layer",
	}
	// Transaction pool settings
	TxPoolDisableFlag = cli.BoolFlag{
		Name:  "txpool.disable",
		Usage: "External pool and block producer, see ./cmd/txpool/readme.md for more info. Disabling internal txpool and block producer.",
		Value: false,
	}
	TxPoolGossipDisableFlag = cli.BoolFlag{
		Name:  "txpool.gossip.disable",
		Usage: "Disabling p2p gossip of txs. Any txs received by p2p - will be dropped. Some networks like 'Optimism execution engine'/'Optimistic Rollup' - using it to protect against MEV attacks",
		Value: txpoolcfg.DefaultConfig.NoGossip,
	}
	TxPoolPriceLimitFlag = cli.Uint64Flag{
		Name:  "txpool.pricelimit",
		Usage: "Minimum gas price (fee cap) limit to enforce for acceptance into the pool",
		Value: txpoolcfg.DefaultConfig.MinFeeCap,
	}
	TxPoolPriceBumpFlag = cli.Uint64Flag{
		Name:  "txpool.pricebump",
		Usage: "Price bump percentage to replace an already existing transaction",
		Value: txpoolcfg.DefaultConfig.PriceBump,
	}
	TxPoolBlobPriceBumpFlag = cli.Uint64Flag{
		Name:  "txpool.blobpricebump",
		Usage: "Price bump percentage to replace existing (type-3) blob transaction",
		Value: txpoolcfg.DefaultConfig.BlobPriceBump,
	}
	TxPoolAccountSlotsFlag = cli.Uint64Flag{
		Name:  "txpool.accountslots",
		Usage: "Per-sender spam threshold for ordinary transactions received from peers",
		Value: txpoolcfg.DefaultConfig.AccountSlots,
	}
	TxPoolBlobSlotsFlag = cli.Uint64Flag{
		Name:  "txpool.blobslots",
		Usage: "Max allowed total number of blobs (within type-3 txs) per account",
		Value: txpoolcfg.DefaultConfig.BlobSlots,
	}
	TxPoolTotalBlobPoolLimit = cli.Uint64Flag{
		Name:  "txpool.totalblobpoollimit",
		Usage: "Total limit of number of all blobs in txs within the txpool",
		Value: txpoolcfg.DefaultConfig.TotalBlobPoolLimit,
	}
	TxPoolGlobalSlotsFlag = cli.IntFlag{
		Name:  "txpool.globalslots",
		Usage: "Maximum number of executable transaction slots for all accounts",
		Value: txpoolcfg.DefaultConfig.PendingSubPoolLimit,
	}
	TxPoolGlobalBaseFeeSlotsFlag = cli.IntFlag{
		Name:  "txpool.globalbasefeeslots",
		Usage: "Maximum number of non-executable transactions where only not enough baseFee",
		Value: txpoolcfg.DefaultConfig.BaseFeeSubPoolLimit,
	}
	TxPoolGlobalQueueFlag = cli.IntFlag{
		Name:  "txpool.globalqueue",
		Usage: "Maximum number of non-executable transaction slots for all accounts",
		Value: txpoolcfg.DefaultConfig.QueuedSubPoolLimit,
	}
	TxPoolTraceSendersFlag = cli.StringFlag{
		Name:  "txpool.trace.senders",
		Usage: "Comma separated list of addresses, whose transactions will traced in transaction pool with debug printing",
		Value: "",
	}
	TxPoolCommitEveryFlag = cli.DurationFlag{
		Name:  "txpool.commit.every",
		Usage: "How often transactions should be committed to the storage",
		Value: txpoolcfg.DefaultConfig.CommitEvery,
	}
	TxPoolQueuedDormancyFlag = cli.DurationFlag{
		Name:  "txpool.queued.dormancy",
		Usage: "Evict queued transactions from senders with no on-chain state changes for this duration (e.g. 3h, 2h30m; 0 to disable)",
		Value: txpoolcfg.DefaultConfig.QueuedDormancyDuration,
	}
	TxPoolNewPeerAnnouncementsFlag = cli.Uint64Flag{
		Name:  "txpool.newpeer.announcements",
		Usage: "Maximum number of transaction hashes announced to a newly connected peer, pending first, then base-fee; queued are never announced (0 = no limit)",
		Value: txpoolcfg.DefaultConfig.NewPeerAnnouncementsLimit,
	}

	// Block builder/proposer settings
	ProposingDisableFlag = cli.BoolFlag{
		Name:  "proposer.disable",
		Usage: "Disables PoS proposer",
	}
	MinerGasLimitFlag = cli.Uint64Flag{
		Name:  "miner.gaslimit",
		Usage: "Target gas limit for mined blocks",
	}
	MinerEtherbaseFlag = cli.StringFlag{
		Name:  "miner.etherbase",
		Usage: "Public address for block mining rewards",
		Value: "0",
	}
	MinerExtraDataFlag = cli.StringFlag{
		Name:  "miner.extradata",
		Usage: "Block extra data set by the miner (default = client version)",
	}
	BuilderMaxBlobsFlag = cli.Uint64Flag{
		Name:  "builder.maxblobs",
		Usage: "Cap the number of blob transactions included in a built block",
	}

	InsecureUnlockAllowedFlag = cli.BoolFlag{
		Name:  "allow-insecure-unlock",
		Usage: "Allow insecure account unlocking when account-related RPCs are exposed by http",
	}
	RPCGlobalTxFeeCapFlag = cli.Float64Flag{
		Name:  "rpc.txfeecap",
		Usage: "Sets a cap on transaction fee (in ether) that can be sent via the RPC APIs (0 = no cap)",
		Value: ethconfig.Defaults.RPCTxFeeCap,
	}
	// Logging and debug settings
	EthStatsURLFlag = cli.StringFlag{
		Name:  "ethstats",
		Usage: "Reporting URL of a ethstats service (nodename:secret@host:port)",
		Value: "",
	}
	FakePoWFlag = cli.BoolFlag{
		Name:  "fakepow",
		Usage: "Disables proof-of-work verification",
	}
	// RPC settings
	IPCDisabledFlag = cli.BoolFlag{
		Name:  "ipcdisable",
		Usage: "Disable the IPC-RPC server",
	}
	IPCPathFlag = flags.DirectoryFlag{
		Name:  "ipcpath",
		Usage: "Filename for IPC socket/pipe within the datadir (explicit paths escape it)",
	}
	GraphQLEnabledFlag = cli.BoolFlag{
		Name:  "graphql",
		Usage: "Enable the graphql endpoint",
		Value: nodecfg.DefaultConfig.GraphQLEnabled,
	}
	HTTPEnabledFlag = cli.BoolFlag{
		Name:  "http",
		Usage: "JSON-RPC server (enabled by default). Use --http=false to disable it",
		Value: true,
	}
	HTTPServerEnabledFlag = cli.BoolFlag{
		Name:  "http.enabled",
		Usage: "JSON-RPC HTTP server (enabled by default). Use --http.enabled=false to disable it",
		Value: true,
	}
	HTTPListenAddrFlag = cli.StringFlag{
		Name:  "http.addr",
		Usage: "HTTP-RPC server listening interface",
		Value: nodecfg.DefaultHTTPHost,
	}
	HTTPPortFlag = cli.IntFlag{
		Name:  "http.port",
		Usage: "HTTP-RPC server listening port",
		Value: nodecfg.DefaultHTTPPort,
	}
	HTTPURLFlag = cli.StringFlag{
		Name:  "http.url",
		Usage: "HTTP server listening url. will OVERRIDE http.addr and http.port. will NOT respect http paths. prefix supported are tcp, unix",
		Value: "",
	}
	HTTPSEnabledFlag = cli.BoolFlag{
		Name:  "https.enabled",
		Usage: "Enable HTTPS server",
		Value: false,
	}
	HTTPSListenAddrFlag = cli.StringFlag{
		Name:  "https.addr",
		Usage: "rpc HTTPS server listening interface",
		Value: nodecfg.DefaultHTTPHost,
	}
	HTTPSPortFlag = cli.IntFlag{
		Name:  "https.port",
		Usage: "rpc HTTPS server listening port. default to http.port + 363 if not set",
		Value: 0,
	}
	HTTPSURLFlag = cli.StringFlag{
		Name:  "https.url",
		Usage: "rpc HTTPS server listening url. will OVERRIDE https.addr and https.port. will NOT respect paths. prefix supported are tcp, unix",
		Value: "",
	}
	HTTPSCertFlag = cli.StringFlag{
		Name:  "https.cert",
		Usage: "certificate for rpc HTTPS server",
		Value: "",
	}
	HTTPSKeyFlag = cli.StringFlag{
		Name:  "https.key",
		Usage: "key file for rpc HTTPS server",
		Value: "",
	}
	SocketEnabledFlag = cli.BoolFlag{
		Name:  "socket.enabled",
		Usage: "Enable IPC server",
		Value: false,
	}
	SocketURLFlag = cli.StringFlag{
		Name:  "socket.url",
		Usage: "IPC server listening url. prefix supported are tcp, unix",
		Value: "unix:///var/run/erigon.sock",
	}
	AuthRpcAddr = cli.StringFlag{
		Name:  "authrpc.addr",
		Usage: "HTTP-RPC server listening interface for the Engine API",
		Value: nodecfg.DefaultHTTPHost,
	}
	AuthRpcPort = cli.UintFlag{
		Name:  "authrpc.port",
		Usage: "HTTP-RPC server listening port for the Engine API",
		Value: nodecfg.DefaultAuthRpcPort,
	}

	JWTSecretPath = cli.StringFlag{
		Name:  "authrpc.jwtsecret",
		Usage: "Path to the token that ensures safe connection between CL and EL",
		Value: "",
	}

	SnapshotDelegationPath = cli.StringFlag{
		Name:  "snapshot.delegation",
		Usage: "Path to the proof bundle this node publishes its V2 manifests under: the delegations joining a trust root to this node's identity, and the issuer logs they are checked against. Without one the node mints a bundle vouching for itself, which reaches no trust root but its own.",
		Value: "",
	}

	SnapshotIdentityBackup = cli.StringFlag{
		Name:  "snapshot.identity-backup",
		Usage: "Directory holding a second copy of this node's snapshot identity log and authority seed, so the datadir can be removed without losing the identity. Empty keeps only the datadir copy.",
		Value: "",
	}

	SnapshotIdentityLogs = cli.StringFlag{
		Name:  "snapshot.identity-logs",
		Usage: "Directory of identity logs this node was given rather than fetched, one file per identity named <scid>.json. Needed to resolve a did:scid trust root offline.",
		Value: "",
	}

	SnapshotTrustRoots = cli.StringFlag{
		Name:  "snapshot.trust-roots",
		Usage: "Trust roots the consumer gate verifies peer V2 manifests against: a comma-separated list of root identities, each did:scid:vh:1:<scid> (optionally @<depth>:<versionId>). A root's log comes from --snapshot.identity-logs or travels with what it signed. Empty uses the binary's per-chain default, and a node with neither refuses to start. \"dev\" roots at a shared development identity whose signing key is published, so any node can be granted authority under it — for test swarms only.",
		Value: "",
	}

	SnapshotTrust = cli.StringFlag{
		Name:  "snapshot.trust",
		Usage: "\"auto\" runs a chain whose release ships a preverified set but no trust root in transition: the preverified set is canonical without votes, any peer may supply canonical files, and only publishers proven against --snapshot.trust-roots vote. \"strict\" demands a trust root everywhere. --snapshot.swarm-auth implies strict.",
		Value: string(snapcfg.TrustPostureStrict),
	}

	SnapshotSignatureSuitesFlag = cli.StringFlag{
		Name:  "snapshot.signature-suites",
		Usage: "Override the chain's snapshot signature policy: the suite new identities are minted in first, then any further suites to accept — e.g. \"secp256k1+ml-dsa-44,secp256k1\" to mint post-quantum hybrid keys while still verifying classical ones. Empty uses the chain's own policy, which a fork inherits from its parent. Minting a suite without accepting it is refused, and accepting a weaker suite alongside a stronger one is what a migration looks like until the weaker one is dropped.",
		Value: "",
	}

	SnapshotSwarmAuthFlag = cli.BoolFlag{
		Name:  "snapshot.swarm-auth",
		Usage: "Close the snapshot swarm: peers reach this node only over an authenticated QUIC socket, and only with a /swarm/join grant from a configured trust root. Not needed on a public chain, where a snapshot is public and more seeders is better; for a private rollup or fork, without it knowing an info-hash is enough to read the chain's data. Takes the torrent client's own TCP and uTP sockets away, so an authorized swarm is QUIC-only and every member needs the flag. Incompatible with --torrent.dht.",
	}

	SnapshotQuorumFlag = cli.IntFlag{
		Name:  "snapshot.quorum",
		Usage: "Override the canonical quorum floor — the minimum number of distinct trust-verified publishers that must advertise a snapshot before it is promoted to canonical. 0 uses the per-chain default.",
		Value: 0,
	}

	SnapshotAdoptionPolicyFlag = cli.StringFlag{
		Name:  "snapshot.adoption-policy",
		Usage: "How a minority publisher adopts the canonical snapshot set: \"auto\" (stage + cut over automatically), \"stage\" (stage automatically, operator cuts over via 'erigon snapshots adopt'), or \"warn\" (warn only).",
		Value: "auto",
	}

	SnapshotRevalidationPolicyFlag = cli.StringFlag{
		Name:  "snapshot.revalidation-policy",
		Usage: "How a publisher reacts when startup re-validation finds a local snapshot file with a bad info-hash or that fails the local validator set: \"redownload\" (demote + re-fetch, the self-healing default), \"stop\" (halt on first failure), or \"warn\" (log and continue, suspect file excluded from the manifest).",
		Value: "redownload",
	}

	SnapshotAdoptionGraceFlag = cli.DurationFlag{
		Name:  "snapshot.adoption-grace",
		Usage: "How long a minority verdict must persist before a publisher triggers staged canonical adoption — a grace window that lets a transient swarm disagreement settle instead of kicking off a fetch + cutover (e.g. 10m, 2m30s; 0 adopts on first detection).",
		Value: 10 * time.Minute,
	}

	HttpCompressionFlag = cli.BoolFlag{
		Name:  "http.compression",
		Usage: "Enable compression over HTTP-RPC. Use --http.compression=false to disable it",
		Value: true,
	}
	HttpCompressionLoopbackFlag = cli.BoolFlag{
		Name:  "http.compression.loopback",
		Usage: "Also compress HTTP-RPC responses to clients connecting from a loopback address (127.0.0.1, ::1). Off by default: on loopback compression only costs CPU and latency. Requests with an X-Forwarded-For or Forwarded header are treated as remote. Enable it when a reverse proxy on the same host sets neither header and does not compress itself",
		Value: false,
	}
	WsCompressionFlag = cli.BoolFlag{
		Name:  "ws.compression",
		Usage: "Enable compression over WebSocket (enabled by default in case WS-RPC is enabled). Use --ws.enabled=false to disable it",
		Value: true,
	}
	HTTPCORSDomainFlag = cli.StringFlag{
		Name:  "http.corsdomain",
		Usage: "Comma separated list of domains from which to accept cross origin requests (browser enforced)",
		Value: "",
	}
	HTTPVirtualHostsFlag = cli.StringFlag{
		Name:  "http.vhosts",
		Usage: "Comma separated list of virtual hostnames from which to accept requests (server enforced). Accepts 'any' or '*' as wildcard.",
		Value: strings.Join(nodecfg.DefaultConfig.HTTPVirtualHosts, ","),
	}
	AuthRpcVirtualHostsFlag = cli.StringFlag{
		Name:  "authrpc.vhosts",
		Usage: "Comma separated list of virtual hostnames from which to accept Engine API requests (server enforced). Accepts 'any' or '*' as wildcard.",
		Value: strings.Join(nodecfg.DefaultConfig.HTTPVirtualHosts, ","),
	}
	HTTPApiFlag = cli.StringFlag{
		Name:  "http.api",
		Usage: "API's offered over the HTTP-RPC interface",
		Value: "eth,erigon,engine",
	}
	RpcBatchConcurrencyFlag = cli.UintFlag{
		Name:  "rpc.batch.concurrency",
		Usage: "Does limit amount of goroutines to process 1 batch request. Means 1 batch request can't overload server. 1 batch still can have unlimited amount of request",
		Value: 2,
	}
	RpcStreamingDisableFlag = cli.BoolFlag{
		Name:  "rpc.streaming.disable",
		Usage: "Erigon has enabled json streaming for some heavy endpoints (like trace_*). It's a trade-off: greatly reduce amount of RAM (in some cases from 30GB to 30mb), but it produce invalid json format if error happened in the middle of streaming (because json is not streaming-friendly format)",
	}
	RpcBatchLimit = cli.IntFlag{
		Name:  "rpc.batch.limit",
		Usage: "Maximum number of requests in a batch",
		Value: 100,
	}
	RpcSubscriptionLimit = cli.IntFlag{
		Name:  "rpc.subscription.limit",
		Usage: "Maximum number of concurrent subscriptions per connection (WebSocket, IPC). 0 = unlimited",
		Value: rpccfg.DefaultSubscriptionLimit,
	}
	RpcReturnDataLimit = cli.IntFlag{
		Name:  "rpc.returndata.limit",
		Usage: "Maximum number of bytes returned from eth_call or similar invocations",
		Value: 100_000,
	}
	HTTPTraceFlag = cli.BoolFlag{
		Name:  "http.trace",
		Usage: "Print all HTTP requests to logs with INFO level",
	}
	HTTPDebugSingleFlag = cli.BoolFlag{
		Name:    "http.dbg.single",
		Aliases: []string{"rpc.dbg.single"},
		Usage:   "Allow pass HTTP header 'dbg: true' to print more detailed logs - how this request was executed",
	}
	DBReadConcurrencyFlag = cli.IntFlag{
		Name:  "db.read.concurrency",
		Usage: "Ceiling on concurrent open DB read transactions (MDBX read-tx semaphore); extra readers wait for a slot by default, though some RPC paths (HTTP/WebSocket) fail fast with an overload response. Default scales as min(max(10, GOMAXPROCS*64), 9000) — kept well above CPU count because reads are I/O-bound, and capped below Go's ~10K OS-thread limit. In Erigon a lower value is raised to a floor of the parallel-exec workers (each holds a long-lived read tx, so a lower ceiling would deadlock), GOMAXPROCS + 1 parallel-commitment readers, the warmup and read-ahead readers, and a fixed reserve; rpcdaemon with --datadir uses the value as given; without --datadir its read transactions have a separate limit of GOMAXPROCS-1 (at least 2), where HTTP/WebSocket requests wait. To actually reduce read concurrency, lower --exec.workers instead",
		Value: httpcfg.DefaultDBReadConcurrency(),
	}
	RpcMaxConcurrentRequestsFlag = cli.IntFlag{
		Name:  "rpc.max.concurrency",
		Usage: "Maximum number of concurrent HTTP RPC requests (HTTP admission control). 0 = use db.read.concurrency, -1 = unlimited (no admission control)",
		Value: 0,
	}
	WsMaxConnectionsFlag = cli.IntFlag{
		Name:  "ws.max.connections",
		Usage: "Maximum number of concurrent WebSocket connections. 0 = unlimited",
		Value: 0,
	}
	RpcAccessListFlag = cli.StringFlag{
		Name:  "rpc.accessList",
		Usage: "Specify granular (method-by-method) API allowlist",
	}

	RpcGasCapFlag = cli.UintFlag{
		Name:  "rpc.gascap",
		Usage: "Sets a cap on gas that can be used in eth_call/estimateGas",
		Value: uint(ethconfig.Defaults.RPCGasCap),
	}
	RpcBlockRangeLimit = cli.IntFlag{
		Name:  "rpc.blockrange.limit",
		Usage: "Maximum block range (end - begin) allowed for range queries (0 = unlimited)",
		Value: 1_000,
	}
	RpcGetLogsMaxResults = cli.IntFlag{
		Name:  "rpc.logs.maxresults",
		Usage: "Maximum number of logs returned by eth_getLogs, eth_getFilterLogs, erigon_getLogs, erigon_getLatestLogs (0 = unlimited)",
		Value: 20_000,
	}
	RpcLogQueryLimit = cli.IntFlag{
		Name:  "rpc.logs.querylimit",
		Usage: "Maximum number of alternative addresses or topics allowed per search position in eth_getLogs and eth_getFilterLogs filter criteria (<=0 = unlimited)",
		Value: 1_000,
	}
	RpcTraceCompatFlag = cli.BoolFlag{
		Name:  "trace.compat",
		Usage: "Bug for bug compatibility with OE for trace_ routines",
	}
	RpcGethCompatFlag = cli.BoolFlag{
		Name:  "rpc.gethcompat",
		Usage: "Enables Geth-compatible storage iteration order for debug_storageRangeAt (sorted by keccak256 hash). Disabled by default for performance.",
	}
	WitnessCacheBlocksFlag = cli.UintFlag{
		Name:  "witness.cache.blocks",
		Usage: "Number of recent blocks whose legacy debug_executionWitness result is eagerly cached in memory, keyed by block hash in an LRU (embedded RPC only; requires either --prune.experimental.include-commitment-history for recompute-on-miss or --witness.cache.head-capture for cache-only serving on a minimal node). 0 disables the cache; capped at 96. Each witness is held as its built result and encoded when served; memory use is roughly this count times the per-block witness size.",
		Value: 0,
	}
	WitnessCacheHeadCaptureFlag = cli.BoolFlag{
		Name:  "witness.cache.head-capture",
		Usage: "Serve recent-block debug_executionWitness on a minimal node without commitment-domain history: each head block's witness is built from a pinned parent commitment snapshot and the account/storage/code history the node keeps. Witnesses are served cache-only (out-of-window on miss, never a history recompute). Embedded RPC only.",
	}
	WitnessCacheMaxMBFlag = cli.UintFlag{
		Name:  "witness.cache.maxmb",
		Usage: "Resident-memory cap (in MB) for the witness cache; eviction triggers on whichever of the block count (--witness.cache.blocks, capped at 96) or this byte budget binds first. 0 = count-only (no byte cap).",
		Value: 0,
	}
	RpcTxSyncDefaultTimeoutFlag = cli.DurationFlag{
		Name:  "rpc.txsync.defaulttimeout",
		Usage: "Default timeout for eth_sendRawTransactionSync (default: 25 secs).",
		Value: rpccfg.DefaultRpcTxSyncDefaultTimeout,
	}
	RpcTxSyncMaxTimeoutFlag = cli.DurationFlag{
		Name:  "rpc.txsync.maxtimeout",
		Usage: "Maximum allowed timeout for eth_sendRawTransactionSync (default: 1 min).",
		Value: rpccfg.DefaultRpcTxSyncMaxTimeout,
	}

	TxpoolApiAddrFlag = cli.StringFlag{
		Name:  "txpool.api.addr",
		Usage: "TxPool api network address, for example: 127.0.0.1:9090 (default: use value of --private.api.addr)",
	}

	TLSFlag = cli.BoolFlag{
		Name:  "tls",
		Usage: "Enable TLS handshake",
	}
	TLSCertFlag = cli.StringFlag{
		Name:  "tls.cert",
		Usage: "Specify certificate",
		Value: "",
	}
	TLSKeyFlag = cli.StringFlag{
		Name:  "tls.key",
		Usage: "Specify key file",
		Value: "",
	}
	TLSCACertFlag = cli.StringFlag{
		Name:  "tls.cacert",
		Usage: "Specify certificate authority",
		Value: "",
	}
	WSEnabledFlag = cli.BoolFlag{
		Name:  "ws",
		Usage: "Enable the WS-RPC server",
	}
	WSListenAddrFlag = cli.StringFlag{
		Name:  "ws.addr",
		Usage: "WS-RPC server listening interface",
		Value: nodecfg.DefaultWSHost,
	}
	WSPortFlag = cli.IntFlag{
		Name:  "ws.port",
		Usage: "WS-RPC server listening port",
		Value: nodecfg.DefaultWSPort,
	}
	WSApiFlag = cli.StringFlag{
		Name:  "ws.api",
		Usage: "API's offered over the WS-RPC interface",
		Value: "",
	}
	WSAllowedOriginsFlag = cli.StringFlag{
		Name:  "ws.origins",
		Usage: "Origins from which to accept websockets requests",
		Value: "",
	}
	WSSubscribeLogsChannelSize = cli.IntFlag{
		Name:  "ws.api.subscribelogs.channelsize",
		Usage: "Size of the channel used for websocket logs subscriptions",
		Value: 8192,
	}
	ExecFlag = cli.StringFlag{
		Name:  "exec",
		Usage: "Execute JavaScript statement",
	}
	PreloadJSFlag = cli.StringFlag{
		Name:  "preload",
		Usage: "Comma separated list of JavaScript files to preload into the console",
	}
	AllowUnprotectedTxs = cli.BoolFlag{
		Name:  "rpc.allow-unprotected-txs",
		Usage: "Allow for unprotected (non-EIP155 signed) transactions to be submitted via RPC",
	}
	StateCacheFlag = cli.StringFlag{
		Name:  "state.cache",
		Value: "0MB",
		Usage: "Amount of data to store in StateCache (enabled if no --datadir set). Set 0 to disable StateCache. Defaults to 0MB",
	}

	// Network Settings
	MaxPeersFlag = cli.IntFlag{
		Name:  "maxpeers",
		Usage: "Maximum number of network peers (network disabled if set to 0)",
		Value: nodecfg.DefaultConfig.P2P.MaxPeers,
	}
	MaxPendingPeersFlag = cli.IntFlag{
		Name:  "maxpendpeers",
		Usage: "Maximum number of TCP connections pending to become connected peers",
		Value: nodecfg.DefaultConfig.P2P.MaxPendingPeers,
	}
	ListenPortFlag = cli.IntFlag{
		Name:  "port",
		Usage: "Network listening port",
		Value: 30303,
	}
	P2pProtocolVersionFlag = cli.UintSliceFlag{
		Name:  "p2p.protocol",
		Usage: "Version of eth p2p protocol",
		Value: nodecfg.DefaultConfig.P2P.ProtocolVersion,
	}
	SentryAddrFlag = cli.StringFlag{
		Name:  "sentry.api.addr",
		Usage: "Comma separated sentry addresses '<host>:<port>,<host>:<port>'",
	}
	SentryLogPeerInfoFlag = cli.BoolFlag{
		Name:  "sentry.log-peer-info",
		Usage: "Log detailed peer info when a peer connects or disconnects. Enable to integrate with observer.",
	}
	DownloaderAddrFlag = cli.StringFlag{
		Name:  "downloader.api.addr",
		Usage: "downloader address '<host>:<port>'",
	}
	BootnodesFlag = cli.StringFlag{
		Name:  "bootnodes",
		Usage: "Comma separated enode URLs for P2P discovery bootstrap",
		Value: "",
	}
	StaticPeersFlag = cli.StringFlag{
		Name:  "staticpeers",
		Usage: "Comma separated enode URLs to connect to",
		Value: "",
	}
	TrustedPeersFlag = cli.StringFlag{
		Name:  "trustedpeers",
		Usage: "Comma separated enode URLs which are always allowed to connect, even above the peer limit",
		Value: "",
	}
	NodeKeyFileFlag = cli.StringFlag{
		Name:  "nodekey",
		Usage: "P2P node key file",
	}
	NodeKeyHexFlag = cli.StringFlag{
		Name:  "nodekeyhex",
		Usage: "P2P node key as hex (for testing)",
	}
	NATFlag = cli.StringFlag{
		Name: "nat",
		Usage: `NAT port mapping mechanism (any|none|upnp|pmp|stun|extip:<IP>)
			 "" or "none"         Default - do not nat
			 "extip:77.12.33.4"   Will assume the local machine is reachable on the given IP
			 "any"                Uses the first auto-detected mechanism
			 "upnp"               Uses the Universal Plug and Play protocol
			 "pmp"                Uses NAT-PMP with an auto-detected gateway address
			 "pmp:192.168.0.1"    Uses NAT-PMP with the given gateway address
			 "stun"               Uses STUN to detect an external IP using a default server
			 "stun:<server>"      Uses STUN to detect an external IP using the given server (host:port)
`,
		Value: "",
	}
	NoDiscoverFlag = cli.BoolFlag{
		Name:  "nodiscover",
		Usage: "Disables the peer discovery mechanism (manual peer addition)",
	}
	DiscoveryV4Flag = cli.BoolFlag{
		Name:    "discovery.v4",
		Aliases: []string{"discv4"},
		Usage:   "Enables the V4 discovery mechanism",
		Value:   nodecfg.DefaultConfig.P2P.DiscoveryV4,
	}
	DiscoveryV5Flag = cli.BoolFlag{
		Name: "discovery.v5",
		// The first is for old Geth style, and the second is Erigon backward compatibility.
		Aliases: []string{"discv5", "v5disc"},
		Usage:   "Enables the V5 discovery mechanism",
		Value:   nodecfg.DefaultConfig.P2P.DiscoveryV5,
	}
	NetrestrictFlag = cli.StringFlag{
		Name:  "netrestrict",
		Usage: "Restricts network communication to the given IP networks (CIDR masks)",
	}
	DNSDiscoveryFlag = cli.StringFlag{
		Name:  "discovery.dns",
		Usage: "Sets DNS discovery entry points (use \"\" to disable DNS)",
	}

	// ATM the url is left to the user and deployment to
	JSpathFlag = cli.StringFlag{
		Name:  "jspath",
		Usage: "JavaScript root path for `loadScript`",
		Value: ".",
	}

	// Gas price oracle settings
	GpoBlocksFlag = cli.IntFlag{
		Name:  "gpo.blocks",
		Usage: "Number of recent blocks to check for gas prices",
		Value: ethconfig.Defaults.GPO.Blocks,
	}
	GpoPercentileFlag = cli.IntFlag{
		Name:  "gpo.percentile",
		Usage: "Suggested gas price is the given percentile of a set of recent transaction gas prices",
		Value: ethconfig.Defaults.GPO.Percentile,
	}
	GpoMaxGasPriceFlag = cli.Uint64Flag{
		Name:  "gpo.maxprice",
		Usage: "Maximum gas price will be recommended by gpo",
		Value: ethconfig.Defaults.GPO.MaxPrice.Uint64(),
	}

	// Metrics flags
	MetricsEnabledFlag = cli.BoolFlag{
		Name:  "metrics",
		Usage: "Enable metrics collection and reporting",
	}

	// MetricsHTTPFlag defines the endpoint for a stand-alone metrics HTTP endpoint.
	// Since the pprof service enables sensitive/vulnerable behavior, this allows a user
	// to enable a public-OK metrics endpoint without having to worry about ALSO exposing
	// other profiling behavior or information.
	MetricsHTTPFlag = cli.StringFlag{
		Name:  "metrics.addr",
		Usage: "Enable stand-alone metrics HTTP server listening interface",
		Value: metrics.DefaultConfig.HTTP,
	}
	MetricsPortFlag = cli.UintFlag{
		Name:  "metrics.port",
		Usage: "Metrics HTTP server listening port",
		Value: uint(metrics.DefaultConfig.Port),
	}

	SnapKeepBlocksFlag = cli.BoolFlag{
		Name:  ethconfig.FlagSnapKeepBlocks,
		Usage: "Keep ancient blocks in db (useful for debug)",
	}
	SnapStopFlag = cli.BoolFlag{
		Name:  ethconfig.FlagSnapStop,
		Usage: "Workaround to stop producing new snapshots, if you meet some snapshots-related critical bug. It will stop move historical data from DB to new immutable snapshots. DB will grow and may slightly slow-down - and removing this flag in future will not fix this effect (db size will not greatly reduce).",
	}
	SnapStateStopFlag = cli.BoolFlag{
		Name:  ethconfig.FlagSnapStateStop,
		Usage: "Workaround to stop producing new state files, if you meet some state-related critical bug. It will stop aggregate DB history in a state files. DB will grow and may slightly slow-down - and removing this flag in future will not fix this effect (db size will not greatly reduce).",
	}
	SnapSkipStateSnapshotDownloadFlag = cli.BoolFlag{
		Name:  "snap.skip-state-snapshot-download",
		Usage: "Skip state snapshot download and re-execute from genesis to build state. Unlike --prune.mode=blocks which downloads state snapshots then prunes history, this flag skips the download entirely.",
		Value: false,
	}
	SnapP2PManifestFlag = cli.BoolFlag{
		Name:  "snap.p2p-manifest",
		Usage: "Discover snapshot manifest (chain.toml) from P2P peers via ENR instead of using centralized preverified.toml",
	}
	SnapLifecycleDrivenByStorageFlag = cli.BoolFlag{
		Name:  "snap.lifecycle-driven-by-storage",
		Usage: "Cut over file-import orchestration (BuildMissedIndices, BuildMissedAccessors) from the stage loop to the storage component's lifecycle driver. Defaults false (stage drives). Kill-switch — flip back to false to revert if the storage-driven path misbehaves.",
	}
	SnapBootstrapFromPreverifiedFlag = cli.BoolFlag{
		Name:  "snap.bootstrap-from-preverified",
		Usage: "Make this node a root publisher, for which preverified.toml is authoritative: for a name it covers its hash wins over any discovered manifest, anything it does not cover is handled locally, and the node publishes preverified ∪ local-files. Recorded in the datadir at creation and fixed for its life, because retracting it would withdraw names this node has been advertising. Default true. Set to false only to test pure peer-manifest mode, where discovery replaces preverified instead of merging onto it.",
		Value: true,
	}
	SnapBlockAlignedBoundariesFlag = cli.BoolFlag{
		Name:  "snap.block-aligned-boundaries",
		Usage: "Emit retired snapshot files with literal block coordinates instead of rounding down to the nearest 1k. Eliminates partial-block straddles by construction. Default false — legacy 1k-rounded convention (every existing preverified.toml). Aligned-mode block files use a different filename convention (literal coords >6 chars) that ParseFileName recognises dual-mode. Feature-flagged rollout per the block/slot-aligned model.",
	}
	SnapChainTomlURLFlag = cli.StringFlag{
		Name:  "snap.chaintoml-url",
		Usage: "Fetch the preverified chain.toml directly from this URL instead of the default R2/GitHub CDN. A local preverified.toml in the datadir still takes precedence; delete it to re-fetch from the URL.",
	}
	SnapDownloadToBlockFlag = cli.Uint64Flag{
		Name:    "snap.download.to.block",
		Usage:   "Download snapshots up to the given block number (exclusive). Disabled by default. Useful for testing and shadow forks.",
		Aliases: []string{"shadow.fork.block"},
	}
	TorrentVerbosityFlag = cli.IntFlag{
		Name:  "torrent.verbosity",
		Value: 1,
		Usage: "0=silent, 1=error, 2=warn, 3=info, 4=debug, 5=detail (must set --verbosity to equal or higher level)",
	}
	TorrentDownloadRateFlag = cli.StringFlag{
		Name: "torrent.download.rate",
		// Default for 3.1. Try not drain the whole swarm by default.
		Value: "512mb",
		Usage: "Bytes per second, example: 32mb. Set Inf for no limit. Shared with webseeds unless that rate is set separately.",
	}
	// Decided to not provide a default to keep things simpler (so it shares whatever
	// TorrentDownloadRateFlag is set to).
	TorrentWebseedDownloadRateFlag = cli.StringFlag{
		Name:  "torrent.webseed.download.rate",
		Usage: "Bytes per second for webseeds, example: 32mb. Set Inf for no limit. If not set, rate limit is shared with torrent.download.rate",
	}
	TorrentUploadRateFlag = cli.StringFlag{
		Name: "torrent.upload.rate",
		// Agreed in meeting to leave it quite a bit higher than 3.0 unless it becomes a problem.
		Value: "16mb",
		Usage: "Bytes per second, example: 32mb. Set Inf for no limit.",
	}
	// Deprecated (v3.0): This flag no longer has any effect and will be removed in a future release.
	// The downloader now manages concurrent downloads automatically based on available resources.
	// Previously controlled the number of files to download in parallel, but this is now handled
	// internally by the BitTorrent client's resource management.
	TorrentDownloadSlotsFlag = cli.IntFlag{
		Name:   "torrent.download.slots",
		Value:  32, // Keep default for backward compatibility
		Usage:  "(DEPRECATED: No longer has any effect) Amount of files to download in parallel.",
		Hidden: true,
	}
	// TODO: Currently unused.
	TorrentStaticPeersFlag = cli.StringFlag{
		Name:   "torrent.staticpeers",
		Usage:  "Comma separated host:port to connect to",
		Value:  "",
		Hidden: true,
	}
	TorrentDisableTrackers = cli.BoolFlag{
		Name:  "torrent.trackers.disable",
		Usage: "Disable conventional BitTorrent trackers",
	}
	TorrentPublicTrackers = cli.StringFlag{
		Name:  "torrent.trackers.public",
		Usage: "Whether to announce to the built-in public trackers, which hold no grant and learn every info-hash this node holds: \"trust\", \"off\", or \"auto\", which trusts them only in the transition trust posture (see --snapshot.trust). The trackers this swarm's own granted peers serve are used either way.",
		Value: "auto",
	}
	NoDownloaderFlag = cli.BoolFlag{
		Name:  "no-downloader",
		Usage: "Disables downloader component",
	}
	DownloaderVerifyFlag = cli.BoolFlag{
		Name:  "downloader.verify",
		Usage: "Verify snapshots on startup. It will not report problems found, but re-download broken pieces.",
	}
	DisableIPV6 = cli.BoolFlag{
		Name:  "downloader.disable.ipv6",
		Usage: "Turns off ipv6 for the downloader",
		Value: false,
	}

	DisableIPV4 = cli.BoolFlag{
		Name:  "downloader.disable.ipv4",
		Usage: "Turns off ipv4 for the downloader",
		Value: false,
	}

	DisableTCP = cli.BoolFlag{
		Name:  "downloader.disable.tcp",
		Usage: "Turns off TCP for the downloader, leaving uTP as the only BitTorrent transport",
		Value: false,
	}
	TorrentPortFlag = cli.IntFlag{
		Name:  "torrent.port",
		Value: 42069,
		Usage: "Port to listen and serve BitTorrent protocol",
	}
	TorrentEnableDHT = cli.BoolFlag{
		Name:  "torrent.dht",
		Usage: "Join the BitTorrent DHT. Off by default: an announce tells anyone who asks which snapshot files this node holds",
		Value: false,
	}
	TorrentTrackerPortFlag = cli.IntFlag{
		Name:  "torrent.tracker.port",
		Value: 0,
		Usage: "UDP port to serve a BitTorrent tracker on, advertised to peers; 0 serves none",
	}
	TorrentMaxPeersFlag = cli.IntFlag{
		Name:  "torrent.maxpeers",
		Value: 100,
		Usage: "Unused parameter (reserved for future use)",
	}
	TorrentConnsPerFileFlag = cli.IntFlag{
		Name:  "torrent.conns.perfile",
		Value: 10,
		Usage: "Number of connections per file",
	}
	DbPageSizeFlag = cli.StringFlag{
		Name:  "db.pagesize",
		Usage: "DB is split to 'pages' of fixed size. Can't change after DB creation. Must be power of 2 and '256b <= pagesize <= 64kb'. Bigger pageSize causing: 1. More writes to disk during commit 2. Smaller b-tree high 3. Less fragmentation 4. Less overhead on 'free-pages list' maintenance (a bit faster Put/Commit) 5. If expecting DB-size > 8Tb then set pageSize >= 8Kb",
		Value: ethconfig.DefaultChainDBPageSize.String(),
	}
	DbSizeLimitFlag = cli.StringFlag{
		Name:  "db.size.limit",
		Usage: "Runtime limit of chaindata db size (can change at any time)",
		Value: (1 * datasize.TB).String(),
	}
	DbSafeNoSyncFlag = cli.BoolFlag{
		Name:  "db.safe.nosync",
		Usage: "Let writes reach the disk in the background: after a power cut the node resumes from the last flushed point and re-syncs the seconds in between, and the database is intact either way. Disable to flush before every commit returns",
		Value: true,
	}
	DbWriteMapFlag = cli.BoolFlag{
		Name:  "db.writemap",
		Usage: "Enable WRITE_MAP feature for fast database writes and fast commit times",
		Value: true,
	}

	HealthCheckFlag = cli.BoolFlag{
		Name:  "healthcheck",
		Usage: "Enable grpc health check",
	}

	WebSeedsFlag = cli.StringFlag{
		Name:  "webseed",
		Usage: "Comma-separated URL's, holding metadata about network-support infrastructure (like S3 buckets with snapshots, bootnodes, etc...)",
		Value: "",
	}

	ConfigFlag = cli.StringFlag{
		Name:  "config",
		Usage: "Sets erigon flags from YAML/TOML file",
		Value: "",
	}

	CaplinDiscoveryAddrFlag = cli.StringFlag{
		Name:  "caplin.discovery.addr",
		Usage: "Address for Caplin DISCV5 protocol",
		Value: "0.0.0.0",
	}
	CaplinDiscoveryPortFlag = cli.Uint64Flag{
		Name:  "caplin.discovery.port",
		Usage: "Port for Caplin DISCV5 protocol",
		Value: 4000,
	}
	CaplinDiscoveryTCPPortFlag = cli.Uint64Flag{
		Name:  "caplin.discovery.tcpport",
		Usage: "TCP port for Caplin libp2p",
		Value: 4001,
	}
	CaplinDiscoveryQUICPortFlag = cli.Uint64Flag{
		Name:  "caplin.discovery.quicport",
		Usage: "QUIC port for Caplin libp2p",
		Value: 4002,
	}
	CaplinDisableQUICFlag = cli.BoolFlag{
		Name:  "caplin.quic.disable",
		Usage: "Disable the QUIC transport for Caplin libp2p, falling back to TCP only. Useful when the QUIC UDP port cannot be exposed (e.g. some Docker/Kubernetes setups)",
		Value: false,
	}
	CaplinIPBlockLimitsDisableFlag = cli.BoolFlag{
		Name:  "caplin.ip-block-limits.disable",
		Usage: "Restore the released connection limits: drop Caplin's caps per IPv4 /24 and /16 and per IPv6 /48 and /32, and the exemption of private networks when local discovery is enabled. Networks in --caplin.ip-block-limits.trusted-cidrs stay exempt",
		Value: false,
	}
	CaplinIPBlockLimitsTrustedCIDRsFlag = cli.StringSliceFlag{
		Name:  "caplin.ip-block-limits.trusted-cidrs",
		Usage: "Comma-separated networks in CIDR notation (at most an IPv4 /8 or an IPv6 /16 each, without host bits) exempt from every per-address and per-block connection cap. All connections of one network share a limit of 8 times --caplin.max-peer-count (at least 32); a loopback network stays unlimited. For trusted clusters on public addresses",
	}
	CaplinEnableUPNPlag = cli.BoolFlag{
		Name:  "caplin.enable-upnp",
		Usage: "Enable NAT porting for Caplin",
		Value: false,
	}
	CaplinLocalDiscoveryFlag = cli.BoolFlag{
		Name:  "caplin.local-discovery",
		Usage: "Enable to also attempt to find peers over private IPs. Turning this on may cause issues with hosts such as Hetzner",
		Value: false,
	}
	CaplinNATFlag = cli.StringFlag{
		Name: "caplin.nat",
		Usage: `NAT port mapping for Caplin P2P. Sets the external IP advertised in the discv5 ENR and libp2p
		multiaddrs while the socket still binds to --caplin.discovery.addr (default 0.0.0.0), or to
		--discovery.addr in the standalone caplin command (default 127.0.0.1).
		Required when running inside Docker or behind NAT to allow incoming peer connections.
		         ""               Default — no NAT, use bind address as-is
		         "extip:1.2.3.4"  Explicit public IP (recommended for VPS/Docker with static IP)
		         "stun"           Detect public IP via STUN (default server: stun.l.google.com:19302)
		         "stun:<host>"    Detect public IP via STUN using a custom server
		         "upnp"           Use UPnP to discover external IP and map ports (home routers)
		         "pmp"            Use NAT-PMP with auto-detected gateway
		         "pmp:192.168.0.1" Use NAT-PMP with explicit gateway`,
		Value: "",
	}
	CaplinMaxInboundTrafficPerPeerFlag = cli.StringFlag{
		Name:  "caplin.max-inbound-traffic-per-peer",
		Usage: "Max inbound traffic per second per peer",
		Value: "1MB",
	}
	CaplinMaxOutboundTrafficPerPeerFlag = cli.StringFlag{
		Name:  "caplin.max-outbound-traffic-per-peer",
		Usage: "Max outbound traffic per second per peer",
		Value: "1MB",
	}
	CaplinAdaptableTrafficRequirementsFlag = cli.BoolFlag{
		Name:  "caplin.adaptable-maximum-traffic-requirements",
		Usage: "Make the node adaptable to the maximum traffic requirement based on how many validators are being ran",
		Value: true,
	}
	CaplinCheckpointSyncUrlFlag = cli.StringSliceFlag{
		Name:  "caplin.checkpoint-sync-url",
		Usage: "checkpoint sync endpoint",
		Value: []string{},
	}
	CaplinSubscribeAllTopicsFlag = cli.BoolFlag{
		Name:  "caplin.subscribe-all-topics",
		Usage: "Subscribe to all gossip topics",
		Value: false,
	}
	CaplinMevRelayUrl = cli.StringFlag{
		Name:  "caplin.mev-relay-url",
		Usage: "MEV relay endpoint. Caplin runs in builder mode if this is set",
		Value: "",
	}
	CaplinAllowPrivateBuilderURLs = cli.BoolFlag{
		Name:  "caplin.builder.allow-private-urls",
		Usage: "Allow validator-configured builder URLs to resolve to private or loopback addresses",
		Value: false,
	}
	CaplinValidatorMonitorFlag = cli.BoolFlag{
		Name:  "caplin.validator-monitor",
		Usage: "Enable caplin validator monitoring metrics",
		Value: false,
	}
	EnableFastConfirmationFlag = cli.BoolFlag{
		Name:    "caplin.fast-confirmation",
		Aliases: []string{"enable-fast-confirmation"},
		Usage:   "Use Caplin fast confirmations for the execution RPC safe block tag. Fork choice includes single gossip attestations and ignores aggregate votes for blocks newer than the attestation slot.",
	}
	CaplinAcceptAttesterSlashingsFlag = cli.BoolFlag{
		Name:  "caplin.accept-attester-slashings",
		Usage: "Accept attester slashings from ATTESTER_SLASHINGS_DISABLED_EPOCH on, which turns off EIP-8560. Peers that enforce EIP-8560 reject such blocks. The node still leaves attester slashings out of its own blocks.",
	}
	CaplinPayloadPreparationDisableFlag = cli.BoolFlag{
		Name:  "caplin.payload-preparation.disable",
		Usage: "disable speculative payload preparation while keeping the validator API and normal block production enabled",
	}
	CaplinMaxPeerCount = cli.Uint64Flag{
		Name:  "caplin.max-peer-count",
		Usage: "Max number of peers to connect",
		Value: 128,
	}
	CaplinUseEngineApiFlag = cli.BoolFlag{
		Name:  "caplin.use-engine-api",
		Usage: "Use engine API for internal Caplin. useful for testing and if CL network is degraded",
		Value: false,
	}
	SentinelAddrFlag = cli.StringFlag{
		Name:  "sentinel.addr",
		Usage: "Address for sentinel",
		Value: "localhost",
	}
	SentinelPortFlag = cli.Uint64Flag{
		Name:  "sentinel.port",
		Usage: "Port for sentinel",
		Value: 7777,
	}
	SentinelBootnodes = cli.StringSliceFlag{
		Name:  "sentinel.bootnodes",
		Usage: "Comma-separated Consensus bootstrap nodes provided as ENRs or direct TCP or QUIC libp2p multiaddrs",
		Value: []string{},
	}
	SentinelStaticPeers = cli.StringSliceFlag{
		Name:  "sentinel.staticpeers",
		Usage: "connect to comma-separated Consensus static peers provided as ENRs or direct TCP or QUIC libp2p multiaddrs",
		Value: []string{},
	}

	OtsSearchMaxCapFlag = cli.Uint64Flag{
		Name:  "ots.search.max.pagesize",
		Usage: "Max allowed page size for search methods",
		Value: 25,
	}

	BeaconAPIFlag = cli.StringSliceFlag{
		Name:  "beacon.api",
		Usage: "Enable beacon API (available endpoints: beacon, builder, config, debug, events, node, validator, lighthouse)",
	}
	BeaconApiProtocolFlag = cli.StringFlag{
		Name:  "beacon.api.protocol",
		Usage: "Protocol for beacon API",
		Value: "tcp",
	}
	BeaconApiReadTimeoutFlag = cli.Uint64Flag{
		Name:  "beacon.api.read.timeout",
		Usage: "Sets the seconds for a read time out in the beacon api",
		Value: 5,
	}
	BeaconApiWriteTimeoutFlag = cli.Uint64Flag{
		Name:  "beacon.api.write.timeout",
		Usage: "Sets the seconds for a write time out in the beacon api",
		Value: 31536000,
	}
	BeaconApiIdleTimeoutFlag = cli.Uint64Flag{
		Name:  "beacon.api.idle.timeout",
		Usage: "Sets the seconds for a write time out in the beacon api",
		Value: 25,
	}
	BeaconApiAddrFlag = cli.StringFlag{
		Name:  "beacon.api.addr",
		Usage: "sets the host to listen for beacon api requests",
		Value: "localhost",
	}
	BeaconApiPortFlag = cli.UintFlag{
		Name:  "beacon.api.port",
		Usage: "sets the port to listen for beacon api requests",
		Value: 5555,
	}
	RPCSlowFlag = cli.DurationFlag{
		Name:  "rpc.slow",
		Usage: "Print in logs RPC requests slower than given threshold: 100ms, 1s, 1m. Excluded methods: " + strings.Join(rpccfg.SlowLogBlackList, ","),
		Value: 0,
	}
	CaplinPruneModeFlag = cli.StringFlag{
		Name:  "caplin.prune.mode",
		Usage: "archive keeps all blocks, states and whole blobs. It keeps data column sidecars only for the serving window. minimal (default) keeps the chain's serving windows. pruned applies the other --caplin.prune.* flags to minimal.",
	}
	CaplinPruneDistanceFlag = cli.StringFlag{
		Name:  "caplin.prune.distance",
		Usage: "beacon blocks to keep beyond the block serving window: keep-all (a number is not available yet)",
	}
	CaplinPruneSidecarsFlag = cli.StringFlag{
		Name:  "caplin.prune.sidecars",
		Usage: "A slot count keeps blobs and data column sidecars for that many slots behind the current slot. The minimum is one serving window. Caplin backfills only one window for a slot count. from:<slot> keeps blobs from that slot. keep-all keeps all blobs. Both need --caplin.prune.distance=keep-all and keep data column sidecars only for the serving window. Any value makes Caplin take all data columns and store whole blobs.",
	}
	CaplinPruneStatesFlag = cli.StringFlag{
		Name:  "caplin.prune.states",
		Usage: "historical beacon states to keep: 0 or keep-all (keep-all needs --caplin.prune.distance=keep-all)",
	}
	CaplinArchiveBlocksFlag = cli.BoolFlag{
		Name:  "caplin.blocks-archive",
		Usage: "(DEPRECATED: Use --caplin.prune.distance=keep-all) Download and keep all beacon blocks.",
		Value: false,
	}
	CaplinArchiveStatesFlag = cli.BoolFlag{
		Name:  "caplin.states-archive",
		Usage: "(DEPRECATED: Use --caplin.prune.distance=keep-all --caplin.prune.states=keep-all) Keep all beacon states and blocks.",
		Value: false,
	}
	CaplinArchiveBlobsFlag = cli.BoolFlag{
		Name:  "caplin.blobs-archive",
		Usage: "(DEPRECATED: Use --caplin.prune.distance=keep-all --caplin.prune.sidecars=keep-all) Archive blobs and beacon blocks. Changing an existing datadir from a bounded archive to plain --caplin.blobs-archive, or removing the bound, does not download dropped blob snapshots again: the backfill tries to fetch that history from --caplin.blobs-backfill-endpoint and peers, and slots older than the blob retention window need an archive-capable endpoint",
		Value: false,
	}
	CaplinArchiveBlobsFromSlotFlag = cli.Uint64Flag{
		Name:  "caplin.blobs-archive-from-slot",
		Usage: "(DEPRECATED: Use --caplin.prune.distance=keep-all --caplin.prune.sidecars=from:<slot>) Keep blob sidecars from this beacon slot (implies --caplin.blobs-archive); also archives blocks, so every beacon block since genesis is downloaded and kept and only blob sidecars are bounded; first sync filters snapshots by slot and spec serving window; with --caplin.custom-config or --caplin.custom-genesis downloads all, then prunes; newest blob snapshot always kept; 0 keeps all since Deneb; changing an existing datadir from a bounded archive to plain --caplin.blobs-archive, or removing the bound, does not download dropped blob snapshots again: the backfill tries to fetch that history from --caplin.blobs-backfill-endpoint and peers, and slots older than the blob retention window need an archive-capable endpoint",
		Value: 0,
	}
	CaplinImmediateBlobBackfillFlag = cli.BoolFlag{
		Name:  "caplin.blobs-immediate-backfill",
		Usage: "(DEPRECATED: Use --caplin.prune.sidecars with the chain's sidecar window) Backfill one blob serving window.",
		Value: false,
	}
	CaplinBlobsBackfillEndpointFlag = cli.StringSliceFlag{
		Name:  "caplin.blobs-backfill-endpoint",
		Usage: "beacon API endpoint that the blob backfill asks for a block's blobs before peers; repeat for fallback endpoints. Blobs are verified against the block before they are stored. Without a blob archive, Caplin backfills only the blob serving window.",
	}
	CaplinBlobsBackfillEndpointWorkersFlag = cli.IntFlag{
		Name:  "caplin.blobs-backfill-endpoint-workers",
		Usage: "number of KZG proofs the blob backfill computes at a time, one CPU each, for blobs from --caplin.blobs-backfill-endpoint whose proof the endpoint left out (up to twice as many blocks are fetched at a time; verifying them costs about 2% of computing proofs and is not limited). 0 picks a quarter of the CPUs the process may use (GOMAXPROCS, which follows a container's CPU limit), at least 1; set it to the CPUs the node can spare (lower keeps a validator node responsive, a dedicated archive node can use more)",
		Value: 0,
	}
	CaplinDisableBlobPruningFlag = cli.BoolFlag{
		Name:  "caplin.blobs-no-pruning",
		Usage: "(DEPRECATED: No replacement) Disable blob pruning in Caplin.",
		Value: false,
	}
	CaplinColumnKeepSlotsFlag = cli.Uint64Flag{
		Name:  "caplin.columns-keep-slots",
		Usage: "(DEPRECATED: Omit for the column window or less. Above it, set --caplin.prune.sidecars to the larger of this count and the sidecar window. Add --caplin.prune.distance=keep-all above the block window) Number of slots to retain PeerDAS data column sidecars; 0 uses the chain's spec window (MIN_EPOCHS_FOR_DATA_COLUMN_SIDECARS_REQUESTS * SLOTS_PER_EPOCH), increase for DA oracle or rollup nodes that need longer column history",
		Value: 0,
	}
	CaplinDisableCheckpointSyncFlag = cli.BoolFlag{
		Name:  "caplin.checkpoint-sync.disable",
		Usage: "disable checkpoint sync in caplin",
		Value: false,
	}
	CaplinResumeMaxStalenessEpochsFlag = cli.Uint64Flag{
		Name:  "caplin.resume-max-staleness-epochs",
		Usage: "max epochs a locally-finalized state may be stale to resume from it on restart instead of remote checkpoint syncing (0 = default: the anchor fork's sidecar-retention window). Data-availability bound; larger values are clamped to the retention window",
		Value: 0,
	}

	CaplinEnableSnapshotGeneration = cli.BoolFlag{
		Name:  "caplin.snapgen",
		Usage: "enables snapshot generation in caplin",
		Value: false,
	}
	BeaconApiAllowCredentialsFlag = cli.BoolFlag{
		Name:  "beacon.api.cors.allow-credentials",
		Usage: "set the cors' allow credentials",
		Value: false,
	}
	BeaconApiPreserveGraffitiFlag = cli.BoolFlag{
		Name:  "beacon.api.preserve-graffiti",
		Usage: "use validator-supplied graffiti exactly as given, without prefixing the EL+CL client identification segment (default: prefix it)",
		Value: false,
	}
	BeaconApiAllowMethodsFlag = cli.StringSliceFlag{
		Name:  "beacon.api.cors.allow-methods",
		Usage: "set the cors' allow methods",
		Value: []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
	}
	BeaconApiAllowOriginsFlag = cli.StringSliceFlag{
		Name:  "beacon.api.cors.allow-origins",
		Usage: "set the cors' allow origins",
		Value: []string{},
	}
	CaplinCustomConfigFlag = cli.StringFlag{
		Name:  "caplin.custom-config",
		Usage: "set the custom config for caplin",
		Value: "",
	}
	CaplinCustomGenesisFlag = cli.StringFlag{
		Name:  "caplin.custom-genesis",
		Usage: "set the custom genesis for caplin",
		Value: "",
	}
	ChaosMonkeyFlag = cli.BoolFlag{
		Name:  "chaos.monkey",
		Usage: "Enable 'chaos monkey' to generate spontaneous network/consensus/etc failures. Use ONLY for testing",
		Value: false,
	}
	ShutterEnabledFlag = cli.BoolFlag{
		Name:  "shutter",
		Usage: "Enable the Shutter encrypted transactions mempool (defaults to false)",
	}
	ShutterP2pBootstrapNodesFlag = cli.StringSliceFlag{
		Name:  "shutter.p2p.bootstrap.nodes",
		Usage: "Use to override the default p2p bootstrap nodes (defaults to using the values in the embedded config)",
	}
	ShutterP2pListenPortFlag = cli.UintFlag{
		Name:  "shutter.p2p.listen.port",
		Usage: "Use to override the default p2p listen port (defaults to 23102)",
	}
	ExperimentalParallelCommitmentFlag = cli.BoolFlag{
		Name:   "experimental.parallel-commitment",
		Usage:  "(DEPRECATED: No longer has any effect) Commitment always runs on the parallel trie.",
		Value:  true,
		Hidden: true,
	}
	SpecTraceFlag = cli.StringFlag{
		Name: "spec.trace",
		Usage: "Report the spec rules each named app component exercises: a component name, " +
			"the package it lives in, or \"*\" for all, comma-separated. An entry prefixed " +
			"with \"-\" excludes what it names and wins wherever it appears, so " +
			"\"*,-caplin\" traces every component but caplin.",
	}
	ExperimentalCommitmentV3Flag = cli.BoolFlag{
		Name:  "experimental.commitment-v3",
		Usage: "Compute commitment on the v3 trie.",
		Value: statecfg.DefaultCommitmentV3,
	}
	GDBMeFlag = cli.BoolFlag{
		Name:  "gdbme",
		Usage: "restart erigon under gdb for debug purposes",
		Value: false,
	}
	KeepExecutionProofsFlag = cli.BoolFlag{
		Name:    "prune.include-commitment-history",
		Usage:   "Enables blazing fast eth_getProof for executed block",
		Aliases: []string{"experimental.commitment-history", "prune.experimental.include-commitment-history"},
	}
	CommitmentHistoryDistanceFlag = cli.StringFlag{
		Name:  "prune.commitment-history.distance",
		Usage: "Keep commitment history only for the latest N blocks, or \"keep-all\". Older snapshots are skipped at download time. Empty or 0 (default) keeps everything. Requires --prune.include-commitment-history",
	}
	PersistReceiptsDistanceFlag = cli.StringFlag{
		Name:    "prune.receipts.distance",
		Aliases: []string{"persist.receipts.distance"},
		Usage:   "Keep the receipt cache only for the latest N blocks, or \"keep-all\" to keep it all. Empty or 0 (default) follows the state-history window (NOT keep-all). Older snapshots are skipped at download time. Requires --prune.include-receipts",
	}
	AlwaysGenerateChangesetsFlag = cli.BoolFlag{
		Name:  "experimental.always-generate-changesets",
		Usage: "Allows to override changesets generation logic",
	}
	FcuTimeoutFlag = cli.DurationFlag{
		Name:  "fcu.timeout",
		Usage: "FCU timeout before it switches to being process async (use 0 to disable)",
		Value: ethconfig.Defaults.FcuTimeout,
	}
	FcuBackgroundPruneFlag = cli.BoolFlag{
		Name:  "fcu.background.prune",
		Usage: "Enables background pruning post fcu",
		Value: ethconfig.Defaults.FcuBackgroundPrune,
	}
	SlowBlockThresholdFlag = cli.DurationFlag{
		Name:  "debug.slow-block-threshold",
		Usage: "Log per-block execution metrics as JSON for blocks at or over this duration (0 logs every block, negative disables). Enabling it also times every state domain read process-wide, RPC included",
		Value: -1,
	}
	MCPDisableFlag = cli.BoolFlag{
		Name:  "mcp.disable",
		Usage: "Disables the embedded MCP server",
		Value: false,
	}
	MCPAddrFlag = cli.StringFlag{
		Name:  "mcp.addr",
		Usage: "Address for MCP RPC server",
		Value: "127.0.0.1",
	}
	MCPPortFlag = cli.UintFlag{
		Name:  "mcp.port",
		Usage: "Port for MCP RPC server",
		Value: 8553,
	}
	ErigondbDomainStepsInFrozenFileFlag = cli.StringFlag{
		Name:  "erigondb.domain.steps-in-frozen-file",
		Usage: `Override erigondb.toml "steps_in_frozen_file" for the domain merge cap only (history/inverted-index merges are unaffected). Pass a positive integer to set an explicit cap, or "Inf" to leave the domain merge unbounded. Default: unset, meaning the domain uses the same cap as determined by erigondb.toml.`,
	}
	CommitmentPlainValuesFlag = cli.BoolFlag{
		Name:  "commitment.plainValues",
		Usage: "On first start of a fresh datadir, write commitment values as plain (no shortened key references). Ignored if erigondb.toml already exists.",
		Value: false,
	}
	ExecBatchedIOFlag = cli.BoolFlag{
		Name:  "exec.batched-io",
		Usage: "Enable BAL-driven I/O and write-dependency optimisations: (1) read-ahead pre-warms the DB page cache with account/code/storage reads before block execution (READ_AHEAD=true), and (2) the parallel executor pre-populates the version map from BAL hints (IGNORE_BAL=false). Disable for cold-read or non-BAL scheduling performance measurements.",
		Value: true,
	}
	ExecStateCacheFlag = cli.BoolFlag{
		Name:  "exec.state-cache",
		Usage: "Enable the executor domain-shared read cache (equivalent to USE_STATE_CACHE=true). Disable for cold-read performance measurements.",
		Value: true,
	}
	ExecWorkersFlag = cli.IntFlag{
		Name:  "exec.workers",
		Usage: "Parallel executor worker count (equivalent to EXEC3_WORKERS). Default: half the number of CPU cores, other half reserved for snapshots build/merge/prune.",
		Value: runtime.NumCPU() / 2,
	}
	ExecSerialFlag = cli.BoolFlag{
		Name:  "exec.serial",
		Usage: "Force serial execution by clamping the parallel executor to a single worker. Wins over --exec.workers and EXEC3_WORKERS — use to disable parallelism for diagnostics or like-for-like baseline comparisons.",
		Value: false,
	}
	ExecNoMergeFlag = cli.BoolFlag{
		Name:  "exec.no-merge",
		Usage: "Disable state-aggregator file merges for Domain / History / Inverted-Index (equivalent to NO_MERGE=true). Diagnostic / perf-comparison use only.",
		Value: false,
	}
	ExecNoPruneFlag = cli.BoolFlag{
		Name:    "debug.exec.no-prune",
		Aliases: []string{"exec.no-prune"},
		Usage:   "Disable all DB pruning: state-aggregator (Domain/InvertedIndex) plus stage-level pruning (Execution: ChangeSets3/BlockAccessList; TxLookup; Snapshots: PruneAncientBlocks/canonical markers/old transaction files; block files are still built) (equivalent to NO_PRUNE=true). Diagnostic / perf-comparison use only: chaindata grows without bound and --prune.mode is not enforced. The --exec.no-prune alias is deprecated and will be removed in the next release.",
		Value:   false,
	}
	ExecNoBackgroundMaintenanceFlag = cli.BoolFlag{
		Name:  "exec.no-background-maintenance",
		Usage: "Suppress background state-aggregator (Domain/Hist/II) file build/merge and E2 block-snapshot retirement goroutines so execution is not perturbed by housekeeping work (legacy env var: NO_BACKGROUND_E3_BUILD=true). Diagnostic / focused-performance-testing use only — NOT an operational setting.",
		Value: false,
	}
)

var MetricFlags = []cli.Flag{&MetricsEnabledFlag, &MetricsHTTPFlag, &MetricsPortFlag}

var devnetEtherbase = common.HexToAddress("67b1d87101671b127f5f8714789c7192f7ad340e")

// setNodeKey loads a node key from command line flags if provided,
// otherwise it tries to load it from datadir,
// otherwise it generates a new key in datadir.
func setNodeKey(ctx *cli.Command, cfg *p2p.Config, datadir string) {
	file := ctx.String(NodeKeyFileFlag.Name)
	hex := ctx.String(NodeKeyHexFlag.Name)

	config := p2p.NodeKeyConfig{}
	key, err := config.LoadOrParseOrGenerateAndSave(file, hex, datadir)
	if err != nil {
		Fatalf("%v", err)
	}
	cfg.PrivateKey = key
}

// setNodeUserIdent creates the user identifier from CLI flags.
func setNodeUserIdent(ctx *cli.Command, cfg *nodecfg.Config) {
	if identity := ctx.String(IdentityFlag.Name); len(identity) > 0 {
		cfg.UserIdent = identity
	}
}

func setNodeUserIdentCobra(f *pflag.FlagSet, cfg *nodecfg.Config) {
	if identity := f.String(IdentityFlag.Name, IdentityFlag.Value, IdentityFlag.Usage); identity != nil && len(*identity) > 0 {
		cfg.UserIdent = *identity
	}
}

func setBootstrapNodes(ctx *cli.Command, cfg *p2p.Config) {
	// If already set, don't apply defaults.
	if cfg.BootstrapNodes != nil {
		return
	}

	nodes, err := getBootnodesFromContext(ctx)
	if err != nil {
		Fatalf("Option %s: %v", BootnodesFlag.Name, err)
	}

	cfg.BootstrapNodes = nodes
}

func setBootstrapNodesV5(ctx *cli.Command, cfg *p2p.Config) {
	// If already set, don't apply defaults.
	if cfg.BootstrapNodesV5 != nil {
		return
	}

	nodes, err := getBootnodesFromContext(ctx)
	if err != nil {
		Fatalf("Option %s: %v", BootnodesFlag.Name, err)
	}

	cfg.BootstrapNodesV5 = nodes
}

// resolveChainName returns the effective chain name from --chain and --networkid.
// It is used for bootnodes, DNS discovery URLs, static peers, and the
// chain-derived configuration in SetEthConfig (snapshot chain name,
// chain-specific branches, etc.).
//
// It mirrors go-ethereum's behavior: when --networkid is explicitly set to a
// non-mainnet value and --chain is not, the "mainnet" default on --chain
// should not bleed into chain-derived config. If the networkid maps to a known
// chain, that name is returned; otherwise an empty string is returned,
// yielding no defaults.
func resolveChainName(ctx *cli.Command) string {
	chain := ctx.String(ChainFlag.Name)
	if !ctx.IsSet(NetworkIdFlag.Name) || ctx.IsSet(ChainFlag.Name) {
		return chain
	}
	networkID := ctx.Uint64(NetworkIdFlag.Name)
	if networkID == 1 {
		return chain
	}
	if chainName, ok := chainspec.NetworkNameByID[networkID]; ok {
		return chainName
	}
	return ""
}

// getBootnodesFromContext resolves bootstrap nodes from the CLI context. An explicitly
// set --bootnodes flag (even if empty) overrides chain defaults, matching go-ethereum's
// behavior and allowing callers to run discovery with no bootstrap peers.
func getBootnodesFromContext(ctx *cli.Command) ([]*enode.Node, error) {
	if ctx.IsSet(BootnodesFlag.Name) {
		return enode.ParseNodesFromURLs(common.CliString2Array(ctx.String(BootnodesFlag.Name)))
	}
	return GetBootnodesFromFlags("", resolveChainName(ctx))
}

// GetBootnodesFromFlags makes a list of bootnodes from command line flags.
// If urlsStr is given, it is used and parsed as a comma-separated list of enode:// urls,
// otherwise a list of preconfigured bootnodes of the specified chain is returned.
func GetBootnodesFromFlags(urlsStr, chain string) ([]*enode.Node, error) {
	var urls []string
	if urlsStr != "" {
		urls = common.CliString2Array(urlsStr)
	} else {
		spec, _ := chainspec.ChainSpecByName(chain)
		if !spec.IsEmpty() {
			urls = spec.Bootnodes
		}
	}
	return enode.ParseNodesFromURLs(urls)
}

func setStaticPeers(ctx *cli.Command, cfg *p2p.Config) {
	var urls []string
	if ctx.IsSet(StaticPeersFlag.Name) {
		urls = common.CliString2Array(ctx.String(StaticPeersFlag.Name))
	} else {
		urls = chainspec.StaticPeerURLsOfChain(resolveChainName(ctx))
	}

	nodes, err := enode.ParseNodesFromURLs(urls)
	if err != nil {
		Fatalf("Option %s: %v", StaticPeersFlag.Name, err)
	}

	cfg.StaticNodes = nodes
}

func setTrustedPeers(ctx *cli.Command, cfg *p2p.Config) {
	if !ctx.IsSet(TrustedPeersFlag.Name) {
		return
	}

	urls := common.CliString2Array(ctx.String(TrustedPeersFlag.Name))
	trustedNodes, err := enode.ParseNodesFromURLs(urls)
	if err != nil {
		Fatalf("Option %s: %v", TrustedPeersFlag.Name, err)
	}

	cfg.TrustedNodes = append(cfg.TrustedNodes, trustedNodes...)
}

// NewP2PConfig
//   - doesn't setup bootnodes - they will set when genesisHash will know
func NewP2PConfig(
	nodiscover bool,
	dirs datadir.Dirs,
	netRestrict string,
	natSetting string,
	maxPeers int,
	maxPendPeers int,
	nodeName string,
	staticPeers []string,
	trustedPeers []string,
	port uint,
	protocol uint,
	metricsEnabled bool,
) (*p2p.Config, error) {
	var enodeDBPath string
	switch protocol {
	case direct.ETH68:
		enodeDBPath = filepath.Join(dirs.Nodes, "eth68")
	case direct.ETH69:
		enodeDBPath = filepath.Join(dirs.Nodes, "eth69")
	case direct.ETH70:
		enodeDBPath = filepath.Join(dirs.Nodes, "eth70")
	default:
		return nil, fmt.Errorf("unknown protocol: %v", protocol)
	}

	serverKey, err := nodeKey(dirs.DataDir)
	if err != nil {
		return nil, err
	}

	cfg := &p2p.Config{
		ListenAddr:      fmt.Sprintf(":%d", port),
		MaxPeers:        maxPeers,
		MaxPendingPeers: maxPendPeers,
		NAT:             nat.Any(),
		NoDiscovery:     nodiscover,
		DiscoveryV5:     !nodiscover,
		PrivateKey:      serverKey,
		Name:            nodeName,
		NodeDatabase:    enodeDBPath,
		TmpDir:          dirs.Tmp,
		MetricsEnabled:  metricsEnabled,
	}
	if netRestrict != "" {
		list, err := netutil.ParseNetlist(netRestrict)
		if err != nil {
			return nil, fmt.Errorf("bad option %s: %w", NetrestrictFlag.Name, err)
		}
		cfg.NetRestrict = list
	}
	if staticPeers != nil {
		staticNodes, err := enode.ParseNodesFromURLs(staticPeers)
		if err != nil {
			return nil, fmt.Errorf("bad option %s: %w", StaticPeersFlag.Name, err)
		}
		cfg.StaticNodes = staticNodes
	}
	if trustedPeers != nil {
		trustedNodes, err := enode.ParseNodesFromURLs(trustedPeers)
		if err != nil {
			return nil, fmt.Errorf("bad option %s: %w", TrustedPeersFlag.Name, err)
		}
		cfg.TrustedNodes = trustedNodes
	}
	natif, err := nat.Parse(natSetting)
	if err != nil {
		return nil, fmt.Errorf("invalid nat option %s: %w", natSetting, err)
	}
	cfg.NAT = natif
	cfg.NATSpec = natSetting
	return cfg, nil
}

// nodeKey loads a node key from datadir if it exists,
// otherwise it generates a new key in datadir.
func nodeKey(datadir string) (*ecdsa.PrivateKey, error) {
	config := p2p.NodeKeyConfig{}
	keyfile := config.DefaultPath(datadir)
	return config.LoadOrGenerateAndSave(keyfile)
}

// setListenAddress creates a TCP listening address string from set command
// line flags.
func setListenAddress(ctx *cli.Command, cfg *p2p.Config) {
	if ctx.IsSet(ListenPortFlag.Name) {
		cfg.ListenAddr = fmt.Sprintf(":%d", ctx.Int(ListenPortFlag.Name))
	}
	if ctx.IsSet(P2pProtocolVersionFlag.Name) {
		cfg.ProtocolVersion = ctx.UintSlice(P2pProtocolVersionFlag.Name)
	}
	if ctx.IsSet(SentryAddrFlag.Name) {
		cfg.SentryAddr = common.CliString2Array(ctx.String(SentryAddrFlag.Name))
	}
}

// setNAT creates a port mapper from command line flags.
func setNAT(ctx *cli.Command, cfg *p2p.Config) {
	if ctx.IsSet(NATFlag.Name) {
		natSetting := ctx.String(NATFlag.Name)
		natif, err := nat.Parse(natSetting)
		if err != nil {
			Fatalf("Option %s: %v", NATFlag.Name, err)
		}
		cfg.NAT = natif
		cfg.NATSpec = natSetting
	}
}

// setEtherbase retrieves the etherbase from the directly specified
// command line flags.
func setEtherbase(ctx *cli.Command, cfg *ethconfig.Config) {
	var etherbase string
	if ctx.IsSet(MinerEtherbaseFlag.Name) {
		etherbase = ctx.String(MinerEtherbaseFlag.Name)
		if etherbase != "" {
			cfg.Builder.Etherbase = common.HexToAddress(etherbase)
		}
	}

	if chainName := ctx.String(ChainFlag.Name); chainName == networkname.Dev {
		if etherbase == "" {
			cfg.Builder.Etherbase = devnetEtherbase
		}
	}
}

func SetP2PConfig(ctx *cli.Command, cfg *p2p.Config, nodeName, datadir string, logger log.Logger) {
	cfg.Name = nodeName
	setNodeKey(ctx, cfg, datadir)
	setNAT(ctx, cfg)
	setListenAddress(ctx, cfg)
	setBootstrapNodes(ctx, cfg)
	setBootstrapNodesV5(ctx, cfg)
	setStaticPeers(ctx, cfg)
	setTrustedPeers(ctx, cfg)

	if ctx.IsSet(MaxPeersFlag.Name) {
		cfg.MaxPeers = ctx.Int(MaxPeersFlag.Name)
	}

	if ctx.IsSet(MaxPendingPeersFlag.Name) {
		cfg.MaxPendingPeers = ctx.Int(MaxPendingPeersFlag.Name)
	}

	setBoolIfSet := func(set *bool, flag *cli.BoolFlag) {
		if ctx.IsSet(flag.Name) {
			*set = ctx.Bool(flag.Name)
		}
	}

	CheckExclusive(ctx, &DiscoveryV4Flag, &NoDiscoverFlag)
	CheckExclusive(ctx, &DiscoveryV5Flag, &NoDiscoverFlag)
	setBoolIfSet(&cfg.NoDiscovery, &NoDiscoverFlag)
	setBoolIfSet(&cfg.DiscoveryV4, &DiscoveryV4Flag)
	setBoolIfSet(&cfg.DiscoveryV5, &DiscoveryV5Flag)
	setBoolIfSet(&cfg.MetricsEnabled, &MetricsEnabledFlag)
	logger.Info("Maximum peer count", "total", cfg.MaxPeers)

	if netrestrict := ctx.String(NetrestrictFlag.Name); netrestrict != "" {
		list, err := netutil.ParseNetlist(netrestrict)
		if err != nil {
			Fatalf("Option %q: %v", NetrestrictFlag.Name, err)
		}
		cfg.NetRestrict = list
	}

	if ctx.String(ChainFlag.Name) == networkname.Dev {
		// --dev mode can't use p2p networking.
		// cfg.MaxPeers = 0 // It can have peers otherwise local sync is not possible
		if !ctx.IsSet(ListenPortFlag.Name) {
			cfg.ListenAddr = ":0"
		}
		cfg.NoDiscovery = true
		cfg.DiscoveryV4 = false
		cfg.DiscoveryV5 = false
		logger.Info("Development chain flags set", "--nodiscover", cfg.NoDiscovery, "--v5disc", cfg.DiscoveryV5, "--port", cfg.ListenAddr)
	}
}

// SetNodeConfig applies node-related command line flags to the config.
func SetNodeConfig(ctx *cli.Command, cfg *nodecfg.Config, logger log.Logger) error {
	if err := setDataDir(ctx, cfg); err != nil {
		return err
	}
	setNodeUserIdent(ctx, cfg)
	SetP2PConfig(ctx, &cfg.P2P, cfg.NodeName(), cfg.Dirs.DataDir, logger)

	cfg.SentryLogPeerInfo = ctx.Bool(SentryLogPeerInfoFlag.Name)
	return nil
}

func SetNodeConfigCobra(cmd *cobra.Command, cfg *nodecfg.Config) {
	flags := cmd.Flags()
	//SetP2PConfig(ctx, &cfg.P2P)
	setNodeUserIdentCobra(flags, cfg)
	setDataDirCobra(flags, cfg)
}

func setDataDir(ctx *cli.Command, cfg *nodecfg.Config) error {
	if ctx.IsSet(DataDirFlag.Name) {
		cfg.Dirs = datadir.New(ctx.String(DataDirFlag.Name))
	} else {
		cfg.Dirs = datadir.New(paths.DataDirForNetwork(paths.DefaultDataDir(), ctx.String(ChainFlag.Name)))
	}

	cfg.Dirs.Log = logging.LogDirPath(ctx)

	pageSize, err := flags.DBPageSizeFlagUnmarshal(ctx, DbPageSizeFlag.Name, DbPageSizeFlag.Usage)
	if err != nil {
		return err
	}
	cfg.MdbxPageSize = pageSize
	if err := cfg.MdbxDBSizeLimit.UnmarshalText([]byte(ctx.String(DbSizeLimitFlag.Name))); err != nil {
		return fmt.Errorf("failed to parse --%s: %w", DbSizeLimitFlag.Name, err)
	}
	cfg.MdbxWriteMap = ctx.Bool(DbWriteMapFlag.Name)
	if ctx.IsSet(DbSafeNoSyncFlag.Name) { // otherwise the flag's default would undo MDBX_DURABLE
		mdbx.DefaultSafeNoSync = ctx.Bool(DbSafeNoSyncFlag.Name)
	}
	szLimit := cfg.MdbxDBSizeLimit.Bytes()
	if szLimit%256 != 0 || szLimit < 256 {
		return fmt.Errorf("invalid --%s: %s=%d, see: %s", DbSizeLimitFlag.Name, ctx.String(DbSizeLimitFlag.Name),
			szLimit, DbSizeLimitFlag.Usage)
	}

	return nil
}

func setDataDirCobra(f *pflag.FlagSet, cfg *nodecfg.Config) {
	dirname, err := f.GetString(DataDirFlag.Name)
	if err != nil {
		panic(err)
	}
	chain, err := f.GetString(ChainFlag.Name)
	if err != nil {
		panic(err)
	}
	if dirname != "" {
		cfg.Dirs = datadir.New(dirname)
	} else {
		cfg.Dirs = datadir.New(paths.DataDirForNetwork(paths.DefaultDataDir(), chain))
	}
}

// SetGPO applies the --gpo.* flags to cfg.
func SetGPO(ctx *cli.Command, cfg *gaspricecfg.Config) {
	if ctx.IsSet(GpoBlocksFlag.Name) {
		cfg.Blocks = ctx.Int(GpoBlocksFlag.Name)
	}
	if ctx.IsSet(GpoPercentileFlag.Name) {
		cfg.Percentile = ctx.Int(GpoPercentileFlag.Name)
	}
	if ctx.IsSet(GpoMaxGasPriceFlag.Name) {
		cfg.MaxPrice = uint256.NewInt(ctx.Uint64(GpoMaxGasPriceFlag.Name))
	}
}

func setTxPool(ctx *cli.Command, dbDir string, fullCfg *ethconfig.Config) {
	cfg := txpoolcfg.DefaultConfig
	if ctx.Bool(TxPoolDisableFlag.Name) {
		cfg.Disable = true
	}
	if ctx.IsSet(TxPoolPriceLimitFlag.Name) {
		cfg.MinFeeCap = ctx.Uint64(TxPoolPriceLimitFlag.Name)
	}
	if ctx.IsSet(TxPoolPriceBumpFlag.Name) {
		cfg.PriceBump = ctx.Uint64(TxPoolPriceBumpFlag.Name)
	}
	if ctx.IsSet(TxPoolBlobPriceBumpFlag.Name) {
		cfg.BlobPriceBump = ctx.Uint64(TxPoolBlobPriceBumpFlag.Name)
	}
	if ctx.IsSet(TxPoolAccountSlotsFlag.Name) {
		cfg.AccountSlots = ctx.Uint64(TxPoolAccountSlotsFlag.Name)
	}
	if ctx.IsSet(TxPoolBlobSlotsFlag.Name) {
		cfg.BlobSlots = ctx.Uint64(TxPoolBlobSlotsFlag.Name)
	}
	if ctx.IsSet(TxPoolTotalBlobPoolLimit.Name) {
		cfg.TotalBlobPoolLimit = ctx.Uint64(TxPoolTotalBlobPoolLimit.Name)
	}
	if ctx.IsSet(TxPoolGlobalSlotsFlag.Name) {
		cfg.PendingSubPoolLimit = ctx.Int(TxPoolGlobalSlotsFlag.Name)
	}
	if ctx.IsSet(TxPoolGlobalQueueFlag.Name) {
		cfg.QueuedSubPoolLimit = ctx.Int(TxPoolGlobalQueueFlag.Name)
	}
	if ctx.IsSet(TxPoolGlobalBaseFeeSlotsFlag.Name) {
		cfg.BaseFeeSubPoolLimit = ctx.Int(TxPoolGlobalBaseFeeSlotsFlag.Name)
	}
	if ctx.IsSet(TxPoolTraceSendersFlag.Name) {
		// Parse the command separated flag
		senderHexes := common.CliString2Array(ctx.String(TxPoolTraceSendersFlag.Name))
		cfg.TracedSenders = make([]string, len(senderHexes))
		for i, senderHex := range senderHexes {
			sender := common.HexToAddress(senderHex)
			cfg.TracedSenders[i] = string(sender[:])
		}
	}
	if ctx.IsSet(DbWriteMapFlag.Name) {
		cfg.MdbxWriteMap = ctx.Bool(DbWriteMapFlag.Name)
	}
	if ctx.IsSet(TxPoolGossipDisableFlag.Name) {
		cfg.NoGossip = ctx.Bool(TxPoolGossipDisableFlag.Name)
	}
	cfg.LogEvery = 3 * time.Minute
	cfg.CommitEvery = common.RandomizeDuration(ctx.Duration(TxPoolCommitEveryFlag.Name))
	if ctx.IsSet(TxPoolQueuedDormancyFlag.Name) {
		cfg.QueuedDormancyDuration = ctx.Duration(TxPoolQueuedDormancyFlag.Name)
	}
	if ctx.IsSet(TxPoolNewPeerAnnouncementsFlag.Name) {
		cfg.NewPeerAnnouncementsLimit = ctx.Uint64(TxPoolNewPeerAnnouncementsFlag.Name)
	}
	cfg.DBDir = dbDir
	fullCfg.TxPool = cfg
}

func setShutter(ctx *cli.Command, chainName string, nodeConfig *nodecfg.Config, ethConfig *ethconfig.Config) {
	if enabled := ctx.Bool(ShutterEnabledFlag.Name); !enabled {
		return
	}

	config := shuttercfg.ConfigByChainName(chainName)
	config.PrivateKey = nodeConfig.P2P.PrivateKey
	// check for cli overrides
	if ctx.IsSet(ShutterP2pBootstrapNodesFlag.Name) {
		config.BootstrapNodes = ctx.StringSlice(ShutterP2pBootstrapNodesFlag.Name)
	}
	if ctx.IsSet(ShutterP2pListenPortFlag.Name) {
		config.ListenPort = uint64(ctx.Uint(ShutterP2pListenPortFlag.Name))
	}

	ethConfig.Shutter = config
}

func setEthash(ctx *cli.Command, datadir string, cfg *ethconfig.Config) {
	if ctx.IsSet(EthashDatasetDirFlag.Name) {
		cfg.Ethash.DatasetDir = ctx.String(EthashDatasetDirFlag.Name)
	} else {
		cfg.Ethash.DatasetDir = filepath.Join(datadir, "ethash-dags")
	}
	if ctx.IsSet(EthashCachesInMemoryFlag.Name) {
		cfg.Ethash.CachesInMem = ctx.Int(EthashCachesInMemoryFlag.Name)
	}
	if ctx.IsSet(EthashCachesLockMmapFlag.Name) {
		cfg.Ethash.CachesLockMmap = ctx.Bool(EthashCachesLockMmapFlag.Name)
	}
	if ctx.Bool(FakePoWFlag.Name) {
		cfg.Ethash.PowMode = ethashcfg.ModeFake
	}
	if ctx.IsSet(EthashDatasetsLockMmapFlag.Name) {
		cfg.Ethash.DatasetsLockMmap = ctx.Bool(EthashDatasetsLockMmapFlag.Name)
	}
}

func SetupMinerCobra(cmd *cobra.Command, cfg *buildercfg.BuilderConfig) {
	flags := cmd.Flags()
	var err error
	extraDataStr, err := flags.GetString(MinerExtraDataFlag.Name)
	if err != nil {
		panic(err)
	}
	cfg.ExtraData = []byte(extraDataStr)
	if flags.Changed(MinerGasLimitFlag.Name) {
		gasLimit, err := flags.GetUint64(MinerGasLimitFlag.Name)
		if err != nil {
			panic(err)
		}
		cfg.GasLimit = &gasLimit
	}

	// Extract the current etherbase, new flag overriding legacy one
	var etherbase string
	etherbase, err = flags.GetString(MinerEtherbaseFlag.Name)
	if err != nil {
		panic(err)
	}

	// Convert the etherbase into an address and configure it
	if etherbase == "" {
		Fatalf("No etherbase configured")
	}
	cfg.Etherbase = common.HexToAddress(etherbase)
}

func setBuilder(ctx *cli.Command, cfg *buildercfg.BuilderConfig) {
	cfg.EnabledPOS = !ctx.Bool(ProposingDisableFlag.Name)

	switch {
	case ctx.IsSet(MinerExtraDataFlag.Name):
		cfg.ExtraData = []byte(ctx.String(MinerExtraDataFlag.Name))
	case len(version.GitCommit) > 0:
		cfg.ExtraData = []byte(ctx.Root().Name + "-" + version.VersionWithCommit(version.GitCommit))
	default:
		cfg.ExtraData = []byte(ctx.Root().Name + "-" + ctx.Root().Version)
	}
	maxExtra := min(int(params.MaximumExtraDataSize), types.ExtraVanityLength)
	if len(cfg.ExtraData) > maxExtra {
		cfg.ExtraData = cfg.ExtraData[:maxExtra]
	}

	if ctx.IsSet(MinerGasLimitFlag.Name) {
		if gasLimit := ctx.Uint64(MinerGasLimitFlag.Name); gasLimit != 0 {
			cfg.GasLimit = &gasLimit
		}
	}

	if ctx.IsSet(BuilderMaxBlobsFlag.Name) {
		maxBlobs := ctx.Uint64(BuilderMaxBlobsFlag.Name)
		cfg.MaxBlobsPerBlock = &maxBlobs
	}
}

func setWhitelist(ctx *cli.Command, cfg *ethconfig.Config) {
	whitelist := ctx.String(WhitelistFlag.Name)
	if whitelist == "" {
		return
	}
	cfg.Whitelist = make(map[uint64]common.Hash)
	for _, entry := range common.CliString2Array(whitelist) {
		numberStr, hashStr, ok := strings.Cut(entry, "=")
		if !ok || strings.Contains(hashStr, "=") {
			Fatalf("Invalid whitelist entry: %s", entry)
		}
		number, err := strconv.ParseUint(numberStr, 0, 64)
		if err != nil {
			Fatalf("Invalid whitelist block number %s: %v", numberStr, err)
		}
		var hash common.Hash
		if err = hash.UnmarshalText([]byte(hashStr)); err != nil {
			Fatalf("Invalid whitelist hash %s: %v", hashStr, err)
		}
		cfg.Whitelist[number] = hash
	}
}

func setBeaconAPI(ctx *cli.Command, cfg *ethconfig.Config) error {
	cfg.CaplinConfig.EnableEngineAPI = ctx.Bool(CaplinUseEngineApiFlag.Name)

	if cfg.CaplinConfig.EnableEngineAPI && ctx.IsSet(BeaconAPIFlag.Name) {
		log.Warn("Beacon API flag is set, but engine API is enabled. Beacon API is automatically disabled.")
		return nil
	}

	allowed := ctx.StringSlice(BeaconAPIFlag.Name)
	if err := cfg.CaplinConfig.BeaconAPIRouter.UnwrapEndpointsList(allowed); err != nil {
		return err
	}

	cfg.CaplinConfig.BeaconAPIRouter.Protocol = ctx.String(BeaconApiProtocolFlag.Name)
	cfg.CaplinConfig.BeaconAPIRouter.Address = fmt.Sprintf("%s:%d", ctx.String(BeaconApiAddrFlag.Name), ctx.Uint(BeaconApiPortFlag.Name))
	cfg.CaplinConfig.BeaconAPIRouter.ReadTimeTimeout = time.Duration(ctx.Uint64(BeaconApiReadTimeoutFlag.Name)) * time.Second
	cfg.CaplinConfig.BeaconAPIRouter.WriteTimeout = time.Duration(ctx.Uint64(BeaconApiWriteTimeoutFlag.Name)) * time.Second
	cfg.CaplinConfig.BeaconAPIRouter.IdleTimeout = time.Duration(ctx.Uint64(BeaconApiIdleTimeoutFlag.Name)) * time.Second
	cfg.CaplinConfig.BeaconAPIRouter.AllowedMethods = ctx.StringSlice(BeaconApiAllowMethodsFlag.Name)
	cfg.CaplinConfig.BeaconAPIRouter.AllowedOrigins = ctx.StringSlice(BeaconApiAllowOriginsFlag.Name)
	cfg.CaplinConfig.BeaconAPIRouter.AllowCredentials = ctx.Bool(BeaconApiAllowCredentialsFlag.Name)
	cfg.CaplinConfig.BeaconAPIRouter.PreserveGraffiti = ctx.Bool(BeaconApiPreserveGraffitiFlag.Name)
	cfg.CaplinConfig.BeaconAPIRouter.DisablePayloadPreparation = ctx.Bool(CaplinPayloadPreparationDisableFlag.Name)
	return nil
}

func setCaplin(ctx *cli.Command, cfg *ethconfig.Config) {
	cfg.CaplinConfig.EnableFastConfirmation = ctx.Bool(EnableFastConfirmationFlag.Name)
	cfg.CaplinConfig.AcceptAttesterSlashings = ctx.Bool(CaplinAcceptAttesterSlashingsFlag.Name)
	cfg.CaplinConfig.EnableEngineAPI = ctx.Bool(CaplinUseEngineApiFlag.Name)
	cfg.CaplinConfig.DisableIPBlockLimits = ctx.Bool(CaplinIPBlockLimitsDisableFlag.Name)
	trustedCIDRs := ctx.StringSlice(CaplinIPBlockLimitsTrustedCIDRsFlag.Name)
	if _, err := clp2p.ParseTrustedCIDRs(trustedCIDRs); err != nil {
		Fatalf("Option %s: %v", CaplinIPBlockLimitsTrustedCIDRsFlag.Name, err)
	}
	cfg.CaplinConfig.TrustedCIDRs = trustedCIDRs
	if !cfg.CaplinConfig.IsDevnet() {
		// An unset flag must not wipe a path the fork auto-wire populated from
		// disk: assigning the empty string there flips IsDevnet to false.
		if ctx.IsSet(CaplinCustomConfigFlag.Name) {
			cfg.CaplinConfig.CustomConfigPath = ctx.String(CaplinCustomConfigFlag.Name)
		}
		if ctx.IsSet(CaplinCustomGenesisFlag.Name) {
			cfg.CaplinConfig.CustomGenesisStatePath = ctx.String(CaplinCustomGenesisFlag.Name)
		}
	}

	// Caplin's block's backfilling is enabled if any of the following flags are set
	if !cfg.CaplinConfig.EnableEngineAPI {
		if caplinPruneFlagsSet(ctx) {
			retention, err := caplinPruneRetention(ctx, cfg)
			if err != nil {
				Fatalf("%v", err)
			}
			cfg.CaplinConfig.Retention = retention
		} else {
			archiveBlobs := ctx.Bool(CaplinArchiveBlobsFlag.Name) || ctx.IsSet(CaplinArchiveBlobsFromSlotFlag.Name)
			archiveStates := ctx.Bool(CaplinArchiveStatesFlag.Name)
			cfg.CaplinConfig.Retention = clparams.CaplinRetention{
				Blocks:   ctx.Bool(CaplinArchiveBlocksFlag.Name) || archiveStates || archiveBlobs,
				States:   archiveStates,
				Sidecars: clparams.CaplinFloor{Archive: archiveBlobs, Slot: ctx.Uint64(CaplinArchiveBlobsFromSlotFlag.Name)},
			}
		}
		const maxStart uint64 = (math.MaxUint64/snaptype.CaplinMergeLimit - 1) * snaptype.CaplinMergeLimit
		if cfg.CaplinConfig.Retention.Sidecars.Slot > maxStart {
			option := CaplinArchiveBlobsFromSlotFlag.Name
			if ctx.IsSet(CaplinPruneSidecarsFlag.Name) {
				option = CaplinPruneSidecarsFlag.Name
			}
			Fatalf("Option --%s must be at most %d to fit a full blob segment", option, maxStart)
		}
		cfg.CaplinConfig.BlobPruningDisabled = ctx.Bool(CaplinDisableBlobPruningFlag.Name)
	} else {
		if caplinPruneFlagsSet(ctx) {
			log.Warn("Caplin's prune flags are ignored when engine API is enabled")
		}
		if ctx.IsSet(CaplinArchiveBlocksFlag.Name) {
			log.Warn("Caplin's block backfilling is disabled when engine API is enabled")
		}
		if ctx.IsSet(CaplinArchiveStatesFlag.Name) {
			log.Warn("Caplin's state backfilling is disabled when engine API is enabled")
		}
		if ctx.IsSet(CaplinArchiveBlobsFlag.Name) || ctx.IsSet(CaplinArchiveBlobsFromSlotFlag.Name) {
			log.Warn("Caplin's blob archive flags are ignored when engine API is enabled")
		}
		if ctx.Bool(CaplinImmediateBlobBackfillFlag.Name) {
			log.Warn("Caplin still backfills one blob serving window when engine API is enabled")
		}
	}
	warnDeprecatedCaplinRetentionFlags(ctx, cfg)

	cfg.CaplinConfig.ImmediateBlobsBackfilling = ctx.Bool(CaplinImmediateBlobBackfillFlag.Name)
	for i, endpoint := range ctx.StringSlice(CaplinBlobsBackfillEndpointFlag.Name) {
		if u, err := url.Parse(endpoint); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			// The value is not echoed: it can carry an API key.
			Fatalf("Option %s: value %d is not an http or https URL", CaplinBlobsBackfillEndpointFlag.Name, i+1)
		}
		cfg.CaplinConfig.BlobsBackfillEndpoints = append(cfg.CaplinConfig.BlobsBackfillEndpoints, endpoint)
	}
	cfg.CaplinConfig.BlobsBackfillEndpointWorkers = ctx.Int(CaplinBlobsBackfillEndpointWorkersFlag.Name)
	cfg.CaplinConfig.SnapshotGenerationEnabled = ctx.Bool(CaplinEnableSnapshotGeneration.Name)
	cfg.CaplinConfig.DisabledCheckpointSync = ctx.Bool(CaplinDisableCheckpointSyncFlag.Name)
	cfg.CaplinConfig.ResumeMaxStalenessEpochs = ctx.Uint64(CaplinResumeMaxStalenessEpochsFlag.Name)
	cfg.CaplinConfig.ColumnKeepSlots = ctx.Uint64(CaplinColumnKeepSlotsFlag.Name)
	// bunch of extra stuff
	cfg.CaplinConfig.MevRelayUrl = ctx.String(CaplinMevRelayUrl.Name)
	cfg.CaplinConfig.AllowPrivateBuilderURLs = ctx.Bool(CaplinAllowPrivateBuilderURLs.Name)
	cfg.CaplinConfig.EnableValidatorMonitor = ctx.Bool(CaplinValidatorMonitorFlag.Name)
	if checkpointUrls := ctx.StringSlice(CaplinCheckpointSyncUrlFlag.Name); len(checkpointUrls) > 0 {
		clparams.ConfigurableCheckpointsURLs = checkpointUrls
	}
}

// CheckExclusive verifies that only a single instance of the provided flags was
// set by the user. Each flag might optionally be followed by a string type to
// specialize it further.
func CheckExclusive(ctx *cli.Command, args ...any) {
	set := make([]string, 0, 1)
	for i := 0; i < len(args); i++ {
		// Make sure the next argument is a flag and skip if not set
		flag, ok := args[i].(cli.Flag)
		if !ok {
			panic(fmt.Sprintf("invalid argument, not cli.Flag type: %T", args[i]))
		}
		// Check if next arg extends current and expand its name if so
		name := flag.Names()[0]

		if i+1 < len(args) {
			switch option := args[i+1].(type) {
			case string:
				// Extended flag check, make sure value set doesn't conflict with passed in option
				if ctx.String(flag.Names()[0]) == option {
					name += "=" + option
					set = append(set, "--"+name)
				}
				// shift arguments and continue
				i++
				continue

			case cli.Flag:
			default:
				panic(fmt.Sprintf("invalid argument, not cli.Flag or string extension: %T", args[i+1]))
			}
		}
		// Mark the flag if it's set
		if ctx.IsSet(flag.Names()[0]) {
			set = append(set, "--"+name)
		}
	}
	if len(set) > 1 {
		Fatalf("Flags %v can't be used at the same time", strings.Join(set, ", "))
	}
}

func warnParallelCommitmentDeprecated(ctx *cli.Command, logger log.Logger) {
	if ctx.IsSet(ExperimentalParallelCommitmentFlag.Name) {
		logger.Warn("[DEPRECATED] --experimental.parallel-commitment has no effect; commitment always runs on the parallel trie")
	}
	for _, name := range []string{"COMMITMENT_PARALLEL", dbg.ErigonEnvPrefix + "COMMITMENT_PARALLEL"} {
		if _, ok := os.LookupEnv(name); ok {
			logger.Warn("[DEPRECATED] " + name + " has no effect; commitment always runs on the parallel trie")
		}
	}
}

func setCommitmentV3(ctx *cli.Command, dirs datadir.Dirs, chain string, logger log.Logger, snCfg ethconfig.BlocksFreezing) {
	if ctx.IsSet(ExperimentalCommitmentV3Flag.Name) {
		on := ctx.Bool(ExperimentalCommitmentV3Flag.Name)
		envV3, envSet, _, err := commitmentV3Env()
		if err != nil {
			Fatalf("%v", err)
		}
		if envSet && envV3 != on {
			Fatalf("--%s=%t conflicts with ERIGON_COMMITMENT_V3=%t", ExperimentalCommitmentV3Flag.Name, on, envV3)
		}
		statecfg.SetCommitmentV3(on)
		return
	}
	v3, found, _, err := SetCommitmentV3FromFiles(dirs)
	if err != nil {
		Fatalf("reading the commitment files of the datadir: %v", err)
	}
	if found {
		logger.Info("[commitment] the datadir selects the commitment trie", "v3", v3)
		if !v3 {
			warnLegacyCommitmentDatadir(dirs, chain, logger, !snCfg.NoDownloader && !snCfg.DisableDownloadE3, hasSnapshotListOverride(snCfg))
		}
	}
}

func CheckCommitmentV3Env() error {
	_, _, _, err := commitmentV3Env()
	return err
}

func commitmentV3Env() (v3, set bool, name string, err error) {
	name = "COMMITMENT_V3"
	value, set := os.LookupEnv(name)
	if !set {
		name = dbg.ErigonEnvPrefix + name
		value, set = os.LookupEnv(name)
	}
	if !set || value == "" {
		return false, false, "", nil
	}
	switch {
	case strings.EqualFold(value, "true"):
		return true, true, name, nil
	case strings.EqualFold(value, "false"):
		return false, true, name, nil
	default:
		return false, true, name, fmt.Errorf("%s=%q is invalid; accepted values are true or false", name, value)
	}
}

func SetCommitmentV3FromFiles(dirs datadir.Dirs) (v3, found bool, envName string, err error) {
	if v3, set, name, err := commitmentV3Env(); err != nil || set {
		if err != nil {
			return false, false, "", err
		}
		statecfg.SetCommitmentV3(v3)
		return v3, false, name, nil
	}
	v3, found, err = dbstate.CommitmentV3OfFiles(dirs)
	if err != nil {
		return false, false, "", err
	}
	if found {
		statecfg.SetCommitmentV3(v3)
	}
	return v3, found, "", nil
}

func hasSnapshotListOverride(snCfg ethconfig.BlocksFreezing) bool {
	return snapcfg.HasPreverifiedOverride() || snCfg.ChainTomlURL != "" || snCfg.P2PManifest
}

func warnLegacyCommitmentDatadir(dirs datadir.Dirs, chain string, logger log.Logger, downloadsEnabled, snapshotListOverride bool) {
	logger.Warn("[commitment] the datadir holds legacy commitment, so erigon keeps the legacy commitment trie; new datadirs use the v3 trie")
	if _, known := snapcfg.KnownCfg(chain); known && downloadsEnabled {
		if snapshotListOverride {
			logger.Warn("[commitment] the snapshot list override must be removed before moving this node to the v3 trie")
		} else {
			datadirArg := `"` + dirs.DataDir + `"`
			if runtime.GOOS != "windows" {
				datadirArg = dir.ShellQuote(dirs.DataDir)
			}
			logger.Warn("[commitment] to move this node to the v3 trie: stop erigon, run the command at the end of this line, then start erigon with the same flags; it downloads the v3 snapshots and executes from them: erigon seg reset --datadir=" + datadirArg + " --chain=" + chain)
			logger.Warn("[commitment] `erigon seg reset` removes chaindata and the snapshot files that are not in the published snapshot list, which includes the legacy commitment files; add --dry-run to list them first")
		}
	}
	logger.Warn(fmt.Sprintf("[commitment] to keep the legacy trie without these warnings, start erigon with --%s=false", ExperimentalCommitmentV3Flag.Name))
}

// RpcGasCap reads the rpc.gascap flag; the accessor must match its registered UintFlag type.
func RpcGasCap(ctx *cli.Command) uint64 {
	return uint64(ctx.Uint(RpcGasCapFlag.Name))
}

// SetEthConfig applies eth-related command line flags to the config.
// SetEthConfig returns a nil downloader config when an external downloader is used.
func SetEthConfig(nodeCtx context.Context, ctx *cli.Command, nodeConfig *nodecfg.Config, cfg *ethconfig.Config, logger log.Logger) (downloaderCfg *downloadercfg.Cfg) {
	if !ctx.Bool(MCPDisableFlag.Name) && ctx.String(MCPAddrFlag.Name) != "" {
		cfg.MCPAddress = fmt.Sprintf("%s:%d", ctx.String(MCPAddrFlag.Name), ctx.Uint(MCPPortFlag.Name))
	}

	cfg.CaplinConfig.CaplinDiscoveryAddr = ctx.String(CaplinDiscoveryAddrFlag.Name)
	cfg.CaplinConfig.CaplinDiscoveryPort = ctx.Uint64(CaplinDiscoveryPortFlag.Name)
	cfg.CaplinConfig.CaplinDiscoveryTCPPort = ctx.Uint64(CaplinDiscoveryTCPPortFlag.Name)
	cfg.CaplinConfig.CaplinDiscoveryQUICPort = ctx.Uint64(CaplinDiscoveryQUICPortFlag.Name)
	cfg.CaplinConfig.CaplinDisableQUIC = ctx.Bool(CaplinDisableQUICFlag.Name)
	if ctx.Bool(KeepExecutionProofsFlag.Name) {
		cfg.KeepExecutionProofs = true
	}
	if ctx.IsSet(CommitmentHistoryDistanceFlag.Name) && !cfg.KeepExecutionProofs {
		Fatalf("--%s requires --%s", CommitmentHistoryDistanceFlag.Name, KeepExecutionProofsFlag.Name)
	}

	if ctx.IsSet(AlwaysGenerateChangesetsFlag.Name) {
		cfg.AlwaysGenerateChangesets = ctx.Bool(AlwaysGenerateChangesetsFlag.Name)
	}
	cfg.CaplinConfig.EnableUPnP = ctx.Bool(CaplinEnableUPNPlag.Name)
	cfg.CaplinConfig.LocalDiscovery = ctx.Bool(CaplinLocalDiscoveryFlag.Name)
	cfg.CaplinConfig.CaplinNAT = ctx.String(CaplinNATFlag.Name)
	var err error
	cfg.CaplinConfig.MaxInboundTrafficPerPeer, err = datasize.ParseString(ctx.String(CaplinMaxInboundTrafficPerPeerFlag.Name))
	if err != nil {
		Fatalf("Option %s: %v", CaplinMaxInboundTrafficPerPeerFlag.Name, err)
	}
	cfg.CaplinConfig.MaxOutboundTrafficPerPeer, err = datasize.ParseString(ctx.String(CaplinMaxOutboundTrafficPerPeerFlag.Name))
	if err != nil {
		Fatalf("Option %s: %v", CaplinMaxOutboundTrafficPerPeerFlag.Name, err)
	}
	cfg.CaplinConfig.AdptableTrafficRequirements = ctx.Bool(CaplinAdaptableTrafficRequirementsFlag.Name)

	cfg.CaplinConfig.SubscribeAllTopics = ctx.Bool(CaplinSubscribeAllTopicsFlag.Name)
	cfg.CaplinConfig.MaxPeerCount = ctx.Uint64(CaplinMaxPeerCount.Name)

	cfg.CaplinConfig.SentinelAddr = ctx.String(SentinelAddrFlag.Name)
	cfg.CaplinConfig.SentinelPort = ctx.Uint64(SentinelPortFlag.Name)
	cfg.CaplinConfig.BootstrapNodes = ctx.StringSlice(SentinelBootnodes.Name)
	if ctx.IsSet(SentinelStaticPeers.Name) {
		cfg.CaplinConfig.StaticPeers = []string{}
		for _, staticPeer := range ctx.StringSlice(SentinelStaticPeers.Name) {
			if staticPeer != "" {
				cfg.CaplinConfig.StaticPeers = append(cfg.CaplinConfig.StaticPeers, staticPeer)
			}
		}
	}

	chain := resolveChainName(ctx)
	isFork := false
	if ctx.IsSet(NetworkIdFlag.Name) {
		cfg.NetworkID = ctx.Uint64(NetworkIdFlag.Name)
	} else if chain != networkname.Dev {
		spec, err := chainspec.ChainSpecByNameOrForkDatadir(chain, nodeConfig.Dirs.DataDir)
		if err != nil {
			Fatalf("chain name is not recognized: %s (%v)", chain, err)
			return
		}
		// Use custom NetworkID from spec if set, otherwise use ChainID
		if spec.NetworkID != 0 {
			cfg.NetworkID = spec.NetworkID
		} else {
			cfg.NetworkID = spec.Config.ChainID.Uint64()
		}
		// Fork-chain CL artefacts auto-wire: if the loaded spec is a
		// fork (Config.Parent != "") and the operator didn't pass
		// --caplin.custom-config / --caplin.custom-genesis explicitly,
		// pick them up from the fork datadir. Enables the standard
		// operator flow: `snapshots fork-from` emits cl-config.yaml +
		// genesis.ssz alongside chain.json; erigon at boot finds them
		// without additional flags.
		if spec.Config != nil && spec.Config.Parent != "" {
			isFork = true
			maybeSet := func(current *string, path string, label string) {
				if *current != "" {
					log.Info("[fork] CL artefact path preserved from flag", "label", label, "path", *current)
					return
				}
				if fi, statErr := os.Stat(path); statErr == nil && !fi.IsDir() {
					*current = path
					log.Info("[fork] CL artefact auto-wired", "label", label, "path", path)
				} else {
					log.Info("[fork] CL artefact not present in datadir", "label", label, "checked", path, "err", statErr)
				}
			}
			// Prefer the fork-name-scoped file (cl-config.<fork-name>.yaml)
			// produced by forkexport.WriteForkCLConfig. Fall back to the
			// legacy fixed name (cl-config.yaml) for backward compatibility
			// with datadirs produced by older snapshots fork-from runs.
			forkScoped := filepath.Join(nodeConfig.Dirs.DataDir, forkexport.ForkCLConfigFilename(spec.Config.ChainName))
			legacy := filepath.Join(nodeConfig.Dirs.DataDir, "cl-config.yaml")
			if fi, statErr := os.Stat(forkScoped); statErr == nil && !fi.IsDir() {
				maybeSet(&cfg.CaplinConfig.CustomConfigPath, forkScoped, forkexport.ForkCLConfigFilename(spec.Config.ChainName))
			} else {
				maybeSet(&cfg.CaplinConfig.CustomConfigPath, legacy, "cl-config.yaml")
			}
			maybeSet(&cfg.CaplinConfig.CustomGenesisStatePath, filepath.Join(nodeConfig.Dirs.DataDir, "genesis.ssz"), "genesis.ssz")
			// A fork whose spec names validators runs them itself, signing with
			// the keys its genesis was built from. Seed and count therefore come
			// from that spec, not from flags, and an explicit flag still wins.
			if spec.Config.CLValidatorCount > 0 && cfg.CaplinConfig.DevValidatorSeed == "" {
				cfg.CaplinConfig.DevValidatorSeed = spec.Config.ForkValidatorSeed()
				offset := ctx.Int(DevValidatorOffsetFlag.Name)
				count := ctx.Int(DevValidatorCountFlag.Name)
				if !ctx.IsSet(DevValidatorCountFlag.Name) {
					count = spec.Config.CLValidatorCount - offset
				}
				if offset < 0 || count <= 0 || offset+count > spec.Config.CLValidatorCount {
					Fatalf("--%s=%d --%s=%d is not a range within %s's %d genesis validators",
						DevValidatorOffsetFlag.Name, offset, DevValidatorCountFlag.Name, count,
						spec.Config.ChainName, spec.Config.CLValidatorCount)
				}
				cfg.CaplinConfig.DevValidatorOffset = offset
				cfg.CaplinConfig.DevValidatorCount = count
				log.Info("[fork] running the fork's own validators",
					"chain", spec.Config.ChainName, "offset", offset, "count", count,
					"of_set", spec.Config.CLValidatorCount)
			}
		}
	}

	cfg.Dirs = nodeConfig.Dirs
	cfg.Snapshot.KeepBlocks = ctx.Bool(SnapKeepBlocksFlag.Name)
	cfg.Snapshot.ProduceE2 = !ctx.Bool(SnapStopFlag.Name)
	cfg.Snapshot.ProduceE3 = !ctx.Bool(SnapStateStopFlag.Name)
	cfg.Snapshot.DisableDownloadE3 = ctx.Bool(SnapSkipStateSnapshotDownloadFlag.Name)
	cfg.Snapshot.NoDownloader = ctx.Bool(NoDownloaderFlag.Name)
	cfg.Snapshot.P2PManifest = ctx.Bool(SnapP2PManifestFlag.Name)
	cfg.Snapshot.LifecycleDrivenByStorage = ctx.Bool(SnapLifecycleDrivenByStorageFlag.Name)
	// --snap.p2p-manifest requires the storage-driven lifecycle (which
	// wires manifest_exchange, sentry PeerConnected → chain.toml fetch
	// → orchestrator → InitialStateReady). Setting p2p-manifest without
	// LifecycleDrivenByStorage silently produces a broken bootstrap:
	// the consumer discovers peer chain.toml but never populates its
	// registry because mx never runs, then OtterSync falls back to
	// preverified with nothing to download, salt-wait times out. Couple
	// the two here so operators only need to set the user-facing flag.
	if cfg.Snapshot.P2PManifest {
		cfg.Snapshot.LifecycleDrivenByStorage = true
	}
	cfg.Snapshot.BootstrapFromPreverified = ctx.Bool(SnapBootstrapFromPreverifiedFlag.Name)
	cfg.Snapshot.BlockAlignedBoundaries = ctx.Bool(SnapBlockAlignedBoundariesFlag.Name)
	cfg.Snapshot.DelegationPath = ctx.String(SnapshotDelegationPath.Name)
	cfg.Snapshot.IdentityBackupDir = ctx.String(SnapshotIdentityBackup.Name)
	cfg.Snapshot.IdentityLogDir = ctx.String(SnapshotIdentityLogs.Name)
	cfg.Snapshot.TrustRoots = ctx.String(SnapshotTrustRoots.Name)
	cfg.Snapshot.SignatureSuites = ctx.String(SnapshotSignatureSuitesFlag.Name)
	cfg.Snapshot.SwarmAuth = swarmAuthFor(boolFlagOpt(ctx, &SnapshotSwarmAuthFlag), isFork)
	posture, err := trustPostureFor(ctx.String(SnapshotTrust.Name), cfg.Snapshot.SwarmAuth)
	if err != nil {
		Fatalf("%v", err)
	}
	cfg.Snapshot.TrustPosture = posture
	cfg.Snapshot.QuorumFloor = ctx.Int(SnapshotQuorumFlag.Name)
	cfg.Snapshot.AdoptionPolicy = ctx.String(SnapshotAdoptionPolicyFlag.Name)
	cfg.Snapshot.RevalidationPolicy = ctx.String(SnapshotRevalidationPolicyFlag.Name)
	cfg.Snapshot.AdoptionGrace = ctx.Duration(SnapshotAdoptionGraceFlag.Name)
	cfg.Snapshot.ChainTomlURL = strings.TrimSpace(ctx.String(SnapChainTomlURLFlag.Name))
	cfg.Snapshot.DownloaderAddr = strings.TrimSpace(ctx.String(DownloaderAddrFlag.Name))
	cfg.Snapshot.ChainName = chain
	nodeConfig.Http.Snap = cfg.Snapshot

	setEtherbase(ctx, cfg)
	SetGPO(ctx, &cfg.GPO)

	setTxPool(ctx, nodeConfig.Dirs.TxPool, cfg)
	setShutter(ctx, chain, nodeConfig, cfg)

	setEthash(ctx, nodeConfig.Dirs.DataDir, cfg)
	setBuilder(ctx, &cfg.Builder)
	setWhitelist(ctx, cfg)
	if err := setBeaconAPI(ctx, cfg); err != nil {
		log.Error("Failed to set beacon API", "err", err)
	}

	cfg.Ethstats = ctx.String(EthStatsURLFlag.Name)

	warnParallelCommitmentDeprecated(ctx, logger)
	setCommitmentV3(ctx, nodeConfig.Dirs, chain, logger, cfg.Snapshot)

	cfg.FcuTimeout = ctx.Duration(FcuTimeoutFlag.Name)
	cfg.FcuBackgroundPrune = ctx.Bool(FcuBackgroundPruneFlag.Name)

	// Executor performance toggles. When the user explicitly sets the CLI
	// flag, it overrides the env-var default that dbg read at package init.
	// Otherwise env vars (IGNORE_BAL, USE_STATE_CACHE, EXEC3_WORKERS,
	// NO_MERGE, NO_PRUNE, NO_BACKGROUND_E3_BUILD) remain the source of truth.
	if ctx.IsSet(ExecBatchedIOFlag.Name) {
		// --exec.batched-io toggles two BAL-driven optimisations together:
		// read-ahead pre-warming (ReadAhead) and version-map pre-population
		// (IgnoreBAL, inverted). Flipped in lockstep so perf comparisons
		// test "all BAL I/O off" vs "all BAL I/O on".
		v := ctx.Bool(ExecBatchedIOFlag.Name)
		dbg.SetReadAhead(v)
		dbg.SetIgnoreBAL(!v)
	}
	if ctx.IsSet(ExecStateCacheFlag.Name) {
		dbg.SetUseStateCache(ctx.Bool(ExecStateCacheFlag.Name))
	}
	if ctx.IsSet(ExecWorkersFlag.Name) {
		n := ctx.Int(ExecWorkersFlag.Name)
		dbg.SetExec3Workers(n)
		cfg.ExecWorkerCount = n
	}
	// --exec.serial wins over --exec.workers / EXEC3_WORKERS: clamp to 1.
	if ctx.IsSet(ExecSerialFlag.Name) && ctx.Bool(ExecSerialFlag.Name) {
		dbg.SetExec3Workers(1)
		cfg.ExecWorkerCount = 1
	}
	if spec := ctx.String(SpecTraceFlag.Name); spec != "" {
		dbg.SpecTraceComponents = strings.Split(spec, ",")
	}
	// Disable io_uring experiments at startup when their reads cannot run.
	if (dbg.FilesBlockingAsyncIO || dbg.FilesBlockingAsyncIOMultiPage) && runtime.GOOS == "linux" && !iouring.Available() {
		log.Warn("blocking async file I/O is set but io_uring is unavailable (unsupported kernel, or blocked by a seccomp sandbox such as Docker's default profile); disabling it — reads will use ordinary blocking faults")
		dbg.FilesBlockingAsyncIO = false
		dbg.FilesBlockingAsyncIOMultiPage = false
	}
	disableBALBatchPrefetchWithoutIOUring(iouring.Available())
	if c := ctx.Int(DBReadConcurrencyFlag.Name); c > 0 {
		warmupWorkers := dbg.BALCommitmentWarmupReaders()
		blockReadAheadWorkers := dbg.ReadAheadWorkerReaders()
		parallelCommitmentReaders := v2.ParallelCommitmentReadTxs() + v3.BranchPrefetchWorkers()
		if limit := httpcfg.RoTxsLimit(c, cfg.ExecWorkerCount, parallelCommitmentReaders, warmupWorkers, blockReadAheadWorkers); int64(c) < limit {
			logger.Warn("db.read.concurrency below the exec read-tx floor; raising to avoid a parallel-exec deadlock",
				"configured", c, "using", limit, "execWorkers", cfg.ExecWorkerCount,
				"parallelCommitmentReaders", parallelCommitmentReaders, "warmupWorkers", warmupWorkers,
				"blockReadAheadWorkers", blockReadAheadWorkers)
		}
	}
	if ctx.IsSet(ExecNoMergeFlag.Name) {
		dbg.SetNoMerge(ctx.Bool(ExecNoMergeFlag.Name))
	}
	if ctx.IsSet(ExecNoPruneFlag.Name) {
		dbg.SetNoPrune(ctx.Bool(ExecNoPruneFlag.Name))
	}
	if dbg.NoPrune() {
		logger.Warn("DB pruning is disabled by --debug.exec.no-prune or NO_PRUNE: chaindata grows without bound and --prune.mode is not enforced. This is a diagnostic setting, not for production; remove it unless you are sure you need it. The --exec.no-prune alias will be removed in the next release")
	}
	if ctx.IsSet(ExecNoBackgroundMaintenanceFlag.Name) {
		dbg.SetNoBackgroundMaintenance(ctx.Bool(ExecNoBackgroundMaintenanceFlag.Name))
	}
	if ctx.IsSet(RpcGasCapFlag.Name) {
		cfg.RPCGasCap = RpcGasCap(ctx)
	}
	if cfg.RPCGasCap != 0 {
		logger.Info("Set global gas cap", "cap", cfg.RPCGasCap)
	} else {
		logger.Info("Global gas cap disabled")
	}
	if ctx.IsSet(RPCGlobalTxFeeCapFlag.Name) {
		cfg.RPCTxFeeCap = ctx.Float64(RPCGlobalTxFeeCapFlag.Name)
	}
	if ctx.Bool(NoDiscoverFlag.Name) {
		cfg.EthDiscoveryURLs = []string{}
	} else if ctx.IsSet(DNSDiscoveryFlag.Name) {
		urls := ctx.String(DNSDiscoveryFlag.Name)
		if urls == "" {
			cfg.EthDiscoveryURLs = []string{}
		} else {
			cfg.EthDiscoveryURLs = common.CliString2Array(urls)
		}
	}

	// Override any default configs for hard coded networks.
	switch chain {
	default:
		spec, err := chainspec.ChainSpecByName(chain)
		if err != nil {
			Fatalf("ChainDB name is not recognized: %s %s", chain, err)
			return
		}
		cfg.Genesis = spec.Genesis()
		SetDNSDiscoveryDefaults(cfg, spec)
	case "":
		if cfg.NetworkID == 1 {
			SetDNSDiscoveryDefaults(cfg, chainspec.Mainnet)
		}
	case networkname.Dev:
		setDevnetEthConfig(ctx, cfg, logger)
	}

	if err := setOverrideGenesis(ctx, cfg); err != nil {
		Fatalf("%v", err)
	}
	setCaplin(ctx, cfg)

	if ctx.IsSet(OverrideOsakaFlag.Name) {
		v := ctx.Uint64(OverrideOsakaFlag.Name)
		cfg.OverrideOsakaTime = &v
	}
	if ctx.IsSet(OverrideAmsterdamFlag.Name) {
		v := ctx.Uint64(OverrideAmsterdamFlag.Name)
		cfg.OverrideAmsterdamTime = &v
	}
	cfg.KeepStoredChainConfig = ctx.Bool(KeepStoredChainConfigFlag.Name)

	if clparams.EmbeddedSupported(cfg.NetworkID) || cfg.CaplinConfig.IsDevnet() {
		cfg.InternalCL = !ctx.Bool(ExternalConsensusFlag.Name)
	}

	if ctx.IsSet(TrustedSetupFile.Name) {
		libkzg.SetTrustedSetupFilePath(ctx.String(TrustedSetupFile.Name))
	}

	// Do this after chain config as there are chain type registration
	// dependencies for know config which need to be set-up
	if cfg.Snapshot.DownloaderAddr == "" {
		lvl, err := downloadercfg.Int2LogLevel(ctx.Int(TorrentVerbosityFlag.Name))
		if err != nil {
			panic(err)
		}
		version := "erigon: " + version.VersionWithCommit(version.GitCommit)
		var webseedsList []string
		if ctx.IsSet(WebSeedsFlag.Name) {
			// Unfortunately we don't take webseed URL here in the native format.
			webseedsList = common.CliString2Array(ctx.String(WebSeedsFlag.Name))
		} else {
			if known, ok := snapcfg.Webseeds(nodeCtx, chain); ok {
				webseedsList = append(webseedsList, known...)
			}
		}
		cfg.TorrentTrackerPort = ctx.Int(TorrentTrackerPortFlag.Name)
		withholdPublic, err := snapcfg.WithholdPublicTrackers(ctx.String(TorrentPublicTrackers.Name), chain, cfg.Snapshot.TrustPosture, cfg.Snapshot.SwarmAuth)
		if err != nil {
			Fatalf("%v", err)
		}
		downloaderCfg, err = downloadercfg.New(
			nodeCtx,
			cfg.Dirs,
			version,
			lvl,
			ctx.Int(TorrentPortFlag.Name),
			ctx.Int(TorrentConnsPerFileFlag.Name),
			webseedsList,
			chain,
			ctx.Bool(DbWriteMapFlag.Name),
			downloadercfg.NewCfgOpts{
				DisableTrackers:          boolFlagOpt(ctx, &TorrentDisableTrackers),
				NoPublicTrackers:         g.Some(withholdPublic),
				EnableDHT:                boolFlagOpt(ctx, &TorrentEnableDHT),
				DisableTCP:               boolFlagOpt(ctx, &DisableTCP),
				SwarmAuth:                g.Some(cfg.Snapshot.SwarmAuth),
				Verify:                   ctx.Bool(DownloaderVerifyFlag.Name),
				DownloadRateLimit:        MustGetStringFlagDownloaderRateLimit(ctx.String(TorrentDownloadRateFlag.Name)),
				UploadRateLimit:          MustGetStringFlagDownloaderRateLimit(ctx.String(TorrentUploadRateFlag.Name)),
				WebseedDownloadRateLimit: MustGetStringFlagDownloaderRateLimit(ctx.String(TorrentWebseedDownloadRateFlag.Name)),
			},
		)
		if err != nil {
			// A flag combination can reach this, so it is the operator's
			// mistake to read, not a stack trace to decode.
			Fatalf("%v", err)
		}
		// Propagate bootstrap mode from Snapshot config — controls
		// ApplyDiscoveredChainToml behaviour. Default false (regular V2
		// node ignores preverified). Bootstrap publishers opt in via
		// --snap.bootstrap-from-preverified.
		if downloaderCfg != nil {
			downloaderCfg.BootstrapFromPreverified = cfg.Snapshot.BootstrapFromPreverified
		}
		downloaderCfg.WaitPublicIp = downloadernat.DoNat(nodeConfig.P2P.NAT, downloaderCfg.ClientConfig, logger)
		if ctx.Bool(DisableIPV6.Name) {
			downloaderCfg.ClientConfig.DisableIPv6 = true
		}
		if ctx.Bool(DisableIPV4.Name) {
			downloaderCfg.ClientConfig.DisableIPv4 = true
		}
	}

	if ctx.IsSet(ErigondbDomainStepsInFrozenFileFlag.Name) {
		s := ctx.String(ErigondbDomainStepsInFrozenFileFlag.Name)
		var v uint64
		if strings.EqualFold(s, "inf") {
			v = config3.UnboundedDomainMerge
		} else {
			parsed, err := strconv.ParseUint(s, 10, 64)
			if err != nil {
				Fatalf("invalid --%s value %q: must be a positive integer or \"Inf\"", ErigondbDomainStepsInFrozenFileFlag.Name, s)
			}
			if parsed == 0 {
				Fatalf("invalid --%s value %q: must be a positive integer or \"Inf\"", ErigondbDomainStepsInFrozenFileFlag.Name, s)
			}
			v = parsed
		}
		cfg.ErigondbDomainStepsInFrozenFile = &v
	}
	cfg.CommitmentPlainValues = CommitmentPlainValuesFromCtx(ctx)
	return downloaderCfg
}

// CommitmentPlainValuesFromCtx returns the parsed --commitment.plainValues override:
// nil when the flag was not set, otherwise a pointer to its boolean value.
func CommitmentPlainValuesFromCtx(ctx *cli.Command) *bool {
	if !ctx.IsSet(CommitmentPlainValuesFlag.Name) {
		return nil
	}
	v := ctx.Bool(CommitmentPlainValuesFlag.Name)
	return &v
}

// setDevnetEthConfig configures PoS dev mode (--chain dev): embedded Caplin with
// dev validators producing Fusaka blocks from genesis.
func setDevnetEthConfig(ctx *cli.Command, cfg *ethconfig.Config, logger log.Logger) {
	seed := ctx.String(DevValidatorSeedFlag.Name)
	validatorCount := ctx.Int(DevValidatorCountFlag.Name)
	if validatorCount == 0 {
		validatorCount = 64
	}

	// Derive the signer key for the dev account.
	signerKey, signerAddr, err := devgenesis.DeriveSignerKey(seed)
	if err != nil {
		Fatalf("Failed to derive dev signer key: %v", err)
	}
	_ = signerKey // available for future use (e.g., auto-funding txs)
	logger.Info(
		"Using PoS dev mode",
		"seed", seed,
		"validators", validatorCount,
		"signer", signerAddr.Hex(),
	)

	cfg.Genesis = chainspec.DeveloperGenesisBlock()
	// Ensure the derived signer address is pre-funded.
	if _, ok := cfg.Genesis.Alloc[signerAddr]; !ok {
		cfg.Genesis.Alloc[signerAddr] = types.GenesisAccount{
			Balance: big.NewInt(0).Mul(big.NewInt(1000), big.NewInt(common.Ether)),
		}
	}

	// Configure embedded Caplin + dev validator.
	cfg.InternalCL = true
	cfg.CaplinConfig.DevValidatorSeed = seed
	cfg.CaplinConfig.DevValidatorCount = validatorCount
	// Enable Beacon API for dev mode — the embedded dev validator
	// calls /eth/v1/beacon/genesis, /eth/v1/validator/duties/*, etc.
	cfg.CaplinConfig.BeaconAPIRouter.Active = true
	cfg.CaplinConfig.BeaconAPIRouter.Beacon = true
	cfg.CaplinConfig.BeaconAPIRouter.Node = true
	cfg.CaplinConfig.BeaconAPIRouter.Validator = true
	cfg.CaplinConfig.BeaconAPIRouter.Config = true
	cfg.CaplinConfig.BeaconAPIRouter.Events = true
	if cfg.CaplinConfig.BeaconAPIRouter.Address == "" {
		cfg.CaplinConfig.BeaconAPIRouter.Address = "127.0.0.1:5555"
	}

	// Build beacon genesis state and write to temp file for Caplin.
	beaconCfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&beaconCfg)
	// Enable all forks from genesis (PoS from block 0).
	beaconCfg.AltairForkEpoch = 0
	beaconCfg.BellatrixForkEpoch = 0
	beaconCfg.CapellaForkEpoch = 0
	beaconCfg.DenebForkEpoch = 0
	beaconCfg.ElectraForkEpoch = 0
	beaconCfg.FuluForkEpoch = 0
	slotTime := max(uint64(ctx.Int(DevSlotTimeFlag.Name)), 2)
	beaconCfg.SecondsPerSlot = slotTime
	beaconCfg.InitializeForkSchedule()
	genesisTime := uint64(time.Now().Unix())
	// Compute the EL genesis block hash so the beacon state's Eth1Data
	// matches the actual chain genesis.
	elGenesisBlock, ts, err := genesiswrite.GenesisToBlock(cfg.Genesis)
	if err != nil {
		Fatalf("Failed to compute dev EL genesis hash: %v", err)
	}
	defer ts.Close()

	elGenesisHash := elGenesisBlock.Hash()
	beaconState, _, err := devgenesis.BuildGenesisState(seed, validatorCount, &beaconCfg, genesisTime, elGenesisHash)
	if err != nil {
		Fatalf("Failed to build dev beacon genesis: %v", err)
	}
	// Write beacon config and genesis state to temp files.
	tmpDir := filepath.Join(cfg.Dirs.DataDir, "dev-beacon")
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		Fatalf("Failed to create dev beacon dir: %v", err)
	}
	stateSSZ, err := beaconState.EncodeSSZ(nil)
	if err != nil {
		Fatalf("Failed to encode dev genesis state: %v", err)
	}
	genesisStatePath := filepath.Join(tmpDir, "genesis.ssz")
	if err := os.WriteFile(genesisStatePath, stateSSZ, 0o644); err != nil {
		Fatalf("Failed to write dev genesis state: %v", err)
	}

	// Write beacon config YAML with all forks enabled from genesis.
	// All known fork epochs are listed explicitly so that Caplin's
	// CustomConfig (which falls back to minimal preset defaults for
	// missing fields) activates every fork at epoch 0.
	configPath := filepath.Join(tmpDir, "config.yaml")
	configYAML := fmt.Sprintf(
		"PRESET_BASE: minimal\n"+
			"MIN_GENESIS_TIME: %d\n"+
			"SECONDS_PER_SLOT: %d\n"+
			"ALTAIR_FORK_EPOCH: 0\n"+
			"BELLATRIX_FORK_EPOCH: 0\n"+
			"CAPELLA_FORK_EPOCH: 0\n"+
			"DENEB_FORK_EPOCH: 0\n"+
			"ELECTRA_FORK_EPOCH: 0\n"+
			"FULU_FORK_EPOCH: 0\n"+
			"TERMINAL_TOTAL_DIFFICULTY: 0\n",
		genesisTime, beaconCfg.SecondsPerSlot,
	)
	if err := os.WriteFile(configPath, []byte(configYAML), 0o644); err != nil {
		Fatalf("Failed to write dev beacon config: %v", err)
	}

	cfg.CaplinConfig.CustomConfigPath = configPath
	cfg.CaplinConfig.CustomGenesisStatePath = genesisStatePath
}

// Convenience type for optional flag value representing a rate limit that should print nicely for
// humans too.
type RateLimitFlagValue g.Option[rate.Limit]

// Converts the parsed rate limit to the type expected by the Downloader torrent configuration.
func (me RateLimitFlagValue) TorrentRateLimit() g.Option[rate.Limit] {
	return g.Option[rate.Limit](me)
}

func GetStringFlagRateLimit(value string) (_ RateLimitFlagValue, err error) {
	switch value {
	case "":
		return
	case "Inf":
		return RateLimitFlagValue(g.Some(rate.Inf)), nil
	}
	var size datasize.ByteSize
	err = size.UnmarshalText([]byte(value))
	if err != nil {
		return
	}
	return RateLimitFlagValue(g.Some(rate.Limit(size))), nil
}

// Takes a string value from a flag, in a human readable byte rate format, and converts it to a
// Downloader rate limit option value. Panics on parse errors per the old package behaviour.
func MustGetStringFlagDownloaderRateLimit(value string) (_ g.Option[rate.Limit]) {
	hiho, err := GetStringFlagRateLimit(value)
	panicif.Err(err)
	return hiho.TorrentRateLimit()
}

// Converts flag value to an Option for packages that abstract over flag handling.
// swarmAuthFor closes a fork's swarm unless the operator opens it: a fork's
// own data concerns only its members.
// trustPostureFor reads --snapshot.trust. A closed swarm admits no
// unproven peer, so swarm auth is strict whatever the flag says.
func trustPostureFor(flag string, swarmAuth bool) (snapcfg.TrustPosture, error) {
	posture, err := snapcfg.ParseTrustPosture(flag)
	if err != nil || swarmAuth {
		return snapcfg.TrustPostureStrict, err
	}
	return posture, nil
}

func swarmAuthFor(flag g.Option[bool], isFork bool) bool {
	return flag.UnwrapOr(isFork)
}

func boolFlagOpt(ctx *cli.Command, flag *cli.BoolFlag) g.Option[bool] {
	if ctx.IsSet(flag.Name) {
		return g.Some(ctx.Bool(flag.Name))
	}
	return g.None[bool]()
}

// setOverrideGenesis must run after chain defaults so they cannot replace
// the supplied genesis or network ID, or restore default DNS discovery.
func setOverrideGenesis(ctx *cli.Command, cfg *ethconfig.Config) error {
	// An explicitly empty path must fail instead of selecting the default chain.
	if !ctx.IsSet(OverrideGenesisFlag.Name) {
		return nil
	}
	if ctx.IsSet(ChainFlag.Name) {
		return fmt.Errorf("--%s and --%s are mutually exclusive", OverrideGenesisFlag.Name, ChainFlag.Name)
	}
	genesis, err := ReadGenesisFile(ctx.String(OverrideGenesisFlag.Name))
	if err != nil {
		return err
	}
	if !ctx.IsSet(NetworkIdFlag.Name) {
		if !genesis.Config.ChainID.IsUint64() {
			return fmt.Errorf("--%s: genesis chain id %v exceeds 64 bits, so --%s must be set to a nonzero network id", OverrideGenesisFlag.Name, genesis.Config.ChainID, NetworkIdFlag.Name)
		}
		networkID := genesis.Config.ChainID.Uint64()
		// Sentry treats local status with network ID 0 as incomplete,
		// so it cannot proceed with peer handshakes.
		if networkID == 0 {
			return fmt.Errorf("--%s: genesis chain id %v maps to network id 0, so --%s must be set to a nonzero network id", OverrideGenesisFlag.Name, genesis.Config.ChainID, NetworkIdFlag.Name)
		}
		cfg.NetworkID = networkID
	}
	cfg.Genesis = genesis
	cfg.GenesisFromFile = true
	if !ctx.IsSet(DNSDiscoveryFlag.Name) {
		cfg.EthDiscoveryURLs = nil
	}
	return nil
}

// SetDNSDiscoveryDefaults configures DNS discovery with the given URL if
// no URLs are set.
func SetDNSDiscoveryDefaults(cfg *ethconfig.Config, spec chainspec.Spec) {
	if cfg.EthDiscoveryURLs != nil {
		return // already set through flags/config
	}
	if url := spec.DNSNetwork; url != "" {
		cfg.EthDiscoveryURLs = []string{url}
	}
}

func SplitTagsFlag(tagsFlag string) map[string]string {
	tags := common.CliString2Array(tagsFlag)
	tagsMap := map[string]string{}

	for _, t := range tags {
		if t != "" {
			if k, v, ok := strings.Cut(t, "="); ok && !strings.Contains(v, "=") {
				tagsMap[k] = v
			}
		}
	}

	return tagsMap
}

func CobraFlags(cmd *cobra.Command, urfaveCliFlagsLists ...[]cli.Flag) {
	flags := cmd.PersistentFlags()
	for _, urfaveCliFlags := range urfaveCliFlagsLists {
		for _, flag := range urfaveCliFlags {
			switch f := flag.(type) {
			case *cli.IntFlag:
				flags.Int(f.Name, f.Value, f.Usage)
			case *cli.UintFlag:
				flags.Uint(f.Name, f.Value, f.Usage)
			case *cli.StringFlag:
				flags.StringVar(&f.Value, f.Name, f.Value, f.Usage)
			case *cli.StringSliceFlag:
				flags.StringSlice(f.Name, f.Value, f.Usage)
			case *cli.BoolFlag:
				flags.Bool(f.Name, f.Value, f.Usage)
			default:
				panic(fmt.Errorf("unexpected type: %T", flag))
			}
		}
	}
}

// disableBALBatchPrefetchWithoutIOUring turns the BAL batch prefetch off on every platform where io_uring cannot run
// its reads, so the exec-side planner does not walk the BAL keys for nothing.
func disableBALBatchPrefetchWithoutIOUring(ioUring bool) {
	if !dbg.BALBatchPrefetch || ioUring {
		return
	}
	if runtime.GOOS == "linux" {
		log.Info("BAL batch prefetch needs io_uring, which is unavailable (unsupported kernel, or blocked by a seccomp sandbox such as Docker's default profile); disabling it")
	}
	dbg.BALBatchPrefetch = false
	mmap.BatchPrefetch = false
}
