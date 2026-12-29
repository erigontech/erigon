// Copyright 2017 The go-ethereum Authors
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

// Package ethconfig contains the configuration of the ETH and LES protocols.
package ethconfig

import (
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/execution/builder/buildercfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/p2p/p2pcfg"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash/ethashcfg"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc/gasprice/gaspricecfg"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/txnprovider/shutter/shuttercfg"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

// Fail-back block gas limit. Better specify one in the chain config.
const DefaultBlockGasLimit uint64 = 60_000_000

func DefaultBlockGasLimitByChain(chainConfig *chain.Config) uint64 {
	if chainConfig.DefaultBlockGasLimit == nil {
		return DefaultBlockGasLimit
	}
	return *chainConfig.DefaultBlockGasLimit
}

// FullNodeGPO contains default gasprice oracle settings for full node.
var FullNodeGPO = gaspricecfg.Config{
	Blocks:           20,
	Default:          uint256.NewInt(common.GWei / 1000),
	Percentile:       60,
	MaxHeaderHistory: 0,
	MaxBlockHistory:  0,
	MaxPrice:         gaspricecfg.DefaultMaxPrice,
	IgnorePrice:      gaspricecfg.DefaultIgnorePrice,
}

// LightClientGPO contains default gasprice oracle settings for light client.
var LightClientGPO = gaspricecfg.Config{
	Blocks:           2,
	Percentile:       60,
	MaxHeaderHistory: 300,
	MaxBlockHistory:  5,
	MaxPrice:         gaspricecfg.DefaultMaxPrice,
	IgnorePrice:      gaspricecfg.DefaultIgnorePrice,
}

// Defaults contains default settings for use on the Ethereum main net.
var Defaults = Config{
	Sync: Sync{
		ExecWorkerCount: dbg.Exec3Workers, // only half of CPU, other half will spend for snapshots build/merge/prune
		BodyCacheLimit:  256 * 1024 * 1024,
		// LoopBlockLimit:             100_000,
		ParallelStateFlushing:    true,
		ChaosMonkey:              false,
		AlwaysGenerateChangesets: !dbg.BatchCommitments,
		MaxReorgDepth:            dbg.MaxReorgDepth,
		PersistReceiptsCacheV2:   true,
		BlockDownload:            p2pcfg.DefaultBlockDownload,
	},
	Ethash: ethashcfg.Config{
		CachesInMem:      2,
		CachesLockMmap:   false,
		DatasetsInMem:    1,
		DatasetsOnDisk:   2,
		DatasetsLockMmap: false,
	},
	NetworkID:   1,
	Prune:       prune.DefaultMode,
	TxPool:      txpoolcfg.DefaultConfig,
	RPCGasCap:   rpccfg.DefaultGasCap,
	GPO:         FullNodeGPO,
	RPCTxFeeCap: 1, // 1 ether
	Snapshot: BlocksFreezing{
		KeepBlocks: false,
		ProduceE2:  true,
		ProduceE3:  true,
	},
	FcuTimeout:         1 * time.Second,
	FcuBackgroundPrune: true,
	WarmupKzgCtxOnInit: true,
}

const DefaultChainDBPageSize = 4 * datasize.KB

func init() {
	home := os.Getenv("HOME")
	if home == "" {
		if user, err := user.Current(); err == nil {
			home = user.HomeDir
		}
	}
	switch runtime.GOOS {
	case "darwin":
		Defaults.Ethash.DatasetDir = filepath.Join(home, "Library", "erigon-ethash")
	case "windows":
		localappdata := os.Getenv("LOCALAPPDATA")
		if localappdata != "" {
			Defaults.Ethash.DatasetDir = filepath.Join(localappdata, "erigon-thash")
		} else {
			Defaults.Ethash.DatasetDir = filepath.Join(home, "AppData", "Local", "erigon-ethash")
		}
	default:
		if xdgDataDir := os.Getenv("XDG_DATA_HOME"); xdgDataDir != "" {
			Defaults.Ethash.DatasetDir = filepath.Join(xdgDataDir, "erigon-ethash")
		}
		Defaults.Ethash.DatasetDir = filepath.Join(home, ".local/share/erigon-ethash") //nolint:gocritic
	}
}

//go:generate gencodec -dir . -type Config -formats toml -out gen_config.go

type BlocksFreezing struct {
	KeepBlocks        bool // produce new snapshots of blocks but don't remove blocks from DB
	ProduceE2         bool // produce new block files
	ProduceE3         bool // produce new state files
	NoDownloader      bool // possible to use snapshots without calling Downloader
	P2PManifest       bool // discover snapshot manifest from P2P peers instead of centralized preverified.toml
	DisableDownloadE3 bool // disable download state snapshots
	DownloaderAddr    string
	ChainName         string
	E2RetireStep      uint64 // optional, 0 means we use hardcoded default of 1_000
	// ChainTomlURL, when non-empty, overrides the default R2/GitHub fetch of
	// the preverified chain.toml with a direct HTTP GET to this URL. Local
	// preverified.toml in the datadir still takes precedence.
	ChainTomlURL string
	// ManifestReady is closed when P2P manifest discovery completes.
	// Set by the backend when P2PManifest is enabled. Nil otherwise.
	ManifestReady <-chan struct{}

	// InitialStateReady is closed when the storage component's flow
	// orchestrator publishes flow.InitialStateReady (header chain +
	// state at snapshot tip is in place). Plumbed into staged-sync's
	// OtterSync gate so stages 2-6 run concurrently with the
	// historical-tail download. Set by backend.go from
	// storage.Provider.InitialStateReady when LifecycleDrivenByStorage
	// is enabled. Nil otherwise.
	InitialStateReady <-chan struct{}

	// PublishRetirementStart / PublishRetirementDone bridge block
	// retirement events onto the storage component's flow event bus.
	// The legacy shards.Events fan-out
	// (OnRetirementStart/OnRetirementDone) carries no range info;
	// these hooks do. Stage_snapshots.SpawnStageSnapshots invokes
	// them with the [fromBlock, toBlock] range each retire cycle was
	// driven against, so flow subscribers (and through them, the
	// storage component's downstream consumers) see the same range
	// the legacy fan-out elided.
	//
	// Set by backend.go to storage.Provider.Bus().Publish wrappers
	// when LifecycleDrivenByStorage is enabled; nil otherwise.
	PublishRetirementStart func(fromBlock, toBlock uint64)
	PublishRetirementDone  func(fromBlock, toBlock uint64)

	// LifecycleDrivenByStorage cuts over file-import orchestration
	// (BuildMissedIndices, BuildMissedAccessors) from the stage loop
	// to the storage component's lifecycle driver. Defaults false:
	// the existing stage-driven path is authoritative.
	//
	// When flipped to true, stage_snapshots.go's index-build calls
	// no-op and storage.Provider's lifecycle.Driver runs
	// runIndexing / runValidation autonomously.
	//
	// Survives the bedding-in period as a kill-switch (per
	// docs/plans/20260501-storage-lifecycle-spec.md). Removed only
	// after the storage-driven path has accumulated production hours
	// across multiple releases.
	LifecycleDrivenByStorage bool

	// BootstrapFromPreverified makes this node a root publisher, for
	// which preverified.toml is authoritative: for a name it covers its
	// hash is the truth and a discovered manifest cannot override it,
	// and anything it does not cover — on disk or in a manifest — is
	// handled locally. The node publishes preverified ∪ local-files, and
	// subsequent V2 nodes inherit that view.
	//
	// The role is permanent, recorded in the datadir at creation, and a
	// start that changes it is refused: dropping it would withdraw names
	// this node has been advertising. It is a claim about which hashes
	// win and what gets published, not about how the node starts — a
	// start is the same for every node.
	//
	// See docs/plans/20260502-app-integration-completion.md §5b for the
	// behaviour matrix. Active only when P2PManifest is true.
	BootstrapFromPreverified bool

	// DelegationPath is the operator-configured path to the proof bundle
	// this node publishes its V2 manifests under (--snapshot.delegation).
	// Empty means the node mints a bundle vouching for itself, which
	// reaches no trust root but its own.
	DelegationPath string

	// IdentityBackupDir is where the node keeps a second copy of its own
	// SCID log and the secret its authority chain derives from
	// (--snapshot.identity-backup). Empty → the identity is exactly as
	// disposable as the datadir.
	IdentityBackupDir string

	// IdentityLogDir is where the node looks for identity logs it was
	// given rather than fetched (--snapshot.identity-logs), one file per
	// identity named <scid>.json. A did:scid trust root needs its log
	// before the node can tell which keys speak for it.
	IdentityLogDir string

	// TrustRoots is the operator override for the consumer-side trust
	// gate (--snapshot.trust-roots): a comma-separated list of
	// did:scid:/enr:/did:key:/hex-pubkey roots. Empty → use the compiled-in
	// per-chain default (snapcfg.GetEmbeddedTrustRoots). "dev" → the shared
	// development identity, whose signing key is published.
	TrustRoots string

	// TrustPosture is --snapshot.trust: auto runs a shipped chain
	// with no root yet in transition, strict demands a root everywhere.
	TrustPosture snapcfg.TrustPosture

	// SignatureSuites overrides the chain's signature policy
	// (--snapshot.signature-suites): the suite new identities are minted in
	// first, then any further suites to accept. Empty uses the chain's
	// policy, which a fork inherits from its parent.
	SignatureSuites string

	// SwarmAuth closes the snapshot swarm (--snapshot.swarm-auth): peers
	// reach this node only over an authenticated QUIC socket, and only
	// with a grant from a configured trust root. Off by default, because
	// on a public chain a snapshot is public and more seeders is better;
	// on a private rollup or fork, knowing an info-hash would otherwise be
	// enough to read the chain's data.
	SwarmAuth bool

	// QuorumFloor overrides the canonical quorum floor Q_floor — the
	// minimum number of distinct trust-verified publishers that must
	// advertise an entry before it is promoted to canonical
	// (--snapshot.quorum). 0 → use the per-chain default
	// (snapcfg.QuorumConfigFor).
	QuorumFloor int

	// AdoptionPolicy governs how far a minority publisher carries
	// staged canonical adoption automatically (--snapshot.adoption-policy):
	// "auto", "stage" or "warn". Parsed by snapshotsync.ParseAdoptionPolicy;
	// empty defaults to "auto".
	AdoptionPolicy string

	// RevalidationPolicy governs how a publisher reacts when startup
	// re-validation finds a bad local snapshot file
	// (--snapshot.revalidation-policy): "redownload", "stop" or "warn".
	// Parsed by snapshotsync.ParseRevalidationPolicy; empty defaults to
	// "redownload".
	RevalidationPolicy string

	// AdoptionGrace is how long a minority verdict must persist before
	// the publisher triggers staged canonical adoption
	// (--snapshot.adoption-grace). A grace window so a transient swarm
	// disagreement settles instead of kicking off a fetch + cutover.
	// 0 → adopt on first minority detection.
	AdoptionGrace time.Duration

	// BlockAlignedBoundaries opts the publisher into the aligned
	// snapshot-boundary convention (--snap.block-aligned-boundaries):
	// chooseSegmentEnd returns literal block coordinates instead of
	// rounding down to the nearest 1k. Eliminates partial-block
	// straddles by construction; every retired file's To matches a
	// real block. Defaults false → legacy 1k-rounded convention used
	// by every existing preverified.toml. See
	// memory/block-slot-aligned-storage-model-2026-05-24.
	BlockAlignedBoundaries bool
}

func (s BlocksFreezing) String() string {
	var out []string
	if s.KeepBlocks {
		out = append(out, "--"+FlagSnapKeepBlocks+"=true")
	}
	if !s.ProduceE2 {
		out = append(out, "--"+FlagSnapStop+"=true")
	}
	return strings.Join(out, " ")
}

var (
	FlagSnapKeepBlocks = "snap.keepblocks"
	FlagSnapStop       = "snap.stop"
	FlagSnapStateStop  = "snap.state.stop"
)

func NewSnapCfg(keepBlocks, produceE2, produceE3 bool, chainName string) BlocksFreezing {
	return BlocksFreezing{KeepBlocks: keepBlocks, ProduceE2: produceE2, ProduceE3: produceE3, ChainName: chainName}
}

// Config contains configuration options for ETH protocol.
type Config struct {
	Sync

	// StateCacheBudget, when > 0, overrides the per-domain state-cache byte
	// budget the ExecModule allocates. Test harnesses that build one ExecModule
	// per fixture set this small to avoid the full production cache each time;
	// 0 means the production default.
	StateCacheBudget datasize.ByteSize

	// The genesis block, which is inserted if the database is empty.
	// If nil, the Ethereum main net block is used.
	Genesis *types.Genesis `toml:",omitempty"`

	// Protocol options
	NetworkID uint64 // Network ID to use for selecting peers to connect to

	// This can be set to list of enrtree:// URLs which will be queried for
	// for nodes to connect to.
	EthDiscoveryURLs []string

	Prune     prune.Mode
	BatchSize datasize.ByteSize // Batch size for execution stage

	BadBlockHash common.Hash // hash of the block marked as bad

	Snapshot     BlocksFreezing
	CaplinConfig clparams.CaplinConfig

	// TorrentTrackerPort is the UDP port this node serves a BitTorrent
	// tracker on, advertised in the "tr" ENR entry. Zero serves none.
	TorrentTrackerPort int

	Dirs datadir.Dirs

	// Address to connect to external snapshot downloader
	// empty if you want to use internal bittorrent snapshot downloader
	ExternalSnapshotDownloaderAddr string

	// Whitelist of required block number -> hash values to accept
	Whitelist map[uint64]common.Hash `toml:"-"`

	// Block builder options
	Builder buildercfg.BuilderConfig

	// Ethash options
	Ethash ethashcfg.Config

	Aura chain.AuRaConfig

	// Transaction pool options
	TxPool  txpoolcfg.Config
	Shutter shuttercfg.Config

	// Gas Price Oracle options
	GPO gaspricecfg.Config

	// RPCGasCap is the global gas cap for eth-call variants.
	RPCGasCap uint64 `toml:",omitempty"`

	// RPCTxFeeCap is the global transaction fee(price * gaslimit) cap for
	// send-transction variants. The unit is ether.
	RPCTxFeeCap float64 `toml:",omitempty"`

	StateStream bool

	// Ethstats service
	Ethstats string
	// Consensus layer
	InternalCL bool

	OverrideOsakaTime     *uint64 `toml:",omitempty"`
	OverrideAmsterdamTime *uint64 `toml:",omitempty"`

	// Whether to avoid overriding chain config already stored in the DB
	KeepStoredChainConfig bool

	// GenesisFromFile marks a genesis supplied through --override.genesis.
	// On restart, its block hash after fork overrides must match the stored genesis hash.
	// The chain config may differ, subject to the writer's compatibility checks.
	GenesisFromFile bool

	// fork choice update timeout
	FcuTimeout         time.Duration
	FcuBackgroundPrune bool

	MCPAddress string

	// ErigondbDomainStepsInFrozenFile overrides erigondb.toml stepsInFrozenFile for the
	// domain merge cap only (history/II are unaffected). nil = no override;
	// config3.UnboundedDomainMerge disables the cap; any other positive value is used
	// directly as the cap in steps.
	ErigondbDomainStepsInFrozenFile *uint64 `toml:",omitempty"`

	// CommitmentPlainValues overrides the references_in_commitment_branches value written into a
	// freshly created erigondb.toml (true => plain keys => references=false); nil = unset.
	CommitmentPlainValues *bool `toml:",omitempty"`

	// WarmupKzgCtxOnInit, when true, eagerly initialises the KZG trusted setup
	// in the background on startup so the first block doesn't pay the ~2s init
	// cost. Tests that don't need the trusted setup loaded leave this false
	// to avoid the extra work.
	WarmupKzgCtxOnInit bool
}

// CommitmentRefsFirstStart maps CommitmentPlainValues to a first-start
// references_in_commitment_branches override (nil = use the config default).
func (c *Config) CommitmentRefsFirstStart() *bool {
	if c.CommitmentPlainValues == nil {
		return nil
	}
	refs := !*c.CommitmentPlainValues
	return &refs
}

type Sync struct {
	// LoopThrottle sets a minimum time between staged loop iterations
	LoopThrottle     time.Duration
	ExecWorkerCount  int
	ReconWorkerCount int

	BodyCacheLimit        datasize.ByteSize
	BreakAfterStage       string
	LoopBlockLimit        uint
	ParallelStateFlushing bool

	ChaosMonkey              bool
	AlwaysGenerateChangesets bool
	MaxReorgDepth            uint64
	KeepExecutionProofs      bool
	PersistReceiptsCacheV2   bool
	SnapshotDownloadToBlock  uint64 // exclusive [0,toBlock)

	SlowBlockThreshold *time.Duration

	BlockDownload p2pcfg.BlockDownload

	// ExecutionPathReporter, when set, is told how each executed block runs.
	ExecutionPathReporter func(BlockExecutionPath) `toml:"-"`
}

// BlockExecutionPath is the executor a block runs on. Reason says why a block
// runs sequentially, and AccessList whether its access list seeds the parallel
// scheduler.
type BlockExecutionPath struct {
	Number     uint64
	Hash       common.Hash
	Path       string // "parallel" or "sequential"
	Reason     string
	AccessList bool
}
