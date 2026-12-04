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
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/execution/builder/buildercfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash/ethashcfg"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc/gasprice/gaspricecfg"
	"github.com/erigontech/erigon/txnprovider"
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
		ExecWorkerCount:            dbg.Exec3Workers, // only half of CPU, other half will spend for snapshots build/merge/prune
		BodyCacheLimit:             256 * 1024 * 1024,
		BodyDownloadTimeoutSeconds: 2,
		// LoopBlockLimit:             100_000,
		ParallelStateFlushing:    true,
		ChaosMonkey:              false,
		AlwaysGenerateChangesets: !dbg.BatchCommitments,
		MaxReorgDepth:            dbg.MaxReorgDepth,
		PersistReceiptsCacheV2:   true,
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
	RPCGasCap:   50000000,
	GPO:         FullNodeGPO,
	RPCTxFeeCap: 1, // 1 ether
	Snapshot: BlocksFreezing{
		KeepBlocks: false,
		ProduceE2:  true,
		ProduceE3:  true,
	},
	FcuTimeout:         1 * time.Second,
	FcuBackgroundPrune: true,
	ExperimentalBAL:    false,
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
	Downloader   *downloadercfg.Cfg
	CaplinConfig clparams.CaplinConfig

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

	ExperimentalBAL bool

	// Ethstats service
	Ethstats string
	// Consensus layer
	InternalCL bool

	// CLAssemblyTxnProvider, when non-nil, is threaded into the CL-driven block
	// assembly path (chainreader → builder.Parameters.CustomTxnProvider) so a
	// caller can override the transaction source used when the embedded Caplin CL
	// builds a slot's block. A based-rollup venue chain sets it to a standing
	// provider fed from the DAG's sealed rounds, making the slot block body the
	// rounds committed since the previous slot. nil → default mempool source.
	// Not serialized (runtime wiring only).
	CLAssemblyTxnProvider txnprovider.TxnProvider `toml:"-"`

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

	BodyCacheLimit             datasize.ByteSize
	BodyDownloadTimeoutSeconds int // TODO: change to duration
	BreakAfterStage            string
	LoopBlockLimit             uint
	ParallelStateFlushing      bool

	ChaosMonkey              bool
	AlwaysGenerateChangesets bool
	MaxReorgDepth            uint64
	KeepExecutionProofs      bool
	PersistReceiptsCacheV2   bool
	SnapshotDownloadToBlock  uint64 // exclusive [0,toBlock)

	SlowBlockThreshold *time.Duration

	// TxnIDsFollowParent derives each block's txn ids from its parent's, for chains whose order a consensus fixes before execution.
	TxnIDsFollowParent bool

	// PreExecSealWait bounds how long a newPayload waits for this node's own build of the same height; 0 is a third of a slot.
	PreExecSealWait time.Duration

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
