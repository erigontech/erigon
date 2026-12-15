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

package eth_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/cmd/utils/app"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapcfg"
	chainidentity "github.com/erigontech/erigon/execution/chain/identity"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/engineapi/engineapitester"
	"github.com/erigontech/erigon/execution/stagedsync/rawdbreset"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node"
	erigoncli "github.com/erigontech/erigon/node/cli"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/eth"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
)

func isolatedStart(t *testing.T, name string, run func(*testing.T)) string {
	t.Helper()
	return isolatedStartIn(t, name, "", run)
}

func isolatedStartIn(t *testing.T, name, dataDir string, run func(*testing.T)) string {
	owner := t
	t.Helper()
	t.Run(name, func(t *testing.T) {
		const key = "ERIGON_START_IDENTITY_CASE"
		if os.Getenv(key) == t.Name() {
			transport := http.DefaultTransport
			http.DefaultTransport = startTransport(func(req *http.Request) (*http.Response, error) {
				if !net.ParseIP(req.URL.Hostname()).IsLoopback() && req.URL.Hostname() != "localhost" {
					return nil, fmt.Errorf("unexpected non-loopback request %s", req.URL)
				}
				return transport.RoundTrip(req)
			})
			run(t)
			return
		}
		parts := strings.Split(t.Name(), "/")
		for i, part := range parts {
			parts[i] = "^" + regexp.QuoteMeta(part) + "$"
		}
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.timeout=90s", "-test.run="+strings.Join(parts, "/"))
		tmp := t.TempDir()
		if dataDir == "" {
			dataDir = owner.TempDir()
		}
		cmd.Env = append(os.Environ(), key+"="+t.Name(), "ERIGON_START_IDENTITY_DIR="+dataDir, "TMPDIR="+tmp, "TMP="+tmp, "TEMP="+tmp,
			"SNAPS_GIT_BRANCH=identity-test", "ERIGON_REMOTE_PREVERIFIED=")
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	})
	return dataDir
}

func identityDB(t *testing.T, dirs datadir.Dirs) kv.RwDB {
	t.Helper()
	db, err := node.OpenDatabase(t.Context(), &nodecfg.Config{Dirs: dirs, MdbxDBSizeLimit: datasize.GB}, dbcfg.ChainDB, "", false, log.New())
	require.NoError(t, err)
	return db
}

func seedIdentity(t *testing.T, dirs datadir.Dirs, genesis *types.Genesis, cutoff uint64) common.Hash {
	t.Helper()
	db := identityDB(t, dirs)
	defer db.Close()
	_, block, err := genesiswrite.CommitGenesisBlock(db, genesis, genesis.Config.ChainName, dirs, log.New())
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.RaiseCaplinBlobsArchiveFromSlot(tx, cutoff)
	}))
	return block.Hash()
}

func storedCutoff(t *testing.T, dirs datadir.Dirs) uint64 {
	t.Helper()
	db := identityDB(t, dirs)
	defer db.Close()
	var slot uint64
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) (err error) {
		slot, err = rawdb.ReadCaplinBlobsArchiveFromSlot(tx)
		return err
	}))
	return slot
}

func checkGenesis(t *testing.T, db kv.RoDB, hash common.Hash, genesis *types.Genesis) {
	t.Helper()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		actual, err := rawdb.ReadCanonicalHash(tx, 0)
		require.NoError(t, err)
		require.Equal(t, hash, actual)
		cfg, err := rawdb.ReadChainConfig(tx, actual)
		require.NoError(t, err)
		require.NotNil(t, cfg)
		require.Equal(t, genesis.Config.ChainName, cfg.ChainName)
		require.Equal(t, genesis.Config.ChainID, cfg.ChainID)
		return nil
	}))
}

func parseStartFlags(t *testing.T, cfg *ethconfig.Config, effective string, explicit bool, args ...string) *downloadercfg.Cfg {
	t.Helper()
	argv := []string{"--nodiscover"}
	if explicit {
		argv = append(argv, "--chain="+effective)
	} else if effective != utils.ChainFlag.Value {
		spec, err := chainspec.ChainSpecByName(effective)
		require.NoError(t, err)
		id := spec.NetworkID
		if id == 0 {
			id = spec.Config.ChainID.Uint64()
		}
		argv = append(argv, fmt.Sprintf("--networkid=%d", id))
	}
	dl := parseStartArgs(t, cfg, append(argv, args...)...)
	require.Equal(t, effective, cfg.Snapshot.ChainName)
	return dl
}

func parseStartArgs(t *testing.T, cfg *ethconfig.Config, args ...string) *downloadercfg.Cfg {
	t.Helper()
	chainFlag := utils.ChainFlag
	flags := []cli.Flag{
		&chainFlag, &utils.DownloaderAddrFlag, &utils.NetworkIdFlag, &utils.SnapChainTomlURLFlag,
		&utils.CaplinArchiveBlocksFlag, &utils.CaplinArchiveStatesFlag, &utils.CaplinArchiveBlobsFlag, &utils.CaplinArchiveBlobsFromSlotFlag, &utils.CaplinEnableSnapshotGeneration,
		&utils.DevSlotTimeFlag, &utils.DevValidatorSeedFlag, &utils.DevValidatorCountFlag, &utils.OverrideGenesisFlag, &utils.NoDiscoverFlag, &utils.KeepStoredChainConfigFlag,
	}
	argv := append([]string{"erigon"}, args...)
	var dl *downloadercfg.Cfg
	command := cli.Command{Flags: flags, Action: func(ctx context.Context, cmd *cli.Command) error {
		dl = utils.SetEthConfig(ctx, cmd, &nodecfg.Config{Dirs: cfg.Dirs}, cfg, log.New())
		return nil
	}}
	require.NoError(t, command.Run(t.Context(), argv))
	return dl
}

func startStored(t *testing.T, dirs datadir.Dirs, g *types.Genesis, effective string, explicit bool, cutoff uint64) (engineapitester.EngineApiTester, error) {
	t.Helper()
	return engineapitester.InitialiseEngineApiTester(t.Context(), engineapitester.EngineApiTesterInitArgs{
		DataDir: dirs.DataDir, Logger: log.New(), Genesis: g, NoGenesisCommit: true, NoEmptyBlock1: true, DisableTxPool: true,
		EthConfigTweaker: func(c *ethconfig.Config) {
			snapshot, caplin, pool := c.Snapshot, c.CaplinConfig, c.TxPool
			parseStartFlags(t, c, effective, explicit, "--downloader.api.addr=127.0.0.1:1")
			c.Snapshot.NoDownloader = snapshot.NoDownloader
			c.Snapshot.DownloaderAddr = ""
			c.CaplinConfig, c.TxPool = caplin, pool
			c.InternalCL = false
			c.KeepStoredChainConfig = true
			c.CaplinConfig.BlobsArchiveFromSlot = cutoff
		},
	})
}

func knownStart(t *testing.T, spec chainspec.Spec, effective string, explicit bool, before, after uint64) {
	t.Helper()
	dirs := datadir.New(os.Getenv("ERIGON_START_IDENTITY_DIR"))
	g := spec.Genesis()
	require.Equal(t, spec.GenesisHash, seedIdentity(t, dirs, g, before))
	require.Equal(t, before, storedCutoff(t, dirs))
	tester, err := startStored(t, dirs, g, effective, explicit, after)
	if err == nil {
		require.NoError(t, tester.Close())
	}
	allowed := effective == spec.Name
	if allowed {
		require.NoError(t, err)
		require.Equal(t, after, storedCutoff(t, dirs))
	} else {
		require.Errorf(t, err, "expected stored %s to reject effective %s, got %v", spec.Name, effective, err)
		var mismatch *genesiswrite.GenesisMismatchError
		require.NotErrorAs(t, err, &mismatch)
		message := strings.ToLower(strings.ReplaceAll(err.Error(), dirs.DataDir, "datadir"))
		require.Contains(t, message, "eth.new:")
		require.Contains(t, message, spec.Name)
		require.Contains(t, message, effective)
		require.Equal(t, before, storedCutoff(t, dirs), "cutoff after chain refusal")
	}
	db := identityDB(t, dirs)
	defer db.Close()
	checkGenesis(t, db, spec.GenesisHash, g)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		for _, key := range [][]byte{kvcfg.PersistReceipts, kv.CommitmentLayoutFlagKey, kv.PruneHistory, kv.PruneBlocks, kv.PruneCommitmentHistory, kv.PruneReceipts} {
			written, err := tx.Has(kv.DatabaseInfo, key)
			require.NoError(t, err)
			assert.Equal(t, allowed, written, "stored setting %q after start", key)
		}
		return nil
	}))
}

func TestDefaultChainMismatchRollsBackBlobCutoff(t *testing.T) {
	for i, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Chiado} {
		for _, effective := range []string{s.Name, "mainnet"} {
			before, after := uint64(31+i), uint64(113+i)
			path := isolatedStart(t, s.Name+"_"+effective, func(t *testing.T) {
				knownStart(t, s, effective, false, before, after)
			})
			if path != "" && effective != s.Name {
				if got := storedCutoff(t, datadir.Open(path)); got != before {
					t.Errorf("%s cutoff after refusal = %d, want %d", s.Name, got, before)
				}
			}
		}
	}
}

func TestKnownChainsWithSharedGenesisMustMatchByName(t *testing.T) {
	require.Equal(t, chainspec.Mainnet.GenesisHash, chainspec.Bloatnet.GenesisHash)
	for _, p := range [][2]chainspec.Spec{{chainspec.Bloatnet, chainspec.Mainnet}, {chainspec.Mainnet, chainspec.Bloatnet}} {
		for _, effective := range []string{p[0].Name, p[1].Name} {
			isolatedStart(t, p[0].Name+"_"+effective, func(t *testing.T) { knownStart(t, p[0], effective, false, 0, 0) })
		}
	}
}

func TestExplicitChainMustMatchKnownDatadir(t *testing.T) {
	for i, p := range [][2]chainspec.Spec{
		{chainspec.Sepolia, chainspec.Mainnet},
		{chainspec.Hoodi, chainspec.Sepolia},
		{chainspec.Mainnet, chainspec.Bloatnet},
		{chainspec.Bloatnet, chainspec.Mainnet},
	} {
		for _, effective := range []string{p[0].Name, p[1].Name} {
			isolatedStart(t, p[0].Name+"_"+effective, func(t *testing.T) {
				knownStart(t, p[0], effective, true, uint64(31+i), uint64(113+i))
			})
		}
	}
}

func privateGenesis(name string, nonce uint64) *types.Genesis {
	g := chainspec.DeveloperGenesisBlock()
	g.Config.ChainID = uint256.NewInt(1)
	g.Config.ChainName = name
	g.Nonce = nonce
	return g
}

func TestExplicitPublicChainRejectsCustomGenesis(t *testing.T) {
	for i, s := range []chainspec.Spec{chainspec.Mainnet, chainspec.Sepolia} {
		isolatedStart(t, s.Name+"_known", func(t *testing.T) { knownStart(t, s, s.Name, true, 0, 0) })
		isolatedStart(t, s.Name+"_custom", func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			g := privateGenesis(s.Name, uint64(73+i))
			hash := seedIdentity(t, dirs, g, 0)
			require.Empty(t, chainspec.ChainSpecsByGenesisHash(hash))
			tester, err := startStored(t, dirs, g, s.Name, true, 0)
			if err == nil {
				require.NoError(t, tester.Close())
			}
			require.Errorf(t, err, "explicit %s accepted custom genesis %s", s.Name, hash)
			var mismatch *genesiswrite.GenesisMismatchError
			require.NotErrorAs(t, err, &mismatch)
			message := strings.ReplaceAll(err.Error(), dirs.DataDir, "datadir")
			require.Contains(t, message, "eth.New:")
			require.Regexp(t, "(?i)custom|genesis|unrecognized|unrecognised", message)
		})
	}
}

func TestExplicitDevRestartsStoredDevGenesis(t *testing.T) {
	for _, nonce := range []uint64{0, 47} {
		isolatedStart(t, fmt.Sprint(nonce), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			g := chainspec.DeveloperGenesisBlock()
			g.Nonce = nonce
			hash := seedIdentity(t, dirs, g, 0)
			require.Empty(t, g.Config.ChainName)
			first, err := startStored(t, dirs, g, "dev", true, 0)
			require.NoError(t, err)
			checkGenesis(t, first.ChainDB, hash, g)
			require.NoError(t, first.Close())
			tester, err := startStored(t, dirs, g, "dev", true, 0)
			require.NoError(t, err)
			defer func() { require.NoError(t, tester.Close()) }()
			checkGenesis(t, tester.ChainDB, hash, g)
		})
	}
}

func startFromDisk(t *testing.T, cfg *ethconfig.Config, dl *downloadercfg.Cfg) (kv.RoDB, error) {
	t.Helper()
	backend, err := startBackend(t, cfg, dl)
	if err != nil {
		return nil, err
	}
	return backend.ChainDB(), nil
}

func startBackend(t *testing.T, cfg *ethconfig.Config, dl *downloadercfg.Cfg) (*eth.Ethereum, error) {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	nc := &nodecfg.Config{
		Dirs: cfg.Dirs, MdbxDBSizeLimit: datasize.GB,
		P2P: p2p.Config{PrivateKey: key, ListenAddr: "127.0.0.1:0", NoDiscovery: true, NoDial: true, MaxPeers: 1, MaxPendingPeers: 1, ProtocolVersion: []uint{direct.ETH68}},
	}
	nc.Http.JWTSecretPath = filepath.Join(cfg.Dirs.DataDir, "jwt.hex")
	nc.Http.AuthRpcHTTPListenAddress = "127.0.0.1"
	stack, err := node.New(t.Context(), nc, log.New())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stack.Close()) })
	backend, err := eth.New(t.Context(), stack, cfg, dl, log.New(), nil)
	if err != nil {
		return nil, err
	}
	if err := backend.Init(stack, cfg); err != nil {
		require.NoError(t, backend.Stop())
		return nil, err
	}
	if err := stack.Start(); err != nil {
		return nil, err
	}
	return backend, nil
}

type diskStarter struct {
	name  string
	start func(*testing.T, *ethconfig.Config, *downloadercfg.Cfg) (kv.RoDB, error)
}

func startWithHarnessOptions(t *testing.T, cfg *ethconfig.Config, dl *downloadercfg.Cfg) (kv.RoDB, error) {
	t.Helper()
	var live *ethconfig.Config
	args := engineapitester.EngineApiTesterInitArgs{
		DataDir: cfg.Dirs.DataDir, Logger: log.New(), Genesis: chainspec.DeveloperGenesisBlock(),
		NoEmptyBlock1: true, DisableTxPool: true,
		EthConfigTweaker: func(c *ethconfig.Config) {
			pool := c.TxPool
			*c = *cfg
			c.TxPool = pool
			live = c
		},
	}
	args.NoGenesisCommit = true
	args.DownloaderCfg = dl
	tester, err := engineapitester.InitialiseEngineApiTester(t.Context(), args)
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { require.NoError(t, tester.Close()) })
	cfg.CaplinConfig.NetworkId = live.CaplinConfig.NetworkId
	cfg.InternalCL = live.InternalCL
	return tester.ChainDB, nil
}

func diskConfig(dirs datadir.Dirs) *ethconfig.Config {
	cfg := ethconfig.Defaults
	cfg.Sync.ParallelStateFlushing = false
	cfg.Dirs = dirs
	cfg.TxPool.Disable = true
	cfg.KeepStoredChainConfig = true
	cfg.Snapshot.NoDownloader = true
	cfg.InternalCL = false
	cfg.Snapshot.ChainName = "mainnet"
	cfg.StateCacheBudget = datasize.MB
	return &cfg
}

func genesisFileFlag(t *testing.T, dirs datadir.Dirs, g *types.Genesis) string {
	t.Helper()
	file := filepath.Join(dirs.DataDir, "genesis.json")
	data, err := json.Marshal(g)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, data, 0o600))
	return "--override.genesis=" + file
}

func namedGenesis(spec chainspec.Spec, name string) *types.Genesis {
	g := *spec.Genesis()
	g.Config = g.Config.Copy()
	g.Config.ChainName = name
	return &g
}

func omitGenesisName(t *testing.T, file string) {
	t.Helper()
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	var genesis, config map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &genesis))
	require.NoError(t, json.Unmarshal(genesis["config"], &config))
	delete(config, "chainName")
	genesis["config"], err = json.Marshal(config)
	require.NoError(t, err)
	data, err = json.Marshal(genesis)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, data, 0o600))
}

func TestGenesisFileRestartUsesHashBeforeEffectiveChainName(t *testing.T) {
	for i, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Chiado} {
		for _, changeHash := range []bool{false, true} {
			isolatedStart(t, fmt.Sprintf("%s_%t", s.Name, changeHash), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				stored := s.Genesis()
				hash := seedIdentity(t, dirs, stored, 0)
				supplied := *stored
				supplied.Config = stored.Config.Copy()
				supplied.Config.ChainName = "renamed-" + s.Name
				if changeHash {
					supplied.GasLimit = stored.GasLimit + uint64(i+1)
				}
				block, ts, err := genesiswrite.GenesisToBlock(&supplied)
				require.NoError(t, err)
				newHash := block.Hash()
				ts.Close()
				require.Equal(t, changeHash, newHash != hash, "stored %s, supplied %s", hash, newHash)
				cfg := diskConfig(dirs)
				parseStartFlags(t, cfg, "mainnet", false, genesisFileFlag(t, dirs, &supplied), "--downloader.api.addr=127.0.0.1:1")
				cfg.InternalCL = false
				cfg.TxPool.Disable = true
				cfg.Snapshot.NoDownloader = true
				cfg.Snapshot.DownloaderAddr = ""
				cfg.KeepStoredChainConfig = true
				db, err := startFromDisk(t, cfg, nil)
				if !changeHash {
					require.NoError(t, err)
					checkGenesis(t, db, hash, stored)
					return
				}
				var mismatch *genesiswrite.GenesisMismatchError
				require.ErrorAs(t, err, &mismatch)
				require.Equal(t, hash, mismatch.Stored)
				require.Equal(t, newHash, mismatch.New)
			})
		}
	}
}

func TestUnreadableChainConfigRequiresRemovalAndExplicitChain(t *testing.T) {
	for _, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Chiado} {
		for _, invalid := range []bool{false, true} {
			isolatedStart(t, fmt.Sprintf("%s_%t", s.Name, invalid), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				g := s.Genesis()
				hash := seedIdentity(t, dirs, g, 0)
				if invalid {
					db := identityDB(t, dirs)
					err := db.Update(t.Context(), func(tx kv.RwTx) error {
						return tx.Put(kv.ConfigTable, hash[:], []byte("{"))
					})
					db.Close()
					require.NoError(t, err)
				}
				cfg := diskConfig(dirs)
				cfg.Snapshot.ChainName = s.Name
				db, err := startFromDisk(t, cfg, nil)
				if !invalid {
					require.NoError(t, err)
					checkGenesis(t, db, hash, g)
					return
				}
				require.Error(t, err)
				msg := strings.ToLower(err.Error())
				require.Regexp(t, "remove|delete", msg)
				require.Contains(t, msg, "chaindata")
				require.Contains(t, msg, "--chain")
				require.Regexp(t, "again|retry|restart|re-run|rerun|run", msg)
			})
		}
	}
}

func TestEmptyDatadirWritesDefaultGenesis(t *testing.T) {
	for _, emptyDB := range []bool{false, true} {
		for _, runner := range diskStarters {
			isolatedStart(t, fmt.Sprint(emptyDB)+"_"+runner.name, func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				if emptyDB {
					db := identityDB(t, dirs)
					require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
						h, err := rawdb.ReadCanonicalHash(tx, 0)
						require.NoError(t, err)
						require.Zero(t, h)
						return nil
					}))
					db.Close()
				} else {
					require.NoFileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
				}
				cfg := diskConfig(dirs)
				parseStartFlags(t, cfg, "mainnet", false, "--downloader.api.addr=127.0.0.1:1")
				cfg.InternalCL = false
				cfg.TxPool.Disable = true
				cfg.Snapshot.NoDownloader = true
				cfg.Snapshot.DownloaderAddr = ""
				cfg.KeepStoredChainConfig = true
				db, err := runner.start(t, cfg, nil)
				require.NoError(t, err)
				checkGenesis(t, db, chainspec.Mainnet.GenesisHash, chainspec.Mainnet.Genesis())
			})
		}
	}
}

type startTransport func(*http.Request) (*http.Response, error)

func (f startTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func loopbackBootnodes(t *testing.T) []string {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	return []string{enode.NewV4(&key.PublicKey, net.IPv4(127, 0, 0, 1), 1, 1).URLv4()}
}

type startSources struct {
	url                                   string
	manifests, webseedLists, webseedFiles atomic.Int32
	webseedNames                          chan string
	checkpoints                           chan string
	slotSeconds                           atomic.Uint64
}

const startManifest = "'salt-blocks.txt' = 'dadadadadadadadadadadadadadadadadadadada'\n"

func recordStartSources(t *testing.T) *startSources {
	t.Helper()
	s := &startSources{webseedNames: make(chan string, 8), checkpoints: make(chan string, 2)}
	stop := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "GET required", http.StatusMethodNotAllowed)
			return
		}
		switch {
		case r.URL.Path == "/manifest.toml":
			s.manifests.Add(1)
			_, _ = fmt.Fprint(w, startManifest)
		case strings.HasPrefix(r.URL.Path, "/webseed/"):
			s.webseedLists.Add(1)
			s.webseedNames <- filepath.Base(r.URL.Path)
			_, _ = fmt.Fprintf(w, "'local' = 'v1:http://%s/files'\n", r.Host)
		case strings.HasPrefix(r.URL.Path, "/checkpoint/"):
			s.checkpoints <- strings.Split(r.URL.Path, "/")[2]
			select {
			case <-r.Context().Done():
			case <-stop:
			}
		case strings.HasPrefix(r.URL.Path, "/files/"):
			s.webseedFiles.Add(1)
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(func() { close(stop); server.Close() })
	u, err := url.Parse(server.URL)
	require.NoError(t, err)
	s.url = server.URL
	transport := server.Client().Transport
	http.DefaultClient = &http.Client{Transport: startTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host == u.Host {
			if strings.HasPrefix(req.URL.Path, "/checkpoint/") {
				s.slotSeconds.Store(clparams.GetBeaconConfig().SecondsPerSlot)
			}
			return transport.RoundTrip(req)
		}
		if req.URL.Host == "raw.githubusercontent.com" && strings.Contains(req.URL.Path, "/webseed/") {
			redirected := req.Clone(req.Context())
			redirected.URL.Scheme, redirected.URL.Host, redirected.Host = u.Scheme, u.Host, u.Host
			redirected.URL.Path = "/webseed/" + filepath.Base(req.URL.Path)
			return transport.RoundTrip(redirected)
		}
		return nil, fmt.Errorf("unexpected outbound request %s", req.URL)
	})}
	clparams.ConfigurableCheckpointsURLs = nil
	for id := range clparams.CheckpointSyncEndpoints {
		clparams.CheckpointSyncEndpoints[id] = []string{fmt.Sprintf("%s/checkpoint/%d", server.URL, id)}
	}
	return s
}

var (
	nodeStarter  = diskStarter{"node", startFromDisk}
	diskStarters = []diskStarter{nodeStarter, {"harness", startWithHarnessOptions}}
)

func localStartNetworking(t *testing.T, cfg *ethconfig.Config, dl *downloadercfg.Cfg) {
	t.Helper()
	cfg.TxPool.Disable = true
	cfg.CaplinConfig.StaticPeers = []string{}
	cfg.CaplinConfig.BootstrapNodes = loopbackBootnodes(t)
	dl.ClientConfig.NoDHT = true
	dl.ClientConfig.DisableTrackers = true
	dl.ClientConfig.NoDefaultPortForwarding = true
	dl.ClientConfig.DialForPeerConns = false
	dl.ClientConfig.AcceptPeerConnections = false
	dl.ClientConfig.DisableIPv6 = true
	dl.ClientConfig.ListenHost = func(string) string { return "127.0.0.1" }
	dl.ClientConfig.ListenPort = 0
}

func (s *startSources) expectNoRequests(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		assert.Zero(t, s.manifests.Load(), "private manifest GETs")
		assert.Zero(t, s.webseedLists.Load(), "private webseed list GETs")
		assert.Zero(t, s.webseedFiles.Load(), "private webseed file GETs")
		select {
		case network := <-s.checkpoints:
			t.Errorf("private chain contacted checkpoint network %s", network)
		default:
		}
	})
}

func startWithSources(t *testing.T, runner diskStarter, g *types.Genesis, stored bool, effective, networkFlag string, custom bool) {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	sources := recordStartSources(t)
	require.NoError(t, os.MkdirAll(dirs.Log, 0o700))
	var h common.Hash
	var args []string
	if stored {
		h = seedIdentity(t, dirs, g, 0)
	} else {
		require.NoFileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
		b, ts, err := genesiswrite.GenesisToBlock(g)
		require.NoError(t, err)
		h = b.Hash()
		ts.Close()
		args = append(args, genesisFileFlag(t, dirs, g))
	}
	if networkFlag != "" {
		args = append(args, "--networkid="+networkFlag)
	}
	args = append(args, "--"+utils.SnapChainTomlURLFlag.Name+"="+sources.url+"/manifest.toml")
	cfg := diskConfig(dirs)
	dl := parseStartFlags(t, cfg, effective, false, args...)
	require.NotNil(t, dl)
	require.False(t, cfg.Snapshot.NoDownloader)
	if runner.name == "harness" && stored && networkFlag == "" {
		cfg.NetworkID = 0
	}
	require.Equal(t, !stored, cfg.GenesisFromFile)
	cfg.KeepStoredChainConfig = true
	cfg.InternalCL = true
	cfg.CaplinConfig.NetworkId = clparams.CustomNetwork
	localStartNetworking(t, cfg, dl)
	if custom {
		sources.expectNoRequests(t)
	}
	db, err := runner.start(t, cfg, dl)
	require.NoError(t, err)
	checkGenesis(t, db, h, g)
	_, pattern := http.DefaultServeMux.Handler(httptest.NewRequestWithContext(t.Context(), http.MethodGet, downloader.TorrentClientStatusPath, nil))
	if custom {
		require.Empty(t, chainspec.ChainSpecsByGenesisHash(h))
		assert.Empty(t, pattern, "local downloader registered its status handler")
		assert.NoFileExists(t, filepath.Join(dirs.Downloader, "mdbx.dat"))
		assert.False(t, cfg.InternalCL && clparams.EmbeddedSupported(uint64(cfg.CaplinConfig.NetworkId)), "selected public Caplin network %d", cfg.CaplinConfig.NetworkId)
		return
	}
	require.EqualValues(t, 1, sources.manifests.Load(), "known manifest GETs")
	require.Positive(t, sources.webseedLists.Load(), "known webseed list GETs")
	require.Equal(t, downloader.TorrentClientStatusPath, pattern)
	require.FileExists(t, filepath.Join(dirs.Downloader, "mdbx.dat"))
}

type identitySequence struct {
	seed, file *types.Genesis
	keep       bool
	chain      string
	networkID  uint64
	hash       common.Hash
	stored     string
	public     string
}

func (seq identitySequence) run(t *testing.T, name string) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		path := isolatedStart(t, "first", func(t *testing.T) {
			dirs := datadir.New(os.Getenv("ERIGON_START_IDENTITY_DIR"))
			if seq.seed != nil {
				require.Equal(t, seq.hash, seedIdentity(t, dirs, seq.seed, 0))
			} else {
				require.NoFileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
			}
			if seq.file != nil {
				flag := genesisFileFlag(t, dirs, seq.file)
				if seq.file.Config.ChainName == "" {
					omitGenesisName(t, strings.TrimPrefix(flag, "--override.genesis="))
				}
			}
			seq.start(t, dirs)
		})
		isolatedStartIn(t, "second", path, func(t *testing.T) {
			dirs := datadir.Open(os.Getenv("ERIGON_START_IDENTITY_DIR"))
			require.FileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
			seq.start(t, dirs)
		})
		isolatedStartIn(t, "reset", path, func(t *testing.T) {
			dirs := datadir.Open(os.Getenv("ERIGON_START_IDENTITY_DIR"))
			require.FileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
			seq.reset(t, dirs)
		})
	})
}

func (seq identitySequence) start(t *testing.T, dirs datadir.Dirs) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dirs.Log, 0o700))
	sources := recordStartSources(t)
	var args []string
	if seq.file != nil {
		args = append(args, "--override.genesis="+filepath.Join(dirs.DataDir, "genesis.json"))
	}
	if seq.keep {
		args = append(args, "--keep.stored.chain.config")
	}
	if seq.chain != "" {
		args = append(args, "--chain="+seq.chain)
	}
	if seq.networkID != 0 {
		args = append(args, fmt.Sprintf("--networkid=%d", seq.networkID))
	}
	cfg := diskConfig(dirs)
	dl := parseStartArgs(t, cfg, args...)
	require.NotNil(t, dl)
	require.Equal(t, seq.keep, cfg.KeepStoredChainConfig)
	require.Equal(t, seq.file != nil, cfg.GenesisFromFile)
	require.False(t, cfg.Snapshot.NoDownloader)
	cfg.Snapshot.ChainTomlURL = sources.url + "/manifest.toml"
	localStartNetworking(t, cfg, dl)
	manifest, readErr := os.ReadFile(dirs.PreverifiedPath())
	if !errors.Is(readErr, os.ErrNotExist) {
		require.NoError(t, readErr)
	}
	if seq.public == "" {
		sources.expectNoRequests(t)
	}
	backend, startErr := startBackend(t, cfg, dl)
	require.NoErrorf(t, startErr, "start with %v", args)
	require.Equal(t, seq.hash, backend.GenesisBlock().Hash(), "running block 0")
	require.NoError(t, backend.ChainDB().View(t.Context(), func(tx kv.Tx) error {
		hash, name, err := rawdb.ReadGenesisIdentity(tx)
		require.NoError(t, err)
		require.Equal(t, seq.hash, hash, "stored block 0")
		if name != seq.stored {
			t.Errorf("stored block 0 name = %q, want %q", name, seq.stored)
		}
		stored, err := rawdb.ReadChainConfig(tx, hash)
		require.NoError(t, err)
		require.NotNil(t, stored)
		if seq.seed != nil && seq.file != nil {
			want := seq.file.Config
			if seq.keep {
				want = seq.seed.Config
			}
			assert.Equal(t, want.OsakaTime, stored.OsakaTime, "Osaka time with keep=%t", seq.keep)
			assert.Equal(t, want.AmsterdamTime, stored.AmsterdamTime, "Amsterdam time with keep=%t", seq.keep)
		}
		return nil
	}))
	if seq.networkID != 0 {
		got, err := backend.NetVersion()
		require.NoError(t, err)
		assert.Equal(t, seq.networkID, got, "EL network ID")
	}
	reader, _ := backend.BlockIO()
	if got := reader.FreezingCfg().ChainName; got != seq.public {
		t.Errorf("block reader chain = %q, want %q", got, seq.public)
	}
	_, pattern := http.DefaultServeMux.Handler(httptest.NewRequestWithContext(t.Context(), http.MethodGet, downloader.TorrentClientStatusPath, nil))
	if seq.public == "" {
		assert.False(t, cfg.InternalCL, "embedded Caplin on a private chain")
		assert.Empty(t, pattern, "private downloader handler")
		assert.NoFileExists(t, filepath.Join(dirs.Downloader, "mdbx.dat"))
		return
	}
	assert.Equal(t, downloader.TorrentClientStatusPath, pattern, "public downloader handler")
	assert.FileExists(t, filepath.Join(dirs.Downloader, "mdbx.dat"))
	if manifest == nil {
		assert.EqualValues(t, 1, sources.manifests.Load(), "manifest GETs for %s", seq.public)
		manifest = []byte(startManifest)
	}
	assert.Equal(t, manifest, snapcfg.GetToml(seq.public), "manifest for %s", seq.public)
	assert.Positive(t, sources.webseedLists.Load(), "webseed list GETs for %s", seq.public)
	for len(sources.webseedNames) > 0 {
		assert.Equal(t, seq.public+".toml", <-sources.webseedNames, "webseed list")
	}
	_, _, network, err := clparams.GetConfigsByNetworkName(seq.public)
	require.NoError(t, err)
	require.Equal(t, network, cfg.CaplinConfig.NetworkId, "Caplin network")
	require.True(t, cfg.InternalCL, "embedded Caplin for %s", seq.public)
	select {
	case got := <-sources.checkpoints:
		assert.Equal(t, fmt.Sprint(network), got, "checkpoint network")
	case <-time.After(20 * time.Second):
		t.Fatalf("no checkpoint request for %s", seq.public)
	}
}

func (seq identitySequence) reset(t *testing.T, dirs datadir.Dirs) {
	t.Helper()
	const manifest = "'salt-state.txt' = 'abababababababababababababababababababab'\n"
	if err := dir.RemoveFile(dirs.PreverifiedPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	require.NoError(t, os.WriteFile(dirs.PreverifiedPath(), []byte(manifest), 0o600))
	cmd := app.MakeApp("erigon", nil, erigoncli.DefaultFlags)
	cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
	err := cmd.Run(t.Context(), []string{"erigon", "--log.dir.disable", "snapshots", "reset", "--datadir", dirs.DataDir, "--preverified", "local"})
	if seq.public == "" {
		require.Errorf(t, err, "reset accepted custom chain %q", seq.stored)
		require.Regexp(t, "(?i)custom|genesis|unrecogni[sz]ed chain", err.Error())
		require.Empty(t, os.Getenv(snapcfg.RemotePreverifiedEnvKey))
		require.FileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
		return
	}
	require.NoError(t, err)
	require.Equal(t, manifest, string(snapcfg.GetToml(seq.public)), "reset manifest for %s", seq.public)
	require.NoDirExists(t, dirs.Chaindata)
}

func TestNamedGenesisFileStartsAndRestartsOnItsPublicNetwork(t *testing.T) {
	for _, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Chiado, chainspec.Bloatnet, chainspec.Mainnet} {
		identitySequence{
			file: namedGenesis(s, s.Name), hash: s.GenesisHash, stored: s.Name, public: s.Name,
		}.run(t, s.Name)
	}
}

func TestUnnamedGenesisFileStaysPrivateOnPublicHash(t *testing.T) {
	for _, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Bloatnet} {
		identitySequence{file: namedGenesis(s, ""), hash: s.GenesisHash}.run(t, s.Name)
	}
}

func TestGenesisFileWithUnmatchedNameStaysPrivate(t *testing.T) {
	for _, tc := range []struct {
		spec chainspec.Spec
		name string
	}{
		{chainspec.Bloatnet, "sepolia"},
		{chainspec.Sepolia, "mainnet"},
		{chainspec.Mainnet, "private-shadow"},
		{chainspec.Sepolia, "local-test"},
	} {
		identitySequence{
			file: namedGenesis(tc.spec, tc.name), hash: tc.spec.GenesisHash, stored: tc.name,
		}.run(t, tc.spec.Name+"_"+tc.name)
	}
}

func TestUnknownNetworkIDAloneKeepsMainnetAndTheExplicitELID(t *testing.T) {
	for _, id := range []uint64{87654321, 42345678} {
		identitySequence{
			networkID: id, hash: chainspec.Mainnet.GenesisHash, stored: "mainnet", public: "mainnet",
		}.run(t, fmt.Sprint(id))
	}
}

func TestKnownNetworkIDAloneSelectsItsPublicChain(t *testing.T) {
	for _, tc := range []struct {
		id   uint64
		spec chainspec.Spec
	}{
		{11155111, chainspec.Sepolia},
		{12159, chainspec.Bloatnet},
	} {
		identitySequence{
			networkID: tc.id, hash: tc.spec.GenesisHash, stored: tc.spec.Name, public: tc.spec.Name,
		}.run(t, fmt.Sprint(tc.id))
	}
}

func TestPublicGenesisOverrideKeepsStoredShadowChainPrivate(t *testing.T) {
	for _, name := range []string{"private-shadow", "local-replay"} {
		seed := namedGenesis(chainspec.Mainnet, name)
		file := namedGenesis(chainspec.Mainnet, "mainnet")
		if name == "local-replay" {
			seed.Config.AmsterdamTime = common.NewUint64(2000000000)
			file.Config.AmsterdamTime = common.NewUint64(2100000000)
		}
		identitySequence{
			seed: seed, file: file, hash: chainspec.Mainnet.GenesisHash, stored: name,
		}.run(t, name)
	}
}

func TestChainAndGenesisFlagsAreMutuallyExclusive(t *testing.T) {
	const child = "ERIGON_TEST_CHAIN_CONFLICT"
	if path := os.Getenv(child); path != "" {
		cfg := diskConfig(datadir.New(path))
		parseStartArgs(t, cfg, "--chain="+os.Getenv("ERIGON_TEST_EXPLICIT_CHAIN"), "--override.genesis="+filepath.Join(path, "genesis.json"))
		t.Fatal("SetEthConfig accepted both --chain and --override.genesis")
	}
	for _, s := range []chainspec.Spec{chainspec.Mainnet, chainspec.Sepolia} {
		t.Run(s.Name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			genesisFileFlag(t, dirs, namedGenesis(s, s.Name))
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestChainAndGenesisFlagsAreMutuallyExclusive$")
			cmd.Env = append(os.Environ(), child+"="+dirs.DataDir, "ERIGON_TEST_EXPLICIT_CHAIN="+s.Name, "TMPDIR="+dirs.Tmp)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, "%s", out)
			require.Equal(t, 1, exit.ExitCode(), "%s", out)
			require.Contains(t, string(out), "Fatal: --override.genesis and --chain are mutually exclusive")
		})
	}
}

func TestCustomRestartDisablesPublicSources(t *testing.T) {
	for _, runner := range diskStarters {
		for i, flag := range []string{"", "1"} {
			isolatedStart(t, runner.name+"_custom_"+flag, func(t *testing.T) {
				startWithSources(t, runner, privateGenesis("mainnet", uint64(130+i)), true, "mainnet", flag, true)
			})
			isolatedStart(t, runner.name+"_known_"+flag, func(t *testing.T) {
				startWithSources(t, runner, chainspec.Mainnet.Genesis(), true, "mainnet", flag, false)
			})
		}
	}
}

func TestCustomFirstStartDisablesPublicSources(t *testing.T) {
	for _, runner := range diskStarters {
		for i, s := range []chainspec.Spec{chainspec.Mainnet, chainspec.Sepolia} {
			isolatedStart(t, runner.name+"_"+s.Name+"_custom", func(t *testing.T) {
				startWithSources(t, runner, privateGenesis(s.Name, uint64(170+i)), false, s.Name, "", true)
			})
			isolatedStart(t, runner.name+"_"+s.Name+"_known", func(t *testing.T) { startWithSources(t, runner, s.Genesis(), false, s.Name, "", false) })
		}
	}
}

func TestEmbeddedCaplinUsesStoredChainWithDifferentNetworkID(t *testing.T) {
	for _, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Chiado} {
		for _, id := range []uint64{1, s.Config.ChainID.Uint64(), 87654321} {
			identitySequence{
				seed: s.Genesis(), chain: s.Name, networkID: id, hash: s.GenesisHash, stored: s.Name, public: s.Name,
			}.run(t, fmt.Sprintf("%s_%d", s.Name, id))
		}
	}
}

func TestExplicitChainRecordsOnlyTheChainFlag(t *testing.T) {
	for _, tc := range []struct {
		name, chain string
		explicit    bool
		flags       []string
	}{
		{"default", "mainnet", false, nil},
		{"network", "mainnet", false, []string{"--networkid=1"}},
		{"chain", "mainnet", true, nil},
		{"both", "sepolia", true, []string{"--networkid=1"}},
	} {
		isolatedStart(t, tc.name, func(t *testing.T) {
			cfg := diskConfig(datadir.New(t.TempDir()))
			flags := append([]string{"--downloader.api.addr=127.0.0.1:1"}, tc.flags...)
			parseStartFlags(t, cfg, tc.chain, tc.explicit, flags...)
			require.Equal(t, tc.explicit, cfg.ExplicitChain)
		})
	}
}

func TestSuppliedBeaconConfigUsesOnlyExplicitBootnodes(t *testing.T) {
	for _, preset := range []string{"minimal", "mainnet"} {
		t.Run(preset, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(file, []byte("PRESET_BASE: "+preset+"\n"), 0o600))
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			loopback := enode.NewV4(&key.PublicKey, net.IPv4(127, 0, 0, 1), 9000, 9000).URLv4()
			for _, explicit := range [][]string{nil, {loopback}} {
				_, network, err := clparams.CustomConfig(file)
				require.NoError(t, err)
				config := clparams.CaplinConfig{CustomConfigPath: file, BootstrapNodes: explicit}
				config.ApplyNetworkOverrides(&network)
				if len(explicit) == 0 {
					assert.Len(t, network.BootNodes, 0, "inherited %d bootnodes", len(network.BootNodes))
				} else {
					require.Equal(t, explicit, network.BootNodes)
				}
			}
		})
	}
}

func TestCustomDatadirStartsCaplinWithSuppliedBeaconConfig(t *testing.T) {
	for _, seconds := range []uint64{3, 7} {
		isolatedStart(t, fmt.Sprint(seconds), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			fixture := diskConfig(dirs)
			parseStartFlags(t, fixture, "dev", true, "--dev.slot-time="+fmt.Sprint(seconds), "--downloader.api.addr=127.0.0.1:1")
			g := privateGenesis("mainnet", seconds)
			hash := seedIdentity(t, dirs, g, 0)
			sources := recordStartSources(t)
			clparams.ConfigurableCheckpointsURLs = []string{sources.url + "/checkpoint/supplied"}
			cfg := diskConfig(dirs)
			cfg.InternalCL = true
			cfg.CaplinConfig.CustomGenesisStatePath = fixture.CaplinConfig.CustomGenesisStatePath
			cfg.CaplinConfig.CustomConfigPath = fixture.CaplinConfig.CustomConfigPath
			cfg.CaplinConfig.CaplinNAT = "none"
			cfg.CaplinConfig.BootstrapNodes = loopbackBootnodes(t)
			cfg.CaplinConfig.StaticPeers = []string{}
			db, err := startFromDisk(t, cfg, nil)
			require.NoError(t, err)
			checkGenesis(t, db, hash, g)
			select {
			case <-sources.checkpoints:
				require.Equal(t, seconds, sources.slotSeconds.Load(), "slot duration from the running Caplin")
			case <-time.After(20 * time.Second):
				t.Fatal("supplied beacon config did not reach the local checkpoint endpoint")
			}
		})
	}
}

func TestPrivateNetworkIDRestartsKnownSepolia(t *testing.T) {
	isolatedStart(t, "sepolia", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		seedIdentity(t, dirs, chainspec.Sepolia.Genesis(), 0)
		cfg := diskConfig(dirs)
		cmd := cli.Command{Flags: []cli.Flag{&utils.ChainFlag, &utils.NetworkIdFlag, &utils.DownloaderAddrFlag}, Action: func(ctx context.Context, cmd *cli.Command) error {
			utils.SetEthConfig(ctx, cmd, &nodecfg.Config{Dirs: dirs}, cfg, log.New())
			return nil
		}}
		require.NoError(t, cmd.Run(t.Context(), []string{"erigon", "--networkid=87654321", "--downloader.api.addr=127.0.0.1:1"}))
		require.False(t, cfg.ExplicitChain)
		require.EqualValues(t, 87654321, cfg.NetworkID)
		cfg.Snapshot.NoDownloader = true
		_, err := startFromDisk(t, cfg, nil)
		require.NoError(t, err, "private network ID must allow a known Sepolia datadir to restart")
		require.EqualValues(t, chainspec.SepoliaChainID, cfg.CaplinConfig.NetworkId)
		require.True(t, cfg.InternalCL)
	})
}

func TestCustomWithoutBeaconConfigReportsNoInternalCL(t *testing.T) {
	isolatedStart(t, "implicit_mainnet", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		seedIdentity(t, dirs, privateGenesis("private", 758), 0)
		cfg := diskConfig(dirs)
		parseStartFlags(t, cfg, "mainnet", false, "--downloader.api.addr=127.0.0.1:1")
		cfg.Snapshot.NoDownloader = true
		_, err := startFromDisk(t, cfg, nil)
		require.NoError(t, err)
		require.False(t, clparams.EmbeddedSupported(uint64(cfg.CaplinConfig.NetworkId)))
		require.False(t, cfg.CaplinConfig.IsDevnet())
		require.Falsef(t, cfg.InternalCL, "InternalCL=%t with no beacon service", cfg.InternalCL)
	})
}

func TestRestartPreservesPrivateNameWithPublicGenesisHash(t *testing.T) {
	for _, keep := range []bool{true, false} {
		isolatedStart(t, fmt.Sprint(keep), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			g := *chainspec.Mainnet.Genesis()
			g.Config = g.Config.Copy()
			g.Config.ChainName = "private-shadow"
			require.Equal(t, chainspec.Mainnet.GenesisHash, seedIdentity(t, dirs, &g, 0))
			sources := recordStartSources(t)
			cfg := diskConfig(dirs)
			dl := parseStartFlags(t, cfg, "mainnet", false)
			cfg.KeepStoredChainConfig = keep
			cfg.InternalCL = false
			cfg.Snapshot.NoDownloader = true
			db, err := startFromDisk(t, cfg, dl)
			require.NoError(t, err)
			assert.EqualValues(t, 0, sources.webseedLists.Load(), "public webseed list requests")
			checkGenesis(t, db, chainspec.Mainnet.GenesisHash, &g)
		})
	}
}

func TestForeignGenesisOverridePreservesBlobCutoff(t *testing.T) {
	const readKey = "ERIGON_TEST_OBSERVE_CUTOFF"
	if path := os.Getenv(readKey); path != "" {
		db, err := mdbx.New(dbcfg.ChainDB, log.New()).Path(path).Readonly(true).Accede(true).Open(t.Context())
		require.NoError(t, err)
		defer db.Close()
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			slot, err := rawdb.ReadCaplinBlobsArchiveFromSlot(tx)
			require.NoError(t, err)
			require.EqualValues(t, 17, slot, "committed cutoff after GenesisMismatchError")
			return nil
		}))
		return
	}
	isolatedStart(t, "hoodi_on_sepolia", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		require.Equal(t, chainspec.Sepolia.GenesisHash, seedIdentity(t, dirs, chainspec.Sepolia.Genesis(), 17))
		cfg := diskConfig(dirs)
		parseStartFlags(t, cfg, "mainnet", false, genesisFileFlag(t, dirs, chainspec.Hoodi.Genesis()), "--downloader.api.addr=127.0.0.1:1")
		cfg.CaplinConfig.BlobsArchiveFromSlot = 83
		_, err := startFromDisk(t, cfg, nil)
		var mismatch *genesiswrite.GenesisMismatchError
		require.ErrorAs(t, err, &mismatch)
		require.Equal(t, chainspec.Hoodi.GenesisHash, mismatch.New)
		require.Equal(t, chainspec.Sepolia.GenesisHash, mismatch.Stored)
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestForeignGenesisOverridePreservesBlobCutoff$")
		cmd.Env = append(os.Environ(), readKey+"="+dirs.Chaindata)
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	})
}

func TestExplicitEmptyWebseedDisablesDefaultList(t *testing.T) {
	isolatedStart(t, "mainnet", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		seedIdentity(t, dirs, chainspec.Mainnet.Genesis(), 0)
		cfg := diskConfig(dirs)
		sources := recordStartSources(t)
		var dl *downloadercfg.Cfg
		cmd := cli.Command{Flags: []cli.Flag{&utils.ChainFlag, &utils.WebSeedsFlag}, Action: func(ctx context.Context, cmd *cli.Command) error {
			require.True(t, cmd.IsSet(utils.WebSeedsFlag.Name))
			dl = utils.SetEthConfig(ctx, cmd, &nodecfg.Config{Dirs: dirs}, cfg, log.New())
			return nil
		}}
		require.NoError(t, cmd.Run(t.Context(), []string{"erigon", "--webseed="}))
		cfg.InternalCL = false
		cfg.Snapshot.NoDownloader = true
		_, err := startFromDisk(t, cfg, dl)
		require.NoError(t, err)
		assert.EqualValues(t, 0, sources.webseedLists.Load(), "default list GETs with --webseed=")
		assert.Empty(t, dl.WebSeedUrls)
	})
}

func TestUnreadableDatabaseAtNodeStartGivesRemovalHint(t *testing.T) {
	isolatedStart(t, "damaged_file", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Chaindata, "mdbx.dat"), bytes.Repeat([]byte{0x77}, 64*1024), 0o600))
		_, err := startFromDisk(t, diskConfig(dirs), nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "remove the chaindata directory")
	})
}

func TestRegisteredELChainWithoutEmbeddedCL(t *testing.T) {
	isolatedStart(t, "test", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		g := *chainspec.Test.Genesis()
		g.Config = g.Config.Copy()
		g.Config.ChainName = chainspec.Test.Name
		require.Equal(t, chainspec.Test.GenesisHash, seedIdentity(t, dirs, &g, 0))
		cfg := diskConfig(dirs)
		cfg.Snapshot.ChainName = chainspec.Test.Name
		_, err := startFromDisk(t, cfg, nil)
		require.NoError(t, err, "EL-only start with a known identity")
	})
}

func TestOverrideWithSharedHashUsesStoredNameForPublicSources(t *testing.T) {
	for _, keep := range []bool{false, true} {
		identitySequence{
			seed: namedGenesis(chainspec.Bloatnet, "bloatnet"), file: namedGenesis(chainspec.Mainnet, "mainnet"),
			keep: keep, hash: chainspec.Bloatnet.GenesisHash, stored: "bloatnet", public: "bloatnet",
		}.run(t, fmt.Sprintf("mainnet_on_bloatnet_keep_%t", keep))
	}
}

func TestCustomRestartUsesSuppliedForkSchedule(t *testing.T) {
	for _, tc := range []struct {
		name string
		time uint64
	}{
		{"private", 1800},
		{"dev", 1800},
		{"replay", 2751},
	} {
		isolatedStart(t, tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			g := chainspec.DeveloperGenesisBlock()
			if tc.name != "dev" {
				g.Config.ChainName = tc.name
			} else {
				first := diskConfig(dirs)
				parseStartFlags(t, first, "dev", true, "--downloader.api.addr=127.0.0.1:1")
				g = first.Genesis
			}
			g.Config.AmsterdamTime = common.NewUint64(900)
			hash := seedIdentity(t, dirs, g, 0)
			require.Equal(t, chainidentity.Custom, chainidentity.Resolve(hash, g.Config.ChainName))
			g.Config.AmsterdamTime = common.NewUint64(tc.time)
			cfg := diskConfig(dirs)
			parseStartFlags(t, cfg, "mainnet", false, genesisFileFlag(t, dirs, g), "--downloader.api.addr=127.0.0.1:1")
			require.False(t, cfg.KeepStoredChainConfig)
			cfg.Snapshot.NoDownloader = true
			db, err := startFromDisk(t, cfg, nil)
			require.NoError(t, err)
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				stored, err := rawdb.ReadChainConfig(tx, hash)
				require.NoError(t, err)
				require.NotNil(t, stored.AmsterdamTime)
				require.Equal(t, tc.time, *stored.AmsterdamTime, "Amsterdam time after --override.genesis")
				return nil
			}))
		})
	}
}

func TestPrivateNetworkIDLoadsStoredSnapshotSources(t *testing.T) {
	for _, tc := range []struct {
		chain string
		id    uint64
	}{
		{"sepolia", 0},
		{"", 87654321},
	} {
		identitySequence{
			seed: chainspec.Sepolia.Genesis(), chain: tc.chain, networkID: tc.id,
			hash: chainspec.Sepolia.GenesisHash, stored: "sepolia", public: "sepolia",
		}.run(t, fmt.Sprintf("%s_%d", tc.chain, tc.id))
	}
}

func TestSharedGenesisOverrideKeepsCaplinOnStoredNetwork(t *testing.T) {
	for _, keep := range []bool{false, true} {
		identitySequence{
			seed: namedGenesis(chainspec.Mainnet, "mainnet"), file: namedGenesis(chainspec.Bloatnet, "bloatnet"),
			keep: keep, hash: chainspec.Mainnet.GenesisHash, stored: "mainnet", public: "mainnet",
		}.run(t, fmt.Sprintf("bloatnet_on_mainnet_keep_%t", keep))
	}
}

func TestBloatnetGenesisFileRetainsStoredPublicSources(t *testing.T) {
	for _, keep := range []bool{false, true} {
		identitySequence{
			seed: namedGenesis(chainspec.Bloatnet, "bloatnet"), file: namedGenesis(chainspec.Bloatnet, "bloatnet"),
			keep: keep, hash: chainspec.Bloatnet.GenesisHash, stored: "bloatnet", public: "bloatnet",
		}.run(t, fmt.Sprintf("same_file_keep_%t", keep))
	}
}

func TestBlockReaderKeepsStoredNameWithDownloaderDisabled(t *testing.T) {
	for _, pair := range [][2]chainspec.Spec{{chainspec.Bloatnet, chainspec.Mainnet}, {chainspec.Mainnet, chainspec.Bloatnet}} {
		stored, file := pair[0], pair[1]
		isolatedStart(t, stored.Name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			seedIdentity(t, dirs, stored.Genesis(), 0)
			sources := recordStartSources(t)
			cfg := diskConfig(dirs)
			dl := parseStartArgs(t, cfg, genesisFileFlag(t, dirs, namedGenesis(file, file.Name)))
			cfg.Snapshot.NoDownloader = true
			localStartNetworking(t, cfg, dl)
			backend, err := startBackend(t, cfg, dl)
			require.NoError(t, err)
			reader, _ := backend.BlockIO()
			require.Equal(t, stored.Name, reader.FreezingCfg().ChainName, "block reader after genesis override")
			select {
			case name := <-sources.webseedNames:
				require.Equal(t, stored.Name+".toml", name)
			default:
				t.Fatal("no webseed list request")
			}
			_, _, want, err := clparams.GetConfigsByNetworkName(stored.Name)
			require.NoError(t, err)
			select {
			case network := <-sources.checkpoints:
				require.Equal(t, fmt.Sprint(want), network)
			case <-time.After(15 * time.Second):
				t.Fatal("no checkpoint request")
			}
		})
	}
}

func TestRejectedGenesisKeepsStoredIdentity(t *testing.T) {
	for _, pair := range [][2]chainspec.Spec{{chainspec.Sepolia, chainspec.Hoodi}, {chainspec.Mainnet, chainspec.Sepolia}} {
		stored, file := pair[0], pair[1]
		path := isolatedStart(t, stored.Name, func(t *testing.T) {
			dirs := datadir.New(os.Getenv("ERIGON_START_IDENTITY_DIR"))
			require.Equal(t, stored.GenesisHash, seedIdentity(t, dirs, stored.Genesis(), 17))
			cfg := diskConfig(dirs)
			dl := parseStartArgs(t, cfg, genesisFileFlag(t, dirs, namedGenesis(file, file.Name)), "--downloader.api.addr=127.0.0.1:1")
			cfg.CaplinConfig.BlobsArchiveFromSlot = 83
			_, err := startFromDisk(t, cfg, dl)
			var mismatch *genesiswrite.GenesisMismatchError
			require.ErrorAs(t, err, &mismatch)
			require.Equal(t, stored.GenesisHash, mismatch.Stored)
			require.Equal(t, file.GenesisHash, mismatch.New)
		})
		if path != "" {
			dirs := datadir.Open(path)
			require.EqualValues(t, 17, storedCutoff(t, dirs), "cutoff after rejected genesis")
			db := identityDB(t, dirs)
			checkGenesis(t, db, stored.GenesisHash, stored.Genesis())
			db.Close()
		}
	}
}

func TestNilGenesisKeepsMainnetName(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	tester, err := engineapitester.InitialiseEngineApiTester(t.Context(), engineapitester.EngineApiTesterInitArgs{
		DataDir: dirs.DataDir, Logger: log.New(), NoGenesisCommit: true, NoEmptyBlock1: true, DisableTxPool: true, DisableSentry: true,
		EthConfigTweaker: func(cfg *ethconfig.Config) {
			cfg.Snapshot.ChainName = chainspec.Sepolia.Name
		},
	})
	require.NoError(t, err)
	require.NoError(t, tester.Close())
	db := identityDB(t, dirs)
	defer db.Close()
	checkGenesis(t, db, chainspec.Mainnet.GenesisHash, chainspec.Mainnet.Genesis())
}

func TestGenesisFileDoesNotReuseWebseedsAcrossChains(t *testing.T) {
	isolatedStart(t, "sepolia_then_mainnet", func(t *testing.T) {
		sources := recordStartSources(t)
		mainnet := diskConfig(datadir.New(t.TempDir()))
		require.NoError(t, os.MkdirAll(mainnet.Dirs.Log, 0o700))
		dl := parseStartFlags(t, mainnet, "mainnet", false)
		localStartNetworking(t, mainnet, dl)
		mainnet.InternalCL = false
		mainnet.Snapshot.ChainTomlURL = sources.url + "/manifest.toml"

		sepolia := diskConfig(datadir.New(t.TempDir()))
		parseStartFlags(t, sepolia, "mainnet", false, genesisFileFlag(t, sepolia.Dirs, chainspec.Sepolia.Genesis()), "--downloader.api.addr=127.0.0.1:1")
		sepolia.InternalCL = false
		sepolia.Snapshot.NoDownloader = true
		sepolia.Snapshot.DownloaderAddr = ""
		_, err := startFromDisk(t, sepolia, dl)
		require.NoError(t, err)
		db, err := startFromDisk(t, mainnet, dl)
		require.NoError(t, err)
		checkGenesis(t, db, chainspec.Mainnet.GenesisHash, chainspec.Mainnet.Genesis())
		var lookups []string
		for len(sources.webseedNames) > 0 {
			lookups = append(lookups, <-sources.webseedNames)
		}
		require.Contains(t, lookups, "mainnet.toml", "webseed lists fetched across both starts")
	})
}

func TestStateResetKeepsPrivateGenesis(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	g := namedGenesis(chainspec.Mainnet, "private-shadow")
	hash := seedIdentity(t, dirs, g, 0)
	reader, _, snaps, db, err := eth.SetUpBlockReader(t.Context(), identityDB(t, dirs), dirs, diskConfig(dirs), log.New(), nil)
	require.NoError(t, err)
	require.Zero(t, reader.FrozenBlocks())
	require.NoError(t, rawdbreset.ResetState(db, t.Context(), dirs, reader, log.New()))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		canonical, readErr := rawdb.ReadCanonicalHash(tx, 0)
		require.NoError(t, readErr)
		require.Zero(t, canonical)
		require.NotNil(t, rawdb.ReadBlock(tx, hash, 0))
		return nil
	}))
	db.Close()
	snaps.Close()

	cfg := diskConfig(dirs)
	cfg.Genesis = chainspec.Mainnet.Genesis()
	cfg.KeepStoredChainConfig = false
	restarted, err := startFromDisk(t, cfg, nil)
	require.NoError(t, err)
	checkGenesis(t, restarted, hash, g)
}

func TestPrivateSnapshotRestartCreatesMissingSalts(t *testing.T) {
	isolatedStart(t, "implicit_mainnet", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		seedIdentity(t, dirs, privateGenesis("private", 971), 0)
		cfg := diskConfig(dirs)
		dl := parseStartFlags(t, cfg, "mainnet", false)
		dl.ClientConfig.DisableTrackers = true
		dl.ClientConfig.NoDHT = true
		dl.ClientConfig.NoDefaultPortForwarding = true
		dl.ClientConfig.DisableIPv6 = true
		dl.ClientConfig.ListenHost = func(string) string { return "127.0.0.1" }
		dl.ClientConfig.ListenPort = 0
		require.False(t, cfg.Snapshot.NoDownloader)
		salts := []string{"salt-blocks.txt", "salt-state.txt"}
		for _, name := range salts {
			if err := dir.RemoveFile(filepath.Join(dirs.Snap, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
		}
		_, err := startFromDisk(t, cfg, dl)
		require.NoError(t, err)
		for _, name := range salts {
			_, err := os.Stat(filepath.Join(dirs.Snap, name))
			if errors.Is(err, os.ErrNotExist) {
				t.Errorf("private restart with effective name %q left %s absent", cfg.Snapshot.ChainName, name)
			} else {
				require.NoError(t, err)
			}
		}
	})
}

func TestPrivateDevRestartCreatesSaltsForPublicName(t *testing.T) {
	isolatedStart(t, "sepolia", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		require.NoError(t, os.MkdirAll(dirs.Log, 0o700))
		g := privateGenesis("sepolia", 12377)
		hash := seedIdentity(t, dirs, g, 0)
		require.Empty(t, chainspec.ChainSpecsByGenesisHash(hash))
		cfg := diskConfig(dirs)
		dl := parseStartFlags(t, cfg, "dev", true)
		cfg.InternalCL = false
		require.False(t, cfg.Snapshot.NoDownloader)
		dl.ClientConfig.DisableTrackers = true
		dl.ClientConfig.NoDHT = true
		dl.ClientConfig.NoDefaultPortForwarding = true
		dl.ClientConfig.DisableIPv6 = true
		dl.ClientConfig.ListenHost = func(string) string { return "127.0.0.1" }
		dl.ClientConfig.ListenPort = 0
		salts := []string{"salt-blocks.txt", "salt-state.txt"}
		for _, salt := range salts {
			if err := dir.RemoveFile(filepath.Join(dirs.Snap, salt)); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
		}
		db, err := startFromDisk(t, cfg, dl)
		require.NoError(t, err)
		checkGenesis(t, db, hash, g)
		for _, salt := range salts {
			if _, err := os.Stat(filepath.Join(dirs.Snap, salt)); errors.Is(err, os.ErrNotExist) {
				t.Errorf("custom genesis named sepolia left %s absent", salt)
			} else {
				require.NoError(t, err)
			}
		}
	})
}

func TestStartUsesStoredSpecWithoutCanonicalGenesis(t *testing.T) {
	isolatedStart(t, "sepolia", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		db := identityDB(t, dirs)
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return rawdb.WriteGenesisIfNotExist(tx, chainspec.Sepolia.Genesis())
		}))
		db.Close()

		cfg := diskConfig(dirs)
		cfg.Genesis = chainspec.Mainnet.Genesis()
		restarted, err := startFromDisk(t, cfg, nil)
		require.NoError(t, err)
		checkGenesis(t, restarted, chainspec.Sepolia.GenesisHash, chainspec.Sepolia.Genesis())
		require.Equal(t, chainspec.Sepolia.Name, cfg.Snapshot.ChainName)
	})
}
