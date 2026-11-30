// Copyright 2019 The go-ethereum Authors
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
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/log/v3"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/mmap"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/builder/buildercfg"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash/ethashcfg"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/p2p"
)

func datadirWith(t *testing.T, files ...string) datadir.Dirs {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	for _, file := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, file), nil, 0o644))
	}
	return dirs
}

func datadirWithState(t *testing.T, key []byte) datadir.Dirs {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	db := mdbx.New(dbcfg.ChainDB, log.Root()).Path(dirs.Chaindata).MustOpen()
	defer db.Close()
	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		return tx.Put(kv.TblCommitmentVals, key, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe, 1})
	}))
	return dirs
}

func Test_SplitTagsFlag(t *testing.T) {
	tests := []struct {
		name string
		args string
		want map[string]string
	}{
		{
			"2 tags case",
			"host=localhost,bzzkey=123",
			map[string]string{
				"host":   "localhost",
				"bzzkey": "123",
			},
		},
		{
			"1 tag case",
			"host=localhost123",
			map[string]string{
				"host": "localhost123",
			},
		},
		{
			"empty case",
			"",
			map[string]string{},
		},
		{
			"garbage",
			"smth=smthelse=123",
			map[string]string{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := SplitTagsFlag(tt.args); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("splitTagsFlag() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCobraFlags_BoolDefaultsArePreserved(t *testing.T) {
	cmd := &cobra.Command{Use: "test"}
	trueFlag := cli.BoolFlag{Name: "feature.enabled", Usage: "test", Value: true}
	falseFlag := cli.BoolFlag{Name: "feature.disabled", Usage: "test", Value: false}

	CobraFlags(cmd, []cli.Flag{&trueFlag, &falseFlag})

	gotTrue, err := cmd.PersistentFlags().GetBool(trueFlag.Name)
	require.NoError(t, err)
	require.True(t, gotTrue)

	gotFalse, err := cmd.PersistentFlags().GetBool(falseFlag.Name)
	require.NoError(t, err)
	require.False(t, gotFalse)
}

// A user-set --rpc.gascap must reach the config, not silently collapse to 0
// (= infinite cap). rpc.gascap is registered as a UintFlag, so the accessor
// behind RpcGasCap must be ctx.Uint; under urfave/cli v3 a mismatched read
// yields 0.
func TestRpcGasCap_UserValuePreserved(t *testing.T) {
	// urfave/cli v3 flags carry parse state, so use a fresh copy per run.
	gasCap := RpcGasCapFlag
	app := &cli.Command{Flags: []cli.Flag{&gasCap}}
	app.Action = func(_ context.Context, cmd *cli.Command) error {
		require.True(t, cmd.IsSet(RpcGasCapFlag.Name))
		require.Equal(t, uint64(30_000_000), RpcGasCap(cmd))
		return nil
	}
	require.NoError(t, app.Run(context.Background(), []string{"erigon", "--rpc.gascap=30000000"}))
}

func TestCaplinDiscoveryPortsCanBeConfiguredIndependently(t *testing.T) {
	discoveryPort := CaplinDiscoveryPortFlag
	tcpPort := CaplinDiscoveryTCPPortFlag
	quicPort := CaplinDiscoveryQUICPortFlag
	cmd := &cli.Command{Flags: []cli.Flag{&discoveryPort, &tcpPort, &quicPort}}
	cmd.Action = func(_ context.Context, cmd *cli.Command) error {
		require.Equal(t, uint64(9000), cmd.Uint64(CaplinDiscoveryPortFlag.Name))
		require.Equal(t, uint64(9000), cmd.Uint64(CaplinDiscoveryTCPPortFlag.Name))
		require.Equal(t, uint64(9001), cmd.Uint64(CaplinDiscoveryQUICPortFlag.Name))
		return nil
	}

	require.NoError(t, cmd.Run(t.Context(), []string{
		"erigon",
		"--caplin.discovery.port=9000",
		"--caplin.discovery.tcpport=9000",
		"--caplin.discovery.quicport=9001",
	}))
}

// The default QUIC port must not collide with the default discv5 UDP port (4000) or
// the default TCP port (4001) under the upstream ethereum-package Caplin launcher,
// which starts Caplin with --sentinel.tcp.port=4001 --discovery.port=4001.
func TestCaplinDiscoveryQUICPortDefaultAvoidsUpstreamLauncherConflict(t *testing.T) {
	require.Equal(t, uint64(4002), CaplinDiscoveryQUICPortFlag.Value)
	require.NotEqual(t, CaplinDiscoveryPortFlag.Value, CaplinDiscoveryQUICPortFlag.Value)
	require.NotEqual(t, CaplinDiscoveryTCPPortFlag.Value, CaplinDiscoveryQUICPortFlag.Value)
}

func TestCaplinDisableQUICFlagDefaultsFalseAndCanBeSet(t *testing.T) {
	require.False(t, CaplinDisableQUICFlag.Value)

	disableQUIC := CaplinDisableQUICFlag
	cmd := &cli.Command{Flags: []cli.Flag{&disableQUIC}}
	cmd.Action = func(_ context.Context, cmd *cli.Command) error {
		require.True(t, cmd.Bool(CaplinDisableQUICFlag.Name))
		return nil
	}
	require.NoError(t, cmd.Run(t.Context(), []string{"erigon", "--caplin.quic.disable"}))
}

func TestResolveChainName(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"default (no flags) → mainnet", nil, "mainnet"},
		{"--chain=sepolia", []string{"--chain=sepolia"}, "sepolia"},
		{"--networkid=1 only → mainnet", []string{"--networkid=1"}, "mainnet"},
		{"--networkid=11155111 only → sepolia (known id)", []string{"--networkid=11155111"}, "sepolia"},
		{"--networkid=99999 only → empty (unknown id)", []string{"--networkid=99999"}, ""},
		{"--networkid=100 only → gnosis (registered id)", []string{"--networkid=100"}, "gnosis"},
		{"--networkid=99999 --chain=mainnet → mainnet (explicit chain wins)", []string{"--networkid=99999", "--chain=mainnet"}, "mainnet"},
		{"--networkid=99999 --chain=sepolia → sepolia (explicit chain wins)", []string{"--networkid=99999", "--chain=sepolia"}, "sepolia"},
		{"--networkid=1 --chain=sepolia → sepolia (explicit chain wins over mainnet id)", []string{"--networkid=1", "--chain=sepolia"}, "sepolia"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// urfave/cli v3 flags carry parse state (hasBeenSet), so use fresh
			// instances per run instead of the shared package-global flags.
			chainFlag := ChainFlag
			networkIdFlag := NetworkIdFlag
			app := &cli.Command{}
			app.Flags = []cli.Flag{&chainFlag, &networkIdFlag}
			app.Action = func(_ context.Context, ctx *cli.Command) error {
				require.Equal(t, tt.want, resolveChainName(ctx))
				return nil
			}
			require.NoError(t, app.Run(context.Background(), append([]string{"test"}, tt.args...)))
		})
	}
}

// TestExecPerfFlags_OverrideDbg verifies each --exec.* flag, when explicitly
// set, flips the corresponding dbg package toggle. Also asserts the no-flag
// path leaves dbg values untouched so env vars remain the source of truth.
func TestExecPerfFlags_OverrideDbg(t *testing.T) {
	// Snapshot and restore dbg values so tests don't leak into each other.
	origIgnoreBAL := dbg.IgnoreBAL
	origReadAhead := dbg.ReadAhead
	origUseStateCache := dbg.UseStateCache
	origExec3Workers := dbg.Exec3Workers
	origNoPrune := dbg.NoPrune()
	origNoMerge := dbg.NoMerge()
	origNoBackgroundMaintenance := dbg.NoBackgroundMaintenance()
	t.Cleanup(func() {
		dbg.SetIgnoreBAL(origIgnoreBAL)
		dbg.SetReadAhead(origReadAhead)
		dbg.SetUseStateCache(origUseStateCache)
		dbg.SetExec3Workers(origExec3Workers)
		dbg.SetNoPrune(origNoPrune)
		dbg.SetNoMerge(origNoMerge)
		dbg.SetNoBackgroundMaintenance(origNoBackgroundMaintenance)
	})

	apply := func(_ context.Context, ctx *cli.Command) error {
		if ctx.IsSet(ExecBatchedIOFlag.Name) {
			v := ctx.Bool(ExecBatchedIOFlag.Name)
			dbg.SetReadAhead(v)
			dbg.SetIgnoreBAL(!v)
		}
		if ctx.IsSet(ExecStateCacheFlag.Name) {
			dbg.SetUseStateCache(ctx.Bool(ExecStateCacheFlag.Name))
		}
		if ctx.IsSet(ExecWorkersFlag.Name) {
			dbg.SetExec3Workers(ctx.Int(ExecWorkersFlag.Name))
		}
		if ctx.IsSet(ExecSerialFlag.Name) && ctx.Bool(ExecSerialFlag.Name) {
			dbg.SetExec3Workers(1)
		}
		if ctx.IsSet(ExecNoMergeFlag.Name) {
			dbg.SetNoMerge(ctx.Bool(ExecNoMergeFlag.Name))
		}
		if ctx.IsSet(ExecNoPruneFlag.Name) {
			dbg.SetNoPrune(ctx.Bool(ExecNoPruneFlag.Name))
		}
		if ctx.IsSet(ExecNoBackgroundMaintenanceFlag.Name) {
			dbg.SetNoBackgroundMaintenance(ctx.Bool(ExecNoBackgroundMaintenanceFlag.Name))
		}
		return nil
	}

	run := func(args ...string) {
		// Fresh flag instances per run (v3 flags carry parse state across Run calls).
		batchedIO, stateCache, workers := ExecBatchedIOFlag, ExecStateCacheFlag, ExecWorkersFlag
		serial, noMerge, noPrune := ExecSerialFlag, ExecNoMergeFlag, ExecNoPruneFlag
		noBgMaint := ExecNoBackgroundMaintenanceFlag
		app := &cli.Command{}
		app.Flags = []cli.Flag{
			&batchedIO, &stateCache, &workers,
			&serial, &noMerge, &noPrune, &noBgMaint,
		}
		app.Action = apply
		require.NoError(t, app.Run(context.Background(), append([]string{"test"}, args...)))
	}

	t.Run("no flags set leaves dbg untouched", func(t *testing.T) {
		dbg.SetIgnoreBAL(false)
		dbg.SetReadAhead(true)
		dbg.SetUseStateCache(true)
		dbg.SetExec3Workers(42)
		dbg.SetNoMerge(false)
		dbg.SetNoPrune(false)
		dbg.SetNoBackgroundMaintenance(false)
		run()
		require.Equal(t, false, dbg.IgnoreBAL)
		require.Equal(t, true, dbg.ReadAhead)
		require.Equal(t, true, dbg.UseStateCache)
		require.Equal(t, 42, dbg.Exec3Workers)
		require.Equal(t, false, dbg.NoMerge())
		require.Equal(t, false, dbg.NoPrune())
		require.Equal(t, false, dbg.NoBackgroundMaintenance())
	})

	t.Run("batched-io=false disables read-ahead and sets IgnoreBAL", func(t *testing.T) {
		dbg.SetIgnoreBAL(false)
		dbg.SetReadAhead(true)
		run("--exec.batched-io=false")
		require.True(t, dbg.IgnoreBAL)
		require.False(t, dbg.ReadAhead)
	})

	t.Run("batched-io=true enables read-ahead and clears IgnoreBAL", func(t *testing.T) {
		dbg.SetIgnoreBAL(true)
		dbg.SetReadAhead(false)
		run("--exec.batched-io=true")
		require.False(t, dbg.IgnoreBAL)
		require.True(t, dbg.ReadAhead)
	})

	t.Run("state-cache=false flips UseStateCache", func(t *testing.T) {
		dbg.SetUseStateCache(true)
		run("--exec.state-cache=false")
		require.False(t, dbg.UseStateCache)
	})

	t.Run("workers=7 sets Exec3Workers", func(t *testing.T) {
		dbg.SetExec3Workers(1)
		run("--exec.workers=7")
		require.Equal(t, 7, dbg.Exec3Workers)
	})

	t.Run("serial=true clamps Exec3Workers to 1", func(t *testing.T) {
		dbg.SetExec3Workers(8)
		run("--exec.serial=true")
		require.Equal(t, 1, dbg.Exec3Workers)
	})

	t.Run("serial=true wins over --exec.workers", func(t *testing.T) {
		dbg.SetExec3Workers(1)
		// flags are applied in declaration order (workers first, then serial),
		// so serial should override workers regardless of CLI argument order.
		run("--exec.workers=12", "--exec.serial=true")
		require.Equal(t, 1, dbg.Exec3Workers)
	})

	t.Run("serial=false leaves Exec3Workers untouched", func(t *testing.T) {
		dbg.SetExec3Workers(8)
		run("--exec.serial=false")
		require.Equal(t, 8, dbg.Exec3Workers)
	})

	t.Run("no-merge and no-prune set to true", func(t *testing.T) {
		dbg.SetNoMerge(false)
		dbg.SetNoPrune(false)
		run("--exec.no-merge=true", "--debug.exec.no-prune=true")
		require.True(t, dbg.NoMerge())
		require.True(t, dbg.NoPrune())
	})

	t.Run("deprecated exec.no-prune alias still sets NoPrune", func(t *testing.T) {
		dbg.SetNoPrune(false)
		run("--exec.no-prune=true")
		require.True(t, dbg.NoPrune())
	})

	t.Run("no-background-maintenance flips NoBackgroundMaintenance", func(t *testing.T) {
		dbg.SetNoBackgroundMaintenance(false)
		run("--exec.no-background-maintenance=true")
		require.True(t, dbg.NoBackgroundMaintenance())
	})
}

func TestNewP2PConfig_DiscoveryDefaults(t *testing.T) {
	newCfg := func(nodiscover bool) *p2p.Config {
		cfg, err := NewP2PConfig(nodiscover, datadir.New(t.TempDir()), "", "none", 100, 1000, "test", nil, nil, 30303, direct.ETH68, false)
		require.NoError(t, err)
		return cfg
	}

	t.Run("discovery enabled by default", func(t *testing.T) {
		cfg := newCfg(false)
		require.False(t, cfg.NoDiscovery)
		require.True(t, cfg.DiscoveryV5)
	})

	t.Run("nodiscover disables discovery", func(t *testing.T) {
		cfg := newCfg(true)
		require.True(t, cfg.NoDiscovery)
		require.False(t, cfg.DiscoveryV5)
	})
}

func TestNewP2PConfig_NetRestrictList(t *testing.T) {
	newCfg := func(netRestrict string) (*p2p.Config, error) {
		return NewP2PConfig(false, datadir.New(t.TempDir()), netRestrict, "none", 100, 1000, "test", nil, nil, 30303, direct.ETH68, false)
	}

	t.Run("comma separated list", func(t *testing.T) {
		cfg, err := newCfg("10.0.0.0/8, 192.168.0.0/16")
		require.NoError(t, err)
		require.NotNil(t, cfg.NetRestrict)
		require.True(t, cfg.NetRestrict.ContainsAddr(netip.MustParseAddr("10.1.2.3")))
		require.True(t, cfg.NetRestrict.ContainsAddr(netip.MustParseAddr("192.168.1.1")))
		require.False(t, cfg.NetRestrict.ContainsAddr(netip.MustParseAddr("172.16.0.1")))
	})

	t.Run("invalid mask", func(t *testing.T) {
		_, err := newCfg("10.0.0.1")
		require.Error(t, err)
	})
}

// The spec states column retention in epochs, so its slot count depends on SLOTS_PER_EPOCH.
// Zero is the pruner's signal to derive the window from the active chain config, so an unset
// flag must stay zero rather than pin one chain's slot count.
func TestCaplinColumnKeepSlots_UnsetDefersToChainConfig(t *testing.T) {
	parse := func(args ...string) uint64 {
		keepSlots := CaplinColumnKeepSlotsFlag
		cfg := ethconfig.Config{NetworkID: uint64(chainspec.MainnetChainID)}
		app := &cli.Command{
			Flags: []cli.Flag{&keepSlots},
			Action: func(_ context.Context, cmd *cli.Command) error {
				setCaplin(cmd, &cfg)
				return nil
			},
		}
		require.NoError(t, app.Run(context.Background(), append([]string{"test"}, args...)))
		return cfg.CaplinConfig.ColumnKeepSlots
	}

	require.Zero(t, parse(), "unset must defer to the chain config, not pin mainnet's slot count")
	require.Equal(t, uint64(12345), parse("--caplin.columns-keep-slots=12345"), "a user-set window must reach the config")
}

func TestCaplinBlobArchiveFromSlotSetsArchiveConfig(t *testing.T) {
	parse := func(args ...string) ethconfig.Config {
		blocks, blobs, fromSlot := CaplinArchiveBlocksFlag, CaplinArchiveBlobsFlag, CaplinArchiveBlobsFromSlotFlag
		cfg := ethconfig.Config{}
		app := &cli.Command{
			Flags: []cli.Flag{&blocks, &blobs, &fromSlot},
			Action: func(_ context.Context, cmd *cli.Command) error {
				setCaplin(cmd, &cfg)
				return nil
			},
		}
		require.NoError(t, app.Run(context.Background(), append([]string{"test"}, args...)))
		return cfg
	}

	cfg := parse("--caplin.blobs-archive-from-slot=0")
	require.True(t, cfg.CaplinConfig.ArchiveBlobs)
	require.Zero(t, cfg.CaplinConfig.BlobsArchiveFromSlot)

	cfg = parse("--caplin.blobs-archive-from-slot=12345")
	require.True(t, cfg.CaplinConfig.ArchiveBlocks)
	require.True(t, cfg.CaplinConfig.ArchiveBlobs)
	require.Equal(t, uint64(12345), cfg.CaplinConfig.BlobsArchiveFromSlot)
}

func TestCaplinRetentionFlags(t *testing.T) {
	parse := func(args ...string) (ethconfig.Config, error) {
		mode, distance, sidecars, states := CaplinPruneModeFlag, CaplinPruneDistanceFlag, CaplinPruneSidecarsFlag, CaplinPruneStatesFlag
		cfg := ethconfig.Config{NetworkID: uint64(chainspec.MainnetChainID)}
		app := &cli.Command{
			Flags: []cli.Flag{&mode, &distance, &sidecars, &states},
			Action: func(_ context.Context, cmd *cli.Command) error {
				return applyCaplinRetentionFlags(cmd, &cfg)
			},
		}
		err := app.Run(context.Background(), append([]string{"test"}, args...))
		return cfg, err
	}

	cfg, err := parse("--caplin.prune.mode=archive")
	require.NoError(t, err)
	require.True(t, cfg.CaplinConfig.ArchiveBlocks)
	require.True(t, cfg.CaplinConfig.ArchiveBlobs)
	require.True(t, cfg.CaplinConfig.ArchiveStates)
	require.Equal(t, clparams.CaplinRetentionSourceNewFlags, cfg.CaplinConfig.RetentionSource)

	_, err = parse("--caplin.prune.mode=minimal")
	require.EqualError(t, err, "caplin prune mode minimal is available in a later version")
}

func TestCaplinRetentionFlagsRejectMixing(t *testing.T) {
	mode, blocks := CaplinPruneModeFlag, CaplinArchiveBlocksFlag
	cfg := ethconfig.Config{NetworkID: uint64(chainspec.MainnetChainID)}
	app := &cli.Command{
		Flags: []cli.Flag{&mode, &blocks},
		Action: func(_ context.Context, cmd *cli.Command) error {
			return applyCaplinRetentionFlags(cmd, &cfg)
		},
	}
	err := app.Run(context.Background(), []string{"test", "--caplin.prune.mode=archive", "--caplin.blocks-archive"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "--caplin.prune.mode")
	require.Contains(t, err.Error(), "--caplin.blocks-archive")
}

func TestCaplinPruneFlagUsage(t *testing.T) {
	for _, flag := range []*cli.StringFlag{
		&CaplinPruneModeFlag, &CaplinPruneDistanceFlag, &CaplinPruneSidecarsFlag, &CaplinPruneStatesFlag,
	} {
		require.Contains(t, flag.Usage, "all", flag.Name)
		require.Contains(t, flag.Usage, "later version", flag.Name)
		if flag != &CaplinPruneModeFlag {
			require.NotContains(t, flag.Usage, "alignment example", flag.Name)
		}
	}
	require.Contains(t, CaplinPruneModeFlag.Usage, "distance all, sidecars 4,096, states 0 give floors 0 / 15,520,000 / 15,659,520")
	target, err := clparams.ParseCaplinRetention("pruned", "all", "4096", "0")
	require.NoError(t, err)
	require.NoError(t, clparams.ApplyRetention(target, &clparams.MainnetBeaconConfig, &clparams.CaplinConfig{}))
	floors, err := target.Floors(&clparams.MainnetBeaconConfig, 15_660_000)
	require.NoError(t, err)
	require.Equal(t, clparams.CaplinRetentionFloors{Sidecars: 15_520_000, States: 15_659_520}, floors)
}

func TestCaplinRetentionFlagsSkipUnknownNetwork(t *testing.T) {
	mode := CaplinPruneModeFlag
	cfg := ethconfig.Config{NetworkID: 123456}
	app := &cli.Command{
		Flags: []cli.Flag{&mode},
		Action: func(_ context.Context, cmd *cli.Command) error {
			return applyCaplinRetentionFlags(cmd, &cfg)
		},
	}
	require.NoError(t, app.Run(context.Background(), []string{"test", "--caplin.prune.mode=archive"}))
	require.False(t, cfg.CaplinConfig.ArchiveBlocks)
	require.False(t, cfg.CaplinConfig.ArchiveBlobs)
	require.False(t, cfg.CaplinConfig.ArchiveStates)
}

func TestCaplinLegacyRetentionSource(t *testing.T) {
	blocks := CaplinArchiveBlocksFlag
	cfg := ethconfig.Config{NetworkID: uint64(chainspec.MainnetChainID)}
	app := &cli.Command{
		Flags: []cli.Flag{&blocks},
		Action: func(_ context.Context, cmd *cli.Command) error {
			cfg.CaplinConfig.ArchiveBlocks = true
			return applyCaplinRetentionFlags(cmd, &cfg)
		},
	}
	require.NoError(t, app.Run(context.Background(), []string{"test", "--caplin.blocks-archive"}))
	require.Equal(t, clparams.CaplinRetentionSourceLegacyExact, cfg.CaplinConfig.RetentionSource)
	require.True(t, cfg.CaplinConfig.ArchiveBlocks)
}

func TestCaplinLegacyInexactRetentionSource(t *testing.T) {
	columns := CaplinColumnKeepSlotsFlag
	cfg := ethconfig.Config{NetworkID: uint64(chainspec.MainnetChainID)}
	app := &cli.Command{
		Flags: []cli.Flag{&columns},
		Action: func(_ context.Context, cmd *cli.Command) error {
			cfg.CaplinConfig.ColumnKeepSlots = cmd.Uint64(CaplinColumnKeepSlotsFlag.Name)
			return applyCaplinRetentionFlags(cmd, &cfg)
		},
	}
	require.NoError(t, app.Run(context.Background(), []string{"test", "--caplin.columns-keep-slots=1"}))
	require.Equal(t, clparams.CaplinRetentionSourceLegacyInexact, cfg.CaplinConfig.RetentionSource)
}

func TestCaplinIPBlockLimitFlagsReachConfig(t *testing.T) {
	parse := func(args ...string) ethconfig.Config {
		disable, trusted := CaplinIPBlockLimitsDisableFlag, CaplinIPBlockLimitsTrustedCIDRsFlag
		cfg := ethconfig.Config{}
		app := &cli.Command{
			Flags: []cli.Flag{&disable, &trusted},
			Action: func(_ context.Context, cmd *cli.Command) error {
				setCaplin(cmd, &cfg)
				return nil
			},
		}
		require.NoError(t, app.Run(context.Background(), append([]string{"test"}, args...)))
		return cfg
	}

	cfg := parse()
	require.False(t, cfg.CaplinConfig.DisableIPBlockLimits)
	require.Empty(t, cfg.CaplinConfig.TrustedCIDRs)

	cfg = parse("--caplin.ip-block-limits.disable", "--caplin.ip-block-limits.trusted-cidrs=203.0.113.0/24,2001:db8::/32,")
	require.True(t, cfg.CaplinConfig.DisableIPBlockLimits)
	require.Equal(t, []string{"203.0.113.0/24", "2001:db8::/32", ""}, cfg.CaplinConfig.TrustedCIDRs)
}

func TestCommitmentPlainValuesFromCtx(t *testing.T) {
	parse := func(args ...string) *bool {
		var got *bool
		flag := cli.BoolFlag{Name: CommitmentPlainValuesFlag.Name}
		app := &cli.Command{
			Flags: []cli.Flag{&flag},
			Action: func(ctx context.Context, cmd *cli.Command) error {
				got = CommitmentPlainValuesFromCtx(cmd)
				return nil
			},
		}
		require.NoError(t, app.Run(context.Background(), append([]string{"test"}, args...)))
		return got
	}

	require.Nil(t, parse(), "unset => nil")

	gotTrue := parse("--commitment.plainValues")
	require.NotNil(t, gotTrue)
	require.True(t, *gotTrue)

	gotFalse := parse("--commitment.plainValues=false")
	require.NotNil(t, gotFalse)
	require.False(t, *gotFalse)
}

func TestSetEthConfigWiresCommitmentV3Flag(t *testing.T) {
	t.Setenv("ERIGON_COMMITMENT_V3", "")
	t.Cleanup(statecfg.SetCommitmentV3(false))
	prefetch, mmapPrefetch, asyncIO, asyncIOMultiPage := dbg.BALBatchPrefetch, mmap.BatchPrefetch, dbg.FilesBlockingAsyncIO, dbg.FilesBlockingAsyncIOMultiPage
	t.Cleanup(func() {
		dbg.BALBatchPrefetch, mmap.BatchPrefetch, dbg.FilesBlockingAsyncIO, dbg.FilesBlockingAsyncIOMultiPage = prefetch, mmapPrefetch, asyncIO, asyncIOMultiPage
	})
	commitmentV3Flag := ExperimentalCommitmentV3Flag
	downloaderAddrFlag := DownloaderAddrFlag
	chainFlag := ChainFlag
	var cfg ethconfig.Config
	nodeConfig := nodecfg.Config{}
	app := &cli.Command{
		Flags: []cli.Flag{&commitmentV3Flag, &downloaderAddrFlag, &chainFlag},
		Action: func(ctx context.Context, cmd *cli.Command) error {
			SetEthConfig(ctx, cmd, &nodeConfig, &cfg, log.Root())
			return nil
		},
	}

	require.NoError(t, app.Run(context.Background(), []string{"test", "--experimental.commitment-v3", "--downloader.api.addr=localhost:9090"}))
	require.True(t, statecfg.ExperimentalCommitmentV3, "SetEthConfig must enable commitment v3")
	require.True(t, statecfg.Schema.CommitmentDomain.CommitmentV3Records, "SetEthConfig must enable v3 commitment records")
}

func TestSetEthConfigLegacyDatadirWarningsRespectSnapshotDownloads(t *testing.T) {
	t.Setenv("ERIGON_COMMITMENT_V3", "")
	t.Cleanup(statecfg.SetCommitmentV3(statecfg.DefaultCommitmentV3))
	for _, tc := range []struct {
		name        string
		args        []string
		downloadsOn bool
	}{
		{name: "downloads enabled", downloadsOn: true},
		{name: "no downloader", args: []string{"--no-downloader"}},
		{name: "state snapshot download disabled", args: []string{"--snap.skip-state-snapshot-download"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(filepath.Join(t.TempDir(), "legacy datadir"))
			require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v2.0-commitment.0-1.kv"), nil, 0o644))

			commitmentV3Flag := ExperimentalCommitmentV3Flag
			chainFlag := ChainFlag
			noDownloaderFlag := NoDownloaderFlag
			skipStateSnapshotDownloadFlag := SnapSkipStateSnapshotDownloadFlag
			var cfg ethconfig.Config
			nodeConfig := nodecfg.Config{Dirs: dirs}
			var logs strings.Builder
			logger := log.New()
			logger.SetHandler(log.StreamHandler(&logs, log.TerminalFormatNoColor()))
			app := &cli.Command{
				Flags: []cli.Flag{&commitmentV3Flag, &chainFlag, &noDownloaderFlag, &skipStateSnapshotDownloadFlag},
				Action: func(ctx context.Context, cmd *cli.Command) error {
					SetEthConfig(ctx, cmd, &nodeConfig, &cfg, logger)
					return nil
				},
			}

			statecfg.SetCommitmentV3(statecfg.DefaultCommitmentV3)
			require.NoError(t, app.Run(context.Background(), append([]string{"test", "--chain=sepolia"}, tc.args...)))
			require.False(t, statecfg.ExperimentalCommitmentV3)
			require.Contains(t, logs.String(), "--"+ExperimentalCommitmentV3Flag.Name+"=false")
			if tc.downloadsOn {
				require.Contains(t, logs.String(), "seg reset")
			} else {
				require.NotContains(t, logs.String(), "seg reset")
			}
		})
	}
}

func runSetCommitmentV3(t *testing.T, dirs datadir.Dirs, chain string, logger log.Logger, args ...string) bool {
	t.Helper()
	flag := ExperimentalCommitmentV3Flag
	chainTomlURL := SnapChainTomlURLFlag
	p2pManifest := SnapP2PManifestFlag
	app := &cli.Command{
		Flags: []cli.Flag{&flag, &chainTomlURL, &p2pManifest},
		Action: func(_ context.Context, cmd *cli.Command) error {
			snCfg := ethconfig.BlocksFreezing{ChainTomlURL: cmd.String(SnapChainTomlURLFlag.Name), P2PManifest: cmd.Bool(SnapP2PManifestFlag.Name)}
			setCommitmentV3(context.Background(), cmd, dirs, chain, logger, snCfg)
			return nil
		},
	}
	require.NoError(t, app.Run(context.Background(), append([]string{"test"}, args...)))
	require.Equal(t, statecfg.ExperimentalCommitmentV3, statecfg.Schema.CommitmentDomain.CommitmentV3Records, "the variant must switch the commitment schema too")
	return statecfg.ExperimentalCommitmentV3
}

func TestSetCommitmentV3Flag(t *testing.T) {
	t.Setenv("ERIGON_COMMITMENT_V3", "")
	t.Cleanup(statecfg.SetCommitmentV3(false))
	run := func(args ...string) bool {
		return runSetCommitmentV3(t, datadir.New(t.TempDir()), "mainnet", log.Root(), args...)
	}

	require.False(t, run(), "unset flag must leave COMMITMENT_V3 in charge")
	require.False(t, run("--"+ExperimentalCommitmentV3Flag.Name+"=false"))
	require.True(t, run("--"+ExperimentalCommitmentV3Flag.Name))
}

func TestSetCommitmentV3FollowsDatadir(t *testing.T) {
	t.Setenv("ERIGON_COMMITMENT_V3", "")
	t.Cleanup(statecfg.SetCommitmentV3(statecfg.DefaultCommitmentV3))
	legacyDirs, v3Dirs := datadirWith(t, "v2.0-commitment.0-1.kv"), datadirWith(t, "v3.0-commitment.0-1.kv")
	run := func(dirs datadir.Dirs, args ...string) bool {
		statecfg.SetCommitmentV3(statecfg.DefaultCommitmentV3)
		return runSetCommitmentV3(t, dirs, "mainnet", log.Root(), args...)
	}

	require.Equal(t, statecfg.DefaultCommitmentV3, run(datadir.New(t.TempDir())), "a fresh datadir must take the default")
	require.False(t, run(legacyDirs), "a datadir with legacy commitment files must use the legacy trie")
	require.True(t, run(v3Dirs), "a datadir with v3 commitment files must use the v3 trie")
	require.True(t, run(legacyDirs, "--"+ExperimentalCommitmentV3Flag.Name), "an explicit v3 choice must not be switched by the datadir")
	require.False(t, run(v3Dirs, "--"+ExperimentalCommitmentV3Flag.Name+"=false"), "an explicit legacy choice must not be switched by the datadir")

	t.Setenv("ERIGON_COMMITMENT_V3", "true")
	statecfg.SetCommitmentV3(true)
	require.True(t, runSetCommitmentV3(t, legacyDirs, "mainnet", log.Root()), "ERIGON_COMMITMENT_V3 must not be switched by the datadir")
	t.Setenv("ERIGON_COMMITMENT_V3", "false")
	statecfg.SetCommitmentV3(false)
	require.False(t, runSetCommitmentV3(t, v3Dirs, "mainnet", log.Root()), "ERIGON_COMMITMENT_V3=false must not be switched by the datadir")
}

func TestSetCommitmentV3WarnsOnLegacyDatadir(t *testing.T) {
	t.Setenv("ERIGON_COMMITMENT_V3", "")
	t.Cleanup(statecfg.SetCommitmentV3(statecfg.DefaultCommitmentV3))
	legacyDirs := datadirWith(t, "v2.0-commitment.0-1.kv")
	run := func(dirs datadir.Dirs, chain string, args ...string) (bool, string) {
		statecfg.SetCommitmentV3(statecfg.DefaultCommitmentV3)
		var logs strings.Builder
		logger := log.New()
		logger.SetHandler(log.StreamHandler(&logs, log.TerminalFormatNoColor()))
		v3 := runSetCommitmentV3(t, dirs, chain, logger, args...)
		return v3, logs.String()
	}
	const warning = "keeps the legacy commitment trie"

	v3, logs := run(legacyDirs, "sepolia")
	require.False(t, v3)
	require.Contains(t, logs, warning)
	quoteDatadir := func(path string) string {
		if runtime.GOOS == "windows" {
			return `"` + path + `"`
		}
		return "'" + strings.ReplaceAll(path, "'", "'\\''") + "'"
	}
	command := "erigon seg reset --datadir=" + quoteDatadir(legacyDirs.DataDir) + " --chain=sepolia"
	require.Contains(t, logs, "[commitment] to move this node to the v3 trie: stop erigon, run the command at the end of this line, then start erigon with the same flags; it downloads the v3 snapshots and executes from them: "+command)

	oddPathDirs := datadir.New(filepath.Join(t.TempDir(), "legacy $ ' datadir"))
	require.NoError(t, os.WriteFile(filepath.Join(oddPathDirs.SnapDomain, "v2.0-commitment.0-1.kv"), nil, 0o644))
	_, logs = run(oddPathDirs, "sepolia")
	command = "erigon seg reset --datadir=" + quoteDatadir(oddPathDirs.DataDir) + " --chain=sepolia"
	require.Contains(t, logs, command)

	v3, logs = run(legacyDirs, "dev")
	require.False(t, v3)
	require.Contains(t, logs, "--"+ExperimentalCommitmentV3Flag.Name+"=false")
	require.NotContains(t, logs, "seg reset", "a chain without published snapshots has no seg reset path")

	chaindataOnly := datadirWithState(t, commitment.KeyCommitmentState)
	v3, logs = run(chaindataOnly, "dev")
	require.False(t, v3, "a datadir with legacy commitment in chaindata only is not fresh")
	require.Contains(t, logs, warning)

	_, logs = run(legacyDirs, "sepolia", "--"+ExperimentalCommitmentV3Flag.Name+"=false")
	require.NotContains(t, logs, warning, "an explicit legacy choice must not warn")

	for _, tc := range []struct {
		name string
		env  string
		args []string
	}{
		{name: "remote preverified", env: snapcfg.RemotePreverifiedEnvKey},
		{name: "chain toml url", args: []string{"--" + SnapChainTomlURLFlag.Name + "=https://example.com/chain.toml"}},
		{name: "p2p manifest", args: []string{"--" + SnapP2PManifestFlag.Name}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.env != "" {
				t.Setenv(tc.env, "override")
			}
			_, logs := run(legacyDirs, "sepolia", tc.args...)
			require.NotContains(t, logs, "seg reset")
			require.Contains(t, logs, "snapshot list override must be removed")
		})
	}

	for _, dirs := range []datadir.Dirs{datadirWith(t), datadirWith(t, "v3.0-commitment.0-1.kv")} {
		v3, logs = run(dirs, "sepolia")
		require.True(t, v3, "a fresh or v3 datadir must use commitment v3")
		require.NotContains(t, logs, warning, dirs.DataDir)
	}
}

func TestSetCommitmentV3FollowsChaindata(t *testing.T) {
	t.Setenv("ERIGON_COMMITMENT_V3", "")
	t.Cleanup(statecfg.SetCommitmentV3(statecfg.DefaultCommitmentV3))
	run := func(dirs datadir.Dirs) bool {
		statecfg.SetCommitmentV3(statecfg.DefaultCommitmentV3)
		return runSetCommitmentV3(t, dirs, "mainnet", log.Root())
	}

	require.False(t, run(datadirWithState(t, commitment.KeyCommitmentState)), "a datadir with legacy commitment in chaindata only must use the legacy trie")
	require.True(t, run(datadirWithState(t, commitment.KeyCommitmentV3State)), "a datadir with v3 commitment in chaindata only must use the v3 trie")
}

func TestSetCommitmentV3RejectsInvalidEnv(t *testing.T) {
	if os.Getenv("ERIGON_INVALID_COMMITMENT_TEST") == "1" {
		dirs := datadirWith(t, "v2.0-commitment.0-1.kv")
		if os.Getenv("ERIGON_INVALID_COMMITMENT_FLAG") == "1" {
			runSetCommitmentV3(t, dirs, "mainnet", log.Root(), "--"+ExperimentalCommitmentV3Flag.Name+"=false")
		} else {
			runSetCommitmentV3(t, dirs, "mainnet", log.Root())
		}
		return
	}

	for _, withFlag := range []bool{false, true} {
		t.Run(fmt.Sprintf("with flag=%t", withFlag), func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSetCommitmentV3RejectsInvalidEnv$")
			cmd.Env = append(os.Environ(), "ERIGON_INVALID_COMMITMENT_TEST=1", "ERIGON_COMMITMENT_V3=0")
			if withFlag {
				cmd.Env = append(cmd.Env, "ERIGON_INVALID_COMMITMENT_FLAG=1")
			}
			output, err := cmd.CombinedOutput()
			require.Error(t, err)
			require.Contains(t, string(output), "ERIGON_COMMITMENT_V3=\"0\" is invalid; accepted values are true or false")
		})
	}
}

func TestSetCommitmentV3RejectsFlagEnvConflict(t *testing.T) {
	if flag := os.Getenv("ERIGON_COMMITMENT_CONFLICT_FLAG"); flag != "" {
		runSetCommitmentV3(t, datadirWith(t), "mainnet", log.Root(), "--"+ExperimentalCommitmentV3Flag.Name+"="+flag)
		return
	}

	for _, flag := range []bool{false, true} {
		t.Run(fmt.Sprintf("flag=%t", flag), func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSetCommitmentV3RejectsFlagEnvConflict$")
			cmd.Env = append(os.Environ(), fmt.Sprintf("ERIGON_COMMITMENT_CONFLICT_FLAG=%t", flag), fmt.Sprintf("ERIGON_COMMITMENT_V3=%t", !flag))
			output, err := cmd.CombinedOutput()
			require.Error(t, err)
			require.Contains(t, string(output), fmt.Sprintf("--%s=%t conflicts with ERIGON_COMMITMENT_V3=%t", ExperimentalCommitmentV3Flag.Name, flag, !flag))
		})
	}
}

func TestCheckCommitmentV3EnvNamesTheVariableRead(t *testing.T) {
	t.Setenv("COMMITMENT_V3", "0")
	require.ErrorContains(t, CheckCommitmentV3Env(), `COMMITMENT_V3="0" is invalid`)
	require.NotContains(t, CheckCommitmentV3Env().Error(), "ERIGON_COMMITMENT_V3")
}

func TestDisableBoolFlags_ExplicitFalse(t *testing.T) {
	run := func(args ...string) (ethconfig.Config, buildercfg.BuilderConfig) {
		txpoolDisable, proposingDisable, fakePoW := TxPoolDisableFlag, ProposingDisableFlag, FakePoWFlag
		var ethCfg ethconfig.Config
		var builderCfg buildercfg.BuilderConfig
		app := &cli.Command{
			Flags: []cli.Flag{&txpoolDisable, &proposingDisable, &fakePoW},
			Action: func(_ context.Context, cmd *cli.Command) error {
				setTxPool(cmd, t.TempDir(), &ethCfg)
				setEthash(cmd, t.TempDir(), &ethCfg)
				setBuilder(cmd, &builderCfg)
				return nil
			},
		}
		require.NoError(t, app.Run(context.Background(), append([]string{"test"}, args...)))
		return ethCfg, builderCfg
	}

	ethCfg, builderCfg := run()
	require.False(t, ethCfg.TxPool.Disable)
	require.True(t, builderCfg.EnabledPOS)
	require.Equal(t, ethashcfg.ModeNormal, ethCfg.Ethash.PowMode)

	ethCfg, builderCfg = run("--txpool.disable=false", "--proposer.disable=false", "--fakepow=false")
	require.False(t, ethCfg.TxPool.Disable)
	require.True(t, builderCfg.EnabledPOS)
	require.Equal(t, ethashcfg.ModeNormal, ethCfg.Ethash.PowMode)

	ethCfg, builderCfg = run("--txpool.disable", "--proposer.disable", "--fakepow")
	require.True(t, ethCfg.TxPool.Disable)
	require.False(t, builderCfg.EnabledPOS)
	require.Equal(t, ethashcfg.ModeFake, ethCfg.Ethash.PowMode)
}

func TestBALBatchPrefetchOffWithoutIOUring(t *testing.T) {
	prevDbg, prevMmap := dbg.BALBatchPrefetch, mmap.BatchPrefetch
	t.Cleanup(func() { dbg.BALBatchPrefetch, mmap.BatchPrefetch = prevDbg, prevMmap })

	dbg.BALBatchPrefetch, mmap.BatchPrefetch = true, true
	disableBALBatchPrefetchWithoutIOUring(true)
	require.True(t, dbg.BALBatchPrefetch && mmap.BatchPrefetch, "io_uring present: the prefetch stays on")

	disableBALBatchPrefetchWithoutIOUring(false)
	require.False(t, dbg.BALBatchPrefetch || mmap.BatchPrefetch, "no io_uring, on any platform: both flags go off")
}

// COMMITMENT_PARALLEL=false was the documented way back to the sequential trie, so setting it now warns too.
func TestWarnParallelCommitmentDeprecatedOnEnv(t *testing.T) {
	t.Setenv("COMMITMENT_PARALLEL", "false")
	var out strings.Builder
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&out, log.LogfmtFormat()))
	warnParallelCommitmentDeprecated(&cli.Command{}, logger)
	require.Contains(t, out.String(), "COMMITMENT_PARALLEL")
}

func TestIgnoredRetentionKeepsDefaultRegime(t *testing.T) {
	for _, tc := range []struct {
		name   string
		id     uint64
		engine bool
	}{
		{"engine", 1, true}, {"unsupported", 777777, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine, mode := CaplinUseEngineApiFlag, CaplinPruneModeFlag
			cmd := &cli.Command{Flags: []cli.Flag{&engine, &mode}, Action: func(_ context.Context, c *cli.Command) error {
				cfg := ethconfig.Config{NetworkID: tc.id}
				setCaplin(c, &cfg)
				require.NoError(t, applyCaplinRetentionFlags(c, &cfg))
				require.Equal(t, clparams.CaplinRetentionSourceDefault, cfg.CaplinConfig.RetentionSource)
				require.Equal(t, clparams.CaplinRetention{Mode: clparams.CaplinPruneModeSpec}, cfg.CaplinConfig.RequestedRetention)
				return nil
			}}
			args := []string{"erigon", "--caplin.prune.mode=archive"}
			if tc.engine {
				args = append(args, "--caplin.use-engine-api")
			}
			if err := cmd.Run(t.Context(), args); err != nil {
				t.Fatal(err)
			}
		})
	}
}
