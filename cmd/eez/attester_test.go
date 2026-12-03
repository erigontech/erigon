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

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/attester"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/prove/provepb"
)

// devnetAttesterKey is Hardhat development account 1, the eez-rollup0
// devnet's proof signer key; for private networks only.
const (
	devnetAttesterKey  = "59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d"
	devnetAttesterAddr = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8"
)

// attesterArgs writes a devnet genesis and key file and returns the flags
// of an attester for them, with extra appended.
func attesterArgs(t *testing.T, keyMode os.FileMode, extra ...string) []string {
	t.Helper()
	dir := t.TempDir()
	config, err := os.ReadFile("../../eez/testdata/windows/captured-devnet-mixed-774/chain-config.json")
	require.NoError(t, err)
	genesis, err := json.Marshal(map[string]any{"config": json.RawMessage(config), "gasLimit": "0x1c9c380", "difficulty": "0x0", "alloc": map[string]any{}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "genesis.json"), genesis, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "key"), []byte(devnetAttesterKey), keyMode))
	return append([]string{
		"eez", "attester",
		"--chain", filepath.Join(dir, "genesis.json"),
		"--eez.l1.chainid", "7331", "--eez.registry", "0x5fbdb2315678afecb367f032d93f642f64180aa3", "--eez.rollupid", "1",
		"--eez.l1.blocktime", "12s", "--eez.l2.blocktime", "2s",
		"--proofsystem", "0xe7f1725E7734CE288F8367e1Bb143E90bb3F0512",
		"--vkey", "0x00000000000000000000000070997970c51812dc3a010c7d01b50e0d17dc79c8",
		"--keyfile", filepath.Join(dir, "key"),
	}, extra...)
}

func attesterApp(action cli.ActionFunc) *cli.Command {
	return &cli.Command{Name: "eez", Commands: []*cli.Command{{Name: "attester", Flags: attesterFlags, Action: action}}}
}

func TestAttesterConfig(t *testing.T) {
	var (
		got error
		cfg *attester.Config
	)
	run := func(args []string) {
		got = attesterApp(func(_ context.Context, cmd *cli.Command) error {
			var err error
			cfg, err = attesterConfig(cmd)
			return err
		}).Run(t.Context(), args)
	}
	run(attesterArgs(t, 0o600, "--attester.address", devnetAttesterAddr))
	require.NoError(t, got)
	require.Equal(t, uint64(1), cfg.RollupID)
	require.Equal(t, common.HexToAddress(devnetAttesterAddr), cfg.Attester)
	require.Equal(t, uint64(6290), cfg.Chain.ChainID.Uint64())
	require.Equal(t, uint64(30_000_000), cfg.Chain.L2.(*config.L2Config).BlockGasLimit)
	if runtime.GOOS != "windows" {
		run(attesterArgs(t, 0o644, "--attester.address", devnetAttesterAddr))
		require.ErrorContains(t, got, "accessible to other users")
	}
	run(attesterArgs(t, 0o600, "--attester.address", devnetAttesterAddr, "--vkey", "0x01"))
	require.ErrorContains(t, got, "--vkey must be 32 bytes")
	run(attesterArgs(t, 0o600, "--attester.address", "0x3C44CdDdB6a900fa2b585dd299e03d12FA4293BC"))
	require.NoError(t, got, "the key is checked against the address when the service starts")
}

// TestAttesterConfigReadsL2Section starts from a genesis whose config already
// has an l2 section, with a field no attester flag sets.
func TestAttesterConfigReadsL2Section(t *testing.T) {
	args := attesterArgs(t, 0o600, "--attester.address", devnetAttesterAddr)
	path := args[slices.Index(args, "--chain")+1]
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var genesis map[string]any
	require.NoError(t, json.Unmarshal(raw, &genesis))
	genesis["config"].(map[string]any)["l2"] = &config.L2Config{
		RollupID: 1, L1ChainID: 7331, Registry: common.HexToAddress("0x5fbdb2315678afecb367f032d93f642f64180aa3"),
		RegistryDeployBlock: 7, BlockInterval: 2, L1BlockTime: 12, BlockGasLimit: 30_000_000,
	}
	raw, err = json.Marshal(genesis)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0o644))

	require.NoError(t, attesterApp(func(_ context.Context, cmd *cli.Command) error {
		cfg, err := attesterConfig(cmd)
		if err != nil {
			return err
		}
		require.Equal(t, uint64(7), cfg.Chain.L2.(*config.L2Config).RegistryDeployBlock)
		return nil
	}).Run(t.Context(), args))
}

// TestAttesterServes runs the command: it serves ProveStream, refuses a key
// that is not the attester's, and stops on SIGTERM, or with its context where
// a process cannot signal itself.
func TestAttesterServes(t *testing.T) {
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())

	err = attesterApp(runAttester).Run(t.Context(), attesterArgs(t, 0o600, "--attester.address", "0x3C44CdDdB6a900fa2b585dd299e03d12FA4293BC", "--listen", addr))
	require.ErrorContains(t, err, "not the attester")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	args := attesterArgs(t, 0o600, "--attester.address", devnetAttesterAddr, "--listen", addr)
	done := make(chan error, 1)
	go func() { done <- attesterApp(runAttester).Run(ctx, args) }()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	var reply *provepb.ServerFrame
	require.Eventually(t, func() bool {
		s, err := provepb.NewProverClient(conn).ProveStream(ctx)
		if err != nil {
			return false
		}
		if s.Send(&provepb.ClientFrame{RequestId: 1, Kind: &provepb.ClientFrame_Begin{Begin: &provepb.Begin{RollupId: 2}}}) != nil {
			return false
		}
		reply, err = s.Recv()
		return err == nil
	}, 10*time.Second, 50*time.Millisecond)
	require.Equal(t, int32(codes.Unimplemented), reply.GetRejected().GetCode(), fmt.Sprint(reply))
	// An open stream would hold the stop for stopTimeout.
	require.NoError(t, conn.Close())
	if runtime.GOOS == "windows" {
		cancel()
	} else {
		self, err := os.FindProcess(os.Getpid())
		require.NoError(t, err)
		require.NoError(t, self.Signal(syscall.SIGTERM))
	}
	require.NoError(t, <-done)
}
