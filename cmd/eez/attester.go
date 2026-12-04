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
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/urfave/cli/v3"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/eez/attester"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/execution/types"
)

var attesterFlags = []cli.Flag{
	&cli.StringFlag{Name: "listen", Usage: "host:port the prover listens on", Value: "127.0.0.1:50061"},
	&cli.StringFlag{Name: "chain", Usage: "Genesis file of the L2, whose config section sets its chain rules", Required: true},
	&eez.L1ChainIDFlag, &eez.RegistryFlag, &eez.RegistryDeployBlockFlag, &eez.RollupIDFlag, &eez.L1BlockTimeFlag, &eez.L2BlockTimeFlag,
	&cli.StringFlag{Name: "proofsystem", Usage: "L1 address of the proof system the attestations are for", Required: true},
	&cli.StringFlag{Name: "vkey", Usage: "The proof system's verification key in the rollup manager, 32 bytes hex", Required: true},
	&cli.StringFlag{Name: "keyfile", Usage: "File holding the attester's private key, 64 hex characters, accessible to its owner only", Required: true},
	&cli.StringFlag{Name: "attester.address", Usage: "Address of the attester key", Required: true},
	&cli.Uint64Flag{Name: "max.blocks", Usage: "Most blocks a session validates", Value: attester.DefaultLimits.Blocks},
	&cli.Uint64Flag{Name: "max.bytes", Usage: "Most bytes of blocks and witnesses a session takes", Value: attester.DefaultLimits.Bytes},
	&cli.Uint64Flag{Name: "max.witnessitems", Usage: "Most witness items a session takes", Value: attester.DefaultLimits.WitnessItems},
	&cli.DurationFlag{Name: "idle", Usage: "Longest wait for a client to send a frame or read a reply", Value: attester.DefaultLimits.Idle},
	&cli.DurationFlag{Name: "timeout", Usage: "Longest validation of a block, or finalization of a window", Value: attester.DefaultLimits.Request},
}

// stopTimeout bounds the wait for open streams when the command stops.
const stopTimeout = 5 * time.Second

// runAttester serves prove.v1.Prover/ProveStream for the configured rollup
// and proof system until interrupted or terminated.
func runAttester(ctx context.Context, cmd *cli.Command) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))
	cfg, err := attesterConfig(cmd)
	if err != nil {
		return err
	}
	svc, err := attester.New(*cfg)
	if err != nil {
		return err
	}
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cmd.String("listen"))
	if err != nil {
		return err
	}
	server := grpc.NewServer(svc.ServerOptions()...)
	svc.Register(server)
	go func() {
		<-ctx.Done()
		stop() // a second signal kills the process
		// GracefulStop waits for every stream, idle ones included.
		defer time.AfterFunc(stopTimeout, server.Stop).Stop()
		server.GracefulStop()
	}()
	cfg.Logger.Info("[eez] attester listening", "event", "eez.attester.listening", "addr", lis.Addr(), "rollup", cfg.RollupID,
		"proofSystem", cfg.ProofSystem, "attester", cfg.Attester)
	if err := server.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

func attesterConfig(cmd *cli.Command) (*attester.Config, error) {
	raw, err := os.ReadFile(cmd.String("chain"))
	if err != nil {
		return nil, err
	}
	var genesis types.Genesis
	if err := json.Unmarshal(raw, &genesis); err != nil {
		return nil, fmt.Errorf("--chain: %w", err)
	}
	if genesis.Config == nil {
		return nil, errors.New("--chain: no config section")
	}
	// The chain config does not read an eez-rollupX genesis's rule set, so
	// the flags would make it a Rollup0 chain.
	var rollupX struct {
		Config struct {
			RollupX json.RawMessage `json:"rollupX"`
		} `json:"config"`
	}
	_ = json.Unmarshal(raw, &rollupX) // raw decoded as a genesis above
	if r := rollupX.Config.RollupX; r != nil && string(r) != "null" {
		return nil, errors.New("--chain: an eez-rollupX genesis; the attester verifies Rollup0 windows")
	}
	l2, err := eez.L2FlagsFromCLI(cmd)
	if err != nil {
		return nil, err
	}
	eez.Register()
	if err := genesis.Config.ResolveL2(); err != nil {
		return nil, fmt.Errorf("--chain: %w", err)
	}
	if genesis.Config.L2 != nil {
		// Unlike erigon init, the attester does not rewrite the chain's own section.
		err = l2.Check(genesis.Config)
	} else {
		err = l2.ApplyGenesis(genesis.Config, genesis.GasLimit)
	}
	if err != nil {
		return nil, err
	}
	section, ok := genesis.Config.L2.(*config.L2Config)
	if !ok {
		return nil, fmt.Errorf("--chain: no EEZ l2 section, and the flags write none")
	}
	addr := func(name string) (common.Address, error) {
		s := cmd.String(name)
		if !common.IsHexAddress(s) {
			return common.Address{}, fmt.Errorf("--%s %q is not an address", name, s)
		}
		return common.HexToAddress(s), nil
	}
	proofSystem, err := addr("proofsystem")
	if err != nil {
		return nil, err
	}
	att, err := addr("attester.address")
	if err != nil {
		return nil, err
	}
	vkey, err := hexutil.Decode(cmd.String("vkey"))
	if err != nil || len(vkey) != 32 {
		return nil, fmt.Errorf("--vkey must be 32 bytes hex")
	}
	key, err := eez.LoadKey(cmd.String("keyfile"))
	if err != nil {
		// The error names the file, never its contents.
		return nil, fmt.Errorf("--keyfile: %w", err)
	}
	return &attester.Config{
		Chain:       genesis.Config,
		RollupID:    section.RollupID,
		ProofSystem: proofSystem,
		VKey:        common.BytesToHash(vkey),
		Key:         key,
		Attester:    att,
		Limits: attester.Limits{
			Blocks:       cmd.Uint64("max.blocks"),
			Bytes:        cmd.Uint64("max.bytes"),
			WitnessItems: cmd.Uint64("max.witnessitems"),
			Idle:         cmd.Duration("idle"),
			Request:      cmd.Duration("timeout"),
		},
		Logger: log.Root(),
	}, nil
}
