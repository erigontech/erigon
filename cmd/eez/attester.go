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
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/urfave/cli/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/eez/attester"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
)

var attesterFlags = []cli.Flag{
	&cli.StringFlag{Name: "listen", Usage: "host:port the prover listens on", Value: "127.0.0.1:50061"},
	&cli.StringFlag{Name: "chain", Usage: "Genesis file of the L2, whose config section sets its chain rules", Required: true},
	&cli.StringFlag{Name: eez.L1RPCFlag.Name, Usage: "JSON-RPC endpoint of the L1 node showing the block the rollup is settled at", Required: true},
	&eez.L1ChainIDFlag, &eez.RegistryFlag, &eez.RegistryDeployBlockFlag, &eez.RollupIDFlag, &eez.L1BlockTimeFlag, &eez.L2BlockTimeFlag,
	&cli.StringFlag{Name: "proofsystem", Usage: "L1 address of the proof system the attestations are for", Required: true},
	&cli.StringFlag{Name: "vkey", Usage: "The proof system's verification key in the rollup manager, 32 bytes hex", Required: true},
	&cli.StringFlag{Name: "keyfile", Usage: "File holding the attester's private key, 64 hex characters, accessible to its owner only; required but with --shadow"},
	&cli.StringFlag{Name: "attester.address", Usage: "Address of the attester key; required but with --shadow"},
	&cli.BoolFlag{Name: "shadow", Usage: "Validate and log the windows without a key, signing none"},
	&cli.Uint64Flag{Name: "max.blocks", Usage: "Most blocks a session validates", Value: attester.DefaultLimits.Blocks},
	&cli.Uint64Flag{Name: "max.bytes", Usage: "Most bytes of blocks and witnesses a session takes", Value: attester.DefaultLimits.Bytes},
	&cli.Uint64Flag{Name: "max.witnessitems", Usage: "Most witness items a session takes", Value: attester.DefaultLimits.WitnessItems},
	&cli.DurationFlag{Name: "idle", Usage: "Longest wait for a client to send a frame or read a reply", Value: attester.DefaultLimits.Idle},
	&cli.DurationFlag{Name: "timeout", Usage: "Longest validation of a block, or finalization of a window", Value: attester.DefaultLimits.Request},
	&cli.IntFlag{Name: "max.streams", Usage: "Most streams open at once", Value: attester.DefaultAdmission.Streams},
	&cli.IntFlag{Name: "rate.streams", Usage: "Most streams a client opens per second", Value: attester.DefaultAdmission.StreamRate},
	&cli.IntFlag{Name: "rate.malformed", Usage: "Most malformed requests a client sends per minute before it is banned", Value: attester.DefaultAdmission.Malformed},
	&cli.DurationFlag{Name: "ban", Usage: "How long a client is banned", Value: attester.DefaultAdmission.Ban},
	&cli.StringFlag{Name: "metrics", Usage: "host:port serving Prometheus metrics at /debug/metrics/prometheus; none when empty"},
	&cli.StringFlag{Name: "tls.cert", Usage: "PEM certificate the prover serves; required with --tls.key and --tls.cacert to listen beyond loopback"},
	&cli.StringFlag{Name: "tls.key", Usage: "PEM private key of --tls.cert"},
	&cli.StringFlag{Name: "tls.cacert", Usage: "PEM file of the authorities signing the clients' certificates, which the prover requires of every client"},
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
	node, err := l1.DialRPC(ctx, cmd.String(eez.L1RPCFlag.Name), cfg.Logger)
	if err != nil {
		return err
	}
	defer node.Close()
	id, err := node.ChainID(ctx)
	if err != nil {
		return fmt.Errorf("--%s: %w", eez.L1RPCFlag.Name, err)
	}
	if want := cfg.Chain.L2.(*config.L2Config).L1ChainID; id != want {
		return fmt.Errorf("--%s is chain %d, not the L1 %d", eez.L1RPCFlag.Name, id, want)
	}
	cfg.L1 = node
	svc, err := attester.New(*cfg)
	if err != nil {
		return err
	}
	if addr := cmd.String("metrics"); addr != "" {
		metrics.Setup(addr, cfg.Logger)
	}
	addr, creds, err := transport(cmd)
	if err != nil {
		return err
	}
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr.String())
	if err != nil {
		return err
	}
	opts := svc.ServerOptions()
	if creds != nil {
		opts = append(opts, grpc.Creds(creds))
	}
	server := grpc.NewServer(opts...)
	svc.Register(server)
	go func() {
		<-ctx.Done()
		stop() // a second signal kills the process
		// GracefulStop waits for every stream, idle ones included.
		defer time.AfterFunc(stopTimeout, server.Stop).Stop()
		server.GracefulStop()
	}()
	cfg.Logger.Info("[eez] attester listening", "event", "eez.proof_signer.listening", "addr", lis.Addr(), "rollup", cfg.RollupID,
		"proofSystem", cfg.ProofSystem, "attester", cfg.Attester, "shadow", cfg.Shadow)
	if err := server.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

// transport returns the address the prover listens on and its credentials,
// nil for plaintext. Beyond loopback a route must be confidential and both
// its ends authenticated (Rollup0 §6.2).
func transport(cmd *cli.Command) (*net.TCPAddr, credentials.TransportCredentials, error) {
	addr, err := net.ResolveTCPAddr("tcp", cmd.String("listen"))
	if err != nil {
		return nil, nil, fmt.Errorf("--listen: %w", err)
	}
	ca, cert, key := cmd.String("tls.cacert"), cmd.String("tls.cert"), cmd.String("tls.key")
	if !addr.IP.IsLoopback() && (ca == "" || cert == "" || key == "") {
		return nil, nil, fmt.Errorf("--listen %s is not a loopback address: --tls.cert, --tls.key and --tls.cacert are required", addr)
	}
	creds, err := grpcutil.TLS(ca, cert, key)
	if err != nil {
		return nil, nil, fmt.Errorf("--tls: %w", err)
	}
	return addr, creds, nil
}

func attesterConfig(cmd *cli.Command) (*attester.Config, error) {
	genesis, err := utils.ReadGenesisFile(cmd.String("chain"))
	if err != nil {
		return nil, fmt.Errorf("--chain: %w", err)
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
	vkey, err := hexutil.Decode(cmd.String("vkey"))
	if err != nil || len(vkey) != 32 {
		return nil, fmt.Errorf("--vkey must be 32 bytes hex")
	}
	cfg := &attester.Config{
		Chain:       genesis.Config,
		RollupID:    section.RollupID,
		ProofSystem: proofSystem,
		VKey:        common.BytesToHash(vkey),
		Shadow:      cmd.Bool("shadow"),
		Limits: attester.Limits{
			Blocks:       cmd.Uint64("max.blocks"),
			Bytes:        cmd.Uint64("max.bytes"),
			WitnessItems: cmd.Uint64("max.witnessitems"),
			Idle:         cmd.Duration("idle"),
			Request:      cmd.Duration("timeout"),
		},
		Admission: attester.Admission{
			Streams:    int(cmd.Int("max.streams")),
			StreamRate: int(cmd.Int("rate.streams")),
			Malformed:  int(cmd.Int("rate.malformed")),
			Ban:        cmd.Duration("ban"),
		},
		Logger: log.Root(),
	}
	if cfg.Shadow {
		for _, name := range []string{"keyfile", "attester.address"} {
			if cmd.String(name) != "" {
				return nil, fmt.Errorf("--%s with --shadow, which signs nothing", name)
			}
		}
		return cfg, nil
	}
	if cfg.Attester, err = addr("attester.address"); err != nil {
		return nil, err
	}
	if cfg.Key, err = eez.LoadKey(cmd.String("keyfile")); err != nil {
		// The error names the file, never its contents.
		return nil, fmt.Errorf("--keyfile: %w", err)
	}
	return cfg, nil
}
