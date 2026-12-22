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
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"

	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/eez/attester"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/l1"
	eezrpc "github.com/erigontech/erigon/eez/rpc"
	"github.com/erigontech/erigon/node"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

var attesterFlags = slices.Concat([]cli.Flag{
	&cli.StringFlag{Name: "listen", Usage: "host:port the prover listens on", Value: "127.0.0.1:50061"},
	&cli.StringFlag{Name: "chain", Usage: "Genesis file of the L2, whose config section sets its chain rules", Required: true},
	&cli.StringFlag{Name: eez.L1RPCFlag.Name, Usage: "JSON-RPC endpoint of the L1 node showing the block the rollup is settled at", Required: true},
	&eez.L1ChainIDFlag, &eez.RegistryFlag, &eez.RegistryDeployBlockFlag, &eez.RollupIDFlag, &eez.L1BlockTimeFlag, &eez.L2BlockTimeFlag,
	&cli.StringFlag{Name: "proofsystem", Usage: "L1 address of the proof system the attestations are for", Required: true},
	&cli.StringFlag{Name: "vkey", Usage: "The proof system's verification key in the rollup manager, 32 bytes hex", Required: true},
	&cli.StringFlag{Name: "keyfile", Usage: "File holding the attester's private key, 64 hex characters, accessible to its owner only; required but with --shadow"},
	&cli.StringFlag{Name: "attester.address", Usage: "Address of the attester key; required but with --shadow"},
	&cli.BoolFlag{Name: "shadow", Usage: "Validate and log the windows without a key, signing none"},
	&cli.Uint64Flag{Name: "max.blocks", Usage: "Most unproved blocks a session holds, and most blocks of a window", Value: attester.DefaultLimits.Blocks},
	&cli.Uint64Flag{Name: "max.bytes", Usage: "Most bytes of unproved blocks and witnesses a session holds, and of a window", Value: attester.DefaultLimits.Bytes},
	&cli.Uint64Flag{Name: "max.witnessitems", Usage: "Most witness items of unproved blocks a session holds, and of a window", Value: attester.DefaultLimits.WitnessItems},
	&cli.IntFlag{Name: "max.sessions", Usage: "Most sessions held, bound to a stream or retained for Resume", Value: attester.DefaultLimits.Sessions},
	&cli.Uint64Flag{Name: "max.sessions.size", Usage: "Most bytes of blocks and witnesses all sessions hold", Value: attester.DefaultLimits.SessionsSize},
	&cli.DurationFlag{Name: "retain", Usage: "How long a session is retained for Resume after its stream ends", Value: attester.DefaultLimits.Retain},
	&cli.IntFlag{Name: "workers", Usage: "Most blocks executed at once", Value: attester.DefaultLimits.Workers},
	&cli.DurationFlag{Name: "idle", Usage: "Longest wait for a client to send a frame or read a reply", Value: attester.DefaultLimits.Idle},
	&cli.DurationFlag{Name: "timeout", Usage: "Longest validation of a block, or finalization of a window", Value: attester.DefaultLimits.Request},
	&cli.IntFlag{Name: "max.streams", Usage: "Most streams open at once", Value: attester.DefaultAdmission.Streams},
	&cli.IntFlag{Name: "max.clientstreams", Usage: "Most streams a client with a certificate opens at once", Value: attester.DefaultAdmission.ClientStreams},
	&cli.IntFlag{Name: "rate.streams", Usage: "Most streams a client with a certificate opens per second", Value: attester.DefaultAdmission.StreamRate},
	&cli.IntFlag{Name: "rate.malformed", Usage: "Most malformed requests a client sends per minute before its streams end", Value: attester.DefaultAdmission.Malformed},
	&cli.DurationFlag{Name: "ban", Usage: "How long a client with a certificate is banned after too many malformed requests", Value: attester.DefaultAdmission.Ban},
	&cli.StringFlag{Name: "tls.cert", Usage: "PEM certificate the prover serves; required with --tls.key and --tls.cacert to listen beyond loopback"},
	&cli.StringFlag{Name: "tls.key", Usage: "PEM private key of --tls.cert"},
	&cli.StringFlag{Name: "tls.cacert", Usage: "PEM file of the authorities signing the clients' certificates, which the prover requires of every client and trusts with its availability"},
	&cli.StringFlag{Name: "rpc", Usage: "Loopback host:port of the JSON-RPC server, over HTTP and WebSocket, serving eez_attesterStatus and the eez event stream; none when empty"},
}, utils.MetricFlags)

// runAttester serves prove.v1.Prover/ProveStream for the configured rollup
// and proof system until interrupted or terminated.
func runAttester(ctx context.Context, cmd *cli.Command) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first signal, a second one kills the process.
	context.AfterFunc(ctx, stop)
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlInfo, log.StderrHandler))
	var events *eezrpc.Events
	if cmd.String("rpc") != "" {
		events = eezrpc.TapEvents(log.Root())
	}
	cfg, err := attesterConfig(cmd)
	if err != nil {
		return err
	}
	endpoint, err := attester.NewEndpoint(attesterEndpoint(cmd))
	if err != nil {
		return err
	}
	l1Node, err := l1.DialRPC(ctx, cmd.String(eez.L1RPCFlag.Name), cfg.Logger)
	if err != nil {
		return err
	}
	defer l1Node.Close()
	cfg.L1 = l1Node
	svc, err := attester.New(ctx, *cfg)
	if err != nil {
		return err
	}
	if cmd.Bool(utils.MetricsEnabledFlag.Name) {
		metrics.Setup(net.JoinHostPort(cmd.String(utils.MetricsHTTPFlag.Name), fmt.Sprint(cmd.Uint(utils.MetricsPortFlag.Name))), cfg.Logger)
	}
	if events != nil {
		api := eezrpc.NewAPI()
		api.AttachAttester(svc)
		api.AttachEvents(events)
		if err := serveRPC(ctx, cmd.String("rpc"), api, cfg.Logger); err != nil {
			return err
		}
	}
	lis, err := endpoint.Listen(ctx)
	if err != nil {
		return err
	}
	return endpoint.Serve(ctx, svc, lis)
}

// serveRPC serves api over HTTP and WebSocket at addr, in clear and to any
// caller, thus on loopback only, until ctx ends.
func serveRPC(ctx context.Context, addr string, api *eezrpc.API, logger log.Logger) error {
	local, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		return fmt.Errorf("--rpc: %w", err)
	}
	if !local.IP.IsLoopback() {
		return fmt.Errorf("--rpc: %s is not a loopback address", local)
	}
	srv := rpc.NewServer(1, false, false, false, logger, 0)
	if err := srv.RegisterAPI(api.API()); err != nil {
		return err
	}
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", local.String())
	if err != nil {
		srv.Stop()
		return fmt.Errorf("--rpc: %w", err)
	}
	ws := srv.WebsocketHandler(nil, nil, false, logger)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			ws.ServeHTTP(w, r)
			return
		}
		srv.ServeHTTP(w, r)
	})
	// The host check keeps out a web page whose name was made to resolve here.
	hs, _, err := node.StartHTTPEndpoint("", &node.HttpEndpointConfig{Timeouts: rpccfg.DefaultHTTPTimeouts, Listener: lis},
		node.NewHTTPHandlerStack(handler, nil, []string{"localhost"}, false, false, 0, false))
	if err != nil {
		return err
	}
	context.AfterFunc(ctx, func() {
		_ = hs.Close()
		srv.Stop()
	})
	logger.Info("[eez] attester JSON-RPC listening", "addr", lis.Addr())
	return nil
}

func attesterEndpoint(cmd *cli.Command) attester.EndpointConfig {
	return attester.EndpointConfig{
		Listen: cmd.String("listen"),
		CACert: cmd.String("tls.cacert"),
		Cert:   cmd.String("tls.cert"),
		Key:    cmd.String("tls.key"),
		Admission: attester.Admission{
			Streams:       cmd.Int("max.streams"),
			ClientStreams: cmd.Int("max.clientstreams"),
			StreamRate:    cmd.Int("rate.streams"),
			Malformed:     cmd.Int("rate.malformed"),
			Ban:           cmd.Duration("ban"),
		},
	}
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
	if _, ok := genesis.Config.L2.(*config.L2Config); !ok {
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
		ProofSystem: proofSystem,
		VKey:        common.BytesToHash(vkey),
		Shadow:      cmd.Bool("shadow"),
		Limits: attester.Limits{
			Blocks:       cmd.Uint64("max.blocks"),
			Bytes:        cmd.Uint64("max.bytes"),
			WitnessItems: cmd.Uint64("max.witnessitems"),
			Sessions:     cmd.Int("max.sessions"),
			SessionsSize: cmd.Uint64("max.sessions.size"),
			Retain:       cmd.Duration("retain"),
			Workers:      cmd.Int("workers"),
			Idle:         cmd.Duration("idle"),
			Request:      cmd.Duration("timeout"),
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
