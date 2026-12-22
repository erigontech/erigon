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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/freeport"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/attester"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/l1test"
	"github.com/erigontech/erigon/eez/l1/recording"
	"github.com/erigontech/erigon/eez/networks"
	"github.com/erigontech/erigon/eez/prove"
	"github.com/erigontech/erigon/eez/prove/provepb"
	eezrpc "github.com/erigontech/erigon/eez/rpc"
	erigonrpc "github.com/erigontech/erigon/rpc"
)

// devnetAttesterKey is Hardhat development account 1, the eez-rollup0
// devnet's proof signer key; for private networks only.
const (
	devnetAttesterKey  = "59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d"
	devnetAttesterAddr = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8"
)

// attesterArgs writes a devnet genesis and key file and returns the flags
// of an attester for them, reading an L1 of chain 7331, with extra appended.
func attesterArgs(t *testing.T, keyMode os.FileMode, extra ...string) []string {
	t.Helper()
	chain, err := recording.NewMemoryChain(7331, &recording.Block{Header: l1.Header{Hash: common.Hash{0x1}}})
	require.NoError(t, err)
	rpcServer, err := l1test.NewServer(chain, log.New())
	require.NoError(t, err)
	node := httptest.NewServer(rpcServer)
	t.Cleanup(func() {
		node.Close()
		rpcServer.Stop()
	})
	dir := t.TempDir()
	config, err := os.ReadFile("../../eez/testdata/windows/captured-devnet-mixed-774/chain-config.json")
	require.NoError(t, err)
	genesis, err := json.Marshal(map[string]any{"config": json.RawMessage(config), "gasLimit": "0x1c9c380", "difficulty": "0x0", "alloc": map[string]any{}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "genesis.json"), genesis, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "key"), []byte(devnetAttesterKey), keyMode))
	return append([]string{
		"eez", "attester",
		"--eez.l1.rpc", node.URL,
		"--chain", filepath.Join(dir, "genesis.json"),
		"--eez.l1.chainid", "7331", "--eez.registry", "0x5fbdb2315678afecb367f032d93f642f64180aa3", "--eez.rollupid", "1",
		"--eez.l1.blocktime", "12s", "--eez.l2.blocktime", "2s",
		"--proofsystem", "0xe7f1725E7734CE288F8367e1Bb143E90bb3F0512",
		"--vkey", "0x00000000000000000000000070997970c51812dc3a010c7d01b50e0d17dc79c8",
		"--keyfile", filepath.Join(dir, "key"),
	}, extra...)
}

// attesterApp runs on copies of the flags: a flag stays set across runs.
func attesterApp(action cli.ActionFunc) *cli.Command {
	flags := make([]cli.Flag, len(attesterFlags))
	for i, f := range attesterFlags {
		c := reflect.New(reflect.TypeOf(f).Elem())
		c.Elem().Set(reflect.ValueOf(f).Elem())
		flags[i] = c.Interface().(cli.Flag)
	}
	return &cli.Command{Name: "eez", Commands: []*cli.Command{{Name: "attester", Flags: flags, Action: action}}}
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
	require.Equal(t, uint64(1), cfg.Chain.L2.(*config.L2Config).RollupID)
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
	run(attesterArgs(t, 0o600))
	require.ErrorContains(t, got, "--attester.address")
	run(attesterArgs(t, 0o600, "--shadow"))
	require.ErrorContains(t, got, "--keyfile with --shadow")
	args := attesterArgs(t, 0o600, "--shadow")
	i := slices.Index(args, "--keyfile")
	run(slices.Delete(args, i, i+2))
	require.NoError(t, got)
	require.Nil(t, cfg.Key)
	require.True(t, cfg.Shadow)

	args = attesterArgs(t, 0o600, "--attester.address", devnetAttesterAddr)
	chain := slices.Index(args, "--chain") + 1
	path := args[chain]
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var genesis map[string]any
	require.NoError(t, json.Unmarshal(raw, &genesis))
	genesis["config"].(map[string]any)["rollupX"] = nil
	raw, err = json.Marshal(genesis)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0o644))
	run(args)
	require.NoError(t, got, "a null rollupX section is none")
	args[chain] = "../../eez/networks/chiado-699169-genesis.json"
	run(args)
	require.ErrorContains(t, got, "eez-rollupX")
}

// TestAttesterConfigL2Section starts from a genesis whose config already has
// an l2 section: no chain flag is needed, and one may not differ from it.
func TestAttesterConfigL2Section(t *testing.T) {
	args := attesterArgs(t, 0o600, "--attester.address", devnetAttesterAddr)
	chainFlags := slices.Index(args, "--eez.l1.chainid")
	path := args[slices.Index(args, "--chain")+1]
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var genesis map[string]any
	require.NoError(t, json.Unmarshal(raw, &genesis))
	l2 := networks.Devnet.Genesis().Config.L2
	genesis["config"].(map[string]any)["l2"] = l2
	raw, err = json.Marshal(genesis)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0o644))

	flagless := slices.Delete(slices.Clone(args), chainFlags, slices.Index(args, "--proofsystem"))
	for name, tc := range map[string]struct {
		args []string
		err  string
	}{
		"no chain flags":  {args: flagless},
		"the same values": {args: args},
		"another rollup":  {args: append(slices.Clone(flagless), "--eez.rollupid", "2"), err: "--eez.rollupid differ"},
		"another registry": {
			args: append(slices.Clone(flagless), "--eez.registry", "0xe7f1725E7734CE288F8367e1Bb143E90bb3F0512"),
			err:  "--eez.registry differ",
		},
		"another deploy block": {
			args: append(slices.Clone(flagless), "--eez.registry.deployblock", fmt.Sprint(l2.(*config.L2Config).RegistryDeployBlock+1)),
			err:  "--eez.registry.deployblock differ",
		},
	} {
		t.Run(name, func(t *testing.T) {
			var cfg *attester.Config
			err := attesterApp(func(_ context.Context, cmd *cli.Command) (err error) {
				cfg, err = attesterConfig(cmd)
				return err
			}).Run(t.Context(), tc.args)
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, l2, cfg.Chain.L2)
		})
	}
}

// freeAddr is a local address nothing listens on.
func freeAddr(t *testing.T) string {
	t.Helper()
	port, err := freeport.NextFreePort()
	require.NoError(t, err)
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
}

// TestAttesterServes runs the command: it serves ProveStream, refuses a key
// that is not the attester's, and stops on SIGTERM, or with its context where
// a process cannot signal itself.
func TestAttesterServes(t *testing.T) {
	addr := freeAddr(t)

	err := attesterApp(runAttester).Run(t.Context(), attesterArgs(t, 0o600, "--attester.address", "0x3C44CdDdB6a900fa2b585dd299e03d12FA4293BC", "--listen", addr))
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
		conn.ResetConnectBackoff()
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

// TestAttesterServesStatus: with --rpc the command serves eez_attesterStatus
// over HTTP and the event stream over WebSocket.
func TestAttesterServesStatus(t *testing.T) {
	addr, rpcAddr := freeAddr(t), freeAddr(t)
	ctx, cancel := context.WithCancel(t.Context())
	args := attesterArgs(t, 0o600, "--attester.address", devnetAttesterAddr, "--listen", addr, "--rpc", rpcAddr)
	done := make(chan error, 1)
	go func() { done <- attesterApp(runAttester).Run(ctx, args) }()
	defer func() {
		cancel()
		require.NoError(t, <-done)
	}()
	client, err := erigonrpc.DialContext(ctx, "http://"+rpcAddr, log.New())
	require.NoError(t, err)
	defer client.Close()
	var status eezrpc.AttesterStatus
	require.Eventually(t, func() bool { return client.CallContext(ctx, &status, "eez_attesterStatus") == nil }, 10*time.Second, 50*time.Millisecond)
	require.Equal(t, common.HexToAddress("0xe7f1725E7734CE288F8367e1Bb143E90bb3F0512"), status.ProofSystem)
	require.Equal(t, common.HexToAddress(devnetAttesterAddr), *status.Attester)
	require.Equal(t, hexutil.Uint64(1), status.RollupID)
	require.False(t, status.Shadow)
	require.Nil(t, status.LastWindow)

	ws, err := erigonrpc.DialWebsocket(ctx, "ws://"+rpcAddr, "", log.New())
	require.NoError(t, err)
	defer ws.Close()
	events := make(chan json.RawMessage, 16)
	sub, err := ws.Subscribe(ctx, "eez", events, "events", &eezrpc.EventsOptions{After: &eezrpc.EventsAfter{}, Events: []string{"eez.proof_signer."}})
	require.NoError(t, err)
	defer sub.Unsubscribe()
	var names []string
	for len(names) < 2 {
		select {
		case raw := <-events:
			var ev struct{ Event string }
			require.NoError(t, json.Unmarshal(raw, &ev))
			names = append(names, ev.Event)
		case <-time.After(10 * time.Second):
			t.Fatalf("events %v", names)
		}
	}
	require.Equal(t, []string{"eez.stream.opened", "eez.proof_signer.listening"}, names)
	// A page whose name was made to resolve to the listener is refused.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+rpcAddr, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"eez_attesterStatus"}`))
	require.NoError(t, err)
	req.Host = "example.com"
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.NoError(t, res.Body.Close())
	require.Equal(t, http.StatusForbidden, res.StatusCode)
}

// TestAttesterRPCAddress: the JSON-RPC server listens on loopback only.
func TestAttesterRPCAddress(t *testing.T) {
	for _, addr := range []string{"0.0.0.0:0", ":0", "[::]:0", "192.0.2.1:0", "127.0.0.1"} {
		require.ErrorContains(t, serveRPC(t.Context(), addr, eezrpc.NewAPI(), log.New()), "--rpc: ", addr)
	}
}

// pemCert writes to dir name.pem and name.key, a certificate for 127.0.0.1
// signed by parent, itself when nil, and returns it.
func pemCert(t *testing.T, dir, name string, parent *tls.Certificate) *tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	signer, signerKey := tmpl, any(key)
	if parent == nil {
		tmpl.IsCA, tmpl.BasicConstraintsValid, tmpl.KeyUsage = true, true, x509.KeyUsageCertSign
	} else {
		signer, signerKey = parent.Leaf, parent.PrivateKey
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, signer, &key.PublicKey, signerKey)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, name+".pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, name+".key"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

// TestAttesterTransport: the TLS flags reach the endpoint.
func TestAttesterTransport(t *testing.T) {
	dir := t.TempDir()
	ca := pemCert(t, dir, "ca", nil)
	pemCert(t, dir, "server", ca)
	tlsArgs := []string{"--tls.cacert", filepath.Join(dir, "ca.pem"), "--tls.cert", filepath.Join(dir, "server.pem"), "--tls.key", filepath.Join(dir, "server.key")}
	for name, c := range map[string]struct {
		args []string
		want string
	}{
		"TLS on loopback":                      {args: append([]string{"--listen", "127.0.0.1:50061"}, tlsArgs...)},
		"mutual TLS on every address":          {args: append([]string{"--listen", "0.0.0.0:50061"}, tlsArgs...)},
		"no certificate among the authorities": {args: append([]string{"--listen", "127.0.0.1:50061", "--tls.cacert", filepath.Join(dir, "ca.key")}, tlsArgs[2:]...), want: "no certificate in"},
		"a certificate without its key":        {args: []string{"--listen", "127.0.0.1:50061", "--tls.cert", filepath.Join(dir, "server.pem")}, want: "TLS"},
	} {
		t.Run(name, func(t *testing.T) {
			err := attesterApp(func(_ context.Context, cmd *cli.Command) error {
				_, err := attester.NewEndpoint(attesterEndpoint(cmd))
				return err
			}).Run(t.Context(), attesterArgs(t, 0o600, append([]string{"--attester.address", devnetAttesterAddr}, c.args...)...))
			if c.want != "" {
				require.ErrorContains(t, err, c.want)
				return
			}
			require.NoError(t, err)
		})
	}
}

// TestAttesterTLS: a prover requiring client certificates serves the
// composer's client presenting one its authority signed, and no other; a
// ban follows the certificate, not the address.
func TestAttesterTLS(t *testing.T) {
	dir := t.TempDir()
	ca := pemCert(t, dir, "ca", nil)
	pemCert(t, dir, "server", ca)
	pemCert(t, dir, "client", ca)
	pemCert(t, dir, "rogue", ca)
	pemCert(t, dir, "stranger", pemCert(t, dir, "otherca", nil))
	file := func(name string) string { return filepath.Join(dir, name) }
	addr := freeAddr(t)

	ctx, cancel := context.WithCancel(t.Context())
	args := attesterArgs(t, 0o600, "--attester.address", devnetAttesterAddr, "--listen", addr,
		"--tls.cacert", file("ca.pem"), "--tls.cert", file("server.pem"), "--tls.key", file("server.key"), "--rate.malformed", "1")
	done := make(chan error, 1)
	go func() { done <- attesterApp(runAttester).Run(ctx, args) }()
	begin := &provepb.ClientFrame{RequestId: 1, Kind: &provepb.ClientFrame_Begin{Begin: &provepb.Begin{RollupId: 2}}}
	ask := func(cert, key string, frames ...*provepb.ClientFrame) error {
		config, err := prove.ClientTLS(file("ca.pem"), cert, key)
		require.NoError(t, err)
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(config)))
		require.NoError(t, err)
		defer conn.Close()
		s, err := provepb.NewProverClient(conn).ProveStream(ctx)
		if err != nil {
			return err
		}
		for _, f := range append([]*provepb.ClientFrame{begin}, frames...) {
			// A refused stream fails Send with io.EOF, Recv with its status.
			_ = s.Send(f)
			if _, err = s.Recv(); err != nil {
				return err
			}
		}
		return nil
	}
	require.Eventually(t, func() bool { return ask(file("client.pem"), file("client.key")) == nil }, 10*time.Second, 50*time.Millisecond)
	require.Error(t, ask("", ""), "no client certificate")
	require.Error(t, ask(file("stranger.pem"), file("stranger.key")), "a certificate of another authority")
	empty := &provepb.ClientFrame{RequestId: 2}
	require.Equal(t, codes.PermissionDenied, status.Code(ask(file("rogue.pem"), file("rogue.key"), empty, empty)))
	require.Equal(t, codes.PermissionDenied, status.Code(ask(file("rogue.pem"), file("rogue.key"))))
	require.NoError(t, ask(file("client.pem"), file("client.key")))
	cancel()
	require.NoError(t, <-done)
}
