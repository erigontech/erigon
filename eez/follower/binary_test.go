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

package follower_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/deriver/derivertest"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/l1test"
	"github.com/erigontech/erigon/eez/l1/recording"
	"github.com/erigontech/erigon/eez/networks"
	"github.com/erigontech/erigon/eez/overlay"
	"github.com/erigontech/erigon/eez/seqsig"
	seqpkg "github.com/erigontech/erigon/eez/sequencer"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/engineapi"
	"github.com/erigontech/erigon/execution/engineapi/engineapitester"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/p2p/enode"
)

// handedOut holds the ports freePort returned: the OS may hand a port out
// again as soon as freePort closes it.
var handedOut = struct {
	sync.Mutex
	ports map[int]bool
}{ports: map[int]bool{}}

// freePort returns a loopback TCP port that is free and that no earlier call
// returned.
func freePort(t *testing.T) string {
	t.Helper()
	handedOut.Lock()
	defer handedOut.Unlock()
	for {
		l, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		port := l.Addr().(*net.TCPAddr).Port
		require.NoError(t, l.Close())
		if !handedOut.ports[port] {
			handedOut.ports[port] = true
			return strconv.Itoa(port)
		}
	}
}

// call makes a JSON-RPC call to url and decodes its result into out.
func call(ctx context.Context, url, method string, out any, params ...any) error {
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": append([]any{}, params...)})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var reply struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return err
	}
	if reply.Error != nil {
		return fmt.Errorf("%s: %s", method, reply.Error.Message)
	}
	return json.Unmarshal(reply.Result, out)
}

func blockHash(ctx context.Context, url, tag string) (common.Hash, error) {
	var b *struct {
		Hash common.Hash `json:"hash"`
	}
	if err := call(ctx, url, "eth_getBlockByNumber", &b, tag, false); err != nil {
		return common.Hash{}, err
	}
	if b == nil {
		return common.Hash{}, fmt.Errorf("no block %s", tag)
	}
	return b.Hash, nil
}

// waitStatus waits until the follower at url reports cursor and safe in
// eez_followerStatus. It publishes them after the fork choice that moves the
// safe block, so the status can lag that block for the rest of a step.
func waitStatus(t *testing.T, url string, cursor, safe uint64) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var status struct {
			Cursor hexutil.Uint64 `json:"cursor"`
			Safe   hexutil.Uint64 `json:"safe"`
		}
		require.NoError(c, call(t.Context(), url, "eez_followerStatus", &status))
		assert.Equal(c, cursor, uint64(status.Cursor), "cursor")
		assert.Equal(c, safe, uint64(status.Safe), "safe")
	}, 10*time.Second, 100*time.Millisecond, "eez_followerStatus")
}

// devChain returns the flags that keep a node of the dev chain off the
// default ports of its consensus layer and MCP server.
func devChain(t *testing.T) []string {
	return []string{
		"--chain=dev", "--beacon.api.port", freePort(t), "--caplin.discovery.port", freePort(t),
		"--caplin.discovery.tcpport", freePort(t), "--caplin.discovery.quicport", freePort(t), "--sentinel.port", freePort(t),
		"--mcp.disable",
	}
}

// overlaySigner is the sequencer address of the binary tests' overlay.
const overlaySigner = "0x5fbdb2315678afecb367f032d93f642f64180aa3"

// refused runs bin with args, which it must refuse at startup naming want.
func refused(t *testing.T, bin, want string, args ...string) {
	t.Helper()
	args = append(args, "--datadir", t.TempDir(), "--http.port", freePort(t), "--authrpc.port", freePort(t),
		"--private.api.addr", "127.0.0.1:"+freePort(t), "--port", freePort(t), "--torrent.port", freePort(t))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, bin, args...).CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%v: %s", args, out)
	require.Equal(t, 1, exit.ExitCode(), "%v: %s", args, out)
	require.Contains(t, string(out), want, "%v", args)
}

// TestFollowerBinary runs the erigon binary named by EEZ_ERIGON as an EEZ
// node against a composed L1 served over JSON-RPC: it derives the settled
// blocks into <datadir>/eez/chaindata, serves neither the engine API nor
// debug_setHead, joins the signed-head overlay, and exits with status 3 when
// its chain diverges from L1. A second node in peers mode, with the first as
// trusted peer and discovery off, completes the eth/68 and eth/69 handshake
// with it, syncs from it the history below the root L1's finalized block F
// holds, seeds derivation at F and keeps no checkpoint. Discovery without
// --bootnodes, peers mode on a rollupX chain, and the overlay beside the
// sequencer RPC and on a chain whose sequencer signs no heads are refused.
func TestFollowerBinary(t *testing.T) {
	bin := os.Getenv("EEZ_ERIGON")
	if bin == "" {
		t.Skip("EEZ_ERIGON names no erigon binary")
	}
	c := derivertest.NewComposer(t)
	first := c.Compose(nil,
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 2)},
		derivertest.Block{Coinbase: alice, Extra: []byte("eez"), Txs: [][]byte{}},
	)
	c.Post(derivertest.Posting{Batch: first})
	second := c.Compose(nil, derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{c.Transfer(alice, 1)}})
	c.Post(derivertest.Posting{Batch: second})

	server, err := l1test.NewServer(c.L1, log.New())
	require.NoError(t, err)
	t.Cleanup(server.Stop)
	l1 := httptest.NewServer(server)
	t.Cleanup(l1.Close)

	overlay := func() []string {
		return []string{"--eez.p2p.listen=/ip4/127.0.0.1/tcp/" + freePort(t), "--eez.sequencer.address=" + overlaySigner}
	}
	refused(t, bin, "discovery finds no L2 peers without --bootnodes", "--eez.enabled", "--chain=eez-devnet", "--eez.sync.l1only=true", "--eez.l1.rpc", l1.URL)
	refused(t, bin, "rollupX chains derive their history from L1 alone", "--eez.enabled", "--chain=eez-chiado", "--eez.sync.l1only=false", "--eez.l1.rpc", l1.URL)
	sequencerRPC := []string{"--eez.enabled", "--chain=eez-devnet", "--eez.sync.l1only=true", "--nodiscover", "--eez.l1.rpc", l1.URL, "--eez.sequencer.rpc=http://127.0.0.1:1"}
	refused(t, bin, "both set the unsafe head", append(sequencerRPC, overlay()...)...)
	unsigned := []string{"--eez.enabled", "--chain=eez-chiado", "--eez.l1.rpc", l1.URL}
	refused(t, bin, "signs no heads", append(unsigned, overlay()...)...)

	dir := t.TempDir()
	httpPort, authPort, p2pPort, overlayPort := freePort(t), freePort(t), freePort(t), freePort(t)
	cmd := exec.CommandContext(t.Context(), bin, "--eez.enabled", "--chain=eez-devnet", "--datadir", dir, "--eez.sync.l1only=true",
		"--eez.l1.rpc", l1.URL, "--eez.l1.poll=200ms", "--http.port", httpPort, "--http.api=eth,eez,admin,debug", "--authrpc.port", authPort,
		"--private.api.addr", "127.0.0.1:"+freePort(t), "--port", p2pPort, "--torrent.port", freePort(t), "--nodiscover",
		"--eez.p2p.listen=/ip4/127.0.0.1/tcp/"+overlayPort, "--eez.sequencer.address="+overlaySigner)
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	require.NoError(t, cmd.Start())
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		if t.Failed() {
			t.Log(output.String())
		}
	})

	url := "http://127.0.0.1:" + httpPort
	waitFor := func(tag string, want common.Hash) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Minute)
		for {
			h, err := blockHash(t.Context(), url, tag)
			if err == nil && h == want {
				return
			}
			select {
			case err := <-exited:
				t.Fatalf("erigon exited: %v", err)
			case <-time.After(200 * time.Millisecond):
			}
			require.True(t, time.Now().Before(deadline), "block %s: got %x (%v), want %x", tag, h, err, want)
		}
	}
	waitFor("0x2", first.Blocks[1].Hash())
	waitFor("latest", second.Blocks[0].Hash())
	waitFor("safe", second.Blocks[0].Hash())
	require.FileExists(t, filepath.Join(dir, "eez", "chaindata", "mdbx.dat"))
	require.DirExists(t, filepath.Join(dir, "snapshots", "eez", "domain"))
	require.FileExists(t, filepath.Join(dir, "eez", "eez-reconcile-checkpoint"))
	waitStatus(t, url, 3, 3)
	_, err = (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp", "127.0.0.1:"+authPort)
	require.Error(t, err, "the engine API is down")
	var ignored any
	require.ErrorContains(t, call(t.Context(), url, "debug_setHead", &ignored, hexutil.Uint64(0)), "only driver")
	conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp", "127.0.0.1:"+overlayPort)
	require.NoError(t, err, "the overlay listens")
	require.NoError(t, conn.Close())

	var info struct {
		Enode string `json:"enode"`
	}
	require.NoError(t, call(t.Context(), url, "admin_nodeInfo", &info))
	var id string
	_, err = fmt.Sscanf(info.Enode, "enode://%128s", &id)
	require.NoError(t, err, info.Enode)
	f, err := c.L1.Head(t.Context())
	require.NoError(t, err)
	require.NoError(t, c.L1.Finalize(f.Number))
	peerHTTP, peerDir := freePort(t), t.TempDir()
	peerURL := "http://127.0.0.1:" + peerHTTP
	peer := exec.CommandContext(t.Context(), bin, "--eez.enabled", "--chain=eez-devnet", "--datadir", peerDir, "--eez.sync.l1only=false",
		"--eez.l1.rpc", l1.URL, "--eez.l1.poll=200ms", "--http.port", peerHTTP, "--http.api=eth,eez,admin",
		"--authrpc.port", freePort(t), "--private.api.addr", "127.0.0.1:"+freePort(t), "--port", freePort(t), "--torrent.port", freePort(t),
		"--nodiscover", "--trustedpeers", "enode://"+id+"@127.0.0.1:"+p2pPort)
	peerOutput := &syncBuffer{}
	peer.Stdout, peer.Stderr = peerOutput, peerOutput
	require.NoError(t, peer.Start())
	t.Cleanup(func() {
		_ = peer.Process.Kill()
		if t.Failed() {
			t.Log(peerOutput.String())
		}
	})
	// A peer is listed once its eth handshake passes; a trusted peer is
	// dialled as a static one.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var peers []struct {
			Caps    []string `json:"caps"`
			Network struct {
				Trusted bool `json:"trusted"`
				Static  bool `json:"static"`
			} `json:"network"`
		}
		require.NoError(c, call(t.Context(), peerURL, "admin_peers", &peers))
		require.Len(c, peers, 1)
		assert.ElementsMatch(c, []string{"eth/68", "eth/69"}, peers[0].Caps)
		assert.True(c, peers[0].Network.Trusted, "trusted")
		assert.True(c, peers[0].Network.Static, "static")
	}, 2*time.Minute, 250*time.Millisecond, "admin_peers")
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		h, err := blockHash(t.Context(), peerURL, "finalized")
		require.NoError(c, err)
		assert.Equal(c, second.Blocks[0].ParentHash(), h)
	}, 2*time.Minute, 250*time.Millisecond, "the root's parent at L1 finality")
	// The sync moves finalized to the root's parent before boot seeds derivation.
	require.Eventually(t, func() bool {
		return bytes.Contains([]byte(peerOutput.String()), []byte("event=eez.node.sync.seeded l1Block="+strconv.FormatUint(f.Number, 10)))
	}, 2*time.Minute, 250*time.Millisecond, "seeded at F")
	require.NotContains(t, peerOutput.String(), "deriving from the registry deploy block")
	require.NoFileExists(t, filepath.Join(peerDir, "eez", "eez-reconcile-checkpoint"))

	c.Post(derivertest.Posting{Batch: tampered(c)})
	select {
	case err := <-exited:
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit)
		require.Equal(t, 3, exit.ExitCode())
	case <-time.After(2 * time.Minute):
		t.Fatal("erigon did not halt")
	}
}

// initDevnet initializes dirs with eez-devnet, its genesis timestamp set to
// genesisTime as a deployment rewrites it, settling on the L1 chain l1ChainID
// whose registry deploy block and block time in seconds are deployBlock and
// l1BlockTime.
func initDevnet(t *testing.T, bin string, genesisTime, l1ChainID, deployBlock, l1BlockTime uint64, dirs ...string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "networks", "devnet-genesis.json"))
	require.NoError(t, err)
	var genesis map[string]any
	require.NoError(t, json.Unmarshal(raw, &genesis))
	genesis["timestamp"] = hexutil.Uint64(genesisTime).String()
	raw, err = json.Marshal(genesis)
	require.NoError(t, err)
	genesisFile := filepath.Join(t.TempDir(), "genesis.json")
	require.NoError(t, os.WriteFile(genesisFile, raw, 0o644))
	l2 := networks.Devnet.Config.L2.(*config.L2Config)
	for _, dir := range dirs {
		out, err := exec.CommandContext(t.Context(), bin, "init", "--eez.enabled", "--datadir", dir,
			"--eez.l1.chainid", strconv.FormatUint(l1ChainID, 10), "--eez.registry", l2.Registry.Hex(),
			"--eez.registry.deployblock", strconv.FormatUint(deployBlock, 10), "--eez.rollupid", strconv.FormatUint(l2.RollupID, 10),
			fmt.Sprintf("--eez.l1.blocktime=%ds", l1BlockTime), fmt.Sprintf("--eez.l2.blocktime=%ds", l2.BlockInterval), genesisFile).CombinedOutput()
		require.NoError(t, err, "%s", out)
	}
}

// chainID returns the chain id the node at url serves, 0 while it does not
// answer.
func chainID(ctx context.Context, url string) uint64 {
	var id hexutil.Uint64
	_ = call(ctx, url, "eth_chainId", &id)
	return uint64(id)
}

// creation returns the user's transaction at nonce on chain id creating an
// empty contract.
func creation(t *testing.T, id, nonce uint64) hexutil.Bytes {
	t.Helper()
	return sign(t, &types.DynamicFeeTransaction{
		CommonTx: types.CommonTx{Nonce: nonce, GasLimit: 100_000},
		ChainID:  *uint256.NewInt(id), TipCap: *uint256.NewInt(common.GWei), FeeCap: *uint256.NewInt(10 * common.GWei),
	})
}

// sign returns the encoding of tx signed by the user.
func sign(t *testing.T, tx *types.DynamicFeeTransaction) hexutil.Bytes {
	t.Helper()
	signed, err := types.SignTx(tx, *types.LatestSignerForChainID(&tx.ChainID), derivertest.UserKey)
	require.NoError(t, err)
	var encoded bytes.Buffer
	require.NoError(t, signed.MarshalBinary(&encoded))
	return encoded.Bytes()
}

// devnetTx returns the user's transaction to bob on eez-devnet at nonce,
// carrying value wei and data zero bytes.
func devnetTx(t *testing.T, nonce, value, data uint64) hexutil.Bytes {
	t.Helper()
	chainID := networks.Devnet.Config.ChainID
	return sign(t, &types.DynamicFeeTransaction{
		CommonTx: types.CommonTx{Nonce: nonce, GasLimit: 21_000 + 10*data, To: &bob, Value: *uint256.NewInt(value), Data: make([]byte, data)},
		ChainID:  *uint256.MustFromBig(chainID.ToBig()),
		TipCap:   *uint256.NewInt(1),
		FeeCap:   *uint256.NewInt(10 * common.GWei),
	})
}

// inclusion is where eth_getTransactionReceipt places a transaction.
type inclusion struct {
	BlockNumber hexutil.Uint64 `json:"blockNumber"`
	BlockHash   common.Hash    `json:"blockHash"`
}

// included waits for the node at url to report the transaction of hash in a
// block, failing if n exits first.
func (n *proc) included(url string, hash common.Hash) inclusion {
	n.t.Helper()
	var r *inclusion
	n.waitFor("a produced block holds the transaction", func() bool {
		return call(n.t.Context(), url, "eth_getTransactionReceipt", &r, hash) == nil && r != nil
	})
	return *r
}

// nodeInfo returns the enode of the node whose admin API is at url.
func nodeInfo(t *testing.T, url string) *enode.Node {
	t.Helper()
	var info struct {
		Enode string `json:"enode"`
	}
	require.NoError(t, call(t.Context(), url, "admin_nodeInfo", &info))
	n, err := enode.ParseV4(info.Enode)
	require.NoError(t, err, info.Enode)
	return n
}

// peerInfo is an entry of admin_peers.
type peerInfo struct {
	Enode   string   `json:"enode"`
	Caps    []string `json:"caps"`
	Network struct {
		Static bool `json:"static"`
	} `json:"network"`
}

// peers returns the peers that completed the eth handshake with the node
// whose admin API is at url.
func peers(t require.TestingT, ctx context.Context, url string) []peerInfo {
	var out []peerInfo
	require.NoError(t, call(ctx, url, "admin_peers", &out))
	return out
}

// TestAllInOneBinary runs the erigon binary named by EEZ_ERIGON as an
// all-in-one node: the dev chain as L1 and beside it an EEZ chain settling
// on it, under <datadir>/eez with its own lock, HTTP-RPC port and sentry,
// whose follower takes the L1 heads in-process. The EEZ chain's sentry
// listens on --eez.port with the node key in <datadir>/eez/nodekey and
// completes the eth/68 and eth/69 handshake with a standalone node of its
// chain named by --eez.staticpeers, which the L1, whose --staticpeers names
// it too, refuses at the eth handshake. SIGTERM stops both chains: the L1's
// consensus layer resets SIGINT to its default action once it starts.
// Restarted in peers mode with the same node key, the EEZ chain joins the
// standalone node's signed-head overlay and relays the heads it is sent.
// RollupX chains refuse peers mode and the overlay beside their L1 too.
func TestAllInOneBinary(t *testing.T) {
	bin := os.Getenv("EEZ_ERIGON")
	if bin == "" {
		t.Skip("EEZ_ERIGON names no erigon binary")
	}
	rollupX := slices.Clip(append(devChain(t), "--eez.enabled", "--eez.chain=eez-chiado"))
	refused(t, bin, "rollupX chains derive their history from L1 alone", append(rollupX, "--eez.sync.l1only=false")...)
	refused(t, bin, "signs no heads", append(rollupX, "--eez.p2p.listen=/ip4/127.0.0.1/tcp/"+freePort(t), "--eez.sequencer.address="+overlaySigner)...)
	refused(t, bin, "set --eez.bootnodes, --eez.staticpeers or --eez.trustedpeers, or --eez.sync.l1only",
		append(devChain(t), "--eez.enabled", "--eez.chain=eez-devnet")...)
	dir, peerDir := t.TempDir(), t.TempDir()
	sequencer, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := crypto.PubkeyToAddress(sequencer.PublicKey)

	// eez-devnet settling on the dev chain, so the stored l2 section stands.
	initDevnet(t, bin, 1, 1337, 0, 12, dir, peerDir)

	// A standalone node of the same chain, on an L1 that holds its genesis
	// block only.
	peerL1, err := recording.NewMemoryChain(1337, &recording.Block{Header: l1.Header{Hash: common.HexToHash("0x01")}})
	require.NoError(t, err)
	server, err := l1test.NewServer(peerL1, log.New())
	require.NoError(t, err)
	t.Cleanup(server.Stop)
	peerL1RPC := httptest.NewServer(server)
	t.Cleanup(peerL1RPC.Close)
	peerHTTP, peerP2P, peerOverlay := freePort(t), freePort(t), freePort(t)
	peerURL := "http://127.0.0.1:" + peerHTTP
	standalone := exec.CommandContext(t.Context(), bin, "--eez.enabled", "--datadir", peerDir, "--eez.sync.l1only=true",
		"--eez.l1.rpc", peerL1RPC.URL, "--http.port", peerHTTP, "--http.api=eth,eez,admin", "--authrpc.port", freePort(t),
		"--private.api.addr", "127.0.0.1:"+freePort(t), "--port", peerP2P, "--torrent.port", freePort(t), "--nodiscover",
		"--eez.p2p.listen=/ip4/127.0.0.1/tcp/"+peerOverlay, "--eez.sequencer.address="+signer.Hex())
	peerOutput := &syncBuffer{}
	standalone.Stdout, standalone.Stderr = peerOutput, peerOutput
	require.NoError(t, standalone.Start())
	t.Cleanup(func() {
		_ = standalone.Process.Kill()
		if t.Failed() {
			t.Log(peerOutput.String())
		}
	})
	var peerNode *enode.Node
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var info struct {
			Enode string `json:"enode"`
		}
		require.NoError(c, call(t.Context(), peerURL, "admin_nodeInfo", &info))
		n, err := enode.ParseV4(info.Enode)
		require.NoError(c, err)
		peerNode = n
	}, 2*time.Minute, 250*time.Millisecond, "the standalone node's enode")
	peerEnode := enode.NewV4(peerNode.Pubkey(), net.IPv4(127, 0, 0, 1), peerNode.TCP(), 0).URLv4()

	l1Port, l2Port, l1P2P, l2P2P := freePort(t), freePort(t), freePort(t), freePort(t)
	l1URL, l2URL := "http://127.0.0.1:"+l1Port, "http://127.0.0.1:"+l2Port
	// A static peer of the L1 alone, which the EEZ chain must not dial.
	l1PeerKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	l1Peer := enode.NewV4(&l1PeerKey.PublicKey, net.IPv4(127, 0, 0, 1), 1, 0)
	node := slices.Clip(append(devChain(t), "--datadir", dir, "--eez.enabled", "--eez.chain=eez-devnet",
		"--eez.http.port", l2Port, "--eez.http.api=eth,eez,admin", "--http.port", l1Port, "--http.api=eth,admin",
		"--authrpc.port", freePort(t), "--private.api.addr", "127.0.0.1:"+freePort(t), "--port", l1P2P, "--torrent.port", freePort(t),
		"--eez.port", l2P2P, "--eez.staticpeers", peerEnode, "--staticpeers", peerEnode+","+l1Peer.URLv4(), "--log.dir.verbosity=trace"))
	// start runs the node with args added, waitFor fails the test if it
	// exits, and stop interrupts it and checks that it released both locks.
	var cmd *exec.Cmd
	var exited chan error
	start := func(args ...string) *syncBuffer {
		t.Helper()
		c := exec.CommandContext(t.Context(), bin, append(slices.Clone(node), args...)...)
		output := &syncBuffer{}
		c.Stdout, c.Stderr = output, output
		require.NoError(t, c.Start())
		done := make(chan error, 1)
		go func() { done <- c.Wait() }()
		t.Cleanup(func() {
			_ = c.Process.Kill()
			if t.Failed() {
				t.Log(output.String())
			}
		})
		cmd, exited = c, done
		return output
	}
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Minute)
		for !ok() {
			select {
			case err := <-exited:
				t.Fatalf("erigon exited: %v", err)
			case <-time.After(500 * time.Millisecond):
			}
			require.True(t, time.Now().Before(deadline), what)
		}
	}
	stop := func() {
		t.Helper()
		require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
		select {
		case err := <-exited:
			require.NoError(t, err)
		case <-time.After(2 * time.Minute):
			t.Fatal("erigon did not stop")
		}
		for _, d := range []string{dir, filepath.Join(dir, "eez")} {
			l, ok, err := datadir.TryFlock(datadir.Open(d))
			require.NoError(t, err)
			require.True(t, ok, "%s unlocked", d)
			require.NoError(t, l.Unlock())
		}
	}

	start("--eez.sync.l1only=true")
	waitFor("L1 chain id", func() bool { return chainID(t.Context(), l1URL) == 1337 })
	waitFor("EEZ chain id", func() bool { return chainID(t.Context(), l2URL) == networks.Devnet.Config.ChainID.Uint64() })
	var status struct {
		L1Scanned hexutil.Uint64 `json:"l1Scanned"`
		Safe      hexutil.Uint64 `json:"safe"`
	}
	waitFor("the follower scans the L1 blocks", func() bool {
		return call(t.Context(), l2URL, "eez_followerStatus", &status) == nil && status.L1Scanned >= 2
	})
	require.Zero(t, status.Safe, "the dev chain settles nothing")
	require.FileExists(t, filepath.Join(dir, "chaindata", "mdbx.dat"))
	require.FileExists(t, filepath.Join(dir, "eez", "chaindata", "mdbx.dat"))
	require.FileExists(t, filepath.Join(dir, "eez", "LOCK"))
	require.DirExists(t, filepath.Join(dir, "eez", "temp"))
	require.Error(t, call(t.Context(), l1URL, "eez_followerStatus", &status), "the L1 serves no eez API")

	// Each chain has its own sentry: port, key and node database.
	l1Node, l2Node := nodeInfo(t, l1URL), nodeInfo(t, l2URL)
	require.NotEqual(t, l1Node.ID(), l2Node.ID())
	require.Equal(t, l1P2P, strconv.Itoa(l1Node.TCP()))
	require.Equal(t, l2P2P, strconv.Itoa(l2Node.TCP()))
	for d, n := range map[string]*enode.Node{dir: l1Node, filepath.Join(dir, "eez"): l2Node} {
		key, err := crypto.LoadECDSA(filepath.Join(d, "nodekey"))
		require.NoError(t, err)
		require.Equal(t, enode.PubkeyToIDV4(&key.PublicKey), n.ID(), "%s/nodekey", d)
	}
	require.DirExists(t, filepath.Join(dir, "eez", "nodes", "eth"))

	// The EEZ chain peers the standalone node; the L1 refuses it at the
	// eth handshake, a peer of another network, genesis and fork id. The
	// trace log tells the chains apart: the EEZ chain's lines carry chain=.
	traced := func(parts ...string) bool {
		raw, err := os.ReadFile(filepath.Join(dir, "logs", "erigon.log"))
		if err != nil {
			return false
		}
		for line := range strings.SplitSeq(string(raw), "\n") {
			if !slices.ContainsFunc(parts, func(p string) bool {
				if absent, ok := strings.CutPrefix(p, "!"); ok {
					return strings.Contains(line, absent)
				}
				return !strings.Contains(line, p)
			}) {
				return true
			}
		}
		return false
	}
	peerPub := strings.TrimPrefix(strings.Split(peerEnode, "@")[0], "enode://")
	require.Eventually(t, func() bool {
		return traced("Removing p2p peer", "!chain=", peerPub, "incompatible remote status")
	}, 2*time.Minute, 250*time.Millisecond, "the L1 refuses the EEZ node")
	require.True(t, traced("[p2p] Adding static node", "!chain=", "id="+l1Peer.ID().String()), "the L1 dials its own static peer")
	require.False(t, traced("chain=eez-devnet", "id="+l1Peer.ID().String()), "the EEZ chain dials the L1's static peer")
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got := peers(c, t.Context(), l2URL)
		require.Len(c, got, 1)
		assert.Equal(c, peerNode.ID(), enode.MustParse(got[0].Enode).ID())
		assert.ElementsMatch(c, []string{"eth/68", "eth/69"}, got[0].Caps)
		assert.True(c, got[0].Network.Static, "static")
	}, 2*time.Minute, 250*time.Millisecond, "the EEZ chain's peers")
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got := peers(c, t.Context(), peerURL)
		require.Len(c, got, 1)
		assert.Equal(c, l2Node.ID(), enode.MustParse(got[0].Enode).ID())
	}, 2*time.Minute, 250*time.Millisecond, "the standalone node's peers")
	require.Empty(t, peers(t, t.Context(), l1URL), "the L1's peers")
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var status struct {
			SyncMode string         `json:"syncMode"`
			Peers    hexutil.Uint64 `json:"peers"`
		}
		require.NoError(c, call(t.Context(), l2URL, "eez_followerStatus", &status))
		assert.Equal(c, "l1_only", status.SyncMode)
		assert.Equal(c, uint64(1), uint64(status.Peers))
	}, time.Minute, 250*time.Millisecond, "eez_followerStatus")
	stop()

	// Restarted in peers mode, the default on an R0 chain, set explicitly
	// as on every test node. The overlay identity is the EEZ chain's node
	// key.
	key, err := crypto.LoadECDSA(filepath.Join(dir, "eez", "nodekey"))
	require.NoError(t, err)
	self, err := overlay.PeerID(&key.PublicKey)
	require.NoError(t, err)
	peerID, err := overlay.PeerID(peerNode.Pubkey())
	require.NoError(t, err)
	addr := func(port string, id peer.ID) peer.AddrInfo {
		return peer.AddrInfo{ID: id, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/" + port)}}
	}
	overlayPort := freePort(t)
	output := start("--eez.sync.l1only=false", "--eez.p2p.listen=/ip4/127.0.0.1/tcp/"+overlayPort, "--eez.sequencer.address="+signer.Hex(),
		"--eez.p2p.peers=/ip4/127.0.0.1/tcp/"+peerOverlay+"/p2p/"+peerID.String())
	waitFor("EEZ chain id", func() bool { return chainID(t.Context(), l2URL) == networks.Devnet.Config.ChainID.Uint64() })
	require.Equal(t, l2Node.ID(), nodeInfo(t, l2URL).ID(), "the node key is kept")
	var restarted hexutil.Uint64
	require.NoError(t, call(t.Context(), l1URL, "eth_blockNumber", &restarted))
	logged := func(parts ...string) bool {
		for line := range strings.SplitSeq(output.String(), "\n") {
			if !slices.ContainsFunc(parts, func(p string) bool { return !strings.Contains(line, p) }) {
				return true
			}
		}
		return false
	}
	waitFor("peers mode", func() bool { return logged("event=eez.node.sync.mode mode=peers") })
	waitFor("the overlay", func() bool { return logged("[eez] overlay listening", "peer="+self.String()) })

	// A head published to the all-in-one node reaches a node that only the
	// standalone node relays to.
	domain := seqsig.Domain{ChainID: networks.Devnet.Config.ChainID.Uint64(), Registry: common.HexToAddress("0x5fbdb2315678afecb367f032d93f642f64180aa3"), RollupID: 1}
	join := func(to peer.AddrInfo) *overlay.Overlay {
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		listen := ma.StringCast("/ip4/127.0.0.1/tcp/" + freePort(t))
		o, err := overlay.New(overlay.Config{Listen: listen, Peers: []peer.AddrInfo{to}, Key: key, Domain: domain, Signer: signer}, log.New())
		require.NoError(t, err)
		require.NoError(t, o.Start())
		t.Cleanup(func() { _ = o.Stop() })
		return o
	}
	publisher, subscriber := join(addr(overlayPort, self)), join(addr(peerOverlay, peerID))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		epoch := uint64(time.Now().UnixMilli())
		for counter := uint64(1); ctx.Err() == nil; counter++ {
			b := types.NewBlock(&types.Header{Number: *uint256.NewInt(counter), ParentHash: common.Hash{0xff}}, nil, nil, nil, nil, nil)
			enc, encErr := rlp.EncodeToBytes(b)
			h := seqsig.Head{RollupID: 1, Number: counter, BlockHash: b.Hash(), ParentHash: common.Hash{0xff}, EpochMs: epoch, Counter: counter}
			if sig, err := seqsig.Sign(h, domain, sequencer); err == nil && encErr == nil {
				_ = publisher.Publish(ctx, seqsig.Envelope{Head: h, Signature: sig, Block: enc})
			}
			select {
			case <-ctx.Done():
			case <-time.After(500 * time.Millisecond):
			}
		}
	}()
	select {
	case h := <-subscriber.Heads():
		require.Equal(t, signer, h.Signer)
	case err := <-exited:
		t.Fatalf("erigon exited: %v", err)
	case <-time.After(2 * time.Minute):
		t.Fatal("no head relayed through the all-in-one node")
	}
	cancel()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var status struct {
			SyncMode     string          `json:"syncMode"`
			OverlayPeers *hexutil.Uint64 `json:"overlayPeers"`
			SignedHeads  []struct {
				Signer common.Address `json:"signer"`
			} `json:"signedHeads"`
		}
		require.NoError(c, call(t.Context(), l2URL, "eez_followerStatus", &status))
		assert.Equal(c, "peers", status.SyncMode)
		require.NotNil(c, status.OverlayPeers)
		assert.NotZero(c, uint64(*status.OverlayPeers))
		require.NotEmpty(c, status.SignedHeads)
		assert.Equal(c, signer, status.SignedHeads[0].Signer)
	}, time.Minute, 250*time.Millisecond, "eez_followerStatus")
	// Caplin builds the dev chain's blocks and panics when interrupted while
	// it starts: wait for a block it built after the restart.
	waitFor("an L1 block", func() bool {
		var head hexutil.Uint64
		return call(t.Context(), l1URL, "eth_blockNumber", &head) == nil && head > restarted
	})
	stop()
}

// proc is an erigon process of a binary test.
type proc struct {
	t   *testing.T
	url string
	// auth is the engine API's URL.
	auth   string
	output syncBuffer
	exited chan error
	cmd    *exec.Cmd
}

// start runs bin with args, its HTTP-RPC on httpPort.
func start(t *testing.T, bin, httpPort string, args ...string) *proc {
	t.Helper()
	authPort := freePort(t)
	n := &proc{t: t, url: "http://127.0.0.1:" + httpPort, auth: "http://127.0.0.1:" + authPort, exited: make(chan error, 1)}
	n.cmd = exec.CommandContext(t.Context(), bin, append(args, "--http.port", httpPort, "--authrpc.port", authPort,
		"--private.api.addr", "127.0.0.1:"+freePort(t), "--torrent.port", freePort(t), "--mcp.disable")...)
	n.cmd.Stdout, n.cmd.Stderr = &n.output, &n.output
	require.NoError(t, n.cmd.Start())
	go func() { n.exited <- n.cmd.Wait() }()
	t.Cleanup(func() {
		_ = n.cmd.Process.Kill()
		if t.Failed() {
			t.Logf("%s:\n%s", args, n.output.String())
		}
	})
	return n
}

// waitFor polls ok until it holds, failing when the process exits first.
func (n *proc) waitFor(what string, ok func() bool) {
	n.t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	for !ok() {
		select {
		case err := <-n.exited:
			n.t.Fatalf("erigon exited before %s: %v", what, err)
		case <-time.After(250 * time.Millisecond):
		}
		require.True(n.t, time.Now().Before(deadline), what)
	}
}

// enode returns the node's enode URL on the loopback interface.
func (n *proc) enode(p2pPort string) string {
	n.t.Helper()
	var info struct {
		Enode string `json:"enode"`
	}
	n.waitFor("admin_nodeInfo", func() bool { return call(n.t.Context(), n.url, "admin_nodeInfo", &info) == nil && info.Enode != "" })
	id, _, ok := strings.Cut(strings.TrimPrefix(info.Enode, "enode://"), "@")
	require.True(n.t, ok, info.Enode)
	return "enode://" + id + "@127.0.0.1:" + p2pPort
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := crypto.GenerateKey()
	require.NoError(t, err)
	return k
}

// enodeURL returns the enode URL of the node of key on the loopback interface.
func enodeURL(key *ecdsa.PrivateKey, port string) string {
	return "enode://" + hex.EncodeToString(crypto.FromECDSAPub(&key.PublicKey)[1:]) + "@127.0.0.1:" + port
}

// TestSequencerBinary is T-SEQ-3 between Erigon nodes: the erigon binary
// named by EEZ_ERIGON produces the chain of a fresh devnet genesis on the L1
// heads of a composed L1, takes a transaction into its pool and block 1, and
// serves eth/69 to its trusted peers and the block's witness over RPC. An
// Erigon follower with the sequencer's RPC takes its blocks as its head.
// Another, started blocks later, follows the heads the sequencer signs and
// publishes on the overlay, fetching the blocks it lacks over devp2p, within
// a couple of L2 blocks, while its safe block stays L1's. The sequencer, first
// producer of the chain, derives from L1 alone, its overlay needs its key, it
// reports itself as the source of its head and its overlay peers, and it
// refuses debug_setHead. On a rollup0 network its key signs no App. D.6
// announcement.
func TestSequencerBinary(t *testing.T) {
	bin := os.Getenv("EEZ_ERIGON")
	if bin == "" {
		t.Skip("EEZ_ERIGON names no erigon binary")
	}
	c := derivertest.NewComposer(t)
	server, err := l1test.NewServer(c.L1, log.New())
	require.NoError(t, err)
	t.Cleanup(server.Stop)
	// L1 is down until the transaction is in the pool: the sequencer boots
	// and produces only then, so block 1 holds the transaction.
	var l1Up atomic.Bool
	l1Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !l1Up.Load() {
			http.Error(w, "L1 down", http.StatusServiceUnavailable)
			return
		}
		server.ServeHTTP(w, r)
	}))
	t.Cleanup(l1Server.Close)
	l2 := networks.Devnet.Config.L2.(*config.L2Config)
	genesisTime := uint64(time.Now().Unix() - 20)
	// Each head's slot fires at once: its timestamp, on the L1 slot grid of
	// the genesis, is the proof window past.
	go func() {
		for {
			head, err := c.L1.Head(context.Background())
			if err != nil {
				return
			}
			n := head.Number + 1
			hash := common.BigToHash(new(big.Int).SetUint64(1<<32 + n))
			ts := uint64(time.Now().Unix()) - 8
			ts -= (ts - genesisTime) % l2.L1BlockTime
			if c.L1.Append(&recording.Block{Header: l1.Header{Number: n, Hash: hash, ParentHash: head.Hash, Time: ts}}) != nil {
				return
			}
			select {
			case <-t.Context().Done():
				return
			case <-time.After(4 * time.Second):
			}
		}
	}()

	seqDir, followerDir, signedDir := t.TempDir(), t.TempDir(), t.TempDir()
	initDevnet(t, bin, genesisTime, l2.L1ChainID, l2.RegistryDeployBlock, l2.L1BlockTime, seqDir, followerDir, signedDir)

	// The node keys, which set the devp2p and overlay identities, are known
	// before the nodes start.
	seqNode, signedNode, seqKey := newKey(t), newKey(t), newKey(t)
	keyFile := filepath.Join(t.TempDir(), "sequencer.key")
	require.NoError(t, crypto.SaveECDSA(keyFile, seqKey))
	seqPeer, err := overlay.PeerID(&seqNode.PublicKey)
	require.NoError(t, err)
	seqHTTP, seqP2P, seqOverlay, followerP2P, signedP2P := freePort(t), freePort(t), freePort(t), freePort(t), freePort(t)
	refused(t, bin, "--eez.p2p.listen requires --eez.sequencer.keyfile", "--eez.enabled", "--chain=eez-devnet", "--eez.l1.rpc", l1Server.URL,
		"--eez.sequencer", "--eez.proof.time=4s", "--eez.p2p.listen=/ip4/127.0.0.1/tcp/"+freePort(t))

	f := start(t, bin, freePort(t), "--eez.enabled", "--chain=eez-devnet", "--datadir", followerDir, "--eez.l1.rpc", l1Server.URL,
		"--eez.l1.poll=200ms", "--eez.sync.l1only=true", "--eez.sequencer.rpc", "http://127.0.0.1:"+seqHTTP, "--http.api=eth,eez,admin",
		"--port", followerP2P, "--nat=none", "--nodiscover")
	s := start(t, bin, seqHTTP, "--eez.enabled", "--chain=eez-devnet", "--datadir", seqDir, "--eez.l1.rpc", l1Server.URL,
		"--eez.l1.poll=200ms", "--eez.sync.l1only=true", "--eez.sequencer", "--eez.proof.time=4s", "--eez.submission.slack=1500ms",
		"--eez.sequencer.maxdepth=0", "--http.api=eth,debug,eez,admin", "--port", seqP2P, "--nat=none", "--nodiscover",
		"--nodekeyhex", hex.EncodeToString(crypto.FromECDSA(seqNode)), "--eez.sequencer.keyfile", keyFile,
		"--eez.p2p.listen=/ip4/127.0.0.1/tcp/"+seqOverlay, "--trustedpeers", f.enode(followerP2P)+","+enodeURL(signedNode, signedP2P))

	var tx hexutil.Bytes = c.Transfer(bob, 7)
	s.waitFor("the transaction enters the pool", func() bool {
		var hash common.Hash
		return call(t.Context(), s.url, "eth_sendRawTransaction", &hash, tx) == nil
	})
	k := l2.L1BlockTime / l2.BlockInterval
	// The pool refuses a transaction too large for any block's DA budget.
	require.ErrorContains(t, call(t.Context(), s.url, "eth_sendRawTransaction", new(common.Hash), devnetTx(t, 1, 0, seqpkg.MaxTxnSize(seqpkg.DABudget(k, seqpkg.MaxBatchGas)))), "RLPTooLong")
	// Block 1 takes the transfer and two of three transactions of 30 KB, as
	// many as its DA budget carries; a later block takes the third.
	spanSize := func(tx hexutil.Bytes) int { return len(tx) + len(binary.AppendUvarint(nil, uint64(len(tx)))) }
	fill := []hexutil.Bytes{devnetTx(t, 1, 0, 30_000), devnetTx(t, 2, 0, 30_000), devnetTx(t, 3, 0, 30_000)}
	two := spanSize(tx) + spanSize(fill[0]) + spanSize(fill[1])
	budget := seqpkg.DABudget(k, seqpkg.MaxBatchGas)
	require.True(t, two <= budget && two+spanSize(fill[2]) > budget, "two fill the budget")
	for _, raw := range fill {
		require.NoError(t, call(t.Context(), s.url, "eth_sendRawTransaction", new(common.Hash), raw))
	}
	l1Up.Store(true)
	receipt := s.included(s.url, crypto.Keccak256Hash(tx))
	require.Equal(t, hexutil.Uint64(1), receipt.BlockNumber, "block 1 holds the transaction")
	for i, raw := range fill {
		r := s.included(s.url, crypto.Keccak256Hash(raw))
		if i < 2 {
			require.Equal(t, hexutil.Uint64(1), r.BlockNumber, "block 1 holds 30 KB transaction %d", i)
		} else {
			require.Greater(t, r.BlockNumber, hexutil.Uint64(1), "the budget leaves out the third")
		}
	}
	f.waitFor("the follower takes the sequencer's block", func() bool {
		h, err := blockHash(t.Context(), f.url, receipt.BlockNumber.String())
		return err == nil && h == receipt.BlockHash
	})
	f.waitFor("the follower's head reaches the sequencer's", func() bool {
		var n hexutil.Uint64
		return call(t.Context(), f.url, "eth_blockNumber", &n) == nil && n > receipt.BlockNumber
	})
	// A peer is listed once its eth handshake passes; the sequencer speaks
	// eth/68 and eth/69 only, and dials its trusted peer as a static one.
	s.waitFor("the follower is a trusted eth/69 peer", func() bool {
		var peers []struct {
			Caps    []string `json:"caps"`
			Network struct {
				Trusted bool `json:"trusted"`
				Static  bool `json:"static"`
			} `json:"network"`
		}
		return call(t.Context(), s.url, "admin_peers", &peers) == nil && len(peers) == 1 &&
			peers[0].Network.Trusted && peers[0].Network.Static && slices.Contains(peers[0].Caps, "eth/69")
	})

	// Started once the sequencer is blocks ahead, the follower of signed
	// heads gets the earlier blocks over devp2p alone: the overlay carries
	// the head's block only, and L1 settles none.
	s.waitFor("the sequencer reaches block 5", func() bool {
		var n hexutil.Uint64
		return call(t.Context(), s.url, "eth_blockNumber", &n) == nil && n >= 5
	})
	o := start(t, bin, freePort(t), "--eez.enabled", "--chain=eez-devnet", "--datadir", signedDir, "--eez.l1.rpc", l1Server.URL,
		"--eez.l1.poll=200ms", "--eez.sync.l1only=true", "--http.api=eth,eez", "--port", signedP2P, "--nat=none", "--nodiscover",
		"--nodekeyhex", hex.EncodeToString(crypto.FromECDSA(signedNode)), "--trustedpeers", enodeURL(seqNode, seqP2P),
		"--eez.p2p.listen=/ip4/127.0.0.1/tcp/"+freePort(t), "--eez.sequencer.address="+crypto.PubkeyToAddress(seqKey.PublicKey).Hex(),
		"--eez.p2p.peers=/ip4/127.0.0.1/tcp/"+seqOverlay+"/p2p/"+seqPeer.String())
	o.waitFor("the follower of signed heads takes block 1", func() bool {
		h, err := blockHash(t.Context(), o.url, "0x1")
		return err == nil && h == receipt.BlockHash
	})
	followsSignedHeads(t, s, s.url, o, l2.BlockInterval)
	waitStatus(t, o.url, 0, 0)

	var status struct {
		Live hexutil.Uint64 `json:"live"`
		Sync hexutil.Uint64 `json:"sync"`
	}
	require.NoError(t, call(t.Context(), s.url, "eez_sequencerStatus", &status))
	require.Positive(t, status.Live)
	require.Positive(t, status.Sync)
	var w *struct {
		State   []hexutil.Bytes `json:"state"`
		Headers []hexutil.Bytes `json:"headers"`
	}
	require.NoError(t, call(t.Context(), s.url, "eez_executionWitnessByNumber", &w, hexutil.Uint64(1)))
	require.NotNil(t, w, "block 1, a child of genesis, has a witness")
	require.NotEmpty(t, w.State)
	require.NotEmpty(t, w.Headers)
	var followerStatus struct {
		HeadSource   string          `json:"headSource"`
		OverlayPeers *hexutil.Uint64 `json:"overlayPeers"`
	}
	require.NoError(t, call(t.Context(), s.url, "eez_followerStatus", &followerStatus))
	require.Equal(t, "sequencer", followerStatus.HeadSource)
	require.NotNil(t, followerStatus.OverlayPeers)
	require.Positive(t, uint64(*followerStatus.OverlayPeers), "the follower of signed heads")
	var ignored any
	require.ErrorContains(t, call(t.Context(), s.url, "debug_setHead", &ignored, hexutil.Uint64(0)), "only driver")
	var env *hexutil.Bytes
	require.NoError(t, call(t.Context(), s.url, "eez_getUnsafeBlockAnnouncement", &env, receipt.BlockNumber))
	require.Nil(t, env, "an App. D.6 announcement on a rollup0 network")

	require.NoError(t, s.cmd.Process.Signal(os.Interrupt))
	select {
	case err := <-s.exited:
		require.NoError(t, err)
	case <-time.After(2 * time.Minute):
		t.Fatal("the sequencer did not stop")
	}
}

// followsSignedHeads requires o, a follower of the heads that the sequencer
// of s signs, started once it was blocks ahead, to take its first head with
// the ancestors it lacked, then three successive heads of the sequencer,
// whose RPC is at url, each within two L2 blocks of interval seconds.
func followsSignedHeads(t *testing.T, s *proc, url string, o *proc, interval uint64) {
	t.Helper()
	// The head is logged after its fork choice: its block can be read first.
	advanced := regexp.MustCompile(`event=eez\.node\.follower\.head\.advanced number=(\d+) .*imported=(\d+)\s`)
	var first []string
	o.waitFor("the follower of signed heads logs its first head", func() bool {
		first = advanced.FindStringSubmatch(o.output.String())
		return first != nil
	})
	require.NotEqual(t, "1", first[2], "the first head followed, block %s, came without its ancestors", first[1])
	var n hexutil.Uint64
	for range 3 {
		last := n
		s.waitFor("the sequencer moves its head", func() bool {
			return call(t.Context(), url, "eth_blockNumber", &n) == nil && n > last
		})
		want, err := blockHash(t.Context(), url, n.String())
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			h, err := blockHash(t.Context(), o.url, n.String())
			return err == nil && h == want
		}, 2*time.Duration(interval)*time.Second, 100*time.Millisecond, "the follower of signed heads reaches block %d", n)
	}
}

// TestSequencerBinaryHaltsOffTheL1Grid: a sequencer whose L1 heads are off the
// slot grid of its genesis stops the node with a failure exit status.
func TestSequencerBinaryHaltsOffTheL1Grid(t *testing.T) {
	bin := os.Getenv("EEZ_ERIGON")
	if bin == "" {
		t.Skip("EEZ_ERIGON names no erigon binary")
	}
	c := derivertest.NewComposer(t)
	server, err := l1test.NewServer(c.L1, log.New())
	require.NoError(t, err)
	t.Cleanup(server.Stop)
	l1Server := httptest.NewServer(server)
	t.Cleanup(l1Server.Close)
	l2 := networks.Devnet.Config.L2.(*config.L2Config)
	genesisTime := uint64(time.Now().Unix() - 20)
	// New L1 heads, each a second off the slot grid of the genesis.
	go func() {
		for {
			head, err := c.L1.Head(context.Background())
			if err != nil {
				return
			}
			n := head.Number + 1
			ts := uint64(time.Now().Unix()) - 8
			ts -= (ts-genesisTime)%l2.L1BlockTime - 1
			if c.L1.Append(&recording.Block{Header: l1.Header{Number: n, Hash: common.BigToHash(new(big.Int).SetUint64(1<<32 + n)), ParentHash: head.Hash, Time: ts}}) != nil {
				return
			}
			select {
			case <-t.Context().Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
	}()

	dir := t.TempDir()
	initDevnet(t, bin, genesisTime, l2.L1ChainID, l2.RegistryDeployBlock, l2.L1BlockTime, dir)

	s := start(t, bin, freePort(t), "--eez.enabled", "--chain=eez-devnet", "--datadir", dir, "--eez.l1.rpc", l1Server.URL,
		"--eez.l1.poll=200ms", "--eez.sync.l1only=true", "--eez.sequencer", "--eez.proof.time=4s", "--eez.submission.slack=1500ms",
		"--port", freePort(t), "--nat=none", "--nodiscover")
	select {
	case err := <-s.exited:
		require.Error(t, err, "the node exited with status 0")
	case <-time.After(60 * time.Second):
		t.Fatal("the node did not halt")
	}
	require.Contains(t, s.output.String(), "sequencer halted")
}

// TestAllInOneSequencerBinary is T-SEQ-9: the erigon binary named by
// EEZ_ERIGON runs an L1, whose blocks the test builds over the engine API on
// the L1 slot grid of a fresh devnet genesis, and beside it the EEZ chain's
// sequencer, reading that L1 in process. A transaction sent to
// --eez.http.port lands in a produced block, which a standalone Erigon
// follower of the same L1 takes over the sequencer's RPC. Another, started
// blocks later, follows the heads the sequencer signs and publishes on the
// overlay, fetching the blocks it lacks from the EEZ chain's sentry on
// --eez.port over eth/69. The EEZ chain's debug API serves the witnesses the
// sequencer captures. The composer beside the sequencer builds its blocks, and
// its fronts serve both chains from the process: each forwards to its chain's
// eth API and pool, and reads there the target of a cross-chain transaction.
func TestAllInOneSequencerBinary(t *testing.T) {
	bin := os.Getenv("EEZ_ERIGON")
	if bin == "" {
		t.Skip("EEZ_ERIGON names no erigon binary")
	}
	// The dev genesis on a chain id no network claims, so that the node
	// keeps its stored genesis and runs no consensus layer of its own.
	const l1ChainID, l1BlockTime = 31337, 6
	l1Genesis := chainspec.DeveloperGenesisBlock()
	l1Genesis.Config.ChainID = uint256.NewInt(l1ChainID)
	l1Genesis.Alloc[crypto.PubkeyToAddress(derivertest.UserKey.PublicKey)] = types.GenesisAccount{Balance: big.NewInt(common.Ether)}
	raw, err := json.Marshal(l1Genesis)
	require.NoError(t, err)
	l1GenesisFile := filepath.Join(t.TempDir(), "l1.json")
	require.NoError(t, os.WriteFile(l1GenesisFile, raw, 0o644))

	l2 := networks.Devnet.Config.L2.(*config.L2Config)
	// On the slot grid of the L1 genesis, at timestamp 0, two slots back:
	// the first L1 blocks are built at once.
	genesisTime := uint64(time.Now().Unix())/l1BlockTime*l1BlockTime - 2*l1BlockTime
	dir, followerDir, signedDir := t.TempDir(), t.TempDir(), t.TempDir()
	out, err := exec.CommandContext(t.Context(), bin, "init", "--datadir", dir, l1GenesisFile).CombinedOutput()
	require.NoError(t, err, "%s", out)
	initDevnet(t, bin, genesisTime, l1ChainID, 0, l1BlockTime, dir, followerDir, signedDir)
	// The EEZ chain's node key, in its datadir, sets its devp2p and overlay
	// identities.
	seqNode, signedNode, seqKey := newKey(t), newKey(t), newKey(t)
	require.NoError(t, crypto.SaveECDSA(filepath.Join(dir, "eez", "nodekey"), seqNode))
	keyFile := filepath.Join(t.TempDir(), "sequencer.key")
	require.NoError(t, crypto.SaveECDSA(keyFile, seqKey))
	seqPeer, err := overlay.PeerID(&seqNode.PublicKey)
	require.NoError(t, err)
	l2P2P, seqOverlay, signedP2P := freePort(t), freePort(t), freePort(t)

	secret := make([]byte, 32)
	secret[0] = 1
	jwt := filepath.Join(t.TempDir(), "jwt.hex")
	require.NoError(t, os.WriteFile(jwt, []byte(hex.EncodeToString(secret)), 0o600))
	l1HTTP, l2HTTP, l1Front, l2Front := freePort(t), freePort(t), freePort(t), freePort(t)
	posterFile := filepath.Join(t.TempDir(), "poster.key")
	require.NoError(t, crypto.SaveECDSA(posterFile, newKey(t)))
	l2URL := "http://127.0.0.1:" + l2HTTP
	s := start(t, bin, l1HTTP, "--datadir", dir, "--networkid", strconv.FormatUint(l1ChainID, 10), "--externalcl",
		"--authrpc.jwtsecret", jwt, "--http.api=eth", "--port", freePort(t), "--nat=none", "--nodiscover",
		"--eez.enabled", "--eez.chain=eez-devnet", "--eez.sync.l1only=true", "--eez.http.port", l2HTTP, "--eez.http.api=eth,debug,eez,admin",
		"--eez.port", l2P2P, "--eez.l1.poll=200ms", "--eez.sequencer", "--eez.proof.time=2s", "--eez.submission.slack=500ms",
		"--eez.sequencer.maxdepth=0", "--eez.sequencer.keyfile", keyFile, "--eez.p2p.listen=/ip4/127.0.0.1/tcp/"+seqOverlay,
		"--eez.trustedpeers", enodeURL(signedNode, signedP2P),
		"--eez.composer", "--eez.poster.keyfile", posterFile, "--eez.composer.l1front=127.0.0.1:"+l1Front, "--eez.composer.l2front=127.0.0.1:"+l2Front,
		"--eez.attesters=http://127.0.0.1:1", "--eez.attester.address=0x0000000000000000000000000000000000000a01", "--eez.proofsystem=0x0000000000000000000000000000000000000a02")
	s.waitFor("the L1's RPC", func() bool { return chainID(t.Context(), s.url) == l1ChainID })
	s.waitFor("the EEZ chain's RPC", func() bool { return chainID(t.Context(), l2URL) == networks.Devnet.Config.ChainID.Uint64() })
	f := start(t, bin, freePort(t), "--eez.enabled", "--chain=eez-devnet", "--datadir", followerDir, "--eez.l1.rpc", s.url,
		"--eez.l1.poll=200ms", "--eez.sync.l1only=true", "--eez.sequencer.rpc", l2URL, "--http.api=eth,eez",
		"--port", freePort(t), "--nat=none", "--nodiscover")

	// L1 blocks on the slot grid of the EEZ genesis, each built once its
	// time comes.
	block, ibs, err := genesiswrite.GenesisToBlock(l1Genesis)
	require.NoError(t, err)
	ibs.Close()
	engine, err := engineapi.DialJsonRpcClient(s.auth, secret, log.New())
	require.NoError(t, err)
	cl := engineapitester.NewMockCl(log.New(), engine, block, l1Genesis.Config)
	go func() {
		for ts := genesisTime + l1BlockTime; t.Context().Err() == nil; ts += l1BlockTime {
			if _, err := cl.BuildCanonicalBlock(t.Context(), engineapitester.WithTimestamp(ts), engineapitester.WithWaitUntilTimestamp()); err != nil {
				if t.Context().Err() == nil {
					t.Errorf("L1 block at %d: %v", ts, err)
				}
				return
			}
		}
	}()

	// The EEZ chain reads the built blocks in process.
	s.waitFor("the EEZ chain scans the built L1 blocks", func() bool {
		var status struct {
			L1Scanned hexutil.Uint64 `json:"l1Scanned"`
		}
		return call(t.Context(), l2URL, "eez_followerStatus", &status) == nil && status.L1Scanned >= 2
	})

	// The pool refuses transactions until it has read the chain's state.
	tx := devnetTx(t, 0, 7, 0)
	s.waitFor("the EEZ pool takes the transaction", func() bool {
		return call(t.Context(), l2URL, "eth_sendRawTransaction", new(common.Hash), tx) == nil
	})
	receipt := s.included(l2URL, crypto.Keccak256Hash(tx))
	f.waitFor("the follower takes the sequencer's block", func() bool {
		h, err := blockHash(t.Context(), f.url, receipt.BlockNumber.String())
		return err == nil && h == receipt.BlockHash
	})

	// Each front answers for its chain, and sends what is no cross-chain call
	// to that chain's pool.
	l2ChainID := networks.Devnet.Config.ChainID.Uint64()
	for _, c := range []struct {
		front, chain string
		id, nonce    uint64
	}{{"http://127.0.0.1:" + l1Front, s.url, l1ChainID, 0}, {"http://127.0.0.1:" + l2Front, l2URL, l2ChainID, 1}} {
		require.Equal(t, c.id, chainID(t.Context(), c.front))
		err := call(t.Context(), c.front, "eth_sendRawTransaction", new(common.Hash), sign(t, &types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: c.nonce, GasLimit: 100_000, To: &bob},
			ChainID:  *uint256.NewInt(c.id), TipCap: *uint256.NewInt(common.GWei), FeeCap: *uint256.NewInt(10 * common.GWei),
		}))
		require.ErrorContains(t, err, "no code on the source chain", "chain %d", c.id)
		created := creation(t, c.id, c.nonce)
		require.NoError(t, call(t.Context(), c.front, "eth_sendRawTransaction", new(common.Hash), created), "chain %d", c.id)
		s.included(c.chain, crypto.Keccak256Hash(created))
	}
	require.Contains(t, s.output.String(), "eez.composer.block.built")

	// Started blocks later, the follower of signed heads gets the earlier
	// blocks over devp2p alone: the overlay carries the head's block only,
	// and L1 settles none.
	s.waitFor("the sequencer is blocks past the transaction", func() bool {
		var n hexutil.Uint64
		return call(t.Context(), l2URL, "eth_blockNumber", &n) == nil && n >= receipt.BlockNumber+3
	})
	o := start(t, bin, freePort(t), "--eez.enabled", "--chain=eez-devnet", "--datadir", signedDir, "--eez.l1.rpc", s.url,
		"--eez.l1.poll=200ms", "--eez.sync.l1only=true", "--http.api=eth,eez", "--port", signedP2P, "--nat=none", "--nodiscover",
		"--nodekeyhex", hex.EncodeToString(crypto.FromECDSA(signedNode)), "--trustedpeers", enodeURL(seqNode, l2P2P),
		"--eez.p2p.listen=/ip4/127.0.0.1/tcp/"+freePort(t), "--eez.sequencer.address="+crypto.PubkeyToAddress(seqKey.PublicKey).Hex(),
		"--eez.p2p.peers=/ip4/127.0.0.1/tcp/"+seqOverlay+"/p2p/"+seqPeer.String())
	o.waitFor("the follower of signed heads takes the transaction's block", func() bool {
		h, err := blockHash(t.Context(), o.url, receipt.BlockNumber.String())
		return err == nil && h == receipt.BlockHash
	})
	followsSignedHeads(t, s, l2URL, o, l2.BlockInterval)
	s.waitFor("the follower of signed heads is a trusted eth/69 peer of the EEZ chain", func() bool {
		var peers []struct {
			Caps    []string `json:"caps"`
			Network struct {
				Trusted bool `json:"trusted"`
			} `json:"network"`
		}
		return call(t.Context(), l2URL, "admin_peers", &peers) == nil && len(peers) == 1 &&
			peers[0].Network.Trusted && slices.Contains(peers[0].Caps, "eth/69")
	})
	var status struct {
		HeadSource   string          `json:"headSource"`
		OverlayPeers *hexutil.Uint64 `json:"overlayPeers"`
	}
	require.NoError(t, call(t.Context(), l2URL, "eez_followerStatus", &status))
	require.Equal(t, "sequencer", status.HeadSource)
	require.NotNil(t, status.OverlayPeers)
	require.Positive(t, uint64(*status.OverlayPeers), "the follower of signed heads")
	// With debug in --eez.http.api, the EEZ chain serves the witnesses its
	// sequencer captures.
	var w *struct {
		State   []hexutil.Bytes `json:"state"`
		Headers []hexutil.Bytes `json:"headers"`
	}
	require.NoError(t, call(t.Context(), l2URL, "eez_executionWitnessByNumber", &w, receipt.BlockNumber))
	require.NotNil(t, w, "the transaction's block has a witness")
	require.NotEmpty(t, w.State)
	require.NotEmpty(t, w.Headers)
}
