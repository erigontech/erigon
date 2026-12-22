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

package eez

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/eez/composer"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/internal/testfixtures"
	"github.com/erigontech/erigon/eez/networks"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/p2p/enode"
)

func parse(t *testing.T, args ...string) (*Config, error) {
	t.Helper()
	var cfg *Config
	var err error
	cmd := &cli.Command{Name: "erigon", Flags: freshFlags(), Action: func(_ context.Context, cmd *cli.Command) error {
		cfg, err = ConfigFromCLI(cmd)
		return nil
	}}
	require.NoError(t, cmd.Run(t.Context(), append([]string{"erigon"}, args...)))
	return cfg, err
}

// freshFlags copies Flags, which keep what a parse set.
func freshFlags() []cli.Flag {
	out := make([]cli.Flag, len(Flags))
	for i, f := range Flags {
		switch f := f.(type) {
		case *cli.BoolFlag:
			c := *f
			out[i] = &c
		case *cli.StringFlag:
			c := *f
			out[i] = &c
		case *cli.DurationFlag:
			c := *f
			out[i] = &c
		case *cli.Uint64Flag:
			c := *f
			out[i] = &c
		case *cli.IntFlag:
			c := *f
			out[i] = &c
		default:
			panic(f)
		}
	}
	return out
}

func TestConfigFromCLI(t *testing.T) {
	cfg, err := parse(t)
	require.NoError(t, err)
	require.Nil(t, cfg, "EEZ off")

	cfg, err = parse(t, "--eez.enabled", "--eez.l1.kv=127.0.0.1:9090", "--eez.l1.blobs=/blobs")
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:9090", cfg.L1KV)
	require.Equal(t, "/blobs", cfg.L1Blobs)
	require.NoError(t, cfg.CheckNode())

	cfg, err = parse(t, "--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.l1.poll=1s",
		"--eez.registry=0x5fbdb2315678afecb367f032d93f642f64180aa3", "--eez.rollupid=1", "--eez.l1.blocktime=12s", "--eez.l2.blocktime=2s")
	require.NoError(t, err)
	one, twelve, two := uint64(1), uint64(12), uint64(2)
	registry := common.HexToAddress("0x5fbdb2315678afecb367f032d93f642f64180aa3")
	require.Equal(t, &Config{
		L1RPC:        "http://l1:8545",
		L1Poll:       time.Second,
		L1LogChunk:   100_000,
		L1ReorgDepth: 62,
		L2:           L2Flags{Registry: &registry, RollupID: &one, L1BlockTime: &twelve, BlockInterval: &two},
	}, cfg)

	for _, args := range [][]string{
		{"--eez.l1.rpc=http://l1:8545"},
		{"--eez.enabled", "--eez.registry=0x12"},
		{"--eez.enabled", "--eez.l2.blocktime=1500ms"},
		{"--eez.enabled", "--eez.l1.reorgdepth=0"},
	} {
		_, err := parse(t, args...)
		require.ErrorIs(t, err, ErrConfig, "%v", args)
	}

	cfg, err = parse(t, "--eez.enabled", "--eez.chain=eez-devnet")
	require.NoError(t, err)
	require.Equal(t, "eez-devnet", cfg.Chain)
	require.Equal(t, 8645, cfg.HTTPPort)
	require.Equal(t, []string{"eth", "debug", "eez"}, cfg.HTTPAPI)
	require.True(t, cfg.AllInOne())
	require.NoError(t, cfg.CheckNode())
	cfg, err = parse(t, "--eez.enabled", "--eez.chain=eez-devnet", "--eez.http.port=9645", "--eez.http.api=eth,eez")
	require.NoError(t, err)
	require.Equal(t, 9645, cfg.HTTPPort)
	require.Equal(t, []string{"eth", "eez"}, cfg.HTTPAPI)
	cfg, err = parse(t, "--eez.enabled", "--eez.chain=eez-devnet", "--eez.http.api= eth, debug,,eez ")
	require.NoError(t, err)
	require.Equal(t, []string{"eth", "debug", "eez"}, cfg.HTTPAPI, "spaces and empty entries")
	_, err = parse(t, "--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.http.port=9645")
	require.ErrorIs(t, err, ErrConfig, "--eez.http.port without --eez.chain")

	// The EEZ chain beside the L1 takes its devp2p from the --eez.* flags.
	const (
		boot    = "enode://a972e9d344f799985aad905fe9e460a5e11c6507a30f37e85ad508af27f8da6e1a641305466947462f782db70c08c3a9931e6f5f3c3891ff54c4a07d72e40155@10.0.0.1:30403"
		static  = "enode://d860a01f9722d78051619d1e2351aba3f43f943f6f00718d1b9baa4101932a1f5011f16bb2b1bb35db20d6fe28fa0bf09636d26a87d31de9ec6203eeedb1f666@10.0.0.2:30403"
		trusted = "enode://22a8232c3abc76a16ae9d6c3b164f98775fe226f0917b0ca871128a74a8e9630b458460865bab457221f1d448dd9791d24c4e5d88786180ac185df813a68d4de@10.0.0.3:30403"
	)
	cfg, err = parse(t, "--eez.enabled", "--eez.chain=eez-devnet")
	require.NoError(t, err)
	require.Zero(t, cfg.Port, "unset")
	require.Nil(t, cfg.Bootnodes)
	require.Nil(t, cfg.StaticPeers)
	require.Nil(t, cfg.TrustedPeers)
	cfg, err = parse(t, "--eez.enabled", "--eez.chain=eez-devnet", "--eez.port=30404", "--eez.bootnodes="+boot,
		"--eez.staticpeers="+static+", "+trusted, "--eez.trustedpeers="+trusted)
	require.NoError(t, err)
	require.Equal(t, 30404, cfg.Port)
	require.Equal(t, []*enode.Node{enode.MustParse(boot)}, cfg.Bootnodes)
	require.Equal(t, []*enode.Node{enode.MustParse(static), enode.MustParse(trusted)}, cfg.StaticPeers)
	require.Equal(t, []*enode.Node{enode.MustParse(trusted)}, cfg.TrustedPeers)
	for _, flag := range []string{"--eez.port=30404", "--eez.bootnodes=" + boot, "--eez.staticpeers=" + static, "--eez.trustedpeers=" + trusted} {
		_, err := parse(t, "--eez.enabled", "--eez.l1.rpc=http://l1:8545", flag)
		require.ErrorIs(t, err, ErrConfig, "%s without --eez.chain", flag)
		require.ErrorContains(t, err, "requires --eez.chain", flag)
	}
	for _, flag := range []string{"--eez.bootnodes", "--eez.staticpeers", "--eez.trustedpeers"} {
		_, err := parse(t, "--eez.enabled", "--eez.chain=eez-devnet", flag+"=enode://00@10.0.0.1:30403")
		require.ErrorIs(t, err, ErrConfig, "%s with a bad enode URL", flag)
	}
	for _, port := range []string{"0", "-1", "65536"} {
		_, err := parse(t, "--eez.enabled", "--eez.chain=eez-devnet", "--eez.port="+port)
		require.ErrorIs(t, err, ErrConfig, "--eez.port=%s", port)
		require.ErrorContains(t, err, "--eez.port "+port+" is out of range", port)
	}

	cfg, err = parse(t, "--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.sequencer", "--eez.proof.time=5s")
	require.NoError(t, err)
	require.Equal(t, &SequencerConfig{ProofTime: 5 * time.Second, SubmissionSlack: 100 * time.Millisecond, MaxDepth: 64}, cfg.Sequencer)
	require.NoError(t, cfg.CheckNode())
	cfg, err = parse(t, "--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.sequencer", "--eez.proof.time=4s",
		"--eez.submission.slack=1500ms", "--eez.compose.time=300ms", "--eez.sequencer.maxdepth=0", "--eez.sequencer.feerecipient=0x5fbdb2315678afecb367f032d93f642f64180aa3")
	require.NoError(t, err)
	require.Equal(t, &SequencerConfig{ProofTime: 4 * time.Second, SubmissionSlack: 1500 * time.Millisecond, ComposeTime: 300 * time.Millisecond, FeeRecipient: registry}, cfg.Sequencer)
	for _, args := range [][]string{
		{"--eez.enabled", "--eez.sequencer"},
		{"--eez.enabled", "--eez.proof.time=5s"},
		{"--eez.enabled", "--eez.sequencer.maxdepth=8"},
		{"--eez.enabled", "--eez.compose.time=300ms"},
		{"--eez.enabled", "--eez.sequencer", "--eez.proof.time=5s", "--eez.sequencer.feerecipient=0x12"},
	} {
		_, err := parse(t, args...)
		require.ErrorIs(t, err, ErrConfig, "%v", args)
	}

	// Beside its L1 too.
	cfg, err = parse(t, "--eez.enabled", "--eez.chain=eez-devnet", "--eez.sequencer", "--eez.proof.time=5s")
	require.NoError(t, err)
	require.NotNil(t, cfg.Sequencer)
	require.NoError(t, cfg.CheckNode())

	// init needs no L1 source; a running node needs exactly one, and a
	// sequencer follows no other.
	for _, args := range [][]string{
		{"--eez.enabled"},
		{"--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.l1.kv=l1:9090"},
		{"--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.chain=eez-devnet"},
		{"--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.sequencer", "--eez.proof.time=5s", "--eez.sequencer.rpc=http://seq:8545"},
	} {
		cfg, err := parse(t, args...)
		require.NoError(t, err, "%v", args)
		require.ErrorIs(t, cfg.CheckNode(), ErrConfig, "%v", args)
	}
}

// TestSequencerKeyFile: --eez.sequencer.keyfile names the file of the
// sequencer's private key, 64 hex characters that only the file's owner can
// access. A missing, malformed or shared file, or the flag without
// --eez.sequencer, is refused without echoing the key.
func TestSequencerKeyFile(t *testing.T) {
	dir := t.TempDir()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	encoded := hex.EncodeToString(crypto.FromECDSA(key))
	write := func(name, content string, mode os.FileMode) string {
		t.Helper()
		file := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(file, []byte(content), mode))
		require.NoError(t, os.Chmod(file, mode))
		return file
	}
	sequencer := []string{"--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.sequencer", "--eez.proof.time=5s"}

	for name, content := range map[string]string{"bare": encoded, "with newline": encoded + "\n"} {
		cfg, err := parse(t, append(sequencer, "--eez.sequencer.keyfile", write(name, content, 0o600))...)
		require.NoError(t, err, name)
		require.Equal(t, crypto.FromECDSA(key), crypto.FromECDSA(cfg.Sequencer.Key), name)
	}
	cfg, err := parse(t, sequencer...)
	require.NoError(t, err)
	require.Nil(t, cfg.Sequencer.Key)

	refuse := func(name, file string, want ...string) {
		t.Helper()
		_, err := parse(t, append(sequencer, "--eez.sequencer.keyfile", file)...)
		require.ErrorIs(t, err, ErrConfig, name)
		require.NotContains(t, err.Error(), encoded[2:], name)
		for _, w := range append(want, "--eez.sequencer.keyfile") {
			require.ErrorContains(t, err, w, name)
		}
	}
	for name, content := range map[string]string{
		"empty":     "",
		"short":     encoded[:62],
		"long":      encoded + "00",
		"not hex":   "zz" + encoded[2:],
		"zero":      "0000000000000000000000000000000000000000000000000000000000000000",
		"order":     "fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141",
		"trailing":  encoded + " key",
		"0x prefix": "0x" + encoded,
	} {
		refuse(name, write(name, content, 0o600))
	}
	refuse("missing", filepath.Join(dir, "missing"))
	if runtime.GOOS != "windows" {
		for _, mode := range []os.FileMode{0o640, 0o620, 0o604, 0o602, 0o644} {
			refuse(mode.String(), write("shared", encoded, mode), "accessible to other users")
		}
	}
	_, err = parse(t, "--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.sequencer.keyfile", write("key", encoded, 0o600))
	require.ErrorIs(t, err, ErrConfig, "without --eez.sequencer")
}

// TestSyncMode: --eez.sync.l1only picks where the history below L1's
// finalized root comes from. Unset, rollupX chains derive it from L1 alone
// and R0 chains take it from L2 peers, also beside their L1. RollupX chains
// refuse L2 peers.
func TestSyncMode(t *testing.T) {
	r0, rollupX := networks.Devnet.Config, networks.Chiado699169.Config
	standalone := []string{"--eez.enabled", "--eez.l1.rpc=http://l1:8545"}
	beside := []string{"--eez.enabled", "--eez.chain=eez-devnet"}
	for _, c := range []struct {
		args  []string
		chain *chain.Config
		want  bool
	}{
		{standalone, r0, false},
		{standalone, rollupX, true},
		{append(standalone, "--eez.sync.l1only"), r0, true},
		{append(standalone, "--eez.sync.l1only=false"), r0, false},
		{append(standalone, "--eez.sync.l1only=true"), rollupX, true},
		{beside, r0, false},
		{beside, rollupX, true},
		{append(beside, "--eez.sync.l1only"), r0, true},
		{append(beside, "--eez.sync.l1only=false"), r0, false},
	} {
		cfg, err := parse(t, c.args...)
		require.NoError(t, err, "%v", c.args)
		require.NoError(t, cfg.CheckNode(), "%v", c.args)
		got, err := cfg.L1Only(c.chain)
		require.NoError(t, err, "%v", c.args)
		require.Equal(t, c.want, got, "%v on %s", c.args, c.chain.ChainName)
	}

	for _, args := range [][]string{standalone, beside} {
		cfg, err := parse(t, append(args, "--eez.sync.l1only=false")...)
		require.NoError(t, err)
		_, err = cfg.L1Only(rollupX)
		require.ErrorIs(t, err, ErrConfig, "L2 peers on a rollupX chain, %v", args)
	}
	_, err := parse(t, "--eez.sync.l1only")
	require.ErrorIs(t, err, ErrConfig, "without --eez.enabled")
}

func TestOverlayFlags(t *testing.T) {
	const (
		listen   = "--eez.p2p.listen=/ip4/0.0.0.0/tcp/9100"
		address  = "--eez.sequencer.address=0x5fbdb2315678afecb367f032d93f642f64180aa3"
		peerID   = "16Uiu2HAm8kegYGp6XeybmZAuNcnLosyjsRwZ44yLgfEuqLqYL9zt"
		peerAddr = "/ip4/10.0.0.1/tcp/9100/p2p/" + peerID
	)
	follower := []string{"--eez.enabled", "--eez.l1.rpc=http://l1:8545"}

	cfg, err := parse(t, append(follower, listen, address, "--eez.p2p.peers="+peerAddr)...)
	require.NoError(t, err)
	require.Equal(t, "/ip4/0.0.0.0/tcp/9100", cfg.P2PListen.String())
	require.Len(t, cfg.P2PPeers, 1)
	require.Equal(t, peerID, cfg.P2PPeers[0].ID.String())
	require.Equal(t, "/ip4/10.0.0.1/tcp/9100", cfg.P2PPeers[0].Addrs[0].String())
	require.Equal(t, common.HexToAddress("0x5fbdb2315678afecb367f032d93f642f64180aa3"), *cfg.SequencerAddress)
	require.NoError(t, cfg.CheckNode())

	cfg, err = parse(t, follower...)
	require.NoError(t, err)
	require.Nil(t, cfg.P2PListen, "no overlay")
	require.Nil(t, cfg.SequencerAddress)

	for name, args := range map[string][]string{
		"listen without address":   {listen},
		"address without listen":   {address},
		"peers without listen":     {address, "--eez.p2p.peers=" + peerAddr},
		"with the sequencer RPC":   {listen, address, "--eez.sequencer.rpc=http://seq:8545"},
		"peers with sequencer RPC": {"--eez.p2p.peers=" + peerAddr, "--eez.sequencer.rpc=http://seq:8545"},
		"listen port 0":            {"--eez.p2p.listen=/ip4/0.0.0.0/tcp/0", address},
		"listen not TCP":           {"--eez.p2p.listen=/ip4/0.0.0.0/udp/9100", address},
		"peer without id":          {listen, address, "--eez.p2p.peers=/ip4/10.0.0.1/tcp/9100"},
		"DNS peer":                 {listen, address, "--eez.p2p.peers=/dns4/seq/tcp/9100/p2p/" + peerID},
		"bad address":              {listen, "--eez.sequencer.address=0x12"},
	} {
		_, err := parse(t, append(follower, args...)...)
		require.ErrorIs(t, err, ErrConfig, name)
	}

	_, err = parse(t, append(follower, "--eez.p2p.peers="+peerAddr)...)
	require.ErrorIs(t, err, ErrConfig)
	require.ErrorContains(t, err, "--eez.p2p.peers requires --eez.p2p.listen")

	// A sequencer's overlay publishes and relays the heads its key signs:
	// the key is required, and its address is the one the overlay accepts.
	keyFile := filepath.Join(t.TempDir(), "key")
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	require.NoError(t, crypto.SaveECDSA(keyFile, key))
	signer := crypto.PubkeyToAddress(key.PublicKey)
	withKey := "--eez.sequencer.keyfile=" + keyFile
	sequencer := []string{"--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.sequencer", "--eez.proof.time=5s"}
	for name, args := range map[string][]string{
		"listen":            {listen, withKey},
		"listen and peers":  {listen, "--eez.p2p.peers=" + peerAddr, withKey},
		"the key's address": {listen, "--eez.sequencer.address=" + signer.Hex(), withKey},
	} {
		cfg, err := parse(t, append(sequencer, args...)...)
		require.NoError(t, err, name)
		require.Equal(t, signer, *cfg.SequencerAddress, name)
		require.NoError(t, cfg.CheckNode(), name)
	}
	for name, args := range map[string][]string{
		"no key":                 {listen},
		"no key, an address":     {listen, address},
		"another address":        {listen, address, withKey},
		"address without listen": {"--eez.sequencer.address=" + signer.Hex(), withKey},
		"peers without listen":   {"--eez.p2p.peers=" + peerAddr, withKey},
		"with the sequencer RPC": {listen, withKey, "--eez.sequencer.rpc=http://seq:8545"},
	} {
		_, err := parse(t, append(sequencer, args...)...)
		require.ErrorIs(t, err, ErrConfig, name)
	}
	_, err = parse(t, append(sequencer, listen)...)
	require.ErrorContains(t, err, "--eez.p2p.listen requires --eez.sequencer.keyfile")
	_, err = parse(t, append(sequencer, listen, address, withKey)...)
	require.ErrorContains(t, err, "is not the address of --eez.sequencer.keyfile")
	cfg, err = parse(t, append(sequencer, withKey)...)
	require.NoError(t, err)
	require.Nil(t, cfg.P2PListen, "a key alone signs without publishing")
	require.Nil(t, cfg.SequencerAddress)

	// The EEZ chain beside its L1 joins the overlay on the same terms.
	beside := []string{"--eez.enabled", "--eez.chain=eez-devnet"}
	cfg, err = parse(t, append(beside, listen, address, "--eez.p2p.peers="+peerAddr)...)
	require.NoError(t, err)
	require.Equal(t, "/ip4/0.0.0.0/tcp/9100", cfg.P2PListen.String())
	require.Len(t, cfg.P2PPeers, 1)
	require.NoError(t, cfg.CheckNode())
	for _, args := range [][]string{{listen}, {address}, {"--eez.p2p.peers=" + peerAddr}} {
		_, err := parse(t, append(beside, args...)...)
		require.ErrorIs(t, err, ErrConfig, "all-in-one %v", args)
	}
}

func TestCheckChainRefusesOverlay(t *testing.T) {
	overlay, err := parse(t, "--eez.enabled", "--eez.l1.rpc=http://l1:8545",
		"--eez.p2p.listen=/ip4/0.0.0.0/tcp/9100", "--eez.sequencer.address=0x5fbdb2315678afecb367f032d93f642f64180aa3")
	require.NoError(t, err)
	plain, err := parse(t, "--eez.enabled", "--eez.l1.rpc=http://l1:8545")
	require.NoError(t, err)

	signedHeads := networks.Devnet.Genesis().Config
	require.Equal(t, config.Rollup0, signedHeads.L2.(*config.L2Config).RuleSet())
	require.NoError(t, overlay.CheckChain(signedHeads))
	require.NoError(t, plain.CheckChain(signedHeads))

	for _, ruleSet := range []*config.RollupXConfig{{}, {FeeCollector: &common.Address{1}}} {
		l2 := *signedHeads.L2.(*config.L2Config)
		l2.RollupX = ruleSet
		cc := *signedHeads
		cc.L2 = &l2
		require.True(t, config.IsRollupX(l2.RuleSet()))
		require.ErrorIs(t, overlay.CheckChain(&cc), ErrConfig, "rule set %d", l2.RuleSet())
		require.NoError(t, plain.CheckChain(&cc), "rule set %d", l2.RuleSet())
	}
	// No chain config selects it yet.
	require.ErrorIs(t, overlay.checkRuleSet(config.SpecProduction), ErrConfig, "spec production")
	require.NoError(t, plain.checkRuleSet(config.SpecProduction), "spec production")
}

// composerArgs are the flags of a composer whose poster key is in dir.
func composerArgs(t *testing.T, dir string) []string {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	keyFile := filepath.Join(dir, "poster")
	require.NoError(t, os.WriteFile(keyFile, []byte(hex.EncodeToString(crypto.FromECDSA(key))), 0o600))
	return []string{
		"--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.sequencer", "--eez.proof.time=5s", "--eez.composer", "--eez.poster.keyfile=" + keyFile,
		"--eez.attesters=http://127.0.0.1:50061", "--eez.attester.address=0x70997970C51812dc3A010C7d01b50e0d17dc79C8",
		"--eez.proofsystem=0xe7f1725E7734CE288F8367e1Bb143E90bb3F0512",
	}
}

// TestCheckChainRefusesOutbound: an L2 front composes calls from the chain
// to L1, which only the rollup0 rule set has.
func TestCheckChainRefusesOutbound(t *testing.T) {
	dir := t.TempDir()
	cfg, err := parse(t, append(composerArgs(t, dir), "--eez.composer.l2front=127.0.0.1:8548", "--eez.composer.l2rpc=http://127.0.0.1:8545")...)
	require.NoError(t, err)
	rollup0 := networks.Devnet.Genesis().Config
	require.NoError(t, cfg.CheckChain(rollup0))
	l2 := *rollup0.L2.(*config.L2Config)
	l2.RollupX = &config.RollupXConfig{FeeCollector: &common.Address{1}}
	cc := *rollup0
	cc.L2 = &l2
	require.ErrorIs(t, cfg.CheckChain(&cc), ErrConfig)
	require.ErrorContains(t, cfg.CheckChain(&cc), "--eez.composer.l2front")
	inboundOnly, err := parse(t, composerArgs(t, t.TempDir())...)
	require.NoError(t, err)
	require.NoError(t, inboundOnly.CheckChain(&cc), "a composer without an L2 front")
}

// initGenesis runs InitGenesis on genesis under the flags args.
func initGenesis(t *testing.T, genesis *types.Genesis, args ...string) error {
	t.Helper()
	var err error
	cmd := &cli.Command{Name: "erigon", Flags: freshFlags(), Action: func(_ context.Context, cmd *cli.Command) error {
		err = InitGenesis(cmd, genesis)
		return nil
	}}
	require.NoError(t, cmd.Run(t.Context(), append([]string{"erigon"}, args...)))
	return err
}

func TestInitGenesis(t *testing.T) {
	plain := func() *types.Genesis {
		return &types.Genesis{Config: &chain.Config{ChainName: "plain"}, GasLimit: 30_000_000}
	}

	require.ErrorIs(t, initGenesis(t, plain()), ErrConfig, "EEZ off")
	require.ErrorIs(t, initGenesis(t, plain(), "--eez.enabled"), ErrConfig, "no l2 section")

	g := plain()
	require.NoError(t, initGenesis(t, g, "--eez.enabled", "--eez.l1.chainid=7331", "--eez.registry=0x5fbdb2315678afecb367f032d93f642f64180aa3",
		"--eez.registry.deployblock=12", "--eez.rollupid=1", "--eez.l1.blocktime=12s", "--eez.l2.blocktime=2s"))
	require.IsType(t, &config.L2Config{}, g.Config.L2)
	require.Equal(t, uint64(30_000_000), g.Config.L2.(*config.L2Config).BlockGasLimit)

	// A section carried with another gas limit than the genesis block's.
	carried := plain()
	carried.Config.L2 = networks.Devnet.Genesis().Config.L2
	carried.GasLimit = 29_000_000
	require.ErrorIs(t, initGenesis(t, carried, "--eez.enabled"), ErrConfig)
}

func TestApplyGenesis(t *testing.T) {
	devnet := networks.Devnet.Genesis().Config.L2.(*config.L2Config)
	cfg, err := parse(t, "--eez.enabled", "--eez.l1.chainid=7331", "--eez.registry=0x5fbdb2315678afecb367f032d93f642f64180aa3",
		"--eez.registry.deployblock=12", "--eez.rollupid=1", "--eez.l1.blocktime=12s", "--eez.l2.blocktime=2s")
	require.NoError(t, err)

	// A vanilla genesis gets the section, with its own gas limit.
	vanilla := &chain.Config{ChainName: "vanilla"}
	require.NoError(t, cfg.L2.ApplyGenesis(vanilla, devnet.BlockGasLimit))
	require.Equal(t, devnet, vanilla.L2)
	require.NoError(t, cfg.L2.Check(vanilla))

	// A section the flags leave incomplete is refused.
	partial, err := parse(t, "--eez.enabled", "--eez.rollupid=1")
	require.NoError(t, err)
	require.ErrorIs(t, partial.L2.ApplyGenesis(&chain.Config{}, 30_000_000), ErrConfig)

	// Flags override a section the genesis carries.
	carried := &chain.Config{L2: devnet}
	require.NoError(t, partial.L2.ApplyGenesis(carried, 0))
	moved, err := parse(t, "--eez.enabled", "--eez.registry.deployblock=99")
	require.NoError(t, err)
	require.NoError(t, moved.L2.ApplyGenesis(carried, 0))
	require.Equal(t, uint64(99), carried.L2.(*config.L2Config).RegistryDeployBlock)
	require.Equal(t, uint64(12), devnet.RegistryDeployBlock, "the carried section is copied")

	// Without flags the genesis is unchanged.
	none, err := parse(t, "--eez.enabled")
	require.NoError(t, err)
	empty := &chain.Config{}
	require.NoError(t, none.L2.ApplyGenesis(empty, 30_000_000))
	require.Nil(t, empty.L2)

	// A running node only checks the flags against the section.
	require.ErrorIs(t, moved.L2.Check(networks.Devnet.Genesis().Config), ErrConfig)
	require.NoError(t, partial.L2.Check(networks.Devnet.Genesis().Config))
	require.ErrorIs(t, none.L2.Check(&chain.Config{}), ErrConfig, "not an EEZ chain")
}

// TestComposeListenFlags: --eez.compose.listen serves the sequencer's
// composer processes over compose.v1, each block's ticket waiting the
// ticket timeout, 500ms by default. It requires --eez.composer and the
// sequencer's key, whose heads the composers follow. The sequencer's own
// composer, which needs a front, joins them, or answers alone without the
// listener and the key.
func TestComposeListenFlags(t *testing.T) {
	dir := t.TempDir()
	write := func(name string) string {
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		file := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(file, []byte(hex.EncodeToString(crypto.FromECDSA(key))), 0o600))
		return file
	}
	composer := []string{
		"--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.sequencer", "--eez.proof.time=5s", "--eez.composer",
		"--eez.poster.keyfile=" + write("poster"), "--eez.attesters=http://127.0.0.1:50061",
		"--eez.attester.address=0x70997970C51812dc3A010C7d01b50e0d17dc79C8", "--eez.proofsystem=0xe7f1725E7734CE288F8367e1Bb143E90bb3F0512",
	}
	listen := append(slices.Clone(composer), "--eez.sequencer.keyfile="+write("sequencer"), "--eez.compose.listen=127.0.0.1:9550")
	cfg, err := parse(t, listen...)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:9550", cfg.Sequencer.Composer.ComposeListen)
	require.Equal(t, 500*time.Millisecond, cfg.Sequencer.Composer.TicketTimeout)
	cfg, err = parse(t, append(slices.Clone(listen), "--eez.compose.tickettimeout=300ms")...)
	require.NoError(t, err)
	require.Equal(t, 300*time.Millisecond, cfg.Sequencer.Composer.TicketTimeout)

	require.Nil(t, cfg.Sequencer.Composer.ComposeTLS)
	require.True(t, cfg.Sequencer.Composer.Composes())
	require.False(t, cfg.Sequencer.Composer.Takes())

	front := "--eez.composer.l1front=127.0.0.1:8547"
	cfg, err = parse(t, append(slices.Clone(listen), front)...)
	require.NoError(t, err)
	require.True(t, cfg.Sequencer.Composer.Takes())
	cfg, err = parse(t, append(slices.Clone(composer), front, "--eez.compose.tickettimeout=300ms")...)
	require.NoError(t, err)
	require.True(t, cfg.Sequencer.Composer.Composes())
	require.Equal(t, 300*time.Millisecond, cfg.Sequencer.Composer.TicketTimeout)
	cfg, err = parse(t, append(slices.Clone(composer), "--eez.composer.l2front=127.0.0.1:8548", "--eez.composer.l2rpc=http://127.0.0.1:8545")...)
	require.NoError(t, err)
	require.True(t, cfg.Sequencer.Composer.Composes())
	cfg, err = parse(t, composer...)
	require.NoError(t, err)
	require.False(t, cfg.Sequencer.Composer.Composes())

	// Mutual TLS takes the composers' CA, the certificate and its key.
	ca := testfixtures.PEMCert(t, dir, "ca", nil)
	testfixtures.PEMCert(t, dir, "server", ca)
	file := func(name string) string { return filepath.Join(dir, name) }
	tlsFlags := []string{"--eez.compose.tls.cacert=" + file("ca.pem"), "--eez.compose.tls.cert=" + file("server.pem"), "--eez.compose.tls.key=" + file("server.key")}
	cfg, err = parse(t, append(slices.Clone(listen), tlsFlags...)...)
	require.NoError(t, err)
	require.NotNil(t, cfg.Sequencer.Composer.ComposeTLS)

	refused := map[string][]string{
		"requires --eez.sequencer.keyfile":  append(slices.Clone(composer), "--eez.compose.listen=127.0.0.1:9550"),
		"tickettimeout requires a composer": append(slices.Clone(composer), "--eez.compose.tickettimeout=300ms"),
		"is under 100ms":                    append(slices.Clone(listen), "--eez.compose.tickettimeout=50ms"),
		"is not host:port":                  append(slices.Clone(composer), "--eez.compose.listen=nohost"),
		"listen requires --eez.composer":    {"--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.sequencer", "--eez.proof.time=5s", "--eez.compose.listen=127.0.0.1:9550"},
	}
	// The TLS files go together, with the listener, on the sequencer.
	refused["--eez.compose.tls.key not set"] = append(slices.Clone(listen), tlsFlags[:2]...)
	refused["--eez.compose.tls.cacert and --eez.compose.tls.key not set"] = append(slices.Clone(listen), tlsFlags[1])
	refused["--eez.compose.tls.cert requires --eez.compose.listen"] = append(slices.Clone(composer), tlsFlags...)
	refused["--eez.compose.tls"] = append(slices.Clone(listen), tlsFlags[0], tlsFlags[1], "--eez.compose.tls.key="+file("ca.key"))
	refused["--eez.compose.tls.cacert requires --eez.sequencer"] = append([]string{"--eez.enabled", "--eez.l1.rpc=http://l1:8545"}, tlsFlags[0])
	for want, args := range refused {
		_, err := parse(t, args...)
		require.ErrorIs(t, err, ErrConfig, want)
		require.ErrorContains(t, err, want)
	}
}

// TestComposerFlags: --eez.composer settles the sequencer's blocks, posting
// with the key of --eez.poster.keyfile the attestations of the prover at
// --eez.attesters, which the attester --eez.attester.address signs for the
// proof system --eez.proofsystem. Each flag needs it, and it needs the
// sequencer and an L1 node to post through, the L1 chain of the same process
// with --eez.chain.
func TestComposerFlags(t *testing.T) {
	dir := t.TempDir()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	keyFile := filepath.Join(dir, "poster")
	require.NoError(t, os.WriteFile(keyFile, []byte(hex.EncodeToString(crypto.FromECDSA(key))), 0o600))
	const (
		attester    = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8"
		proofSystem = "0xe7f1725E7734CE288F8367e1Bb143E90bb3F0512"
	)
	sequencer := []string{"--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.sequencer", "--eez.proof.time=5s"}
	composer := append(slices.Clone(sequencer), "--eez.composer", "--eez.poster.keyfile="+keyFile,
		"--eez.attesters=http://127.0.0.1:50061", "--eez.attester.address="+attester, "--eez.proofsystem="+proofSystem)

	cfg, err := parse(t, composer...)
	require.NoError(t, err)
	c := cfg.Sequencer.Composer
	require.NotNil(t, c)
	require.Equal(t, crypto.FromECDSA(key), crypto.FromECDSA(c.PosterKey))
	require.Equal(t, []Attester{{URL: "http://127.0.0.1:50061", Address: common.HexToAddress(attester), ProofSystem: common.HexToAddress(proofSystem)}}, c.Attesters)
	require.Equal(t, "http://l1:8545", c.L1)
	require.Equal(t, "http://l1:8545", c.Builder, "the L1 node takes the bundles")
	require.Equal(t, uint64(300), c.MaxBlocks)
	require.Equal(t, uint64(16_777_216), c.MaxGas)
	require.Equal(t, uint64(10_000_000_000), c.PriorityFee)
	require.False(t, c.ExpectExternal)
	require.Equal(t, 50, c.MaxTxs)

	cfg, err = parse(t, append(slices.Clone(composer), "--eez.l1.builder=https://builder.example", "--eez.batch.maxblocks=120",
		"--eez.batch.maxgas=2000000", "--eez.l1.priorityfee=1000000000", "--eez.composer.expectexternal", "--eez.batch.maxtxs=3")...)
	require.NoError(t, err)
	c = cfg.Sequencer.Composer
	require.Equal(t, "https://builder.example", c.Builder)
	require.Equal(t, uint64(120), c.MaxBlocks)
	require.Equal(t, uint64(2_000_000), c.MaxGas)
	require.Equal(t, uint64(1_000_000_000), c.PriorityFee)
	require.True(t, c.ExpectExternal)
	require.Equal(t, 3, c.MaxTxs)
	require.Empty(t, c.L1Front)

	cfg, err = parse(t, append(slices.Clone(composer), "--eez.composer.l1front=127.0.0.1:8547")...)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:8547", cfg.Sequencer.Composer.L1Front)
	require.Empty(t, cfg.Sequencer.Composer.L2Front)

	cfg, err = parse(t, append(slices.Clone(composer), "--eez.composer.l2front=127.0.0.1:8548", "--eez.composer.l2rpc=http://127.0.0.1:8545")...)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:8548", cfg.Sequencer.Composer.L2Front)
	require.Equal(t, "http://127.0.0.1:8545", cfg.Sequencer.Composer.L2RPC)
	cfg, err = parse(t, append(slices.Clone(composer), "--eez.composer.l2front=127.0.0.1:8548")...)
	require.NoError(t, err)
	require.Empty(t, cfg.Sequencer.Composer.L2RPC, "the node's own")

	cfg, err = parse(t, sequencer...)
	require.NoError(t, err)
	require.Nil(t, cfg.Sequencer.Composer)

	attesterKey := filepath.Join(dir, "attester")
	attesterSecret, err := crypto.HexToECDSA("59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(attesterKey, []byte(hex.EncodeToString(crypto.FromECDSA(attesterSecret))), 0o600))
	without := func(flags ...string) []string {
		var out []string
		for _, a := range composer {
			if !slices.ContainsFunc(flags, func(f string) bool { return strings.HasPrefix(a, f) }) {
				out = append(out, a)
			}
		}
		return out
	}
	// Beside its L1, the composer reads, forwards to and posts through that
	// chain alone.
	beside := append([]string{"--eez.enabled", "--eez.chain=eez-devnet", "--eez.composer.l1front=127.0.0.1:8547", "--eez.composer.l2front=127.0.0.1:8548"}, without("--eez.enabled", "--eez.l1.rpc")...)
	cfg, err = parse(t, beside...)
	require.NoError(t, err)
	require.NoError(t, cfg.CheckNode())
	require.Empty(t, cfg.Sequencer.Composer.L1)
	require.Empty(t, cfg.Sequencer.Composer.Builder, "its pool")
	cfg, err = parse(t, append(slices.Clone(beside), "--eez.l1.builder=https://builder.example")...)
	require.NoError(t, err)
	require.Equal(t, "https://builder.example", cfg.Sequencer.Composer.Builder)
	cfg, err = parse(t, append(slices.Clone(beside), "--eez.l1.rpc=http://l1:8545")...)
	require.NoError(t, err)
	require.ErrorIs(t, cfg.CheckNode(), ErrConfig)

	const second = "0x3C44CdDdB6a900fa2b585dd299e03d12FA4293BC"
	quorum := "--eez.attesters=http://127.0.0.1:50061=" + attester + "=" + proofSystem + ",https://attester.example:443=" + second + "=0x0000000000000000000000000000000000000042"
	listed := func(extra ...string) []string {
		var out []string
		for _, a := range composer {
			if !strings.HasPrefix(a, "--eez.attesters") && !strings.HasPrefix(a, "--eez.attester.address") && !strings.HasPrefix(a, "--eez.proofsystem") {
				out = append(out, a)
			}
		}
		return append(append(out, quorum), extra...)
	}
	cfg, err = parse(t, listed()...)
	require.NoError(t, err)
	require.Equal(t, []Attester{
		{URL: "http://127.0.0.1:50061", Address: common.HexToAddress(attester), ProofSystem: common.HexToAddress(proofSystem)},
		{URL: "https://attester.example:443", Address: common.HexToAddress(second), ProofSystem: common.HexToAddress("0x42")},
	}, cfg.Sequencer.Composer.Attesters)
	spaced := "--eez.attesters= http://127.0.0.1:50061 = " + attester + " =" + proofSystem + " , https://attester.example:443=" + second + "= 0x0000000000000000000000000000000000000042 "
	cfg, err = parse(t, append(listed()[:len(listed())-1], spaced)...)
	require.NoError(t, err)
	require.Len(t, cfg.Sequencer.Composer.Attesters, 2)
	require.Equal(t, "http://127.0.0.1:50061", cfg.Sequencer.Composer.Attesters[0].URL)
	entries := func(n int) string {
		v := "--eez.attesters="
		for i := range n {
			if i > 0 {
				v += ","
			}
			v += fmt.Sprintf("http://127.0.0.1:%d=%s=0x%040x", 50000+i, second, i+1)
		}
		return v
	}
	cfg, err = parse(t, append(listed()[:len(listed())-1], entries(16))...)
	require.NoError(t, err)
	require.Len(t, cfg.Sequencer.Composer.Attesters, 16)
	for name, c := range map[string]struct {
		args []string
		want string
	}{
		"list and address":         {append(listed(), "--eez.attester.address="+attester), "--eez.attester.address"},
		"list and proof system":    {append(listed(), "--eez.proofsystem="+proofSystem), "--eez.proofsystem"},
		"duplicate proof system":   {append(listed()[:len(listed())-1], "--eez.attesters=http://a:1="+attester+"="+proofSystem+",http://b:2="+second+"="+proofSystem), "proof system"},
		"entry without a key":      {append(listed()[:len(listed())-1], "--eez.attesters=http://a:1="+attester), "--eez.attesters"},
		"entry with a bad address": {append(listed()[:len(listed())-1], "--eez.attesters=http://a:1=0x12="+proofSystem), "--eez.attesters"},
		"entry with a bad URL":     {append(listed()[:len(listed())-1], "--eez.attesters=a:1="+attester+"="+proofSystem), "--eez.attesters"},
		"seventeen attesters":      {append(listed()[:len(listed())-1], entries(17)), "16"},
		"zero attester":            {append(listed()[:len(listed())-1], "--eez.attesters=http://a:1=0x0000000000000000000000000000000000000000="+proofSystem), "--eez.attesters"},
		"poster is a listed one":   {append(without("--eez.poster.keyfile", "--eez.attesters", "--eez.attester.address", "--eez.proofsystem"), "--eez.poster.keyfile="+attesterKey, "--eez.attesters=http://b:2="+second+"=0x0000000000000000000000000000000000000042,http://a:1="+attester+"="+proofSystem), "attester's key"},
	} {
		_, err := parse(t, c.args...)
		require.ErrorIs(t, err, ErrConfig, name)
		require.ErrorContains(t, err, c.want, name)
	}

	cfg, err = parse(t, append([]string{"--eez.enabled", "--eez.l1.rpc=ws://l1:8546", "--eez.l1.builder=http://builder"}, without("--eez.enabled", "--eez.l1.rpc")...)...)
	require.NoError(t, err)
	require.Equal(t, "http://builder", cfg.Sequencer.Composer.Builder)

	for name, c := range map[string]struct {
		args []string
		want string
	}{
		"no sequencer":          {without("--eez.sequencer", "--eez.proof.time"), "--eez.composer requires --eez.sequencer"},
		"flag without composer": {append(slices.Clone(sequencer), "--eez.batch.maxblocks=120"), "--eez.batch.maxblocks requires --eez.composer"},
		"no poster key":         {without("--eez.poster.keyfile"), "--eez.poster.keyfile"},
		"no prover":             {without("--eez.attesters"), "--eez.composer requires --eez.attesters"},
		"no attester":           {without("--eez.attester.address"), "--eez.attester.address"},
		"no proof system":       {without("--eez.proofsystem"), "--eez.proofsystem"},
		"no L1 node":            {append([]string{"--eez.enabled", "--eez.l1.kv=127.0.0.1:9090"}, without("--eez.enabled", "--eez.l1.rpc")...), "--eez.l1.rpc"},
		"attester TLS without an https attester": {
			append(slices.Clone(composer), "--eez.attesters.tls.cacert="+keyFile),
			"--eez.attesters.tls.cacert without an https attester in --eez.attesters",
		},
		"attester authorities that hold no certificate": {
			append(slices.Clone(composer), "--eez.attesters=https://127.0.0.1:50061", "--eez.attesters.tls.cacert="+keyFile),
			"holds no certificate",
		},
		"attester certificate without its key": {
			append(slices.Clone(composer), "--eez.attesters=https://127.0.0.1:50061", "--eez.attesters.tls.cert="+keyFile),
			"--eez.attesters.tls",
		},
		"bad builder beside its L1": {append(slices.Clone(beside), "--eez.l1.builder=ws://builder"), "--eez.l1.builder"},
		"bad attester":              {append(without("--eez.attester.address"), "--eez.attester.address=0x12"), "--eez.attester.address"},
		"bad proof system":          {append(without("--eez.proofsystem"), "--eez.proofsystem=0x12"), "--eez.proofsystem"},
		"bad prover":                {append(without("--eez.attesters"), "--eez.attesters=127.0.0.1:50061"), "--eez.attesters"},
		"poster is attester":        {append(without("--eez.poster.keyfile"), "--eez.poster.keyfile="+attesterKey), "attester's key"},
		"no blocks":                 {append(slices.Clone(composer), "--eez.batch.maxblocks=0"), "--eez.batch.maxblocks"},
		"no transactions":           {append(slices.Clone(composer), "--eez.batch.maxtxs=0"), "--eez.batch.maxtxs"},
		"gas below a batch":         {append(slices.Clone(composer), "--eez.batch.maxgas=1000000"), "--eez.batch.maxgas"},
		"gas above EIP-7825":        {append(slices.Clone(composer), "--eez.batch.maxgas=16777217"), "--eez.batch.maxgas"},
		"websocket L1 alone":        {append([]string{"--eez.enabled", "--eez.l1.rpc=ws://l1:8546"}, without("--eez.enabled", "--eez.l1.rpc")...), "--eez.l1.builder"},
		"bad builder":               {append(slices.Clone(composer), "--eez.l1.builder=builder:8545"), "--eez.l1.builder"},
		"bad L1 front":              {append(slices.Clone(composer), "--eez.composer.l1front=8547"), "--eez.composer.l1front"},
		"front without composer":    {append(slices.Clone(sequencer), "--eez.composer.l1front=127.0.0.1:8547"), "--eez.composer.l1front requires --eez.composer"},
		"front over a websocket L1": {append([]string{"--eez.enabled", "--eez.l1.rpc=ws://l1:8546", "--eez.l1.builder=http://builder", "--eez.composer.l1front=127.0.0.1:8547"}, without("--eez.enabled", "--eez.l1.rpc")...), "--eez.composer.l1front forwards to --eez.l1.rpc over http(s)"},
		"front over a hostless L1":  {append([]string{"--eez.enabled", "--eez.l1.rpc=http:l1", "--eez.l1.builder=http://builder", "--eez.composer.l1front=127.0.0.1:8547"}, without("--eez.enabled", "--eez.l1.rpc")...), "--eez.composer.l1front forwards to --eez.l1.rpc over http(s)"},
		"external without composer": {append(slices.Clone(sequencer), "--eez.composer.expectexternal"), "--eez.composer.expectexternal requires --eez.composer"},
		"bad L2 front":              {append(slices.Clone(composer), "--eez.composer.l2front=8548", "--eez.composer.l2rpc=http://127.0.0.1:8545"), "--eez.composer.l2front"},
		"L2 RPC without front":      {append(slices.Clone(composer), "--eez.composer.l2rpc=http://127.0.0.1:8545"), "--eez.composer.l2front"},
		"bad L2 RPC":                {append(slices.Clone(composer), "--eez.composer.l2front=127.0.0.1:8548", "--eez.composer.l2rpc=ws://127.0.0.1:8546"), "--eez.composer.l2rpc"},
		"L2 front without composer": {append(slices.Clone(sequencer), "--eez.composer.l2front=127.0.0.1:8548"), "--eez.composer.l2front requires --eez.composer"},
	} {
		_, err := parse(t, c.args...)
		require.ErrorIs(t, err, ErrConfig, name)
		require.ErrorContains(t, err, c.want, name)
	}

	// An endpoint's user info, path and query may carry an API key: errors
	// name its scheme and host only.
	for name, args := range map[string][]string{
		"websocket L1 alone": append([]string{"--eez.enabled", "--eez.l1.rpc=wss://user:secret@l1.example/v3/KEY"}, without("--eez.enabled", "--eez.l1.rpc")...),
		"front over a websocket L1": append([]string{"--eez.enabled", "--eez.l1.rpc=wss://user:secret@l1.example/v3/KEY", "--eez.l1.builder=http://builder", "--eez.composer.l1front=127.0.0.1:8547"},
			without("--eez.enabled", "--eez.l1.rpc")...),
		"bad builder":        append(slices.Clone(composer), "--eez.l1.builder=ftp://user:secret@builder.example/KEY?key=KEY"),
		"bad prover":         append(without("--eez.attesters"), "--eez.attesters=ftp://user:secret@prover.example:1/KEY"),
		"unparsable prover":  append(without("--eez.attesters"), "--eez.attesters=http://user:secret@[prover/KEY"),
		"bad L2 RPC":         append(slices.Clone(composer), "--eez.composer.l2front=127.0.0.1:8548", "--eez.composer.l2rpc=wss://user:secret@l2.example/KEY"),
		"bad attester entry": append(without("--eez.attesters", "--eez.attester.address", "--eez.proofsystem"), "--eez.attesters=http://user:secret@prover.example:1/KEY=0x01"),
	} {
		_, err := parse(t, args...)
		require.ErrorIs(t, err, ErrConfig, name)
		require.NotContains(t, err.Error(), "secret", name)
		require.NotContains(t, err.Error(), "KEY", name)
	}
}

// TestOwnAttesterFlags: a local entry of --eez.attesters is the attester in
// this node, which needs its key and its proof system's verification key and
// can serve other composers, beyond loopback over mutual TLS only. Its flags
// need that entry, of which there is one at most.
func TestOwnAttesterFlags(t *testing.T) {
	dir := t.TempDir()
	write := func(name string) (file string, address string) {
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		file = filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(file, []byte(hex.EncodeToString(crypto.FromECDSA(key))), 0o600))
		return file, crypto.PubkeyToAddress(key.PublicKey).Hex()
	}
	posterKey, poster := write("poster")
	attesterKey, attester := write("attester")
	const proofSystem, vkey = "0xe7f1725E7734CE288F8367e1Bb143E90bb3F0512", "0x00000000000000000000000000000000000000000000000000000000000000ab"
	base := []string{"--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.sequencer", "--eez.proof.time=5s", "--eez.composer", "--eez.poster.keyfile=" + posterKey}
	alone := []string{"--eez.attesters=local", "--eez.attester.address=" + attester, "--eez.proofsystem=" + proofSystem}
	remote := "http://127.0.0.1:50061=0x3C44CdDdB6a900fa2b585dd299e03d12FA4293BC=0x0000000000000000000000000000000000000042"
	beside := []string{"--eez.attesters=" + remote + ", local = " + attester + " = " + proofSystem}
	keys := []string{"--eez.attester.keyfile=" + attesterKey, "--eez.attester.vkey=" + vkey}
	for name, c := range map[string]struct{ args, of []string }{"alone": {alone, nil}, "beside a remote one": {beside, []string{"http://127.0.0.1:50061"}}} {
		cfg, err := parse(t, slices.Concat(base, c.args, keys)...)
		require.NoError(t, err, name)
		composer := cfg.Sequencer.Composer
		own := composer.OwnAttester
		require.NotNil(t, own, name)
		require.True(t, own.Own())
		require.Equal(t, attester, own.Address.Hex())
		require.Equal(t, proofSystem, own.ProofSystem.Hex())
		require.Equal(t, vkey, own.VKey.Hex())
		require.Equal(t, attester, crypto.PubkeyToAddress(own.Key.PublicKey).Hex())
		require.Nil(t, own.Endpoint)
		require.Len(t, composer.Attesters, len(c.of)+1)
		require.Equal(t, own.Attester, composer.Attesters[len(c.of)])
		for i, url := range c.of {
			require.Equal(t, url, composer.Attesters[i].URL)
			require.False(t, composer.Attesters[i].Own())
		}
	}
	cfg, err := parse(t, slices.Concat(base, alone, keys, []string{"--eez.attester.listen=127.0.0.1:50061"})...)
	require.NoError(t, err)
	require.NotNil(t, cfg.Sequencer.Composer.OwnAttester.Endpoint)
	cfg, err = parse(t, slices.Concat(base, []string{"--eez.attesters=" + remote})...)
	require.NoError(t, err)
	require.Nil(t, cfg.Sequencer.Composer.OwnAttester)

	for name, c := range map[string]struct {
		args []string
		want string
	}{
		"no key":                  {slices.Concat(base, alone, keys[1:]), "requires --eez.attester.keyfile"},
		"no verification key":     {slices.Concat(base, alone, keys[:1]), "requires --eez.attester.vkey"},
		"no local entry":          {slices.Concat(base, []string{"--eez.attesters=" + remote}, keys), "--eez.attester.keyfile without a local attester"},
		"listener without entry":  {slices.Concat(base, []string{"--eez.attesters=" + remote, "--eez.attester.listen=127.0.0.1:0"}), "--eez.attester.listen without a local attester"},
		"no composer":             {slices.Concat(base[:4], keys), "--eez.attester.keyfile requires --eez.composer"},
		"two local entries":       {slices.Concat(base, []string{beside[0] + ",local=" + attester + "=0x0000000000000000000000000000000000000043"}, keys), "more than one attester in this node"},
		"missing key file":        {slices.Concat(base, alone, keys[1:], []string{"--eez.attester.keyfile=" + attesterKey + ".none"}), "--eez.attester.keyfile"},
		"another attester's key":  {slices.Concat(base, []string{alone[0], "--eez.attester.address=0x3C44CdDdB6a900fa2b585dd299e03d12FA4293BC", alone[2]}, keys), "not of the attester"},
		"the poster's key":        {slices.Concat(base, []string{alone[0], "--eez.attester.address=" + poster, alone[2], "--eez.attester.keyfile=" + posterKey}, keys[1:]), "separate authorities"},
		"short verification key":  {slices.Concat(base, alone, keys[:1], []string{"--eez.attester.vkey=0xab"}), "--eez.attester.vkey is not 32 bytes hex"},
		"bare verification key":   {slices.Concat(base, alone, keys[:1], []string{"--eez.attester.vkey=" + vkey[2:]}), "--eez.attester.vkey is not 32 bytes hex"},
		"bad listen address":      {slices.Concat(base, alone, keys, []string{"--eez.attester.listen=50061"}), "--eez.attester.listen"},
		"plaintext past loopback": {slices.Concat(base, alone, keys, []string{"--eez.attester.listen=0.0.0.0:50061"}), "not a loopback address"},
		"partial TLS":             {slices.Concat(base, alone, keys, []string{"--eez.attester.listen=0.0.0.0:50061", "--eez.attester.tls.cert=" + posterKey}), "--eez.attester.tls.cacert and --eez.attester.tls.key not set"},
		"TLS without a listener":  {slices.Concat(base, alone, keys, []string{"--eez.attester.tls.cacert=a", "--eez.attester.tls.cert=b", "--eez.attester.tls.key=c"}), "requires --eez.attester.listen"},
		"unreadable certificates": {slices.Concat(base, alone, keys, []string{"--eez.attester.listen=0.0.0.0:50061", "--eez.attester.tls.cacert=a", "--eez.attester.tls.cert=b", "--eez.attester.tls.key=c"}), "TLS"},
	} {
		_, err := parse(t, c.args...)
		require.ErrorIs(t, err, ErrConfig, name)
		require.ErrorContains(t, err, c.want, name)
	}
}

// TestComposerProcessFlags: --eez.composer.sequencer makes the node a
// composer process of that sequencer, following the heads of
// --eez.sequencer.address; it takes the fronts and the sequencer's
// --eez.batch.maxgas, and refuses what the sequencer holds: its keys, the
// settlement and its bounds, the overlay and another source of heads.
func TestComposerProcessFlags(t *testing.T) {
	const signer = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8"
	process := []string{"--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.composer", "--eez.composer.sequencer=http://127.0.0.1:9550", "--eez.sequencer.address=" + signer}
	cfg, err := parse(t, process...)
	require.NoError(t, err)
	require.Nil(t, cfg.Sequencer)
	require.Equal(t, &ComposerProcessConfig{Sequencer: "http://127.0.0.1:9550", Fronts: Fronts{L1: "http://l1:8545"}, MaxGas: composer.MaxPostBatchGas}, cfg.Composer)
	require.Equal(t, common.HexToAddress(signer), *cfg.SequencerAddress)

	cfg, err = parse(t, append(slices.Clone(process), "--eez.composer.name= east ", "--eez.composer.feerecipient=0xfee0000000000000000000000000000000000000",
		"--eez.composer.l1front=127.0.0.1:8601", "--eez.composer.l2front=127.0.0.1:8602", "--eez.composer.l2rpc=http://127.0.0.1:8545",
		"--eez.batch.maxgas=4000000")...)
	require.NoError(t, err)
	require.Equal(t, &ComposerProcessConfig{
		Sequencer: "http://127.0.0.1:9550", Name: "east", FeeRecipient: common.HexToAddress("0xfee0000000000000000000000000000000000000"),
		Fronts: Fronts{L1: "http://l1:8545", L1Front: "127.0.0.1:8601", L2Front: "127.0.0.1:8602", L2RPC: "http://127.0.0.1:8545"}, MaxGas: 4_000_000,
	}, cfg.Composer)

	without := func(flag string) []string {
		return slices.DeleteFunc(slices.Clone(process), func(a string) bool { return strings.HasPrefix(a, flag) })
	}

	// Beside its L1, it composes against that chain; its L2 front reads its
	// own.
	cfg, err = parse(t, append(without("--eez.l1.rpc"), "--eez.chain=eez-devnet", "--eez.composer.l2front=127.0.0.1:8602")...)
	require.NoError(t, err)
	require.NoError(t, cfg.CheckNode())
	require.Equal(t, Fronts{L2Front: "127.0.0.1:8602"}, cfg.Composer.Fronts)

	// An https sequencer is reached over mutual TLS.
	dir := t.TempDir()
	ca := testfixtures.PEMCert(t, dir, "ca", nil)
	testfixtures.PEMCert(t, dir, "client", ca)
	file := func(name string) string { return filepath.Join(dir, name) }
	tlsFlags := []string{"--eez.composer.sequencer.tls.cacert=" + file("ca.pem"), "--eez.composer.sequencer.tls.cert=" + file("client.pem"), "--eez.composer.sequencer.tls.key=" + file("client.key")}
	cfg, err = parse(t, append(append(without("--eez.composer.sequencer"), "--eez.composer.sequencer=https://127.0.0.1:9550"), tlsFlags...)...)
	require.NoError(t, err)
	require.Equal(t, "https://127.0.0.1:9550", cfg.Composer.Sequencer)
	require.NotNil(t, cfg.Composer.SequencerTLS)
	require.Len(t, cfg.Composer.SequencerTLS.Certificates, 1)
	require.NotNil(t, cfg.Composer.SequencerTLS.RootCAs)
	for _, c := range []struct {
		name string
		args []string
	}{
		{"no --eez.composer", slices.DeleteFunc(slices.Clone(process), func(a string) bool { return a == "--eez.composer" })},
		{"with --eez.sequencer", append(slices.Clone(process), "--eez.sequencer", "--eez.proof.time=5s")},
		{"no signer", without("--eez.sequencer.address")},
		{"no L1 node", without("--eez.l1.rpc")},
		{"a settlement flag", append(slices.Clone(process), "--eez.poster.keyfile=/k")},
		{"the sequencer's drain bound", append(slices.Clone(process), "--eez.batch.maxtxs=7")},
		{"the link's listener", append(slices.Clone(process), "--eez.compose.listen=127.0.0.1:9551")},
		{"the listener's certificate", append(slices.Clone(process), "--eez.compose.tls.cert=/c")},
		{"the listener's key", append(slices.Clone(process), "--eez.compose.tls.key=/k")},
		{"the sequencer's key", append(slices.Clone(process), "--eez.sequencer.keyfile=/k")},
		{"the overlay", append(slices.Clone(process), "--eez.p2p.listen=/ip4/0.0.0.0/tcp/9100")},
		{"another head source", append(slices.Clone(process), "--eez.sequencer.rpc=http://seq:8545")},
		{"https without TLS", append(without("--eez.composer.sequencer"), "--eez.composer.sequencer=https://127.0.0.1:9550")},
		{"http with TLS", append(slices.Clone(process), tlsFlags...)},
		{"part of TLS", append(append(without("--eez.composer.sequencer"), "--eez.composer.sequencer=https://127.0.0.1:9550"), tlsFlags[1:]...)},
		{"a key not the certificate's", append(append(without("--eez.composer.sequencer"), "--eez.composer.sequencer=https://127.0.0.1:9550"), tlsFlags[0], tlsFlags[1], "--eez.composer.sequencer.tls.key="+file("ca.key"))},
		{"TLS without a sequencer", []string{"--eez.enabled", "--eez.l1.rpc=http://l1:8545", tlsFlags[0]}},
		{"no port", append(without("--eez.composer.sequencer"), "--eez.composer.sequencer=http://127.0.0.1")},
		{"a path", append(without("--eez.composer.sequencer"), "--eez.composer.sequencer=http://127.0.0.1:9550/x")},
		{"credentials", append(without("--eez.composer.sequencer"), "--eez.composer.sequencer=http://user:secret@127.0.0.1:9550")},
		{"credentials over TLS", append(without("--eez.composer.sequencer"), "--eez.composer.sequencer=https://user:secret@127.0.0.1:9550")},
		{"a batch gas limit out of range", append(slices.Clone(process), "--eez.batch.maxgas=1000")},
		{"a name without a sequencer", []string{"--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.composer.name=east"}},
		{"a fee recipient without a sequencer", []string{"--eez.enabled", "--eez.l1.rpc=http://l1:8545", "--eez.composer.feerecipient=0xfee0000000000000000000000000000000000000"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := parse(t, c.args...)
			require.ErrorIs(t, err, ErrConfig)
			require.NotContains(t, err.Error(), "secret")
		})
	}
}

// TestCheckChainRefusesComposerProcess: a composer process builds rollup0
// blocks only, as the sequencer it serves produces them; any other rule set
// refuses it, with or without an L2 front.
func TestCheckChainRefusesComposerProcess(t *testing.T) {
	for _, process := range []*Config{
		{Composer: &ComposerProcessConfig{}},
		{Composer: &ComposerProcessConfig{Fronts: Fronts{L2Front: "127.0.0.1:8602"}}},
	} {
		require.NoError(t, process.checkRuleSet(config.Rollup0))
		for _, rs := range []uint64{config.RollupX, config.RollupXV01, config.SpecProduction} {
			require.ErrorIs(t, process.checkRuleSet(rs), ErrConfig, "rule set %d", rs)
		}
	}
}
