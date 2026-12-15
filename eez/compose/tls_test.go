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

package compose

import (
	"crypto/tls"
	"net"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/internal/testfixtures"
	"github.com/erigontech/erigon/eez/prove"
	"github.com/erigontech/erigon/node/gointerfaces/grpcutil"
)

// TestMutualTLS: over mutual TLS the sequencer serves a composer process
// whose certificate its CA signs and turns away one without a certificate or
// with another CA's; a composer process turns away a sequencer its CA did not
// sign. An https sequencer takes TLS, an http one none.
func TestMutualTLS(t *testing.T) {
	dir := t.TempDir()
	ca := testfixtures.PEMCert(t, dir, "ca", nil)
	testfixtures.PEMCert(t, dir, "sequencer", ca)
	testfixtures.PEMCert(t, dir, "composer", ca)
	testfixtures.PEMCert(t, dir, "stranger", testfixtures.PEMCert(t, dir, "other", nil))
	file := func(name string) string { return filepath.Join(dir, name) }

	h := signedHarness(t)
	creds, err := grpcutil.TLS(file("ca.pem"), file("sequencer.pem"), file("sequencer.key"))
	require.NoError(t, err)
	lis, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	g := h.server.GRPC(creds)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)
	url := "https://" + lis.Addr().String()

	trusting := func(ca, cert, key string) *tls.Config {
		config, err := prove.ClientTLS(file(ca), cert, key)
		require.NoError(t, err)
		return config
	}
	composer := trusting("ca.pem", file("composer.pem"), file("composer.key"))
	chain := sealedChain(1)
	h.blocks[chain[0].Hash()] = chain[0]
	h.headers[1] = chain[0].Header()
	h.heads.sign(chain[0])
	require.Equal(t, chain[0].Hash(), receive(t, followAt(t, h, url, composer, testConfig, testSequencer).heads).Head.BlockHash)

	subscribe := func(config *tls.Config) error {
		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(config)))
		require.NoError(t, err)
		defer conn.Close()
		stream, err := composepb.NewComposeClient(conn).Subscribe(t.Context(), testConfig.Request(secretOf(9)))
		if err == nil {
			_, err = stream.Recv()
		}
		return err
	}
	require.NoError(t, subscribe(composer))
	for name, config := range map[string]*tls.Config{
		"no certificate":            trusting("ca.pem", "", ""),
		"another CA's certificate":  trusting("ca.pem", file("stranger.pem"), file("stranger.key")),
		"a sequencer of another CA": trusting("other.pem", file("composer.pem"), file("composer.key")),
	} {
		require.Equal(t, codes.Unavailable, status.Code(subscribe(config)), name)
	}

	_, err = NewClient(url, nil, testConfig, testSequencer, testDomain, "test", log.New())
	require.Error(t, err)
	_, err = NewClient("http://"+lis.Addr().String(), composer, testConfig, testSequencer, testDomain, "test", log.New())
	require.Error(t, err)
}
