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

package swarmauth

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// memberSocket is a node granted its swarm membership by grantRoot, judging
// others against trustDID.
func memberSocket(t *testing.T, grantLog []map[string]any, grantSigner scid.Signer, trustDID string) *Socket {
	t.Helper()
	memberLog, memberDID, memberNode := newMember(t)
	bundle := grantedBundle(t, grantLog, grantSigner, memberLog, memberDID, snapshotauth.CommandSwarmJoin)

	s, err := Listen(t.Context(), Config{
		Addr:   "127.0.0.1:0",
		DID:    memberDID,
		Signer: memberNode,
		Bundle: func(context.Context) ([]byte, error) { return bundle, nil },
		Gate:   Gate{Roots: []string{trustDID}, Command: snapshotauth.CommandSwarmJoin},
		Now:    func() time.Time { return handshakeAt },
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestSocket_AdmittedMembersExchangeBytes(t *testing.T) {
	rootLog, rootDID, rootSigner := newRoot(t)
	a := memberSocket(t, rootLog, rootSigner, rootDID)
	b := memberSocket(t, rootLog, rootSigner, rootDID)

	type accepted struct {
		conn net.Conn
		err  error
	}
	inbound := make(chan accepted, 1)
	go func() {
		conn, err := b.Accept()
		inbound <- accepted{conn, err}
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	out, err := a.Dial(ctx, b.Addr().String())
	require.NoError(t, err)
	_, err = out.Write([]byte("ping"))
	require.NoError(t, err)

	got := <-inbound
	require.NoError(t, got.err)
	buf := make([]byte, 4)
	_, err = io.ReadFull(got.conn, buf)
	require.NoError(t, err)
	require.Equal(t, "ping", string(buf))
}

// A peer whose chain reaches a root this node does not configure never
// reaches the BitTorrent handshake, so knowing an info-hash is not enough.
func TestSocket_RefusesAPeerNoConfiguredRootGranted(t *testing.T) {
	strangerLog, _, strangerSigner := newRoot(t)
	rootLog, rootDID, rootSigner := newRoot(t)

	stranger := memberSocket(t, strangerLog, strangerSigner, rootDID)
	guard := memberSocket(t, rootLog, rootSigner, rootDID)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, err := stranger.Dial(ctx, guard.Addr().String())
	require.Error(t, err)
}
