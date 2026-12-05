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

package manifest_exchange

import (
	"crypto/ecdsa"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// fleet is a fork's validator set as the identity model sees it: ONE identity
// that binds several devp2p keys, rather than one identity per host.
//
// That is what makes a fork's validators a single principal — the parent
// grants the fork once, and every validator advertises under it.
type fleet struct {
	genesis *scid.Genesis
	// current is the key the fleet's log names as its authority NOW. Every
	// log entry rotates it, so a membership change moves it.
	current   *ecdsa.PrivateKey
	successor *ecdsa.PrivateKey
	keys      []*ecdsa.PrivateKey
	entries   []map[string]any
}

func newFleet(t *testing.T, size int) *fleet {
	t.Helper()
	authority, err := crypto.GenerateKey()
	require.NoError(t, err)
	successor, err := crypto.GenerateKey()
	require.NoError(t, err)

	keys := make([]*ecdsa.PrivateKey, size)
	bound := make([][]byte, size)
	for i := range keys {
		keys[i], err = crypto.GenerateKey()
		require.NoError(t, err)
		bound[i] = crypto.CompressPubkey(&keys[i].PublicKey)
	}

	g, err := scid.NewNodeGenesis(scid.NodeParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&authority.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&successor.PublicKey))},
		NodeKeys:      bound,
		Time:          time.Now().Add(-2 * time.Hour),
	})
	require.NoError(t, err)

	return &fleet{
		genesis: g, current: authority, successor: successor,
		keys: keys, entries: []map[string]any{g.Doc},
	}
}

// retire drops a validator from the binding. Every log entry rotates the
// authority key, which is why the grant to this fleet is signed by the PARENT
// and not by the fleet — a fleet that could invalidate its own grant by
// changing its membership would be unusable.
func (f *fleet) retire(t *testing.T, drop int) {
	t.Helper()
	third, err := crypto.GenerateKey()
	require.NoError(t, err)

	bound := make([][]byte, 0, len(f.keys)-1)
	for i, k := range f.keys {
		if i == drop {
			continue
		}
		bound = append(bound, crypto.CompressPubkey(&k.PublicKey))
	}
	entry, err := scid.AppendEntry(t.Context(), f.genesis.Doc, scid.EntryParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&f.successor.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&third.PublicKey))},
		NodeKeys:      bound,
		Time:          time.Now().Add(-time.Hour),
	}, scid.LocalSigner(f.successor))
	require.NoError(t, err)
	f.entries = append(f.entries, entry)
	f.current, f.successor = f.successor, third
}

func (f *fleet) logBytes(t *testing.T) []byte {
	t.Helper()
	raw, err := scid.MarshalLog(f.entries)
	require.NoError(t, err)
	return raw
}

// member presents one validator of the fleet as a peer: its own devp2p key,
// the fleet's identity, the fleet's log.
func (f *fleet) member(t *testing.T, i int) *peerIdentity {
	t.Helper()
	return &peerIdentity{
		key:       f.keys[i],
		authority: f.current,
		genesis:   f.genesis,
		logBytes:  f.logBytes(t),
	}
}

// A fork's validators are one identity binding many hosts, so the parent
// grants the fork once and every validator advertises under that single
// grant — no per-host credential, and one voice in the parent's quorum.
func TestValidatorFleet_ManyHostsOneGrantOneVoice(t *testing.T) {
	te := newTrustEnv(t, nil)
	f := newFleet(t, 3)

	var mu sync.Mutex
	var issuers [][]byte
	te.p.SetCanonicalValidator(func(issuer []byte, adv *downloader.ChainTomlV2) *downloader.ChainTomlV2 {
		mu.Lock()
		issuers = append(issuers, issuer)
		mu.Unlock()
		return adv
	})

	bundle, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
		Delegations: [][]byte{te.harness.grantTo(t, f.genesis.DID, snapshotauth.CommandSnapshot)},
		Logs:        [][]byte{f.logBytes(t), logBytesOf(t, te.harness.genesis)},
	})
	require.NoError(t, err)

	for i := range f.keys {
		peer := f.member(t, i)
		v2Hash := te.seed(t, peer, "fleet-"+string(rune('a'+i)), bundle)
		te.connect(t, peer, v2Hash)
		want := i + 1
		waitFor(t, func() bool { return te.receivedCount() == want },
			2*time.Second, "every bound validator is accepted on the fleet's one grant")
	}

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, issuers, 3)
	require.Equal(t, []byte(f.genesis.DID), issuers[0])
	for _, got := range issuers {
		require.Equal(t, issuers[0], got, "three hosts, one principal")
	}
}

// A host the fleet never bound cannot ride the fleet's grant, which is what
// stops the grant being bearer paper for anyone who copies the bundle.
func TestValidatorFleet_UnboundHostCannotRideTheGrant(t *testing.T) {
	te := newTrustEnv(t, nil)
	f := newFleet(t, 2)

	stranger, err := crypto.GenerateKey()
	require.NoError(t, err)
	impostor := &peerIdentity{
		key: stranger, authority: f.current,
		genesis: f.genesis, logBytes: f.logBytes(t),
	}

	bundle, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
		Delegations: [][]byte{te.harness.grantTo(t, f.genesis.DID, snapshotauth.CommandSnapshot)},
		Logs:        [][]byte{f.logBytes(t), logBytesOf(t, te.harness.genesis)},
	})
	require.NoError(t, err)

	v2Hash := te.seed(t, impostor, "fleet-impostor", bundle)
	te.settled(t, te.connect(t, impostor, v2Hash))

	require.Equal(t, 0, te.receivedCount(),
		"the grant names the identity; the log says which hosts are it")
}

// Retiring a validator stops it advertising, and does so without touching the
// grant: the parent signed that, so a fleet changing its own membership
// cannot invalidate its own authority.
func TestValidatorFleet_RetiredHostStopsAdvertising(t *testing.T) {
	te := newTrustEnv(t, nil)
	f := newFleet(t, 2)
	f.retire(t, 1)

	bundle, err := snapshotauth.MarshalBundle(&snapshotauth.ProofBundle{
		Delegations: [][]byte{te.harness.grantTo(t, f.genesis.DID, snapshotauth.CommandSnapshot)},
		Logs:        [][]byte{f.logBytes(t), logBytesOf(t, te.harness.genesis)},
	})
	require.NoError(t, err)

	kept := f.member(t, 0)
	v2Hash := te.seed(t, kept, "fleet-kept", bundle)
	te.connect(t, kept, v2Hash)
	waitFor(t, func() bool { return te.receivedCount() == 1 },
		2*time.Second, "the grant still stands after the fleet rotated its membership")

	retired := f.member(t, 1)
	v2Hash = te.seed(t, retired, "fleet-retired", bundle)
	te.settled(t, te.connect(t, retired, v2Hash))

	require.Equal(t, 1, te.receivedCount(),
		"a retired host is no longer this identity and stops being accepted")
}
