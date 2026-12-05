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

package ucanhttp

import (
	"crypto/ecdsa"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/node/components/snapshotauth/ucan"
)

var now = time.Unix(1700000500, 0).UTC()

type identity struct {
	*scid.Genesis
	key  *ecdsa.PrivateKey
	next *ecdsa.PrivateKey
	log  []byte
}

func newIdentity(t *testing.T) identity {
	t.Helper()
	cur, err := crypto.GenerateKey()
	require.NoError(t, err)
	next, err := crypto.GenerateKey()
	require.NoError(t, err)
	g, err := scid.NewChainGenesis(scid.GenesisParams{
		Chain:         scid.ChainRef{Name: "hoodi", GenesisHash: common.HexToHash("0xbe1a")},
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&cur.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&next.PublicKey))},
		Time:          time.Unix(1700000000, 0).UTC(),
	})
	require.NoError(t, err)
	log, err := scid.MarshalLog([]map[string]any{g.Doc})
	require.NoError(t, err)
	return identity{Genesis: g, key: cur, next: next, log: log}
}

// world: root grants the caller /initiate/rpc; the server knows only the root.
type world struct {
	root, caller, server identity
	grant                []byte
	grantCID             string
	srv                  *Server
	served               []*Authorized
}

func newWorld(t *testing.T, granted string) *world {
	w := &world{root: newIdentity(t), caller: newIdentity(t), server: newIdentity(t)}
	g, err := ucan.Seal(t.Context(), &ucan.Delegation{
		Issuer: w.root.DID, Audience: w.caller.DID, Subject: w.root.DID, Command: granted,
	}, scid.LocalSigner(w.root.key))
	require.NoError(t, err)
	w.grant = g
	w.grantCID, err = ucan.CID(g)
	require.NoError(t, err)
	w.srv = &Server{
		Self: w.server.DID,
		Resolve: func(id string) ([]map[string]any, error) {
			if id == w.root.SCID {
				return []map[string]any{w.root.Doc}, nil
			}
			return nil, fmt.Errorf("no log for %s", id)
		},
		Permit:      func(a *Authorized) bool { return a.Invocation.Subject == w.root.DID },
		MaxLifetime: 15 * time.Minute,
		Cache:       NewCache(time.Hour, 16),
		Now:         func() time.Time { return now },
	}
	return w
}

func (w *world) invocation(t *testing.T, command, audience string) []byte {
	t.Helper()
	exp := now.Add(5 * time.Minute).Unix()
	raw, err := ucan.SealInvocation(t.Context(), &ucan.Invocation{
		Issuer: w.caller.DID, Subject: w.root.DID, Audience: audience,
		Command: command, Proofs: []string{w.grantCID}, Expires: &exp,
	}, scid.LocalSigner(w.caller.key))
	require.NoError(t, err)
	return raw
}

func (w *world) do(t *testing.T, command string, inv []byte, proofs, logs [][]byte) *httptest.ResponseRecorder {
	t.Helper()
	h := w.srv.Require(command, http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		a, ok := FromContext(r.Context())
		if !ok {
			rw.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.served = append(w.served, a)
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	if inv != nil {
		require.NoError(t, Attach(req, inv, proofs, logs))
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestServer_AcceptsAGrantedCaller(t *testing.T) {
	w := newWorld(t, "/initiate/rpc")
	rec := w.do(t, "/initiate/rpc/eth", w.invocation(t, "/initiate/rpc/eth", w.server.DID),
		[][]byte{w.grant}, [][]byte{w.caller.log})

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Len(t, w.served, 1)
	require.Equal(t, w.caller.DID, w.served[0].Invocation.Issuer)
	require.NotEmpty(t, rec.Header().Get(HeaderCacheExpiry))
}

// Tokens and logs are sent once; later requests name the proofs by CID.
func TestServer_AcceptsLaterRequestsThatOnlyNameTheirProofs(t *testing.T) {
	w := newWorld(t, "/initiate/rpc")
	inv := w.invocation(t, "/initiate/rpc/eth", w.server.DID)
	require.Equal(t, http.StatusOK, w.do(t, "/initiate/rpc/eth", inv, [][]byte{w.grant}, [][]byte{w.caller.log}).Code)

	rec := w.do(t, "/initiate/rpc/eth", inv, nil, nil)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
}

func TestServer_AsksForTheProofsItDoesNotHold(t *testing.T) {
	w := newWorld(t, "/initiate/rpc")
	rec := w.do(t, "/initiate/rpc/eth", w.invocation(t, "/initiate/rpc/eth", w.server.DID), nil, [][]byte{w.caller.log})

	require.Equal(t, http.StatusNotExtended, rec.Code, rec.Body.String())
	require.NotEmpty(t, rec.Header().Get(HeaderCacheExpiry))
	var body struct {
		Prf []string `json:"prf"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Equal(t, []string{w.grantCID}, body.Prf)
}

func TestServer_RefusesWithoutAToken(t *testing.T) {
	w := newWorld(t, "/initiate/rpc")
	rec := w.do(t, "/initiate/rpc/eth", nil, nil, nil)
	require.Equal(t, http.StatusUnauthorized, rec.Code)
	require.Contains(t, rec.Header().Get("WWW-Authenticate"), "Bearer")
}

func TestServer_RefusesAMalformedToken(t *testing.T) {
	w := newWorld(t, "/initiate/rpc")
	h := w.srv.Require("/initiate/rpc/eth", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	req.Header.Set("Authorization", "Bearer not-a-token")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	require.Equal(t, http.StatusUnauthorized, rec.Code)
}

func TestServer_RefusesAnExpiredToken(t *testing.T) {
	w := newWorld(t, "/initiate/rpc")
	inv := w.invocation(t, "/initiate/rpc/eth", w.server.DID)
	w.srv.Now = func() time.Time { return now.Add(time.Hour) }

	rec := w.do(t, "/initiate/rpc/eth", inv, [][]byte{w.grant}, [][]byte{w.caller.log})
	require.Equal(t, http.StatusUnauthorized, rec.Code)
}

func TestServer_RefusesATokenForAnotherServer(t *testing.T) {
	w := newWorld(t, "/initiate/rpc")
	other := newIdentity(t)
	rec := w.do(t, "/initiate/rpc/eth", w.invocation(t, "/initiate/rpc/eth", other.DID),
		[][]byte{w.grant}, [][]byte{w.caller.log})
	require.Equal(t, http.StatusUnauthorized, rec.Code)
}

func TestServer_ForbidsACommandTheGrantDoesNotCover(t *testing.T) {
	w := newWorld(t, "/initiate/rpc")
	rec := w.do(t, "/initiate/map", w.invocation(t, "/initiate/map", w.server.DID),
		[][]byte{w.grant}, [][]byte{w.caller.log})
	require.Equal(t, http.StatusForbidden, rec.Code)
}

func TestServer_ForbidsAuthorityRootedWhereTheServerDoesNotTrust(t *testing.T) {
	w := newWorld(t, "/initiate/rpc")
	w.srv.Permit = func(*Authorized) bool { return false }
	rec := w.do(t, "/initiate/rpc/eth", w.invocation(t, "/initiate/rpc/eth", w.server.DID),
		[][]byte{w.grant}, [][]byte{w.caller.log})
	require.Equal(t, http.StatusForbidden, rec.Code)
}

// Nothing is cached before its chain verifies, so a refused request cannot
// leave tokens behind for a later one to lean on.
func TestServer_CachesNothingFromARefusedRequest(t *testing.T) {
	w := newWorld(t, "/initiate/rpc")
	other := newIdentity(t)
	refused := w.do(t, "/initiate/rpc/eth", w.invocation(t, "/initiate/rpc/eth", other.DID),
		[][]byte{w.grant}, [][]byte{w.caller.log})
	require.Equal(t, http.StatusUnauthorized, refused.Code)

	rec := w.do(t, "/initiate/rpc/eth", w.invocation(t, "/initiate/rpc/eth", w.server.DID), nil, [][]byte{w.caller.log})
	require.Equal(t, http.StatusNotExtended, rec.Code)
}

// The bearer spec has a 510 retry send only the proofs listed: those that
// came with the refused request count as held.
func TestServer_ARetrySendsOnlyTheProofsAsked(t *testing.T) {
	w := newWorld(t, "/initiate/rpc")
	op := newIdentity(t)
	toOp, err := ucan.Seal(t.Context(), &ucan.Delegation{
		Issuer: w.root.DID, Audience: op.DID, Subject: w.root.DID, Command: "/initiate",
	}, scid.LocalSigner(w.root.key))
	require.NoError(t, err)
	toCaller, err := ucan.Seal(t.Context(), &ucan.Delegation{
		Issuer: op.DID, Audience: w.caller.DID, Subject: w.root.DID, Command: "/initiate/rpc",
	}, scid.LocalSigner(op.key))
	require.NoError(t, err)
	opCID, err := ucan.CID(toOp)
	require.NoError(t, err)
	callerCID, err := ucan.CID(toCaller)
	require.NoError(t, err)

	exp := now.Add(5 * time.Minute).Unix()
	inv, err := ucan.SealInvocation(t.Context(), &ucan.Invocation{
		Issuer: w.caller.DID, Subject: w.root.DID, Audience: w.server.DID,
		Command: "/initiate/rpc/eth", Proofs: []string{opCID, callerCID}, Expires: &exp,
	}, scid.LocalSigner(w.caller.key))
	require.NoError(t, err)
	logs := [][]byte{w.caller.log, op.log}

	first := w.do(t, "/initiate/rpc/eth", inv, [][]byte{toOp}, logs)
	require.Equal(t, http.StatusNotExtended, first.Code)
	require.Contains(t, first.Body.String(), callerCID)
	require.NotContains(t, first.Body.String(), opCID)

	retry := w.do(t, "/initiate/rpc/eth", inv, [][]byte{toCaller}, logs)
	require.Equal(t, http.StatusOK, retry.Code, retry.Body.String())
}

// rotated returns the identity's log after its key moves to the next one.
func (id identity) rotated(t *testing.T) identity {
	t.Helper()
	later, err := crypto.GenerateKey()
	require.NoError(t, err)
	entry, err := scid.AppendEntry(t.Context(), id.Doc, scid.EntryParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&id.next.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&later.PublicKey))},
		Time:          now.Add(-time.Minute),
	}, scid.LocalSigner(id.next))
	require.NoError(t, err)
	log, err := scid.MarshalLog([]map[string]any{id.Doc, entry})
	require.NoError(t, err)
	return identity{Genesis: id.Genesis, key: id.next, next: later, log: log}
}

// Once the server has seen a rotation, a caller sending the log from before
// it cannot bring the retired key back.
func TestServer_RefusesARetiredKeyPresentedWithAnOlderLog(t *testing.T) {
	w := newWorld(t, "/initiate/rpc")
	retired := w.caller
	w.caller = retired.rotated(t)
	ok := w.do(t, "/initiate/rpc/eth", w.invocation(t, "/initiate/rpc/eth", w.server.DID),
		[][]byte{w.grant}, [][]byte{w.caller.log})
	require.Equal(t, http.StatusOK, ok.Code, ok.Body.String())

	w.caller = retired
	rec := w.do(t, "/initiate/rpc/eth", w.invocation(t, "/initiate/rpc/eth", w.server.DID),
		[][]byte{w.grant}, [][]byte{retired.log})
	require.Equal(t, http.StatusUnauthorized, rec.Code, rec.Body.String())
}
