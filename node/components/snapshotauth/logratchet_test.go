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

package snapshotauth

import (
	"crypto/ecdsa"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// extend appends one entry to a log, rotating authority to next.
func extend(t *testing.T, g *scid.Genesis, prev []map[string]any, signer *ecdsa.PrivateKey, next *ecdsa.PrivateKey, at time.Time) []map[string]any {
	t.Helper()
	after, err := crypto.GenerateKey()
	require.NoError(t, err)
	entry, err := scid.AppendEntry(t.Context(), prev[len(prev)-1], scid.EntryParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&next.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&after.PublicKey))},
		Time:          at,
	}, scid.LocalSigner(signer))
	require.NoError(t, err)
	return append(append([]map[string]any{}, prev...), entry)
}

func TestLogRatchet_FirstSightIsAccepted(t *testing.T) {
	g, _, _ := mintLog(t)
	r := NewLogRatchet()

	require.NoError(t, r.Accept(g.SCID, []map[string]any{g.Doc}))
}

// A prefix of a valid log is a valid log, so truncation is invisible to
// verification alone. Withholding the last rotation leaves a retired key
// looking current, which defeats the one thing rotation is for.
func TestLogRatchet_RefusesATruncatedLog(t *testing.T) {
	g, _, next := mintLog(t)
	full := extend(t, g, []map[string]any{g.Doc}, next, next, rotatedAt)

	r := NewLogRatchet()
	require.NoError(t, r.Accept(g.SCID, full))

	err := r.Accept(g.SCID, []map[string]any{g.Doc})
	require.ErrorContains(t, err, "shorter")
}

func TestLogRatchet_AcceptsAnExtension(t *testing.T) {
	g, _, next := mintLog(t)
	r := NewLogRatchet()
	require.NoError(t, r.Accept(g.SCID, []map[string]any{g.Doc}))

	require.NoError(t, r.Accept(g.SCID, extend(t, g, []map[string]any{g.Doc}, next, next, rotatedAt)))
}

// An authority that signs two different successors has forked its own log,
// and both forks verify internally. Length alone would not notice.
func TestLogRatchet_RefusesAForkAtTheMark(t *testing.T) {
	g, _, next := mintLog(t)
	one := extend(t, g, []map[string]any{g.Doc}, next, next, rotatedAt)
	other := extend(t, g, []map[string]any{g.Doc}, next, next, rotatedAt.Add(time.Hour))

	r := NewLogRatchet()
	require.NoError(t, r.Accept(g.SCID, one))

	err := r.Accept(g.SCID, other)
	require.ErrorContains(t, err, "fork")
}

// A longer log that does not contain the mark is a fork too, however far it
// has run on.
func TestLogRatchet_RefusesALongerForkThatDropsTheMark(t *testing.T) {
	g, _, next := mintLog(t)
	one := extend(t, g, []map[string]any{g.Doc}, next, next, rotatedAt)
	other := extend(t, g, []map[string]any{g.Doc}, next, next, rotatedAt.Add(time.Hour))
	longer := extend(t, g, other, next, next, rotatedAt.Add(2*time.Hour))

	r := NewLogRatchet()
	require.NoError(t, r.Accept(g.SCID, one))

	err := r.Accept(g.SCID, longer)
	require.ErrorContains(t, err, "fork")
}

// Identities are tracked apart: one being further on says nothing about
// another.
func TestLogRatchet_MarksAreKeptPerIdentity(t *testing.T) {
	g, _, next := mintLog(t)
	other, _, _ := mintLog(t)

	r := NewLogRatchet()
	require.NoError(t, r.Accept(g.SCID, extend(t, g, []map[string]any{g.Doc}, next, next, rotatedAt)))
	require.NoError(t, r.Accept(other.SCID, []map[string]any{other.Doc}))
}

// Re-presenting the log already accepted is the common case — a peer that
// agrees with us must not look like an attack.
func TestLogRatchet_AcceptsTheSameLogAgain(t *testing.T) {
	g, _, next := mintLog(t)
	full := extend(t, g, []map[string]any{g.Doc}, next, next, rotatedAt)

	r := NewLogRatchet()
	require.NoError(t, r.Accept(g.SCID, full))
	require.NoError(t, r.Accept(g.SCID, full))
}

// A ratchet that forgets on restart is not one: the first peer after a
// restart could walk the node back to a retired key.
func TestLogRatchet_SurvivesARestart(t *testing.T) {
	g, _, next := mintLog(t)
	full := extend(t, g, []map[string]any{g.Doc}, next, next, rotatedAt)
	path := filepath.Join(t.TempDir(), "identity-marks.json")

	r, err := LoadLogRatchet(path)
	require.NoError(t, err)
	require.NoError(t, r.Accept(g.SCID, full))

	again, err := LoadLogRatchet(path)
	require.NoError(t, err)
	err = again.Accept(g.SCID, []map[string]any{g.Doc})
	require.ErrorContains(t, err, "shorter")
}

// A node that has never resolved anything starts with an empty ratchet
// rather than refusing to start.
func TestLogRatchet_MissingFileIsNotAnError(t *testing.T) {
	r, err := LoadLogRatchet(filepath.Join(t.TempDir(), "nothing-here.json"))
	require.NoError(t, err)
	_, seen := r.Depth("anything")
	require.False(t, seen)
}

// Damaged marks are refused rather than ignored: silently starting from
// nothing is how a ratchet becomes a suggestion.
func TestLogRatchet_DamagedMarksAreAnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity-marks.json")
	require.NoError(t, os.WriteFile(path, []byte("{not json"), 0o600))

	_, err := LoadLogRatchet(path)
	require.Error(t, err)
}
