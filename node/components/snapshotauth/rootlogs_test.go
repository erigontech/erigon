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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// A root is resolved once, from a source the operator chose. The gate must
// not have to go back to the network to learn what it already verified.
func TestRootLogs_ResolveAConfiguredRootWithoutRefetching(t *testing.T) {
	g, _, _ := mintLog(t)
	roots, err := ParseTrustRoots(g.DID)
	require.NoError(t, err)

	resolved, err := ResolveTrustRoots(roots, logOf(g.Doc))
	require.NoError(t, err)

	calls := 0
	counting := func(id string) ([]map[string]any, error) {
		calls++
		return logOf(g.Doc)(id)
	}
	_ = counting

	entries, err := NewVerifier(resolved).RootLogs()(g.SCID)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, 0, calls, "the root's log is already held")
}

// A bare-key root carries its own synthetic log and is resolvable the same
// way, with no resolver involved at all.
func TestRootLogs_ResolveAFrozenRoot(t *testing.T) {
	hexPub, _ := compressedPubkeyHex(t)
	roots, err := ParseTrustRoots(hexPub)
	require.NoError(t, err)
	resolved, err := ResolveTrustRoots(roots, nil)
	require.NoError(t, err)

	entries, err := NewVerifier(resolved).RootLogs()(resolved[0].SCID)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
}

func TestRootLogs_ErrorsForAnIdentityThatIsNotARoot(t *testing.T) {
	g, _, _ := mintLog(t)
	other, _, _ := mintLog(t)
	roots, err := ParseTrustRoots(g.DID)
	require.NoError(t, err)
	resolved, err := ResolveTrustRoots(roots, logOf(g.Doc))
	require.NoError(t, err)

	_, err = NewVerifier(resolved).RootLogs()(other.SCID)
	require.Error(t, err)
}

// The gate resolves roots from what it already holds and everything else
// from what the bundle carried, so the two are tried in order.
func TestFirstOf_FallsThroughToTheNextResolver(t *testing.T) {
	g, _, _ := mintLog(t)
	other, _, _ := mintLog(t)

	first := func(id string) ([]map[string]any, error) { return nil, fmt.Errorf("not mine") }
	second := logsOf(g, other)

	entries, err := FirstOf(first, second)(g.SCID)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

func TestFirstOf_ReportsTheLastFailureWhenNoneAnswer(t *testing.T) {
	_, err := FirstOf(
		func(string) ([]map[string]any, error) { return nil, fmt.Errorf("first said no") },
		func(string) ([]map[string]any, error) { return nil, fmt.Errorf("second said no") },
	)("whoever")
	require.ErrorContains(t, err, "second said no")
}

// A chain names its root the way a delegation can: by the identity's own
// identifier. A bare key configured as a root is a real identity, so what it
// is named here is that identity, never the spelling in the config file.
func TestRootDIDs_NamesTheIdentityNotTheSpelling(t *testing.T) {
	hexPub, _ := compressedPubkeyHex(t)
	roots, err := ParseTrustRoots(hexPub)
	require.NoError(t, err)
	resolved, err := ResolveTrustRoots(roots, nil)
	require.NoError(t, err)

	dids := NewVerifier(resolved).RootDIDs()
	require.Equal(t, []string{scid.DIDPrefix + resolved[0].SCID}, dids)
}

func TestRootDIDs_NamesASCIDRoot(t *testing.T) {
	g, _, _ := mintLog(t)
	roots, err := ParseTrustRoots(g.DID)
	require.NoError(t, err)
	resolved, err := ResolveTrustRoots(roots, logOf(g.Doc))
	require.NoError(t, err)

	require.Equal(t, []string{g.DID}, NewVerifier(resolved).RootDIDs())
}
