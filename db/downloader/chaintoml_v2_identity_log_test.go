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

package downloader

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/p2p/enr"
)

func publishedManifest(t *testing.T, snapDir string) *ChainTomlV2 {
	t.Helper()
	entries, err := os.ReadDir(snapDir)
	require.NoError(t, err)
	var newest string
	for _, e := range entries {
		n := e.Name()
		if strings.HasPrefix(n, ChainTomlV2BaseName+".") && strings.HasSuffix(n, ".toml") {
			newest = n
		}
	}
	require.NotEmpty(t, newest, "no published manifest in %s", snapDir)
	raw, err := os.ReadFile(filepath.Join(snapDir, newest))
	require.NoError(t, err)
	m, err := ParseV2(raw)
	require.NoError(t, err)
	return m
}

func publisherWithLog(t *testing.T, snapDir string, log func() ([]byte, error)) *RollingV2Publisher {
	t.Helper()
	pub, err := NewRollingV2Publisher(snapDir, NewAtomicTorrentFS(snapDir), nil)
	require.NoError(t, err)
	pub.SetENRFingerprint(testENRFP)
	pub.SetIdentityLogSource(log)
	return pub
}

// The log is how a consumer resolves the publisher's identity, so the
// manifest has to say where to get it.
func TestRollingV2Publisher_StampsTheIdentityLogHash(t *testing.T) {
	snapDir := t.TempDir()
	pub := publisherWithLog(t, snapDir, func() ([]byte, error) {
		return []byte(`[{"versionId":"one"}]`), nil
	})

	_, err := pub.Publish(context.Background(), rollingTestInventory(t, 0x70), 12345, func(enr.ChainToml) {})
	require.NoError(t, err)

	m := publishedManifest(t, snapDir)
	require.Len(t, m.IdentityLogHash, 40, "a torrent info-hash in hex")

	var found string
	entries, err := os.ReadDir(snapDir)
	require.NoError(t, err)
	for _, e := range entries {
		if kind, _, _, ok := ParseChainSidecarFileName(e.Name()); ok && kind == SidecarKindIdentityLog {
			found = e.Name()
		}
	}
	require.NotEmpty(t, found, "the log itself must be on disk to be served")
}

// A publisher with no identity leaves the field empty rather than
// advertising something nobody can fetch.
func TestRollingV2Publisher_NoIdentityLogLeavesTheFieldEmpty(t *testing.T) {
	snapDir := t.TempDir()
	pub, err := NewRollingV2Publisher(snapDir, NewAtomicTorrentFS(snapDir), nil)
	require.NoError(t, err)
	pub.SetENRFingerprint(testENRFP)

	_, err = pub.Publish(context.Background(), rollingTestInventory(t, 0x70), 12345, func(enr.ChainToml) {})
	require.NoError(t, err)
	require.Empty(t, publishedManifest(t, snapDir).IdentityLogHash)
}

// A log changes on rotation, a manifest on every retire. Republishing an
// unchanged log must not churn its info-hash, or consumers refetch an
// identity that did not change.
func TestRollingV2Publisher_UnchangedLogKeepsItsInfoHash(t *testing.T) {
	snapDir := t.TempDir()
	pub := publisherWithLog(t, snapDir, func() ([]byte, error) {
		return []byte(`[{"versionId":"one"}]`), nil
	})
	inv := rollingTestInventory(t, 0x70)

	_, err := pub.Publish(context.Background(), inv, 12345, func(enr.ChainToml) {})
	require.NoError(t, err)
	first := publishedManifest(t, snapDir).IdentityLogHash

	_, err = pub.Publish(context.Background(), inv, 12346, func(enr.ChainToml) {})
	require.NoError(t, err)
	require.Equal(t, first, publishedManifest(t, snapDir).IdentityLogHash)
}

func TestRollingV2Publisher_AGrownLogGetsANewInfoHash(t *testing.T) {
	snapDir := t.TempDir()
	entries := `[{"versionId":"one"}]`
	pub := publisherWithLog(t, snapDir, func() ([]byte, error) { return []byte(entries), nil })
	inv := rollingTestInventory(t, 0x70)

	_, err := pub.Publish(context.Background(), inv, 12345, func(enr.ChainToml) {})
	require.NoError(t, err)
	first := publishedManifest(t, snapDir).IdentityLogHash

	entries = `[{"versionId":"one"},{"versionId":"two"}]`
	_, err = pub.Publish(context.Background(), inv, 12346, func(enr.ChainToml) {})
	require.NoError(t, err)
	require.NotEqual(t, first, publishedManifest(t, snapDir).IdentityLogHash)
}

// The Authority UCAN's existing name is already of this shape, so one
// parser serves both rather than a parallel set per artefact.
func TestChainSidecarFileName_RoundTrip(t *testing.T) {
	for _, kind := range []string{SidecarKindAuthorityUCAN, SidecarKindIdentityLog} {
		name := ChainSidecarFileName(kind, testENRFP, "0123456789abcdef")
		gotKind, fp, rev, ok := ParseChainSidecarFileName(name)
		require.True(t, ok, "%s", name)
		require.Equal(t, kind, gotKind)
		require.Equal(t, testENRFP, fp)
		require.Equal(t, "0123456789abcdef", rev)
	}
}

func TestChainSidecarFileName_AuthorityNameIsUnchanged(t *testing.T) {
	require.Equal(t,
		ChainAuthorityUCANFileName(testENRFP, "0123456789abcdef"),
		ChainSidecarFileName(SidecarKindAuthorityUCAN, testENRFP, "0123456789abcdef"),
		"renaming the existing sidecar would strand every published manifest")
}

func TestChainSidecarFileName_RejectsOtherShapes(t *testing.T) {
	for _, n := range []string{
		"chain.v2.a1b2c3d4e5f60718.0123456789abcdef.toml",
		"v1.2-accounts.0-256.kv",
		"chain.ucan.authority.zz.0123456789abcdef.bin",
	} {
		_, _, _, ok := ParseChainSidecarFileName(n)
		require.False(t, ok, "%s", n)
	}
}

// ParseV2 keeps its own struct so Blocks can be decoded as either shape,
// which means a field added to ChainTomlV2 is silently dropped on parse
// until someone remembers two more places. Catch that here rather than
// in a consumer that quietly sees an empty value.
func TestParseV2_CarriesEveryScalarField(t *testing.T) {
	m := &ChainTomlV2{Version: ChainTomlV2Version}
	v := reflect.ValueOf(m).Elem()
	typ := v.Type()

	var set []string
	for i := range typ.NumField() {
		f := typ.Field(i)
		if f.Type.Kind() != reflect.String || f.Tag.Get("toml") == "" {
			continue
		}
		v.Field(i).SetString("value-of-" + f.Name)
		set = append(set, f.Name)
	}
	require.NotEmpty(t, set)

	raw, err := MarshalV2(m)
	require.NoError(t, err)
	back, err := ParseV2(raw)
	require.NoError(t, err)

	got := reflect.ValueOf(back).Elem()
	for _, name := range set {
		require.Equal(t, "value-of-"+name, got.FieldByName(name).String(),
			"%s survived Marshal but ParseV2 dropped it", name)
	}
}
