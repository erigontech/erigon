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
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/components/snapshotauth"
)

const (
	pinnedSeg  = "v1.1-000000-000500-headers.seg"
	offeredSeg = "v1.1-000500-001000-headers.seg"
)

func advertising(segs ...string) *downloader.ChainTomlV2 {
	adv := &downloader.ChainTomlV2{
		Version:           downloader.ChainTomlV2Version,
		AuthorityUCANHash: "bundle",
		Meta:              map[string]string{"erigondb.toml": "m1"},
		Salt:              map[string]string{"salt-state.txt": "s1"},
		Domains: map[string]*downloader.DomainManifest{"accounts": {
			Coverage: [2]uint64{0, 64},
			Files:    []downloader.DomainFileEntry{{Name: "v1.0-accounts.0-64.kv", Range: [2]uint64{0, 64}, Hash: "a1"}},
		}},
	}
	for _, s := range segs {
		adv.Blocks = append(adv.Blocks, downloader.BlockFileEntry{Name: s, Hash: "h-" + s})
	}
	return adv
}

func pinnedView(floor int) *snapshotsync.CanonicalView {
	return snapshotsync.NewCanonicalView(snapcfg.PreverifiedItems{
		{Name: pinnedSeg, Hash: "h-" + pinnedSeg},
		{Name: "erigondb.toml", Hash: "m1"},
	}, snapcfg.QuorumConfig{F: 0.5, QFloor: floor})
}

func TestCanonicalValidatorKeepsOnlyCanonicalEntries(t *testing.T) {
	validate := CanonicalValidator(pinnedView(1), log.New())

	got := validate(nil, advertising(pinnedSeg, offeredSeg))

	require.NotNil(t, got)
	require.Equal(t, []downloader.BlockFileEntry{{Name: pinnedSeg, Hash: "h-" + pinnedSeg}}, got.Blocks)
	require.Equal(t, map[string]string{"erigondb.toml": "m1"}, got.Meta)
	require.Empty(t, got.Salt)
	require.Empty(t, got.Domains)
	require.Equal(t, "bundle", got.AuthorityUCANHash)
}

func TestCanonicalValidatorCountsOnlyAVerifiedIssuer(t *testing.T) {
	view := pinnedView(1)
	validate := CanonicalValidator(view, log.New())

	validate(nil, advertising(offeredSeg))
	require.False(t, view.IsCanonical(offeredSeg, "h-"+offeredSeg), "an unverified offer casts no vote")

	got := validate([]byte("issuer-1"), advertising(offeredSeg))
	require.True(t, view.IsCanonical(offeredSeg, "h-"+offeredSeg))
	require.Len(t, got.Blocks, 1)
	require.Len(t, got.Domains["accounts"].Files, 1)
	require.Equal(t, [2]uint64{0, 64}, got.Domains["accounts"].Coverage)
}

func TestCanonicalValidatorRejectsAManifestWithNothingCanonical(t *testing.T) {
	validate := CanonicalValidator(snapshotsync.NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2}), log.New())
	require.Nil(t, validate([]byte("issuer-1"), advertising(offeredSeg)))
}

func TestTrustConfigForRefusesNoRoot(t *testing.T) {
	ratchet := filepath.Join(t.TempDir(), "snapshot-logs.ratchet")
	for _, spec := range []string{"", "any"} {
		_, err := TrustConfigFor("test", spec, snapcfg.TrustPostureAuto, "", ratchet, "", nil, 0)
		require.Error(t, err, "spec %q", spec)
	}
}

func TestTrustConfigForTheDevRoot(t *testing.T) {
	ratchet := filepath.Join(t.TempDir(), "snapshot-logs.ratchet")
	cfg, err := TrustConfigFor("test", snapshotauth.DevRootSpec, snapcfg.TrustPostureAuto, "", ratchet, "", nil, 7)
	require.NoError(t, err)
	require.NotNil(t, cfg.Verifier)
	require.NotNil(t, cfg.Ratchet)
	require.Equal(t, snapshotauth.CommandAdvertise, cfg.RequiredCommand)
	require.Equal(t, snapshotauth.CommandActivateSnapshot, cfg.ServeCommand)
	require.EqualValues(t, 7, cfg.CutBlock)
}

func TestTrustConfigForAShippedChainInTransitionNeedsNoRoot(t *testing.T) {
	ratchet := filepath.Join(t.TempDir(), "snapshot-logs.ratchet")
	cfg, err := TrustConfigFor(networkname.Mainnet, "", snapcfg.TrustPostureAuto, "", ratchet, "", nil, 0)
	require.NoError(t, err)
	require.Nil(t, cfg, "no root: every peer supplies, none votes")

	_, err = TrustConfigFor(networkname.Mainnet, "", snapcfg.TrustPostureStrict, "", ratchet, "", nil, 0)
	require.Error(t, err)
}

func TestTrustConfigForARootInTransitionStillVerifies(t *testing.T) {
	ratchet := filepath.Join(t.TempDir(), "snapshot-logs.ratchet")
	cfg, err := TrustConfigFor(networkname.Mainnet, snapshotauth.DevRootSpec, snapcfg.TrustPostureAuto, "", ratchet, "", nil, 0)
	require.NoError(t, err)
	require.NotNil(t, cfg.Verifier)
	require.True(t, cfg.Transition)

	cfg, err = TrustConfigFor(networkname.Mainnet, snapshotauth.DevRootSpec, snapcfg.TrustPostureStrict, "", ratchet, "", nil, 0)
	require.NoError(t, err)
	require.False(t, cfg.Transition)
}
