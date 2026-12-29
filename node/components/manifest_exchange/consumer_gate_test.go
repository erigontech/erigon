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
	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
)

const (
	pinnedSeg  = "v1.1-000000-000500-headers.seg"
	offeredSeg = "v1.1-000500-001000-headers.seg"

	jaggedHistory = "history/v2.1-accounts.397-400.v"
)

func advertising(segs ...string) *downloader.ChainTomlV2 {
	adv := &downloader.ChainTomlV2{
		Version:           downloader.ChainTomlV2Version,
		AuthorityUCANHash: "bundle",
		Meta:              []downloader.PlainFileEntry{{Name: "erigondb.toml", Hash: "m1"}},
		Salt:              []downloader.PlainFileEntry{{Name: "salt-state.txt", Hash: "s1"}},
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
	validate := CanonicalValidator(pinnedView(1), snapshotinv.NewInventory(), log.New())

	got := validate(nil, advertising(pinnedSeg, offeredSeg))

	require.NotNil(t, got)
	require.Equal(t, []downloader.BlockFileEntry{{Name: pinnedSeg, Hash: "h-" + pinnedSeg}}, got.Blocks)
	require.Equal(t, []downloader.PlainFileEntry{{Name: "erigondb.toml", Hash: "m1"}}, got.Meta)
	require.Empty(t, got.Salt)
	require.Empty(t, got.Domains)
	require.Equal(t, "bundle", got.AuthorityUCANHash)
}

func TestCanonicalValidatorCountsOnlyAVerifiedIssuer(t *testing.T) {
	view := pinnedView(1)
	validate := CanonicalValidator(view, snapshotinv.NewInventory(), log.New())

	validate(nil, advertising(offeredSeg))
	require.False(t, view.IsCanonical(offeredSeg, "h-"+offeredSeg), "an unverified offer casts no vote")

	got := validate([]byte("issuer-1"), advertising(offeredSeg))
	require.True(t, view.IsCanonical(offeredSeg, "h-"+offeredSeg))
	require.Len(t, got.Blocks, 1)
	require.Len(t, got.Domains["accounts"].Files, 1)
	require.Equal(t, [2]uint64{0, 64}, got.Domains["accounts"].Coverage)
}

func TestCanonicalValidatorRejectsAManifestWithNothingCanonical(t *testing.T) {
	validate := CanonicalValidator(snapshotsync.NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2}), snapshotinv.NewInventory(), log.New())
	require.Nil(t, validate([]byte("issuer-1"), advertising(offeredSeg)))
}

// A namespace that requires a content check drops a canonical entry declaring
// none, and the vote is still counted: canonicality is what the swarm says about
// a name, while refusing the offer is this node's own policy.
func TestCanonicalValidatorRefusesAnUnattestedEntryWithoutDroppingTheVote(t *testing.T) {
	inv := snapshotinv.NewInventory()
	d := snapshotinv.DefaultDisposition()
	d.RequireAttested = true
	inv.SetDisposition(snapshotinv.NamespaceDomains, d)

	view := pinnedView(1)
	got := CanonicalValidator(view, inv, log.New())([]byte("issuer-1"), advertising(pinnedSeg))

	require.NotNil(t, got)
	require.True(t, view.IsCanonical("v1.0-accounts.0-64.kv", "a1"),
		"the issuer's vote is counted before this node applies its own accept policy")
	require.Empty(t, got.Domains["accounts"].Files,
		"the domains namespace requires a vouching and the entry declares none")
	require.Len(t, got.Blocks, 1, "the blocks namespace asked for no vouching")
}

// A transitional entry is held out of the count on purpose, so the filter that
// reads the count must not then erase it — the two policies would compose to
// withholding bytes a peer is seeding and advertising.
func TestCanonicalValidatorKeepsATransitionalEntryItDidNotVoteFor(t *testing.T) {
	view := pinnedView(1)
	adv := advertising(pinnedSeg)
	adv.Domains["accounts"].Files = append(adv.Domains["accounts"].Files,
		downloader.DomainFileEntry{
			Name:               jaggedHistory,
			Range:              [2]uint64{397, 400},
			Kind:               "history",
			Hash:               "j1",
			PendingReplacement: true,
		})

	got := CanonicalValidator(view, snapshotinv.NewInventory(), log.New())([]byte("issuer-1"), adv)

	require.NotNil(t, got)
	require.False(t, view.IsCanonical(jaggedHistory, "j1"),
		"a transitional shape must not accumulate quorum")

	var names []string
	for _, f := range got.Domains["accounts"].Files {
		names = append(names, f.Name)
	}
	require.Contains(t, names, jaggedHistory,
		"kept out of the count, so the count must not decide whether it can be fetched")
}

// The transitional exemption follows from being held out of the count, so it
// belongs to an issuer whose vote would have been counted. Otherwise the flag
// is a way past the catalogue rather than a consequence of it.
func TestCanonicalValidatorRefusesATransitionalEntryFromAnUnverifiedIssuer(t *testing.T) {
	adv := advertising(pinnedSeg)
	adv.Domains["accounts"].Files = append(adv.Domains["accounts"].Files,
		downloader.DomainFileEntry{
			Name:               jaggedHistory,
			Range:              [2]uint64{397, 400},
			Kind:               "history",
			Hash:               "j1",
			PendingReplacement: true,
		})

	got := CanonicalValidator(pinnedView(1), snapshotinv.NewInventory(), log.New())(nil, adv)

	require.NotNil(t, got)
	for _, dm := range got.Domains {
		if dm == nil {
			continue
		}
		for _, f := range dm.Files {
			require.NotEqual(t, jaggedHistory, f.Name,
				"an unverified offer casts no vote, so it gets no route around one")
		}
	}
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
