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

package snapshotsync

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snapcfg"
)

var viewT0 = time.Date(2026, 5, 20, 12, 0, 0, 0, time.UTC)

func issuer(n int) []byte { return []byte{byte(n)} }

func items(pairs ...string) snapcfg.PreverifiedItems {
	out := make(snapcfg.PreverifiedItems, 0, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		out = append(out, snapcfg.PreverifiedItem{Name: pairs[i], Hash: pairs[i+1]})
	}
	return out
}

func canonicalHas(v *CanonicalView, name, hash string) bool {
	return v.IsCanonical(name, hash)
}

func countName(v *CanonicalView, name string) int {
	n := 0
	for _, it := range v.Canonical() {
		if it.Name == name {
			n++
		}
	}
	return n
}

// TestCanonicalView_PromotesAtFloor: with QFloor=2, an entry needs two
// distinct issuers; one issuer is below the floor.
func TestCanonicalView_PromotesAtFloor(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	e := items("a.seg", "h1")

	require.False(t, v.Observe(issuer(1), e, viewT0))
	require.False(t, canonicalHas(v, "a.seg", "h1"))
	require.Equal(t, 0, v.Version())

	require.True(t, v.Observe(issuer(2), e, viewT0))
	require.True(t, canonicalHas(v, "a.seg", "h1"))
	require.Equal(t, 1, v.Version())

	// Re-observing by an already-counted issuer promotes nothing new.
	require.False(t, v.Observe(issuer(2), e, viewT0))
	require.Equal(t, 1, v.Version())
}

// TestCanonicalView_FractionRaisesQuorum: with QFloor=1 the fraction
// dominates. Once 10 distinct issuers have been observed (Q =
// ceil(0.5*10) = 5), an entry that only 2 of them advertise does not
// reach canonical.
func TestCanonicalView_FractionRaisesQuorum(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 1})

	// Build the population to N=10 first.
	for i := 1; i <= 10; i++ {
		v.Observe(issuer(i), items("y.seg", "hy"), viewT0)
	}
	// x.seg is introduced late, advertised by only 2 of the 10.
	v.Observe(issuer(1), items("x.seg", "hx"), viewT0)
	v.Observe(issuer(2), items("x.seg", "hx"), viewT0)

	require.False(t, canonicalHas(v, "x.seg", "hx"), "2 of 10 issuers is below Q=5")
	require.True(t, canonicalHas(v, "y.seg", "hy"), "all 10 issuers clears Q=5")
}

// TestCanonicalView_MonotonicNoDemote: an entry promoted at a low Q
// stays canonical after Q rises past its issuer count.
func TestCanonicalView_PromotionSurvivesRisingQuorum(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})

	v.Observe(issuer(1), items("x.seg", "hx"), viewT0)
	require.True(t, v.Observe(issuer(2), items("x.seg", "hx"), viewT0))
	require.True(t, canonicalHas(v, "x.seg", "hx"))

	// Eight more issuers advertise something else — Q climbs to 5.
	for i := 3; i <= 10; i++ {
		v.Observe(issuer(i), items("y.seg", "hy"), viewT0)
	}
	require.True(t, canonicalHas(v, "x.seg", "hx"),
		"Observe never demotes — a rising quorum does not un-promote; explicit Demote is the only demotion path")
}

// TestCanonicalView_GenesisAlwaysCanonical: genesis entries are
// canonical without quorum and survive GC.
func TestCanonicalView_GenesisAlwaysCanonical(t *testing.T) {
	v := NewCanonicalView(items("g.seg", "gh"), snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	v.SetGCWindow(time.Hour)

	require.True(t, canonicalHas(v, "g.seg", "gh"))
	v.GC(viewT0.Add(48 * time.Hour))
	require.True(t, canonicalHas(v, "g.seg", "gh"), "genesis is never GC'd")
}

// A merge widens the range, so a constituent and the file that absorbs it are
// different names. Both accumulate quorum independently and both stay
// canonical, which is why a merge transition needs no special handling. Two
// hashes for the SAME name is a different matter — see
// TestCanonicalView_EvenSplitPromotesNeither.
func TestCanonicalView_MergeFormsCoexist(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})

	const (
		constituent = "v1.1-003900-004000-transactions.seg"
		merged      = "v1.1-003900-004400-transactions.seg"
	)
	for i := 1; i <= 2; i++ {
		v.Observe(issuer(i), items(constituent, "hsmall", merged, "hmerged"), viewT0)
	}

	require.True(t, canonicalHas(v, constituent, "hsmall"))
	require.True(t, canonicalHas(v, merged, "hmerged"))
}

// GC forgets observations, not promotions.
func TestCanonicalView_GCKeepsPromotionWhenAdvertisersAge(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	v.SetGCWindow(time.Hour)

	v.Observe(issuer(1), items("s.seg", "hs"), viewT0)
	v.Observe(issuer(2), items("s.seg", "hs"), viewT0)
	require.True(t, canonicalHas(v, "s.seg", "hs"))

	require.Equal(t, 0, v.GC(viewT0.Add(30*time.Minute)), "within window — nothing expired")
	require.Equal(t, 1, v.GC(viewT0.Add(2*time.Hour)), "past window — observations expired")
	require.True(t, canonicalHas(v, "s.seg", "hs"),
		"aging is a population change; only a consensus change may demote")

	// Re-observation after the expiry is a no-op for canonicity: the binding
	// never stopped being canonical.
	v.Observe(issuer(1), items("s.seg", "hs"), viewT0.Add(3*time.Hour))
	require.True(t, canonicalHas(v, "s.seg", "hs"))
}

// A member promoted long ago, whose observations have since aged out, still
// counts towards its set being complete. Otherwise the first member the GC
// forgets blocks every later promotion in the same set.
func TestCanonicalView_AgedPromotionStillCompletesItsSet(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	v.SetGCWindow(time.Hour)

	members := []string{"a.seg"}
	v.SetMembership(func(string) ([]string, bool) { return members, true })

	v.Observe(issuer(1), items("a.seg", "h1"), viewT0)
	v.Observe(issuer(2), items("a.seg", "h1"), viewT0)
	require.True(t, canonicalHas(v, "a.seg", "h1"))

	require.Equal(t, 1, v.GC(viewT0.Add(2*time.Hour)))

	// The set definition grows once the accessor is known.
	members = []string{"a.seg", "a.idx"}
	at := viewT0.Add(3 * time.Hour)
	v.Observe(issuer(1), items("a.idx", "h2"), at)
	v.Observe(issuer(2), items("a.idx", "h2"), at)

	require.True(t, canonicalHas(v, "a.idx", "h2"),
		"a.seg is promoted, so the set is complete even though its observations aged out")
}

// TestCanonicalView_VersionAdvancesPerBatch: the version counter
// advances once per Observe that promotes new entries, not otherwise.
func TestCanonicalView_VersionAdvancesPerBatch(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})

	require.Equal(t, 0, v.Version())
	v.Observe(issuer(1), items("a.seg", "ha", "b.seg", "hb"), viewT0)
	require.Equal(t, 0, v.Version(), "single issuer promotes nothing")

	v.Observe(issuer(2), items("a.seg", "ha", "b.seg", "hb"), viewT0)
	require.Equal(t, 1, v.Version(), "one batch promoted a.seg and b.seg together")

	v.Observe(issuer(3), items("a.seg", "ha"), viewT0)
	require.Equal(t, 1, v.Version(), "no new entry — version unchanged")
}

// TestCanonicalView_StateRoundTrip: MarshalState/RestoreState preserves
// promotions, the version counter, the issuer set, and partial
// (not-yet-quorum) observations.
func TestCanonicalView_StateRoundTrip(t *testing.T) {
	v := NewCanonicalView(items("g.seg", "gh"), snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	v.Observe(issuer(1), items("a.seg", "ha"), viewT0)
	v.Observe(issuer(2), items("a.seg", "ha"), viewT0) // a.seg promoted
	v.Observe(issuer(3), items("b.seg", "hb"), viewT0) // b.seg seen once only
	require.Equal(t, 1, v.Version())

	blob, err := v.MarshalState()
	require.NoError(t, err)

	restored := NewCanonicalView(items("g.seg", "gh"), snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	require.NoError(t, restored.RestoreState(blob))

	require.Equal(t, 1, restored.Version())
	require.True(t, canonicalHas(restored, "g.seg", "gh"))
	require.True(t, canonicalHas(restored, "a.seg", "ha"))
	require.False(t, canonicalHas(restored, "b.seg", "hb"))

	// b.seg's single restored sighting still counts towards its quorum: with
	// issuer 4 joining, two of four is short of a majority, and issuer 1
	// backing it as well carries it.
	require.False(t, restored.Observe(issuer(4), items("b.seg", "hb"), viewT0))
	require.False(t, canonicalHas(restored, "b.seg", "hb"))
	require.True(t, restored.Observe(issuer(1), items("b.seg", "hb"), viewT0))
	require.True(t, canonicalHas(restored, "b.seg", "hb"))
	require.Equal(t, 2, restored.Version())

	// issuer(3) was restored into the issuer set — re-observing adds nothing.
	require.False(t, restored.Observe(issuer(3), items("b.seg", "hb"), viewT0))
}

// TestCanonicalView_RestoreRejectsCorrupt: a malformed snapshot is an
// error so the caller can log and start fresh.
func TestCanonicalView_RestoreRejectsCorrupt(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	require.Error(t, v.RestoreState([]byte("not json")))
}

// TestCanonicalView_DedupGenesisAndPromoted: an entry identical to a
// genesis (name, hash) pair is not duplicated when also promoted.
func TestCanonicalView_DedupGenesisAndPromoted(t *testing.T) {
	v := NewCanonicalView(items("g.seg", "gh"), snapcfg.QuorumConfig{F: 0.5, QFloor: 2})

	v.Observe(issuer(1), items("g.seg", "gh"), viewT0)
	v.Observe(issuer(2), items("g.seg", "gh"), viewT0)
	require.Equal(t, 1, countName(v, "g.seg"), "genesis entry not duplicated by promotion")
}

// TestCanonicalSlot: a slot is the file name with its v<major>.<minor>-
// version prefix stripped, so reversioning variants share a slot.
func TestCanonicalSlot(t *testing.T) {
	require.Equal(t, "accounts.0-2048.kv", CanonicalSlot("v1.0-accounts.0-2048.kv"))
	require.Equal(t, CanonicalSlot("v1.0-accounts.0-2048.kv"), CanonicalSlot("v2.0-accounts.0-2048.kv"),
		"version variants of the same logical file share a slot")
	require.Equal(t, "000000-000500-headers.seg", CanonicalSlot("v1.1-000000-000500-headers.seg"))
	require.Equal(t, "salt-state.txt", CanonicalSlot("salt-state.txt"), "no version prefix → own slot")
}

// TestCanonicalView_CanonicalBySlotReversioning: both version variants of
// a logical file are canonical and group under one slot — the state of a
// reversioning window.
func TestCanonicalView_CanonicalBySlotReversioning(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	for i := 1; i <= 2; i++ {
		v.Observe(issuer(i), items(
			"v1.0-accounts.0-2048.kv", "h1",
			"v2.0-accounts.0-2048.kv", "h2",
		), viewT0)
	}
	variants := v.CanonicalBySlot()["domain/accounts.0-2048.kv"]
	require.Len(t, variants, 2, "both version variants are canonical under one slot")
}

// TestCanonicalView_Demote: a consensus-driven rewind drops the orphaned
// entries; below-boundary entries and genesis are retained, and the
// dropped entry's observations are cleared so a single stale
// re-advertisement cannot revive it.
func TestCanonicalView_Demote(t *testing.T) {
	v := NewCanonicalView(items("v1.0-g.0-100.seg", "gh"), snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	for i := 1; i <= 2; i++ {
		v.Observe(issuer(i), items(
			"v1.0-x.100-200.seg", "hx",
			"v1.0-y.200-300.seg", "hy",
		), viewT0)
	}
	require.True(t, canonicalHas(v, "v1.0-x.100-200.seg", "hx"))
	require.True(t, canonicalHas(v, "v1.0-y.200-300.seg", "hy"))

	// A rewind orphans the range from block 200 up.
	dropped := v.Demote(func(name string) bool { return name == "v1.0-y.200-300.seg" })
	require.Equal(t, 1, dropped)
	require.True(t, canonicalHas(v, "v1.0-x.100-200.seg", "hx"), "below-boundary entry retained")
	require.False(t, canonicalHas(v, "v1.0-y.200-300.seg", "hy"), "orphaned entry demoted")
	require.True(t, canonicalHas(v, "v1.0-g.0-100.seg", "gh"), "genesis never demoted")

	// Observations were cleared — a single stale re-advertisement (below
	// the QFloor of 2) does not revive the demoted entry.
	v.Observe(issuer(1), items("v1.0-y.200-300.seg", "hy"), viewT0)
	require.False(t, canonicalHas(v, "v1.0-y.200-300.seg", "hy"))
}

// TestCanonicalView_Digest: the digest is a content identity — equal for
// equal canonical content regardless of observation order, and it changes
// on demotion.
func TestCanonicalView_Digest(t *testing.T) {
	mk := func() *CanonicalView {
		return NewCanonicalView(items("v1.0-g.0-100.seg", "gh"), snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	}
	a, b := mk(), mk()
	a.Observe(issuer(1), items("v1.0-x.100-200.seg", "hx"), viewT0)
	a.Observe(issuer(2), items("v1.0-x.100-200.seg", "hx"), viewT0)
	// Same promotions on b, issuers observed in the opposite order.
	b.Observe(issuer(2), items("v1.0-x.100-200.seg", "hx"), viewT0)
	b.Observe(issuer(1), items("v1.0-x.100-200.seg", "hx"), viewT0)
	require.Equal(t, a.Digest(), b.Digest(), "same canonical content → same digest, regardless of observation order")

	before := a.Digest()
	a.Demote(func(name string) bool { return name == "v1.0-x.100-200.seg" })
	require.NotEqual(t, before, a.Digest(), "demotion changes the digest")
}

// An issuer gets one vote per name. Advertising a second hash for a name it
// already backed moves its vote rather than adding one, so a hostile or
// flip-flopping issuer cannot carry two competing bindings towards quorum at
// the same time.
func TestCanonicalView_IssuerVotesOncePerName(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0, QFloor: 3})

	v.Observe(issuer(1), items("x.seg", "ha"), viewT0)
	v.Observe(issuer(2), items("x.seg", "ha"), viewT0)

	// Issuer 1 switches to a different hash for the same name.
	v.Observe(issuer(1), items("x.seg", "hb"), viewT0.Add(time.Minute))

	// Issuer 3 joins ha. Counting issuer 1's withdrawn vote would take ha to
	// three and promote it; counting it once leaves ha at two.
	v.Observe(issuer(3), items("x.seg", "ha"), viewT0.Add(2*time.Minute))

	require.False(t, canonicalHas(v, "x.seg", "ha"),
		"issuer 1 moved its vote to hb; ha has only two backers")
	require.Equal(t, 0, countName(v, "x.seg"), "split vote promotes nothing")
}

// Two competing hashes for one name can never both be canonical. With four
// issuers, ceil(0.5*4) is two, so an even split cleared the old threshold on
// both sides and promoted both bindings. A split promotes nothing until the
// swarm settles on one hash.
func TestCanonicalView_EvenSplitPromotesNeither(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})

	// All four issuers are known before any of them votes on y.seg, so the
	// split is judged against the full population rather than a growing one.
	for i := 1; i <= 4; i++ {
		v.Observe(issuer(i), items("z.seg", "hz"), viewT0)
	}

	v.Observe(issuer(1), items("y.seg", "ha"), viewT0.Add(time.Minute))
	v.Observe(issuer(2), items("y.seg", "ha"), viewT0.Add(time.Minute))
	v.Observe(issuer(3), items("y.seg", "hb"), viewT0.Add(time.Minute))
	v.Observe(issuer(4), items("y.seg", "hb"), viewT0.Add(time.Minute))

	require.Equal(t, 0, countName(v, "y.seg"), "2 of 4 is not a majority either way")

	// A fifth issuer breaks the tie: ha now holds three of five.
	v.Observe(issuer(5), items("y.seg", "ha"), viewT0.Add(2*time.Minute))
	require.True(t, canonicalHas(v, "y.seg", "ha"))
	require.Equal(t, 1, countName(v, "y.seg"))
}

// The static-to-dynamic bootstrap: a node pins its chain's preverified set as
// canonical genesis v0, and from that moment settled history is canonical with
// no observations at all — a thin peer set limits what the node can ADD to the
// view, never what it can fetch from it. Quorum then only has to cover what has
// evolved since.
func TestCanonicalView_StaticToDynamicBootstrap(t *testing.T) {
	snapDir := t.TempDir()
	pinned := items(
		"v1.1-000000-000500-headers.seg", "1111111111111111111111111111111111111111",
		"v1.1-000000-000500-bodies.seg", "2222222222222222222222222222222222222222",
	)
	require.NoError(t, snapcfg.WritePinnedGenesis(snapDir, pinned))

	genesis, present, err := snapcfg.LoadPinnedGenesis(snapDir)
	require.NoError(t, err)
	require.True(t, present, "a pinned v0 is what enables the canonical view at all")

	v := NewCanonicalView(genesis, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})

	// Static half: canonical before any peer has said anything.
	require.True(t, canonicalHas(v, "v1.1-000000-000500-headers.seg",
		"1111111111111111111111111111111111111111"))
	require.True(t, canonicalHas(v, "v1.1-000000-000500-bodies.seg",
		"2222222222222222222222222222222222222222"))

	// Dynamic half: anything past v0 has to earn its place.
	const (
		evolving = "v1.1-000500-001000-headers.seg"
		hash     = "3333333333333333333333333333333333333333"
	)
	v.Observe(issuer(1), items(evolving, hash), viewT0)
	require.False(t, canonicalHas(v, evolving, hash), "one issuer is not a quorum")

	v.Observe(issuer(2), items(evolving, hash), viewT0)
	require.True(t, canonicalHas(v, evolving, hash), "quorum promotes it")

	// Aging demotes neither half.
	v.SetGCWindow(time.Hour)
	v.GC(viewT0.Add(2 * time.Hour))
	require.True(t, canonicalHas(v, "v1.1-000000-000500-headers.seg",
		"1111111111111111111111111111111111111111"), "genesis is never demoted")
	require.True(t, canonicalHas(v, evolving, hash), "a promoted binding outlives its advertisers")
}

// IsCanonical is the per-entry lookup the download gate needs: it answers for
// one (name, hash) without building the whole set, and a wrong hash for a
// canonical name is not canonical.
func TestCanonicalView_IsCanonical(t *testing.T) {
	v := NewCanonicalView(items("g.seg", "gh"), snapcfg.QuorumConfig{F: 0.5, QFloor: 2})

	require.True(t, v.IsCanonical("g.seg", "gh"), "genesis needs no quorum")
	require.False(t, v.IsCanonical("g.seg", "wrong"), "a name is not canonical at any hash")
	require.False(t, v.IsCanonical("p.seg", "ph"), "unpromoted")

	v.Observe(issuer(1), items("p.seg", "ph"), viewT0)
	v.Observe(issuer(2), items("p.seg", "ph"), viewT0)
	require.True(t, v.IsCanonical("p.seg", "ph"), "promoted")
	require.False(t, v.IsCanonical("p.seg", "other"), "only the promoted binding")
}

// TestCanonicalView_TwoSpellingsOfOneFileAreOneVote: two issuers that spell
// one file differently back one coordinate, and either spelling asks after it.
func TestCanonicalView_TwoSpellingsOfOneFileAreOneVote(t *testing.T) {
	v := NewCanonicalView(nil, snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	const hash = "abcd"
	v.Observe(issuer(1), items("v2.1-accounts.403-404.v", hash), time.Now())
	v.Observe(issuer(2), items("history/v2.1-accounts.403-404.v", hash), time.Now())
	require.True(t, v.IsCanonical("history/v2.1-accounts.403-404.v", hash),
		"two issuers backed one file")
	require.True(t, v.IsCanonical("v2.1-accounts.403-404.v", hash),
		"and either spelling asks after it")
	require.Equal(t, 1, countName(v, "history/v2.1-accounts.403-404.v"),
		"one file is one entry")
}

// TestCanonicalView_GenesisAnswersEitherSpelling: the pinned genesis set
// spells a state file in the layout; a peer that advertises it bare is asking
// after the same file.
func TestCanonicalView_GenesisAnswersEitherSpelling(t *testing.T) {
	v := NewCanonicalView(items("history/v2.1-accounts.403-404.v", "gh"),
		snapcfg.QuorumConfig{F: 0.5, QFloor: 2})
	require.True(t, v.IsCanonical("v2.1-accounts.403-404.v", "gh"))
}

// TestCanonicalSlot_StripsTheVersionInsideAPlacedName: the ledger keys on the
// placed name, so the version prefix is no longer at the string's start. A
// slot that misses it gives each version variant its own slot and the
// reversioning window stops being one slot with two variants.
func TestCanonicalSlot_StripsTheVersionInsideAPlacedName(t *testing.T) {
	require.Equal(t, "domain/accounts.0-2048.kv", CanonicalSlot("domain/v1.0-accounts.0-2048.kv"))
	require.Equal(t, "domain/accounts.0-2048.kv", CanonicalSlot("domain/v2.0-accounts.0-2048.kv"))
	require.Equal(t, "accounts.0-2048.kv", CanonicalSlot("v1.0-accounts.0-2048.kv"),
		"a bare name keeps its own slot")
	require.Equal(t, "salt-state.txt", CanonicalSlot("salt-state.txt"))
}
