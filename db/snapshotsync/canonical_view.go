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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"path"
	"regexp"
	"sync"
	"time"

	"github.com/erigontech/erigon/db/snapcfg"
	storagesnapshot "github.com/erigontech/erigon/node/components/storage/snapshot"
)

// DefaultCanonicalGCWindow is how long an entry may go unadvertised by
// every trust-verified publisher before the canonical view drops it —
// the safety margin for a long-superseded merge form genuinely leaving
// the swarm.
const DefaultCanonicalGCWindow = 24 * time.Hour

// CanonicalViewStateFile is the name of the on-disk snapshot of a
// node's CanonicalView, written into the snapshot directory so quorum
// progress survives a restart instead of rebuilding from zero.
const CanonicalViewStateFile = "canonical.view-state.json"

type canonicalEntry struct {
	name string
	hash string
}

// canonicalName is the one spelling the ledger keys on. An issuer advertises
// a file bare or behind its subtree depending on how its own inventory found
// it, so keyed on the string as it arrives, two issuers backing one file are
// two coordinates and neither reaches quorum.
func canonicalName(name string) string { return storagesnapshot.RelPathForName(name) }

// CanonicalView is the consumer-computed Layer 1 canonical set
// (docs/plans/20260520-chaintoml-ucan-flow-spec.md). It is anchored at
// an immutable pinned genesis (v0) and extended by quorum promotion:
// an entry (name, hash) becomes canonical once observed in >= Q
// distinct trust-verified publisher advertisements, where
// Q = max(QFloor, ceil(F*N)) and N is the number of distinct verified
// UCAN issuers observed so far.
//
// The Sybil boundary is the UCAN issuer pubkey, not the peer-id or ENR
// — minting ENRs is free, minting issuers that chain to the trust root
// is not. Pre-merge and merged forms of a range are different (name,
// hash) pairs that accumulate quorum independently and both stay
// canonical, so a merge transition needs no special handling.
//
// Promotion is permanent under population change: a (name, hash) binding is
// fixed at birth, so a shrinking holder population is scarcity rather than
// evidence against it. Only Demote, on a consensus-driven chain rewind
// (docs/plans/20260522-canonical-layer-revision.md §5), removes an entry.
// Genesis entries are never demoted. Digest, not an ordered counter, is the
// notion of canonical identity.
//
// All methods are safe for concurrent use.
type CanonicalView struct {
	mu       sync.Mutex
	genesis  snapcfg.PreverifiedItems
	q        snapcfg.QuorumConfig
	gcWindow time.Duration

	genesisSet map[canonicalEntry]struct{} // genesis as a lookup, for IsCanonical

	issuers  map[string]struct{}                     // distinct verified issuers — N
	observed map[canonicalEntry]map[string]time.Time // entry → issuer → last-seen
	promoted map[canonicalEntry]struct{}             // entries past quorum (monotonic)
	version  int

	members func(name string) ([]string, bool)
}

// SetMembership supplies the declared members of the set a name belongs
// to. Without it the view promotes each name on its own. The function is
// asked with the placed name and must answer with placed names, since
// that is the spelling the view keys on.
func (v *CanonicalView) SetMembership(fn func(name string) ([]string, bool)) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.members = fn
}

// NewCanonicalView returns a view anchored at genesis with the given
// quorum policy and the default GC window.
func NewCanonicalView(genesis snapcfg.PreverifiedItems, q snapcfg.QuorumConfig) *CanonicalView {
	placedGenesis := make(snapcfg.PreverifiedItems, len(genesis))
	genesisSet := make(map[canonicalEntry]struct{}, len(genesis))
	for i, it := range genesis {
		it.Name = canonicalName(it.Name)
		placedGenesis[i] = it
		genesisSet[canonicalEntry{it.Name, it.Hash}] = struct{}{}
	}
	return &CanonicalView{
		genesis:    placedGenesis,
		genesisSet: genesisSet,
		q:          q,
		gcWindow:   DefaultCanonicalGCWindow,
		issuers:    map[string]struct{}{},
		observed:   map[canonicalEntry]map[string]time.Time{},
		promoted:   map[canonicalEntry]struct{}{},
	}
}

// SetGCWindow overrides the default GC window. Intended for tests.
func (v *CanonicalView) SetGCWindow(d time.Duration) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.gcWindow = d
}

// spec:Quorum.floorFor
// quorum computes Q = max(QFloor, ceil(F*N)) under the held lock.
func (v *CanonicalView) quorum() int {
	n := len(v.issuers)
	// A strict majority of issuers, so two disjoint vote sets can never both
	// qualify and one name can never hold two canonical hashes. F raises the
	// bar further; it cannot lower it below a majority.
	q := n/2 + 1
	if f := int(math.Ceil(v.q.F * float64(n))); f > q {
		q = f
	}
	if q < v.q.QFloor {
		return v.q.QFloor
	}
	return q
}

// Quorum reports how many distinct issuers the view has seen and how many
// of them must back an entry before it is promoted. A swarm whose issuer
// count never reaches the required number promotes nothing, so these two
// numbers explain a node that refuses everything its peers advertise.
func (v *CanonicalView) Quorum() (issuers, required int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.issuers), v.quorum()
}

// spec:Quorum.learn
// Observe records that the trust-verified publisher identified by
// issuer (its UCAN issuer pubkey) advertised items at time now. It
// returns true if the observation promoted at least one new entry —
// i.e. advanced the canonical version.
func (v *CanonicalView) Observe(issuer []byte, items snapcfg.PreverifiedItems, now time.Time) bool {
	if len(issuer) == 0 || len(items) == 0 {
		return false
	}
	issuerKey := string(issuer)

	v.mu.Lock()
	defer v.mu.Unlock()

	v.issuers[issuerKey] = struct{}{}
	advertised := make(map[string]string, len(items))
	for _, it := range items {
		k := canonicalEntry{canonicalName(it.Name), it.Hash}
		set := v.observed[k]
		if set == nil {
			set = map[string]time.Time{}
			v.observed[k] = set
		}
		set[issuerKey] = now
		advertised[k.name] = it.Hash
	}
	// An issuer backs one hash per name. A new advertisement moves its vote off
	// any other hash it gave that name, so it cannot carry two competing
	// bindings towards quorum at once. Promotions already made are unaffected.
	for k, set := range v.observed {
		if h, ok := advertised[k.name]; ok && h != k.hash {
			delete(set, issuerKey)
		}
	}

	q := v.quorum()
	atQuorum := make(map[string]struct{}, len(v.observed)+len(v.promoted))
	// A promoted member is permanently at quorum; its observations may since
	// have been expired by GC.
	for k := range v.promoted {
		atQuorum[k.name] = struct{}{}
	}
	for k, set := range v.observed {
		if len(set) >= q {
			atQuorum[k.name] = struct{}{}
		}
	}

	promotedNew := false
	for k, set := range v.observed {
		if _, done := v.promoted[k]; done {
			continue
		}
		if len(set) < q || !v.setCompleteLocked(k.name, atQuorum) {
			continue
		}
		v.promoted[k] = struct{}{}
		promotedNew = true
	}
	if promotedNew {
		v.version++
	}
	return promotedNew
}

// setCompleteLocked reports whether every declared member of name's set has
// some hash at quorum. A primary promoted without its accessors is a set a
// reader cannot read, so the whole set clears the floor together or none of
// it does.
func (v *CanonicalView) setCompleteLocked(name string, atQuorum map[string]struct{}) bool {
	if v.members == nil {
		return true
	}
	members, ok := v.members(name)
	if !ok {
		return true
	}
	for _, m := range members {
		if _, ok := atQuorum[canonicalName(m)]; !ok {
			return false
		}
	}
	return true
}

// GC expires every non-genesis entry whose newest observation is older than
// the GC window, returning the number expired. It forgets observations, never
// promotions: a thinning holder population is scarcity, not disagreement, so
// an aged binding stays canonical and leaves only the fetch plan.
func (v *CanonicalView) GC(now time.Time) int {
	v.mu.Lock()
	defer v.mu.Unlock()

	cutoff := now.Add(-v.gcWindow)
	dropped := 0
	for k, set := range v.observed {
		newest := time.Time{}
		for _, ts := range set {
			if ts.After(newest) {
				newest = ts
			}
		}
		if newest.Before(cutoff) {
			delete(v.observed, k)
			dropped++
		}
	}
	return dropped
}

// Canonical returns the current canonical set: genesis ∪ promoted
// entries, sorted by name. A name may appear more than once with
// distinct hashes — that is a merge transition, and both forms are
// canonical.

// spec:Quorum.hasQuorum
// IsCanonical reports whether this exact (name, hash) binding is canonical —
// pinned in genesis or promoted by quorum. The download gate asks per entry,
// so this avoids materialising the whole set for one lookup. A canonical name
// at a different hash is not canonical.
func (v *CanonicalView) IsCanonical(name, hash string) bool {
	k := canonicalEntry{canonicalName(name), hash}
	v.mu.Lock()
	defer v.mu.Unlock()
	if _, ok := v.promoted[k]; ok {
		return true
	}
	_, ok := v.genesisSet[k]
	return ok
}

func (v *CanonicalView) Canonical() snapcfg.PreverifiedItems {
	v.mu.Lock()
	defer v.mu.Unlock()

	seen := make(map[canonicalEntry]struct{}, len(v.genesis)+len(v.promoted))
	out := make(snapcfg.PreverifiedItems, 0, len(v.genesis)+len(v.promoted))
	for _, it := range v.genesis {
		k := canonicalEntry{it.Name, it.Hash}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, it)
	}
	for k := range v.promoted {
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, snapcfg.PreverifiedItem{Name: k.name, Hash: k.hash})
	}
	out.Sort()
	return out
}

// Version returns a local monotonic progress tag — it advances once per
// Observe call that promotes new entries. It is NOT the canonical
// identity: it is observation-order dependent (two nodes reach different
// values for identical content) and demotion makes it non-monotonic in
// meaning. Use Digest for canonical identity; Version is retained only as
// a per-node tag (e.g. for staging-directory uniqueness).
func (v *CanonicalView) Version() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.version
}

// versionPrefixRE matches a snapshot file's "v<major>.<minor>-" version
// prefix — the part stripped to derive a logical slot.
var versionPrefixRE = regexp.MustCompile(`^v[0-9]+\.[0-9]+-`)

// CanonicalSlot returns name's logical slot: the file name with its
// "v<major>.<minor>-" version prefix stripped. The prefix sits on the
// basename, which a placed name carries behind its subtree. Two snapshot
// files that are version variants of the same logical file — a
// reversioning bump — share a slot, and the canonical view holds both as
// variants of it. A name with no version prefix (meta, salt, legacy) is
// its own slot.
func CanonicalSlot(name string) string {
	dir, base := path.Split(name)
	return dir + versionPrefixRE.ReplaceAllString(base, "")
}

// CanonicalBySlot returns the canonical set grouped by logical slot.
// A slot with more than one variant is a reversioning window — both the
// old and new format are canonical, and holding either satisfies the
// slot.
func (v *CanonicalView) CanonicalBySlot() map[string]snapcfg.PreverifiedItems {
	items := v.Canonical()
	out := make(map[string]snapcfg.PreverifiedItems, len(items))
	for _, it := range items {
		s := CanonicalSlot(it.Name)
		out[s] = append(out[s], it)
	}
	return out
}

// spec:Quorum.demote
// Demote drops every promoted (and observed) entry whose name shouldDrop
// reports true, returning the number of canonical entries removed. It is
// the consensus-driven rewind path: a chain reorg orphaned the blocks
// these entries cover, so they are no longer canonical regardless of how
// many publishers advertised them. Observations are dropped too, so a
// stale re-Observe cannot re-promote an orphaned entry. Genesis is never
// affected — it is older than any in-scope rewind.
func (v *CanonicalView) Demote(shouldDrop func(name string) bool) int {
	v.mu.Lock()
	defer v.mu.Unlock()

	dropped := 0
	for k := range v.observed {
		if !shouldDrop(k.name) {
			continue
		}
		delete(v.observed, k)
		if _, wasCanonical := v.promoted[k]; wasCanonical {
			delete(v.promoted, k)
			dropped++
		}
	}
	return dropped
}

// Digest is the canonical identity: a content hash over the sorted
// canonical set. Same canonical content yields the same digest on every
// node regardless of observation history, so "are you on canonical
// <digest>?" is a sound equality check. It changes on promotion,
// demotion and reversioning alike — there is no total order on canonical
// states (a rewind moves it "backward"), so an identity, not a counter,
// is the correct notion of version.
func (v *CanonicalView) Digest() string {
	items := v.Canonical() // sorted; takes the lock itself
	h := sha256.New()
	for _, it := range items {
		h.Write([]byte(it.Name))
		h.Write([]byte{0})
		h.Write([]byte(it.Hash))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// canonicalViewState is the JSON-serialisable form of a CanonicalView's
// mutable state. The genesis set, quorum config and GC window are NOT
// persisted — they are re-supplied by the constructor on restore, so a
// node may re-pin genesis or retune quorum without losing observations.
type canonicalViewState struct {
	Issuers  []string             `json:"issuers"` // hex-encoded issuer pubkeys
	Observed []observedEntryState `json:"observed"`
	Promoted []nameHashState      `json:"promoted"`
	Version  int                  `json:"version"`
}

type observedEntryState struct {
	Name      string           `json:"name"`
	Hash      string           `json:"hash"`
	Sightings []issuerSighting `json:"sightings"`
}

type issuerSighting struct {
	Issuer string    `json:"issuer"` // hex-encoded
	Seen   time.Time `json:"seen"`
}

type nameHashState struct {
	Name string `json:"name"`
	Hash string `json:"hash"`
}

// MarshalState serialises the view's observations, promotions, issuer
// set and version counter so quorum progress can be persisted across a
// restart (see CanonicalViewStateFile).
func (v *CanonicalView) MarshalState() ([]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	st := canonicalViewState{Version: v.version}
	for iss := range v.issuers {
		st.Issuers = append(st.Issuers, hex.EncodeToString([]byte(iss)))
	}
	for k, set := range v.observed {
		e := observedEntryState{Name: k.name, Hash: k.hash}
		for iss, ts := range set {
			e.Sightings = append(e.Sightings, issuerSighting{
				Issuer: hex.EncodeToString([]byte(iss)),
				Seen:   ts,
			})
		}
		st.Observed = append(st.Observed, e)
	}
	for k := range v.promoted {
		st.Promoted = append(st.Promoted, nameHashState{Name: k.name, Hash: k.hash})
	}
	return json.Marshal(st)
}

// RestoreState replaces the view's mutable state with a previously
// marshalled snapshot. Genesis, quorum config and GC window are
// untouched. A corrupt snapshot is rejected with an error; the caller
// should log and start fresh — the view rebuilds from live
// observations regardless.
func (v *CanonicalView) RestoreState(data []byte) error {
	var st canonicalViewState
	if err := json.Unmarshal(data, &st); err != nil {
		return err
	}

	issuers := make(map[string]struct{}, len(st.Issuers))
	for _, h := range st.Issuers {
		b, err := hex.DecodeString(h)
		if err != nil {
			return fmt.Errorf("decode issuer %q: %w", h, err)
		}
		issuers[string(b)] = struct{}{}
	}
	observed := make(map[canonicalEntry]map[string]time.Time, len(st.Observed))
	for _, e := range st.Observed {
		set := make(map[string]time.Time, len(e.Sightings))
		for _, s := range e.Sightings {
			b, err := hex.DecodeString(s.Issuer)
			if err != nil {
				return fmt.Errorf("decode issuer %q: %w", s.Issuer, err)
			}
			set[string(b)] = s.Seen
		}
		observed[canonicalEntry{canonicalName(e.Name), e.Hash}] = set
	}
	promoted := make(map[canonicalEntry]struct{}, len(st.Promoted))
	for _, p := range st.Promoted {
		promoted[canonicalEntry{canonicalName(p.Name), p.Hash}] = struct{}{}
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	v.issuers = issuers
	v.observed = observed
	v.promoted = promoted
	v.version = st.Version
	return nil
}
