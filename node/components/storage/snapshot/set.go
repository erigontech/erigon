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

package snapshot

import (
	"fmt"
	"path/filepath"
	"sort"
	"strings"

	"github.com/erigontech/erigon/db/snaptype"
)

// SetKey identifies a file set: the range it covers and the kind of primary it
// is built around. A coordinate alone is not a set — a domain's .kv, its
// history .v and its index .ef all cover (accounts, from, to) and none of them
// is a member of the others.
type SetKey struct {
	Coordinate
	Primary string // extension of the primary: .kv, .v, .ef or .seg
}

func (k SetKey) String() string {
	return fmt.Sprintf("%s.%d-%d%s", k.Type, k.From, k.To, k.Primary)
}

// primaryExtOfAccessor names the primary a file of this extension is built
// from. It is the kind question; which accessors a given set declares comes
// from the schema — see Members.
var primaryExtOfAccessor = map[string]string{
	".bt": ".kv", ".kvi": ".kv", ".kvei": ".kv",
	".vi":  ".v",
	".efi": ".ef",
	".idx": ".seg",
}

// SetKeyOf names the set a file belongs to, whether it is the primary, an
// accessor built from it, or the metainfo that hashes either.
func SetKeyOf(name string) (SetKey, bool) {
	name = strings.TrimSuffix(name, ".torrent")
	ext := filepath.Ext(name)
	coord, ok := CoordinateOf(name)
	if !ok {
		return SetKey{}, false
	}
	if _, isPrimary := accessorExtsByPrimary[ext]; isPrimary {
		return SetKey{Coordinate: coord, Primary: ext}, true
	}
	primary, ok := primaryExtOfAccessor[ext]
	if !ok {
		return SetKey{}, false
	}
	if primary == ".seg" {
		// A segment's indexes are named after the index rather than the
		// segment, so the name's own type is not the set's.
		t, ok := snaptype.ParseFileType(coord.Type)
		if !ok {
			return SetKey{}, false
		}
		coord.Type = t.Name()
	}
	return SetKey{Coordinate: coord, Primary: primary}, true
}

// The requirements of docs/plans/20261112-snapshot-set-lifecycle-spec.md, each
// bought by a production failure. A refusal quotes the one it enforces, so a
// failure reads as the invariant rather than as a state-machine complaint.
// setmodel declares the same names and TestSetConformance_RequirementNamesMatch
// holds the two together.
const (
	ReqMembershipDeclared = "membership-declared-once"
	ReqMetainfoIsMember   = "metainfo-is-a-member"
	ReqAtomicEstablish    = "atomic-establish"
	ReqAtomicDestroy      = "atomic-destroy"
	ReqNoBirthDuringDeath = "no-birth-during-death"
	ReqNoRewriteUnderRead = "no-rewrite-under-reader"
	ReqGenerationBinding  = "generation-binding"
	ReqActorOwnsVerb      = "actor-owns-the-verb"
)

// SetViolation reports a refused transition and the requirement it breaks.
type SetViolation struct {
	Requirement string
	Detail      string
}

func (v *SetViolation) Error() string { return v.Requirement + ": " + v.Detail }

func violate(req, format string, args ...any) error {
	return &SetViolation{Requirement: req, Detail: fmt.Sprintf(format, args...)}
}

// Actor names who fires a transition. Each verb belongs to exactly one kind of
// actor; a verb with no owner is a verb anyone may call, which is how four
// separate code paths came to create accessors.
type Actor int

const (
	// Builder produces a set from local computation.
	Builder Actor = iota
	// Downloader produces a set from a peer.
	Downloader
	// Merger supersedes sets with a wider one.
	Merger
	// Validator judges a set's bytes.
	Validator
	// Sweep observes the directory and may not mutate.
	Sweep
)

func (a Actor) String() string {
	switch a {
	case Builder:
		return "builder"
	case Downloader:
		return "downloader"
	case Merger:
		return "merger"
	case Validator:
		return "validator"
	case Sweep:
		return "sweep"
	}
	return "unknown"
}

func (a Actor) produces() bool { return a == Builder || a == Downloader }

// ActorID is the identity a subsystem acts under. Only the inventory issues
// one, so a call site cannot act in a role it was never given — a role passed
// on its own is a label the caller chooses, and the old enum's zero value made
// a site that chose nothing the builder. The zero value here is nobody and
// every verb refuses it.
type ActorID struct {
	role      Actor
	seq       uint64
	subsystem string
}

// Role is what this identity may do.
func (id ActorID) Role() Actor { return id.role }

func (id ActorID) String() string {
	if !id.issued() {
		return "nobody"
	}
	return fmt.Sprintf("%s#%d(%s)", id.role, id.seq, id.subsystem)
}

func (id ActorID) issued() bool   { return id.seq != 0 }
func (id ActorID) produces() bool { return id.issued() && id.role.produces() }

// IssueActor issues the identity a subsystem acts under. A subsystem takes one
// and holds it: the id is what the verbs check and what provenance records, so
// one issued per call says no more than the role alone did.
func (inv *Inventory) IssueActor(role Actor, subsystem string) ActorID {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	inv.actorSeq++
	return ActorID{role: role, seq: inv.actorSeq, subsystem: subsystem}
}

// SetState is a set's position in its existence lifecycle.
//
//	SetAbsent -> SetEstablishing -> SetComplete -> SetRetiring     -> SetAbsent
//	                             \               \ SetInvalidating -> SetAbsent
//	                              `-> SetInvalidating -> SetAbsent
type SetState int

const (
	// SetAbsent means no member of this set exists.
	SetAbsent SetState = iota
	// SetEstablishing means members are being created. The set is not readable.
	SetEstablishing
	// SetComplete means every declared member exists and readers may open it.
	SetComplete
	// SetRetiring means the set was superseded and is being discarded.
	SetRetiring
	// SetInvalidating means the set's bytes were rejected and are being discarded.
	SetInvalidating
)

func (s SetState) String() string {
	switch s {
	case SetAbsent:
		return "Absent"
	case SetEstablishing:
		return "Establishing"
	case SetComplete:
		return "Complete"
	case SetRetiring:
		return "Retiring"
	case SetInvalidating:
		return "Invalidating"
	}
	return "unknown"
}

func (s SetState) dying() bool { return s == SetRetiring || s == SetInvalidating }

type setRecord struct {
	key      SetKey
	state    SetState
	gen      uint64
	declared []SetMember
	present  map[string]uint64 // member name -> the generation that wrote it
	holds    map[uint64]uint64 // hold id -> the generation it pinned

	// producers counts the local writers part-way through a member. The
	// bytes of a set in flux are still moving, so nothing may hash or
	// advertise any of its members, not only the one being written.
	producers int
	// inFlux names the members the set has lost and not yet regained. A
	// Retiring set never regains them: a merge corpse reappearing on the
	// disk scan is the same corpse, not a new file.
	inFlux map[string]struct{}
}

// memberKey normalises a member's spelling. The lifecycle scan registers
// layout paths and Provider normalises to the bare basename, so a set keyed by
// either one recognises half its own members and never completes.
func memberKey(name string) string { return filepath.Base(name) }

func (s *setRecord) declares(name string) bool {
	want := memberKey(name)
	for _, m := range s.declared {
		if memberKey(m.Name) == want {
			return true
		}
	}
	return false
}

func (s *setRecord) missing() []string {
	var out []string
	for _, m := range s.declared {
		if _, ok := s.present[memberKey(m.Name)]; !ok {
			out = append(out, m.Name)
		}
	}
	sort.Strings(out)
	return out
}

func (s *setRecord) remaining() []string {
	out := make([]string, 0, len(s.present))
	for name := range s.present {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// endOfLife names what still keeps a dying set alive, and under which
// requirement. Nil means the destruction is over. Both ways a set can end —
// the verb and the sweep that finds the last corpse gone — ask this.
func (s *setRecord) endOfLife() error {
	switch {
	case len(s.holds) > 0:
		return violate(ReqGenerationBinding,
			"%s destroyed with %d reader(s) still holding it", s.key, len(s.holds))
	case len(s.present) > 0:
		return violate(ReqAtomicDestroy, "%s destroyed leaving %v behind", s.key, s.remaining())
	}
	return nil
}

// end releases a set's name and membership once its destruction is over.
func (s *setRecord) end() {
	s.state = SetAbsent
	s.declared = nil
}

func (inv *Inventory) setLocked(key SetKey) *setRecord {
	s, ok := inv.sets[key]
	if !ok {
		s = &setRecord{
			key:     key,
			present: map[string]uint64{},
			holds:   map[uint64]uint64{},
			inFlux:  map[string]struct{}{},
		}
		inv.sets[key] = s
	}
	return s
}

// fluxKeyOf names the set whose flux a file shares. A file that declares no
// set is a set of its own, so one registry answers for every name.
func fluxKeyOf(name string) SetKey {
	if key, ok := SetKeyOf(name); ok {
		return key
	}
	return SetKey{Coordinate: Coordinate{Type: name}}
}

// Nothing else touches inFlux. A mark left under one spelling and cleared
// under the other is never cleared, and a set that stays in flux is never
// hashed or advertised again.
func (s *setRecord) markInFlux(name string)  { s.inFlux[memberKey(name)] = struct{}{} }
func (s *setRecord) clearInFlux(name string) { delete(s.inFlux, memberKey(name)) }

func (inv *Inventory) markInFluxLocked(name string) {
	inv.setLocked(fluxKeyOf(name)).markInFlux(name)
}

// clearInFluxLocked records that a member is back. It is refused for a set a
// merge consolidated away, which nothing re-materialises.
func (inv *Inventory) clearInFluxLocked(name string) {
	s, ok := inv.sets[fluxKeyOf(name)]
	if !ok || s.state == SetRetiring {
		return
	}
	s.clearInFlux(name)
}

// StateOf reports a set's position in its existence lifecycle.
func (inv *Inventory) StateOf(key SetKey) SetState {
	inv.mu.RLock()
	defer inv.mu.RUnlock()
	if s, ok := inv.sets[key]; ok {
		return s.state
	}
	return SetAbsent
}

// GenerationOf reports how many times this set has been established.
func (inv *Inventory) GenerationOf(key SetKey) uint64 {
	inv.mu.RLock()
	defer inv.mu.RUnlock()
	if s, ok := inv.sets[key]; ok {
		return s.gen
	}
	return 0
}

// Establish begins a generation of the set this primary belongs to, fixing the
// membership the schema declares for it. A caller that cannot name the primary
// cannot start a set, which is the point: membership is declared once, here,
// and never re-derived at the site that happens to write a member.
func (inv *Inventory) Establish(a ActorID, primary string) (SetKey, error) {
	key, ok := SetKeyOf(primary)
	if !ok {
		return SetKey{}, violate(ReqMembershipDeclared, "%s names no set", primary)
	}
	declared, ok := Members(primary)
	if !ok {
		return SetKey{}, violate(ReqMembershipDeclared, "%s declares no membership", primary)
	}
	inv.mu.Lock()
	defer inv.mu.Unlock()
	s := inv.setLocked(key)
	if !a.produces() {
		return key, violate(ReqActorOwnsVerb, "%s may not establish %s", a, key)
	}
	if s.state != SetAbsent {
		return key, violate(ReqGenerationBinding,
			"%s is %s; a replacement must destroy the old generation first", key, s.state)
	}
	s.declared = declared
	s.gen++
	s.state = SetEstablishing
	return key, nil
}

// AddMember records that a member's bytes have reached the disk.
func (inv *Inventory) AddMember(a ActorID, name string) error {
	key, ok := SetKeyOf(name)
	if !ok {
		return violate(ReqMembershipDeclared, "%s belongs to no set", name)
	}
	inv.mu.Lock()
	defer inv.mu.Unlock()
	s := inv.setLocked(key)
	switch {
	case !a.produces():
		return violate(ReqActorOwnsVerb, "%s may not create %s of %s", a, name, key)
	case s.state.dying():
		return violate(ReqNoBirthDuringDeath, "%s created while %s is %s", name, key, s.state)
	case s.state == SetAbsent:
		return violate(ReqNoBirthDuringDeath, "%s created for %s, which does not exist", name, key)
	case s.state == SetComplete:
		return violate(ReqAtomicEstablish, "%s added to %s after it was published", name, key)
	case !s.declares(name):
		return violate(ReqMembershipDeclared, "%s is not a declared member of %s", name, key)
	}
	s.present[memberKey(name)] = s.gen
	return nil
}

// PublishSet makes a set readable. It is the only way into SetComplete, and it
// is refused unless every declared member is present.
func (inv *Inventory) PublishSet(a ActorID, key SetKey) error {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	s := inv.setLocked(key)
	switch {
	case !a.produces():
		return violate(ReqActorOwnsVerb, "%s may not publish %s", a, key)
	case s.state != SetEstablishing:
		return violate(ReqAtomicEstablish, "%s is %s, not Establishing", key, s.state)
	}
	if missing := s.missing(); len(missing) > 0 {
		return violate(ReqAtomicEstablish, "%s is missing %v", key, missing)
	}
	s.state = SetComplete
	return nil
}

// Retire begins destroying a set a merge has superseded.
func (inv *Inventory) Retire(a ActorID, key SetKey) error {
	return inv.beginDestroy(a, Merger, SetRetiring, key)
}

// Invalidate begins discarding a set whose bytes were rejected.
func (inv *Inventory) Invalidate(a ActorID, key SetKey) error {
	return inv.beginDestroy(a, Validator, SetInvalidating, key)
}

func (inv *Inventory) beginDestroy(a ActorID, owner Actor, to SetState, key SetKey) error {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	s := inv.setLocked(key)
	switch {
	case !a.issued() || a.role != owner:
		return violate(ReqActorOwnsVerb, "%s may not %s %s", a, to, key)
	case s.state == SetAbsent:
		return violate(ReqAtomicDestroy, "%s does not exist", key)
	}
	s.state = to
	return nil
}

// RemoveMember unlinks one member during a destruction.
func (inv *Inventory) RemoveMember(a ActorID, name string) error {
	key, ok := SetKeyOf(name)
	if !ok {
		return violate(ReqMembershipDeclared, "%s belongs to no set", name)
	}
	inv.mu.Lock()
	defer inv.mu.Unlock()
	s := inv.setLocked(key)
	if !s.state.dying() {
		return violate(ReqAtomicDestroy, "%s removed while %s is %s", name, key, s.state)
	}
	delete(s.present, memberKey(name))
	return nil
}

// FinishSet ends a destruction. It is refused while any member survives and
// while any reader still holds the generation.
func (inv *Inventory) FinishSet(a ActorID, key SetKey) error {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	s := inv.setLocked(key)
	if !s.state.dying() {
		return violate(ReqAtomicDestroy, "%s is %s, not being destroyed", key, s.state)
	}
	if err := s.endOfLife(); err != nil {
		return err
	}
	s.end()
	return nil
}

// SetHold is a reader's hold on one generation of a set.
type SetHold struct {
	id  uint64
	key SetKey
	gen uint64
}

// Key names the set a hold was taken on.
func (h SetHold) Key() SetKey { return h.key }

// Generation names the generation a hold pinned.
func (h SetHold) Generation() uint64 { return h.gen }

// OpenSet takes a reader's hold, pinning the generation it reads. Only a
// Complete set can be opened, so a reader never assembles a view from a set
// that is still being established or already being destroyed.
func (inv *Inventory) OpenSet(key SetKey) (SetHold, error) {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	s := inv.setLocked(key)
	if s.state != SetComplete {
		return SetHold{}, violate(ReqAtomicEstablish,
			"%s is %s; only a Complete set is readable", key, s.state)
	}
	inv.nextHold++
	h := SetHold{id: inv.nextHold, key: key, gen: s.gen}
	s.holds[h.id] = s.gen
	return h, nil
}

// CloseSet releases a reader's hold.
func (inv *Inventory) CloseSet(h SetHold) error {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	s, ok := inv.sets[h.key]
	if !ok {
		return violate(ReqGenerationBinding, "%s was never opened", h.key)
	}
	delete(s.holds, h.id)
	return nil
}

// ReadSet reports the members a hold sees. Every one must have been written by
// the generation the hold pinned, so a mixed primary/accessor pair is not
// representable rather than merely unlikely.
func (inv *Inventory) ReadSet(h SetHold) ([]string, error) {
	inv.mu.RLock()
	defer inv.mu.RUnlock()
	s, ok := inv.sets[h.key]
	if !ok {
		return nil, violate(ReqGenerationBinding, "%s was never opened", h.key)
	}
	for _, name := range s.remaining() {
		if s.present[name] != h.gen {
			return nil, violate(ReqGenerationBinding,
				"reader pinned %s generation %d but %s is from generation %d",
				h.key, h.gen, name, s.present[name])
		}
	}
	return s.remaining(), nil
}

// RewriteMember replaces a member's bytes in place.
func (inv *Inventory) RewriteMember(a ActorID, name string) error {
	key, ok := SetKeyOf(name)
	if !ok {
		return violate(ReqMembershipDeclared, "%s belongs to no set", name)
	}
	inv.mu.Lock()
	defer inv.mu.Unlock()
	s := inv.setLocked(key)
	switch {
	case !a.produces():
		return violate(ReqActorOwnsVerb, "%s may not rewrite %s of %s", a, name, key)
	case len(s.holds) > 0:
		return violate(ReqNoRewriteUnderRead,
			"%s rewritten with %d reader(s) holding %s", name, len(s.holds), key)
	}
	s.present[memberKey(name)] = s.gen
	return nil
}
