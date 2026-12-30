/-
  Ownership of a coordinate in the archival file-set lifecycle.

  `20261112-snapshot-set-lifecycle-spec.md` says each verb belongs to exactly
  one *kind* of actor (R9), and lists both Builder and Downloader against
  Establish, Add, Publish and Rewrite. It does not say which of the two owns a
  given coordinate at a given moment, nor what the other must do when it does
  not.

  Three producers in the implementation answer that differently today. Settling
  it guard by guard is how a deferral ring was built: three guards each waiting
  on another until a file was left to nobody. A cycle is what a model finds and
  a test does not, which is why ownership is modelled first.

  Nothing here depends on a particular client. A coordinate is a kind and a
  range; an actor is a role; a step is something any implementation could emit
  into a trace. There are no paths, no versions and no compression, because the
  requirements are written in terms of *generations* — which already says that
  a name does not determine its bytes.
-/

namespace Archival

/-- What a set is about: a file kind and the range it covers. -/
structure Coord where
  kind : String
  lo   : Nat
  hi   : Nat
  deriving DecidableEq, Repr

/-- The roles that may change a set. R9: each verb belongs to exactly one. -/
inductive Actor
  | builder
  | downloader
  | merger
  | validator
  deriving DecidableEq, Repr

/-- A member's role in its set. An accessor's offsets mean nothing except
    against the primary generation it was built from, which is what makes a
    generation a property of the set rather than of a file. -/
inductive Member
  | primary
  | accessor
  | metainfo
  deriving DecidableEq, Repr

/-- Successive sets at one coordinate are told apart by generation. -/
abbrev Gen := Nat

/-- The set states of the spec's section 3.3. A set is readable in `complete`
    and in no other state. -/
inductive SetState
  | absent
  | establishing (by_ : Actor) (gen : Gen)
  | complete (gen : Gen)
  | destroying (by_ : Actor) (gen : Gen)
  deriving DecidableEq, Repr

/-- What each coordinate is doing, which members are on disk, which the schema
    declares, and which generations readers hold. -/
structure World where
  state    : Coord → SetState
  onDisk   : Coord → Member → Bool
  declared : Coord → Member → Bool
  held     : Coord → Gen → Nat

/-- A step any implementation could emit, and which a trace records. The names
    are the spec's verbs. -/
inductive Step
  | establish  (a : Actor) (c : Coord) (g : Gen)
  | add        (a : Actor) (c : Coord) (m : Member)
  | publish    (a : Actor) (c : Coord)
  | retire     (a : Actor) (c : Coord)
  | invalidate (a : Actor) (c : Coord)
  | finish     (a : Actor) (c : Coord)
  | opened     (c : Coord) (g : Gen)
  | closed     (c : Coord) (g : Gen)
  | rewrite    (a : Actor) (c : Coord) (m : Member)
  | abandon    (a : Actor) (c : Coord)
  deriving Repr

/-- The manifest is a parameter, not a definition: the model does not decide
    what is published, only what follows from it. -/
abbrev Manifest := Coord → Bool

/-- **The rule this model exists to state.** Ownership is not a property of an
    actor, nor a race won by whoever runs first. A coordinate the manifest
    publishes is the publisher's, and a local builder must fetch it rather than
    produce it; anything else is the builder's.

    Being a function, it is total and single valued — which is exactly the
    property the deferral ring lacked. -/
def owner (pub : Manifest) (c : Coord) : Actor :=
  if pub c then Actor.downloader else Actor.builder

/-- Every member the schema declares is on disk. R4's precondition. -/
def setComplete (w : World) (c : Coord) : Prop :=
  ∀ m : Member, w.declared c m = true → w.onDisk c m = true

/-- No member survives. R5's postcondition. -/
def noMembers (w : World) (c : Coord) : Prop :=
  ∀ m : Member, w.onDisk c m = false

/-- When a step is allowed. One clause per requirement, so a reader can check
    them off against R4 to R9. -/
def allowed (pub : Manifest) (w : World) : Step → Prop
  -- R9: only the owner begins a generation. R6: not while one is being destroyed.
  | .establish a c _ => a = owner pub c ∧ w.state c = SetState.absent
  -- R6: a member may appear only in the generation being established, by its owner.
  | .add a c _ => ∃ g, w.state c = SetState.establishing a g
  -- R4: publish is the only way into `complete`, and only for a whole set.
  | .publish a c => (∃ g, w.state c = SetState.establishing a g) ∧ setComplete w c
  -- Destruction belongs to the merger (superseded) or the validator (rejected).
  | .retire a c => a = Actor.merger ∧ ∃ g, w.state c = SetState.complete g
  | .invalidate a c => a = Actor.validator ∧ ∃ g, w.state c = SetState.complete g
  -- R5 and R8: destruction ends only when no member and no reader remains.
  | .finish a c => ∃ g, w.state c = SetState.destroying a g ∧ noMembers w c ∧ w.held c g = 0
  | .opened c g => w.state c = SetState.complete g
  | .closed c g => w.held c g > 0
  -- R7: nothing may rewrite a member anything holds open. A peer serving the
  -- file counts as holding it. This is the clause the 2026-12-08 panic violated.
  | .rewrite a c _ => ∃ g, w.state c = SetState.establishing a g ∧ w.held c g = 0
  -- A claim is taken under the ownership of the moment, and the manifest moves.
  -- Abandoning returns the set to `absent` so the new owner can begin. Refused
  -- while a member is on disk, so retracting a claim cannot strand bytes.
  | .abandon a c => (∃ g, w.state c = SetState.establishing a g) ∧ noMembers w c

/-! ## The claims

  Sentences we have been asserting in review without being able to check them. -/

/-- **Ownership is total, so no coordinate is left to nobody.** The deferral
    ring was three guards each waiting on another; with a single total owner
    there is always exactly one actor entitled to establish. -/
theorem owner_exists (pub : Manifest) (c : Coord) : ∃ a, a = owner pub c :=
  ⟨owner pub c, rfl⟩

/-- **Ownership is single valued**: two actors cannot both be the owner. -/
theorem owner_unique (pub : Manifest) (c : Coord) (a b : Actor)
    (ha : a = owner pub c) (hb : b = owner pub c) : a = b := by
  subst ha; subst hb; rfl

/-- **A published coordinate is the publisher's.** -/
theorem published_is_the_downloaders (pub : Manifest) (c : Coord) (h : pub c = true) :
    owner pub c = Actor.downloader := by
  simp [owner, h]

/-- **A builder may not produce a published range.** This is what
    `cdecb74a02` implements in `dumpRange`; here it is a consequence of the
    ownership rule rather than a guard someone remembered to add. -/
theorem builder_may_not_establish_published
    (pub : Manifest) (w : World) (c : Coord) (g : Gen) (h : pub c = true) :
    ¬ allowed pub w (Step.establish Actor.builder c g) := by
  intro hall
  have : Actor.builder = owner pub c := hall.1
  rw [published_is_the_downloaders pub c h] at this
  exact absurd this (by decide)

/-- **A rewrite requires that no reader holds the generation.** R7, and the
    requirement the panic of 2026-12-08 violated: canonical primary bytes were
    installed while an accessor built from different bytes was still in use. -/
theorem rewrite_needs_no_reader
    (pub : Manifest) (w : World) (c : Coord) (a : Actor) (m : Member) (g : Gen)
    (hstate : w.state c = SetState.establishing a g)
    (h : allowed pub w (Step.rewrite a c m)) : w.held c g = 0 := by
  obtain ⟨g', hg', hheld⟩ := h
  rw [hstate] at hg'
  cases hg'
  exact hheld

/-- **A set is only readable when complete.** Opening any other state is not a
    step the model allows, so a reader cannot observe a partial set. -/
theorem open_requires_complete
    (pub : Manifest) (w : World) (c : Coord) (g : Gen)
    (h : allowed pub w (Step.opened c g)) : w.state c = SetState.complete g := h

/-- **Deferring is not refusing.** If the owner of a coordinate does not
    establish it, nobody may: no other actor can step in on its behalf. That is
    the stall `cdecb74a02` accepts when it makes retire wait for a published
    range, stated here rather than left in a commit message.

    It needs no hypothesis about the manifest or the current state, which is the
    point — the cost is inherent to single ownership, not to being published. -/
theorem idle_owner_blocks_everyone
    (pub : Manifest) (w : World) (c : Coord)
    (hidle : ∀ g, ¬ allowed pub w (Step.establish (owner pub c) c g)) :
    ∀ a g, ¬ allowed pub w (Step.establish a c g) := by
  intro a g hall
  have ha : a = owner pub c := hall.1
  subst ha
  exact hidle g hall

/-! ## Parts

  A set under establishment holds members that exist on disk but belong to
  nothing readable. The torrent client already names them this way - it writes
  `<name>.part` and renames on completion - while the local producers write
  partial artefacts under real names. The distinction is worth a definition
  because it is what makes atomicity a property of naming rather than of
  guards. -/

/-- A member on disk at a coordinate that is still establishing is a **part**:
    present, but not a member of anything a reader can open. -/
def isPart (w : World) (c : Coord) (m : Member) : Prop :=
  w.onDisk c m = true ∧ ∃ a g, w.state c = SetState.establishing a g

/-- **A part is never the whole.** While a coordinate holds parts it is not
    readable at any generation, so no reader can take a part for the artefact.
    This is what a `.part` name enforces by construction and what writing a
    partial file under its final name gives up. -/
theorem no_reader_sees_a_part
    (pub : Manifest) (w : World) (c : Coord) (m : Member) (g : Gen)
    (hpart : isPart w c m) : ¬ allowed pub w (Step.opened c g) := by
  intro hall
  obtain ⟨_, a, g', hst⟩ := hpart
  have hclash : SetState.establishing a g' = SetState.complete g := by
    rw [← hst]; exact hall
  simp at hclash

/-- **Parts are released as a group, or not at all.** One declared member
    missing denies publish, whatever else is on disk and whoever is
    establishing. So there is no step that releases a part on its own: the
    group becomes the whole in one move, which is R4. -/
theorem release_is_group_wise
    (pub : Manifest) (w : World) (c : Coord) (m : Member)
    (hdecl : w.declared c m = true) (hmiss : w.onDisk c m = false) :
    ∀ a, ¬ allowed pub w (Step.publish a c) := by
  intro a hall
  have hon := hall.2 m hdecl
  rw [hmiss] at hon
  simp at hon

/-- A coordinate holding its primary with no metainfo beside it. The manifest is
    built by scanning metainfo, so nothing advertises such a file and no peer can
    be told where to fetch it. -/
def unadvertisable (w : World) (c : Coord) : Bool :=
  w.onDisk c Member.primary && !w.onDisk c Member.metainfo

/-- **An unadvertisable set is neither readable nor gone.** With metainfo
    declared, the missing sidecar denies `publish`, and the surviving primary
    denies `finish`. The state is therefore legal only while the set is
    establishing, where `add` can still close the gap; reached any other way the
    bytes sit on disk advertised by nothing, which is the shape a destruction
    takes when it unlinks the metainfo before the primary. -/
theorem an_unadvertisable_set_is_neither_readable_nor_gone
    (pub : Manifest) (w : World) (c : Coord)
    (hdecl : w.declared c Member.metainfo = true)
    (hun : unadvertisable w c = true) :
    (∀ a, ¬ allowed pub w (Step.publish a c)) ∧
      (∀ a, ¬ allowed pub w (Step.finish a c)) := by
  simp only [unadvertisable, Bool.and_eq_true, Bool.not_eq_true'] at hun
  obtain ⟨hprim, hmeta⟩ := hun
  refine ⟨release_is_group_wise pub w c Member.metainfo hdecl hmeta, ?_⟩
  intro a hall
  obtain ⟨_, _, hnone, _⟩ := hall
  rw [hnone Member.primary] at hprim
  simp at hprim

/-- **The gap can only be closed while establishing.** `add` is the sole step
    that puts a member on disk, so a set that is not establishing will never
    acquire the metainfo it lacks. -/
theorem the_metainfo_arrives_only_while_establishing
    (pub : Manifest) (w : World) (a : Actor) (c : Coord)
    (h : allowed pub w (Step.add a c Member.metainfo)) :
    ∃ g, w.state c = SetState.establishing a g := h

/-- A set claimed by an actor that is not its owner. `Manifest` is a parameter
    here, but in any implementation it arrives over time, so a claim taken
    before publication outlives the ownership that justified it. -/
def strandedClaim (pub : Manifest) (w : World) (c : Coord) : Prop :=
  ∃ a g, w.state c = SetState.establishing a g ∧ a ≠ owner pub c

/-- **A claim blocks the owner it outlived.** `establish` needs `absent`, and a
    claim is not absent, so no actor may begin the coordinate while one stands
    — the entitled owner least of all. Paired with
    `builder_may_not_establish_published`, which stops the holder from
    delivering, this is the deferral ring the module header describes: the set
    is owed by an actor that holds no claim and claimed by one that will not
    act. -/
theorem a_stranded_claim_belongs_to_nobody
    (pub : Manifest) (w : World) (c : Coord)
    (hstr : strandedClaim pub w c) :
    (∀ a g, ¬ allowed pub w (Step.establish a c g)) ∧
      (∃ b, b = owner pub c ∧ ∃ a g, w.state c = SetState.establishing a g ∧ b ≠ a) := by
  obtain ⟨a, g, hst, hne⟩ := hstr
  refine ⟨?_, ⟨owner pub c, rfl, a, g, hst, fun h => hne h.symm⟩⟩
  intro b g' hall
  have hab : w.state c = SetState.absent := hall.2
  rw [hst] at hab
  simp at hab

/-! ### A cut takes a coordinate back from the publisher

    Publication says who serves a name. It does not say whose the name is at a
    node that has rejected the content under it: a node that cut below a
    published range holds bytes the publisher's copy would undo. Reading
    ownership from publication alone there defers the builder to a supplier
    whose copy is the content the cut removed, and — once the removal's own
    claim stands — strands the coordinate between the two. -/

/-- Whether a coordinate reaches past the cut, so the published bytes carry
    content the cut removed. -/
def cutInto (boundary : Nat) (c : Coord) : Bool := decide (boundary < c.hi)

/-- Who owns a coordinate with the cut taken into account. -/
def ownerAfterCut (pub : Manifest) (boundary : Nat) (c : Coord) : Actor :=
  if cutInto boundary c then Actor.builder else owner pub c

/-- **A coordinate the cut reached is the builder's, published or not.** The
    content above the cut is the builder's to produce, so a supplier's copy of
    the range is not an answer whatever the manifest says. -/
theorem a_coordinate_the_cut_reached_is_the_builders
    (pub : Manifest) (boundary : Nat) (c : Coord) (hcut : cutInto boundary c = true) :
    ownerAfterCut pub boundary c = Actor.builder := by
  simp [ownerAfterCut, hcut]

/-- **Publication still owns what the cut did not reach.** The cut takes back
    the ranges it reached and no others: a range wholly below it holds nothing
    the replay produces, and is the publisher's as before. -/
theorem publication_still_owns_what_the_cut_did_not_reach
    (pub : Manifest) (boundary : Nat) (c : Coord)
    (hpub : pub c = true) (hclear : cutInto boundary c = false) :
    ownerAfterCut pub boundary c = Actor.downloader := by
  simp [ownerAfterCut, hclear, published_is_the_downloaders pub c hpub]

/-- **Reading ownership from publication alone strands a cut coordinate.** The
    builder holds the removal's claim and publication names the downloader
    owner, which is `strandedClaim` exactly; `a_stranded_claim_belongs_to_nobody`
    then leaves the set owed by an actor holding no claim and claimed by one
    that has been told to defer. The guard pair reads as a repair and is a
    deferral ring. -/
theorem deferring_a_cut_coordinate_to_the_publisher_strands_it
    (pub : Manifest) (w : World) (boundary : Nat) (c : Coord) (g : Gen)
    (hpub : pub c = true) (_hcut : cutInto boundary c = true)
    (hclaim : w.state c = SetState.establishing Actor.builder g) :
    strandedClaim pub w c := by
  refine ⟨Actor.builder, g, hclaim, ?_⟩
  rw [published_is_the_downloaders pub c hpub]
  decide

/-- **Retracting the claim is the whole of the cure.** `abandon` is available
    exactly once no member is left on disk, which is the state a removal leaves
    behind — so the actor that removed the files is the one that can release
    them, and it must, because nothing else can. -/
theorem a_removal_can_always_retract_its_claim
    (pub : Manifest) (w : World) (c : Coord) (a : Actor) (g : Gen)
    (hst : w.state c = SetState.establishing a g) (hnone : noMembers w c) :
    allowed pub w (Step.abandon a c) :=
  ⟨⟨g, hst⟩, hnone⟩

end Archival
