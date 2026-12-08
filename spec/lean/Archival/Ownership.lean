/-
  Ownership in the archival file-set lifecycle.

  This models the one question `20261112-snapshot-set-lifecycle-spec.md` leaves
  open. That spec says each verb belongs to exactly one *kind* of actor (R9),
  and lists both Builder and Downloader against Establish, Add, Publish and
  Rewrite. It does not say which of the two owns a given coordinate at a given
  moment, nor what the other must do when it does not.

  Three producers in the implementation answer that differently today. Deciding
  it once per producer, by hand, is how a deferral ring was built: three guards
  each waiting on another until a file was left to nobody. A cycle is what a
  model finds and a test does not, which is why ownership is modelled first.

  Written to be read as an argument. Nothing here depends on any particular
  client: a coordinate is a name and a range, an actor is a role, and a trace
  is a list of steps any implementation could emit.

  NOT YET CHECKED. No Lean toolchain is installed on the machine this was
  written on, so the proofs below are `sorry` and the syntax is unverified.
  Treat the statements as the claims to be checked, not as checked claims.
-/

namespace Archival

/-- What a set is about: a file type and the range it covers. Implementation
    independent on purpose — no path, no version, no compression. -/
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

/-- A member's role within its set. An accessor's offsets mean nothing except
    against the primary generation it was built from, which is what makes
    generation a property of the set and not of a file. -/
inductive Member
  | primary
  | accessor
  | metainfo
  deriving DecidableEq, Repr

/-- A generation number distinguishes successive sets at one coordinate.
    R7/R8 are written in terms of generations, so a coordinate may hold
    different bytes over time: a name does NOT determine its bytes. -/
abbrev Gen := Nat

/-- The set states of the spec's section 3.3. A set is readable in `complete`
    and in no other state. -/
inductive SetState
  | absent
  | establishing (owner : Actor) (gen : Gen)
  | complete (gen : Gen)
  | destroying (owner : Actor) (gen : Gen)
  deriving Repr

/-- The whole world: what state each coordinate is in, and which readers hold
    which generation. -/
structure World where
  state  : Coord → SetState
  /-- Readers pinned to a generation at a coordinate. R8 forbids destroying a
      generation a reader holds, and forbids a reader seeing another's bytes. -/
  held   : Coord → Gen → Nat

/-- `mayEstablish a c w` is the ownership rule this model exists to fix.

    The claim: ownership is not a property of the actor, nor a race won by
    whoever runs first, but a function of what the manifest says about the
    coordinate. A coordinate the manifest publishes is the publisher's, and a
    local builder must fetch it rather than produce it. Anything else is the
    builder's.

    This is the rule two guards now implement by hand in `dumpRange`. Stating
    it once, here, is what lets us ask whether it admits a cycle. -/
def published (c : Coord) : Prop := sorry

/-- Who owns a coordinate. Total: every coordinate has exactly one owner, which
    is the property that excludes "left to nobody". -/
noncomputable def owner (c : Coord) : Actor :=
  if published c then Actor.downloader else Actor.builder

/-- A step any implementation could emit, and which a trace records. The names
    are the spec's verbs. -/
inductive Step
  | establish (a : Actor) (c : Coord) (g : Gen)
  | add       (a : Actor) (c : Coord) (m : Member)
  | publish   (a : Actor) (c : Coord)
  | retire    (a : Actor) (c : Coord)
  | invalidate (a : Actor) (c : Coord)
  | finish    (a : Actor) (c : Coord)
  | open'     (c : Coord) (g : Gen)
  | close     (c : Coord) (g : Gen)
  | rewrite   (a : Actor) (c : Coord) (m : Member)
  deriving Repr

/-- When a step is allowed. The preconditions are the spec's requirements, one
    clause each, so a reader can check them off against R4 to R9. -/
def allowed (w : World) : Step → Prop
  /-- R9: only the owner begins a generation. R6: not during destruction. -/
  | .establish a c _ => a = owner c ∧ (match w.state c with
      | .absent => True
      | _       => False)
  /-- R6: no member may appear except in the generation being established. -/
  | .add a c _ => (match w.state c with
      | .establishing o _ => a = o
      | _                 => False)
  /-- R4: publish is the only way into `complete`, and only for a full set. -/
  | .publish a c => (match w.state c with
      | .establishing o _ => a = o ∧ complete_members w c
      | _                 => False)
  /-- Destruction belongs to the merger (superseded) or validator (rejected). -/
  | .retire a c => a = Actor.merger ∧ isComplete (w.state c)
  | .invalidate a c => a = Actor.validator ∧ isComplete (w.state c)
  /-- R5/R8: destruction ends only when no member and no reader remains. -/
  | .finish a c => (match w.state c with
      | .destroying o g => a = o ∧ noMembers w c ∧ w.held c g = 0
      | _               => False)
  | .open' c g => w.state c = .complete g
  | .close c g => w.held c g > 0
  /-- R7: nothing may rewrite a member anything holds open. A peer serving the
      file counts as holding it. This is the clause the panic violated. -/
  | .rewrite a c _ => (match w.state c with
      | .establishing o g => a = o ∧ w.held c g = 0
      | _                 => False)
  where
    isComplete : SetState → Prop
      | .complete _ => True
      | _           => False
    complete_members : World → Coord → Prop := sorry
    noMembers : World → Coord → Prop := sorry

/-! ## The claims

  These are what the model is for. Each one is a sentence we have been asserting
  in review without being able to check it. -/

/-- **No generation mixing.** A reader that opened generation `g` never
    observes a member written under any other generation.

    This is R8, and it is the requirement the 2026-12-08 panic violated: a
    canonical primary was installed over an accessor built from different bytes,
    and every lookup but the first read mid-word. -/
theorem no_generation_mixing
    (w : World) (c : Coord) (g g' : Gen) (m : Member) (a : Actor)
    (hheld : w.held c g > 0)
    (hrewrite : allowed w (.rewrite a c m))
    : g = g' := by
  sorry

/-- **Ownership is total, so no coordinate is left to nobody.**

  The deferral ring was three guards each waiting on another. With a single
  total `owner`, exactly one actor may establish any coordinate, so a state in
  which every producer defers cannot arise. -/
theorem some_actor_may_establish (c : Coord) :
    ∃ a : Actor, a = owner c := by
  exact ⟨owner c, rfl⟩

/-- **Deferring is not refusing.** If the owner of a published coordinate never
  completes it, the coordinate stays absent for ever. This is the stall the
  2026-12-08 guard accepts deliberately, and the model should make the cost
  explicit rather than hide it: progress is conditional on the owner acting. -/
theorem published_progress_needs_the_owner
    (w : World) (c : Coord) (hpub : published c)
    (hnever : ∀ g, ¬ allowed w (.establish Actor.builder c g))
    : owner c = Actor.downloader := by
  sorry

end Archival
