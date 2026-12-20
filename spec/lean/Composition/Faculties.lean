/-
  Composition: what a name confers, and what it does not.

  A runtime object can be registered under a name, live in the directory the
  name belongs to, and be named by a switch, while the object behind that name
  was allocated by hand. Nothing in the registration makes it so; every faculty
  a component carries - its id, its context, its labelled logger, its rule
  tracer, its place in the dependency order - comes from being built by the
  framework, and from nowhere else.

  **The fault is the disagreement, not either side of it.** A name that promises
  faculties the object does not carry is wrong whichever way it is read, so this
  file states the invariant and leaves open which side moves: build the object
  by the framework, or stop naming it. Both repairs remove the disagreement, and
  which is right is not a property of the fault.

  **Asking is how it surfaces.** A switch that names components and collects
  what they report gets silence from a hand-built member, and silence is
  indistinguishable from a component with nothing to say. That is the shape to
  watch for: not an error, an answer that is quietly short.

  **An identity has to distinguish.** Conferring the faculties is not enough if
  two members carry the same id: every answer is then addressed to both, and a
  question about one of them has two answers, which is not an answer. A default
  id derived from the part of a type the members have in common collides for
  every member at once, and collides silently.
-/

namespace Composition

/-- What being a component confers on the object behind a name. -/
inductive Faculty where
  | identity
  | context
  | logging
  | tracing
  | ordering
deriving DecidableEq, Repr

/-- How the object behind a name was made. -/
inductive Built where
  | byFramework
  | byHand
deriving DecidableEq, Repr

/-- A registry entry: whether a name is given out for it, and how the object
    behind that name was made. -/
structure Member where
  named : Bool
  built : Built
  ident : Nat
deriving DecidableEq, Repr

abbrev Registry := List Member

/-- Every faculty comes from the construction. -/
def confers : Built → Faculty → Bool
  | .byFramework, _ => true
  | .byHand, _ => false

/-- A switch names components and expects each named one to report. -/
def reports (m : Member) : Bool :=
  m.named && confers m.built Faculty.tracing

/-- Carrying a name without the faculties the name promises. -/
def disagrees (m : Member) : Bool :=
  m.named && !confers m.built Faculty.tracing

/-- **Registration confers no faculty.** The registry gives a name; the
    construction gives everything else, so a hand-built object answers for
    nothing however it is registered. -/
theorem registration_confers_no_faculty (named : Bool) (f : Faculty) :
    confers (Member.mk named Built.byHand 0).built f = false := rfl

/-- **A named hand-built member never reports.** Naming it in a switch cannot
    make it answer, because the thing that would answer was never built. -/
theorem a_named_hand_built_member_never_reports (named : Bool) :
    reports (Member.mk named Built.byHand 0) = false := by
  simp [reports, confers]

/-- **One hand-built member leaves the switch short.** Every name can be given
    out and answered for except that one, and nothing in the registry
    distinguishes the gap from a component with nothing to say. -/
theorem one_hand_built_member_leaves_the_switch_short :
    ∃ r : Registry, r.all (fun m => m.named) = true ∧ r.any disagrees = true :=
  ⟨[Member.mk true Built.byFramework 1, Member.mk true Built.byHand 2], by decide, by decide⟩

/-- **Building every member by the framework answers every name.** -/
theorem framework_building_every_member_answers_every_name (r : Registry)
    (hbuilt : ∀ m ∈ r, m.built = Built.byFramework) :
    r.any disagrees = false := by
  simp only [List.any_eq_false]
  intro m hm
  simp [disagrees, hbuilt m hm, confers]

/-- **Either side repairs the disagreement.** Build the object by the framework,
    or stop handing out the name: both remove it, and the fault alone does not
    say which to do. -/
theorem either_side_repairs_the_disagreement (m : Member) (_hbad : disagrees m = true) :
    disagrees { m with built := Built.byFramework } = false ∧
      disagrees { m with named := false } = false := by
  constructor
  · simp [disagrees, confers]
  · simp [disagrees]

/-- How many members carry an id. The registry can answer a question about an
    id only when exactly one does. -/
def holders (i : Nat) (r : Registry) : Nat :=
  (r.filter (fun m => decide (m.ident = i))).length

/-- **An id two members share answers for neither.** Both were built by the
    framework and carry every faculty, and still nothing addressed to that id
    reaches one member rather than the other. -/
theorem a_shared_id_answers_for_neither :
    ∃ (r : Registry) (i : Nat),
      r.all (fun m => decide (m.built = Built.byFramework)) = true ∧ holders i r = 2 :=
  ⟨[Member.mk true Built.byFramework 0, Member.mk true Built.byFramework 0], 0,
    by decide, by decide⟩

/-- **Distinct ids are what make the faculties addressable.** -/
theorem distinct_ids_answer_exactly_one (m : Member) (r : Registry)
    (hfresh : ∀ other ∈ r, other.ident ≠ m.ident) :
    holders m.ident (m :: r) = 1 := by
  have hnil : r.filter (fun o => decide (o.ident = m.ident)) = [] := by
    apply List.filter_eq_nil_iff.mpr
    intro other hother
    simp [hfresh other hother]
  simp [holders, hnil]

end Composition
