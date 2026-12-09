/-
  Who is entitled to count, and as of when.

  `Roster.lean` establishes that the population a floor is measured against is
  agreed rather than incidental, and names the defect: today's denominator is
  whoever has been observed. This file supplies the two things that makes the
  roster a real object.

  **Belief is a granted role.** The trust anchor delegates a voting role; an
  issuer nobody granted is in no denominator, however much it advertises. That
  separates belief from the offer in the one direction `offer_does_not_confer_
  quorum` could not reach: the offer is a self-assertion, so refusing it is
  enough, but the *population* cannot be assembled from self-assertions at all.
  A granted role is enumerable without having met anyone, which is what takes
  the denominator off the node's vantage point.

  **A denominator belongs to an era.** A coordinate's population is the voters
  the grant set held when that coordinate came into being, not the voters alive
  when somebody asks. An original is pinned to when its range was produced. A
  replacement — the same range re-packaged into a later format — is pinned to
  when it appeared, and gets a grace window, because the holders that will come
  to its format have not all come to it yet at the instant it lands.

  The consequence is the one the archive needs: a replication count falls as
  members prune while the figure it is measured against stands still, so the
  margin is visible before it is spent. A denominator that shrank along with
  the holders would report full coverage all the way to the last copy.

  **How the role is granted is deliberately not here.** It will vary — a root
  delegation, a chain of them, a configured set, a governance act on some
  chain — and the rest of the model must not move when it does. `Anchor` is
  therefore the entire interface: a grant lookup and nothing else, with no
  account of where a grant came from. §4 states that as a rule rather than
  leaving it to the file's shape, because a mechanism leaking into the
  denominator is exactly how the observed-issuer defect arose in the first
  place.
-/
import Archival.Residency
import Archival.Roster

namespace Archival

/-- A packaging format. A replacement is *to* a format, and an issuer that does
    not speak it can neither hold nor serve it. -/
abbrev Format := Nat

/-- The trust anchor's delegation of the voting role to one issuer: the window
    it stands over, and which formats it covers. -/
structure Grant where
  notBefore : Instant
  expires   : Instant
  speaks    : Format → Bool

/-- What the anchor has granted. `none` is "never a voter" — the case that
    makes belief a role rather than a behaviour. -/
structure Anchor where
  granted : Issuer → Option Grant

/-- A grant stands at an instant. -/
def standing (g : Grant) (t : Instant) : Bool :=
  decide (g.notBefore ≤ t) && decide (t ≤ g.expires)

/-- An issuer is a voter for a format at an instant when the anchor granted it,
    the grant stands then, and it covers that format. -/
def voter (a : Anchor) (f : Format) (t : Instant) (i : Issuer) : Bool :=
  match a.granted i with
  | none   => false
  | some g => standing g t && g.speaks f

/-- Why a coordinate's denominator is the set it is. -/
inductive Provenance where
  | original    (produced : Instant)
  | replacement (appeared : Instant) (grace : Instant)

/-- The instant a coordinate's population is pinned to. -/
def era : Provenance → Instant
  | .original p      => p
  | .replacement a _ => a

/-- How far past the era a grant may begin and still count. Zero for an
    original: the range was produced once, and that instant is not in dispute. -/
def graceOf : Provenance → Instant
  | .original _      => 0
  | .replacement _ g => g

/-- The denominator for one coordinate: the granted voters for its format,
    standing somewhere in its era window. Note what this does not take — the
    time of asking, and the swarm. -/
def population (a : Anchor) (f : Format) (pr : Provenance)
    (roster : List Issuer) : List Issuer :=
  roster.filter fun i =>
    (List.range (graceOf pr + 1)).any fun d => voter a f (era pr + d) i

/-- How many of a coordinate's population still hold a given piece. The
    numerator to `population`'s denominator. -/
def replication (s : Swarm) (b : Binding) (p : Piece) (now : Instant)
    (pop : List Issuer) : Nat :=
  (pop.filter fun i =>
    match s.claim i b with
    | none   => false
    | some h => decide (now ≤ h.expires) && h.holds p).length

/-! ## 1. The role is granted, not claimed -/

/-- **An issuer the anchor never granted is in no denominator.** The floor
    cannot be diluted by minting identities, because the identities do not
    reach the figure the floor is computed over. -/
theorem ungranted_issuer_never_counts
    (a : Anchor) (f : Format) (pr : Provenance) (roster : List Issuer)
    (i : Issuer) (hnone : a.granted i = none) :
    i ∉ population a f pr roster := by
  simp [population, List.mem_filter, voter, hnone]

/-- **A grant that does not cover the format does not count for it.** A
    replacement's population is the issuers that speak its packaging, so a
    voter on the old format is not evidence about the new one. -/
theorem wrong_format_does_not_count
    (a : Anchor) (f : Format) (pr : Provenance) (roster : List Issuer)
    (i : Issuer) (g : Grant)
    (hgrant : a.granted i = some g) (hfmt : g.speaks f = false) :
    i ∉ population a f pr roster := by
  simp [population, List.mem_filter, voter, hgrant, hfmt]

/-! ## 2. The denominator belongs to the era -/

/-- **A voter granted after the window does not join an old coordinate's
    denominator.** This is era pinning itself: the figure for a range produced
    long ago is a fact about that time, so a later arrival cannot change what
    the coverage of that range is measured against. -/
theorem a_later_grant_does_not_count
    (a : Anchor) (f : Format) (pr : Provenance) (roster : List Issuer)
    (i : Issuer) (g : Grant)
    (hgrant : a.granted i = some g)
    (hlate : era pr + graceOf pr < g.notBefore) :
    i ∉ population a f pr roster := by
  intro hmem
  have hany : ((List.range (graceOf pr + 1)).any
      fun d => voter a f (era pr + d) i) = true :=
    (List.mem_filter.mp hmem).2
  obtain ⟨d, hd, hvote⟩ := List.any_eq_true.mp hany
  have hdle : d ≤ graceOf pr := by
    have := List.mem_range.mp hd
    omega
  have hnb : (g.notBefore : Nat) ≤ (era pr : Nat) + d := by
    simp only [voter, hgrant, Bool.and_eq_true, standing,
      decide_eq_true_eq] at hvote
    exact hvote.1.1
  have hwindow : era pr + d ≤ era pr + graceOf pr := Nat.add_le_add_left hdle _
  exact absurd hlate (Nat.not_lt.mpr (Nat.le_trans hnb hwindow))

/-- **The grace window is what admits a late adopter, and only a replacement
    has one.** The same grant, the same instant: counted for a replacement
    whose window reaches it, not counted for an original. So the window is
    doing work rather than decorating the definition. -/
theorem grace_admits_a_late_adopter :
    ∃ (a : Anchor) (f : Format) (produced grace : Instant) (i : Issuer),
      i ∈ population a f (.replacement produced grace) [i] ∧
      i ∉ population a f (.original produced) [i] := by
  refine ⟨{ granted := fun _ => some { notBefore := 1, expires := 9,
                                       speaks := fun _ => true } },
          0, 0, 1, 0, ?_, ?_⟩
  · decide
  · decide

/-! ## 3. The margin is visible because only the numerator moves -/

/-- **A count never exceeds its denominator.** What makes the pair readable as a
    margin at all, and the reason one holder out of a population of one is a
    legitimate full reading rather than a degenerate one. -/
theorem replication_le_population
    (s : Swarm) (b : Binding) (p : Piece) (now : Instant)
    (a : Anchor) (f : Format) (pr : Provenance) (roster : List Issuer) :
    replication s b p now (population a f pr roster)
      ≤ (population a f pr roster).length :=
  List.length_filter_le _ _

/-- **Pruning moves the count and leaves the denominator standing.** Two swarms
    over one population: the margin falls to nothing while the figure it is
    measured against is unchanged. That is the early warning the archive is
    after — a denominator that shrank with the holders would read full coverage
    down to the last copy. -/
theorem pruning_lowers_the_count_not_the_denominator :
    ∃ (held dropped : Swarm) (b : Binding) (p : Piece) (now : Instant)
      (pop : List Issuer),
      replication held b p now pop = 1 ∧
      replication dropped b p now pop = 0 ∧
      pop.length = 1 := by
  refine ⟨{ claim := fun _ _ => some { holds := fun _ => true, expires := 9 } },
          { claim := fun _ _ => none },
          { coord := { kind := "headers", lo := 0, hi := 1 }, hash := "h" },
          0, 0, [0], ?_, ?_, ?_⟩
  · simp [replication]
  · simp [replication]
  · simp

/-! ## 4. The granting mechanism is outside the model

  The requirement that makes the rest of this file reusable: everything above
  reads grants, and nothing above can tell how a grant was made. -/

/-- **The population depends on the grants alone.** Two anchors that hand out
    the same grants yield the same denominator, whatever produced them. So a
    change of granting scheme — root delegation, delegation chain, configured
    roster, an on-chain act — is not a change to any rule here. -/
theorem population_depends_only_on_the_grants
    (a a' : Anchor) (f : Format) (pr : Provenance) (roster : List Issuer)
    (hsame : ∀ i, a.granted i = a'.granted i) :
    population a f pr roster = population a' f pr roster := by
  simp [population, voter, hsame]

/-- **Every grant assignment is realisable as an anchor.** The model rules out
    no granting scheme, which is the other half of the independence: not merely
    that the rules ignore the mechanism, but that no mechanism is excluded by
    them. -/
theorem every_grant_assignment_is_an_anchor (gr : Issuer → Option Grant) :
    ∃ a : Anchor, ∀ i, a.granted i = gr i :=
  ⟨⟨gr⟩, fun _ => rfl⟩

end Archival
