/-
  Who may admit to the archive, and as of when.

  `Roster.lean` establishes that the population a floor is measured against is
  agreed rather than incidental, and names the defect: today's denominator is
  whoever has been observed. This file supplies the two things that makes the
  roster a real object.

  **Admission is a granted role.** The trust anchor delegates the right to
  admit content to the archive; an identity nobody granted is in no denominator,
  however much it advertises. That
  separates belief from the offer in the one direction `offer_does_not_confer_
  quorum` could not reach: the offer is a self-assertion, so refusing it is
  enough, but the *population* cannot be assembled from self-assertions at all.
  A granted role is enumerable without having met anyone, which is what takes
  the denominator off the node's vantage point.

  **A denominator belongs to an era.** A coordinate's population is the
  identities the grant set admitted when that coordinate came into being, not
  those admitted when somebody asks. An original is pinned to when its range
  was produced. A replacement — the same range re-packaged into a later format — is pinned to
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

/-- The trust anchor's delegation of the admitting role to one identity: the
    window it stands over, and which formats it covers. -/
structure Grant where
  notBefore : Instant
  expires   : Instant
  speaks    : Format → Bool

/-- What the anchor has granted. `none` is "may never admit" — the case that
    makes admission a role rather than a behaviour. -/
structure Anchor where
  granted : Issuer → Option Grant

/-- A grant stands at an instant. -/
def standing (g : Grant) (t : Instant) : Bool :=
  decide (g.notBefore ≤ t) && decide (t ≤ g.expires)

/-- An identity may admit for a format at an instant when the anchor granted
    it, the grant stands then, and it covers that format. -/
def admits (a : Anchor) (f : Format) (t : Instant) (i : Issuer) : Bool :=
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

/-- The denominator for one coordinate: the identities granted admission for
    its format,
    standing somewhere in its era window. Note what this does not take — the
    time of asking, and the swarm. -/
def population (a : Anchor) (f : Format) (pr : Provenance)
    (roster : List Issuer) : List Issuer :=
  roster.filter fun i =>
    (List.range (graceOf pr + 1)).any fun d => admits a f (era pr + d) i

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
  simp [population, List.mem_filter, admits, hnone]

/-- **A grant that does not cover the format does not count for it.** A
    replacement's population is the issuers that speak its packaging, so a
    grant for the old format is not evidence about the new one. -/
theorem wrong_format_does_not_count
    (a : Anchor) (f : Format) (pr : Provenance) (roster : List Issuer)
    (i : Issuer) (g : Grant)
    (hgrant : a.granted i = some g) (hfmt : g.speaks f = false) :
    i ∉ population a f pr roster := by
  simp [population, List.mem_filter, admits, hgrant, hfmt]

/-! ## 2. The denominator belongs to the era -/

/-- **A grant made after the window does not join an old coordinate's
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
      fun d => admits a f (era pr + d) i) = true :=
    (List.mem_filter.mp hmem).2
  obtain ⟨d, hd, hvote⟩ := List.any_eq_true.mp hany
  have hdle : d ≤ graceOf pr := by
    have := List.mem_range.mp hd
    omega
  have hnb : (g.notBefore : Nat) ≤ (era pr : Nat) + d := by
    simp only [admits, hgrant, Bool.and_eq_true, standing,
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
  simp [population, admits, hsame]

/-- **Every grant assignment is realisable as an anchor.** The model rules out
    no granting scheme, which is the other half of the independence: not merely
    that the rules ignore the mechanism, but that no mechanism is excluded by
    them. -/
theorem every_grant_assignment_is_an_anchor (gr : Issuer → Option Grant) :
    ∃ a : Anchor, ∀ i, a.granted i = gr i :=
  ⟨⟨gr⟩, fun _ => rfl⟩

/-! ## 5. The default binding: the role sits on the root id

  The general case is a delegation; the default, and what testing runs on, is
  that the trust root holds the role by being the root — an authority role on
  the root identity rather than a document it has to issue to itself. §4 is
  what makes this cost nothing: it is one `Anchor` among others, so no rule
  above distinguishes it from a delegated population. -/

/-- The anchor a root-held role amounts to: the roots are the admitters, over
    the
    window the roots are trusted for, for every format. -/
def rootAnchor (isRoot : Issuer → Bool) (from_ until_ : Instant) : Anchor :=
  { granted := fun i =>
      if isRoot i then
        some { notBefore := from_, expires := until_, speaks := fun _ => true }
      else none }

/-- **A root holds the role by being a root.** No delegation to itself, which
    is what lets a fresh chain have a population before anyone has issued
    anything. -/
theorem a_root_holds_the_role
    (isRoot : Issuer → Bool) (from_ until_ : Instant) (f : Format) (t : Instant)
    (i : Issuer) (hroot : isRoot i = true)
    (hfrom : from_ ≤ t) (huntil : t ≤ until_) :
    admits (rootAnchor isRoot from_ until_) f t i = true := by
  simp [admits, rootAnchor, hroot, standing, hfrom, huntil]

/-- **A non-root cannot admit under the default.** Inherited from the general
    rule rather than restated: under `rootAnchor` a non-root has no grant at
    all, so `ungranted_issuer_never_counts` already covers it. -/
theorem a_non_root_cannot_admit_by_default
    (isRoot : Issuer → Bool) (from_ until_ : Instant) (f : Format)
    (pr : Provenance) (roster : List Issuer) (i : Issuer)
    (hnot : isRoot i = false) :
    i ∉ population (rootAnchor isRoot from_ until_) f pr roster :=
  ungranted_issuer_never_counts _ f pr roster i (by simp [rootAnchor, hnot])

/-- **One root is a population of one.** The degenerate reading is legitimate,
    not a bug to guard against: a single-root deployment has a denominator of
    one, and one holder out of it is a true full reading. A model that treated
    this as vacuous would be assuming the population is absolute, and it never
    was. -/
theorem a_single_root_is_a_population_of_one :
    ∃ (isRoot : Issuer → Bool) (f : Format) (pr : Provenance) (i : Issuer),
      population (rootAnchor isRoot 0 9) f pr [i] = [i] := by
  refine ⟨fun _ => true, 0, .original 0, 0, ?_⟩
  decide

/-! ## 6. The grant names a key, not an identity

  A grant names a key, not just an identity: the identity says **who counts**,
  and the key says **what may sign**. An identity rotates its keys, so a grant
  naming only the identity would be inherited silently by whatever key came
  next.

  Naming the key is an **override**: absent, the identity's own default applies;
  present, only that key qualifies. §7 states both halves.

  Where the override may be carried is settled by UCAN, and it is not the
  audience. Principal alignment "MUST NOT take into account DID fragments ...
  fragments are only intended to clarify which of a DID's keys was used to sign
  a particular UCAN, not to limit which specific key is delegated between", with
  `did:key` offered as the way to delegate to a specific key. So an `aud`
  fragment is inert — a conformant verifier honours a grant to `did#k1` when
  `did#k2` of the same identity presents it — and `did:key` buys key selection
  by giving up rotation. The reference therefore belongs on the signing side,
  which is the one meaning the spec does assign to a fragment, or in the
  capability, where this codebase already binds a grant to a specific target.
  `exercises` below is deliberately a question about a key, not about an
  audience match. -/

/-- A `did#key` reference: one key of one identity. -/
structure KeyRef where
  did : Nat
  key : Nat

/-- The admitting identity a key reference belongs to. Counting is per identity
    — this is where one voice per identity is enforced, and it is why two keys of
    one identity cannot be two members. -/
def holder (r : KeyRef) : Issuer := r.did

/-- Grants as the anchor actually issues them: against key references. -/
structure KeyAnchor where
  grantedTo : KeyRef → Option Grant

/-- Whether a specific key may exercise the role at an instant. -/
def exercises (ka : KeyAnchor) (f : Format) (t : Instant) (r : KeyRef) : Bool :=
  match ka.grantedTo r with
  | none   => false
  | some g => standing g t && g.speaks f

/-- **A key the grant does not name cannot exercise the role, even under an
    identity that holds it.** So a rotation does not inherit the role: the new
    key is outside the grant until the anchor names it. Naming only the identity
    would make every future key of it an admitter by default, which is authority
    granted to a key that did not exist when the grant was made. -/
theorem a_rotated_key_does_not_inherit_the_role
    (ka : KeyAnchor) (f : Format) (t : Instant) (held rotated : KeyRef)
    (_hsame : rotated.did = held.did)
    (hfresh : ka.grantedTo rotated = none) :
    exercises ka f t rotated = false := by
  simp [exercises, hfresh]

/-- **Two keys of one identity are one member.** Naming a key distinguishes what
    may sign; it does not multiply the denominator. An identity that names two
    keys has not become two members of the population. -/
theorem two_keys_of_one_identity_are_one_member
    (a b : KeyRef) (hsame : a.did = b.did) : holder a = holder b := by
  simp [holder, hsame]

/-! ## 7. The key is an override on the identity default

  Naming a key is optional, and what it does when absent is as much a part of
  the rule as what it does when present: no key named means the identity's own
  default — whatever keys it attests — and a named key narrows that to one. -/

/-- Admission with the override resolved. The identity's grant is the floor;
    a key-level anchor, when there is one, narrows it. -/
def mayExercise (a : Anchor) (ka : Option KeyAnchor) (f : Format) (t : Instant)
    (r : KeyRef) : Bool :=
  admits a f t (holder r) &&
    (match ka with
     | none   => true
     | some k => exercises k f t r)

/-- **No override is the identity default.** The grant is exercised by any key
    of an admitted identity, which is what keeps the common case free of key
    bookkeeping. -/
theorem no_override_is_the_identity_default
    (a : Anchor) (f : Format) (t : Instant) (r : KeyRef) :
    mayExercise a none f t r = admits a f t (holder r) := by
  simp [mayExercise]

/-- **An override only narrows.** Naming a key cannot admit an identity that
    was not admitted, so the override is a restriction on a grant and never a
    second way to obtain one. -/
theorem an_override_never_widens
    (a : Anchor) (k : KeyAnchor) (f : Format) (t : Instant) (r : KeyRef)
    (hex : mayExercise a (some k) f t r = true) :
    admits a f t (holder r) = true := by
  simp only [mayExercise, Bool.and_eq_true] at hex
  exact hex.1

/-! ## 8. An admission is made once and does not lapse

  The grant's window says when an admission may be **made**. It says nothing
  about how long the admission **holds**: an identity whose grant stood when it
  admitted has admitted, and the later expiry, rotation or revocation of that
  grant does not reach back. So an admission never needs re-making, and the only
  thing that undoes one is an explicit **revote** by the population.

  This is the same shape the quorum already has for a binding — fixed at birth,
  with one retraction path — and it is the sharp difference from residency,
  where a lease lapses precisely so that nobody has to judge a holder. Belief is
  permanent and retracted by an act; residency is temporary and retracted by
  time. A model that gave admission a lease would have the population forget
  what it had decided. -/

/-- An admission: an identity exercising the role at an instant, over one
    binding. -/
structure Admitted where
  by_  : Issuer
  at_  : Instant
  what : Binding

/-- The admission was validly made: the grant stood when it was made. No later
    instant appears here, and that absence is the rule. -/
def validlyAdmitted (a : Anchor) (f : Format) (adm : Admitted) : Bool :=
  admits a f adm.at_ adm.by_

/-- The population's explicit retraction. A revote is an act with an author,
    not a deadline that passes. -/
structure Revote where
  retracts : Admitted → Bool

/-- An admission stands unless it was never validly made, or it was revoted. -/
def stands (a : Anchor) (f : Format) (rv : Revote) (adm : Admitted) : Bool :=
  validlyAdmitted a f adm && !rv.retracts adm

/-- **An admission outlives the grant that made it.** The identity could not
    make the same admission at the later instant — its grant has expired — and
    the admission it made inside the window is unaffected. So the standing of an
    admission cannot be a function of the asking time, and nothing needs
    re-signing to keep it. -/
theorem an_admission_outlives_its_grant
    (f : Format) (i : Issuer) (b : Binding) (made expired : Instant) (g : Grant)
    (hmade : standing g made = true) (hspeaks : g.speaks f = true)
    (hlater : g.expires < expired) :
    validlyAdmitted ⟨fun _ => some g⟩ f ⟨i, made, b⟩ = true ∧
      admits ⟨fun _ => some g⟩ f expired i = false := by
  refine ⟨by simp [validlyAdmitted, admits, hmade, hspeaks], ?_⟩
  simp only [admits, standing, Bool.and_eq_false_iff, decide_eq_false_iff_not,
    Nat.not_le]
  exact Or.inl (Or.inr hlater)

/-- **Only a revote retracts an admission.** If one does not stand, either it
    was never validly made or the population retracted it. There is no third
    way — in particular, no elapsing. -/
theorem only_a_revote_retracts_an_admission
    (a : Anchor) (f : Format) (rv : Revote) (adm : Admitted)
    (hfalls : stands a f rv adm = false) :
    validlyAdmitted a f adm = false ∨ rv.retracts adm = true := by
  simp only [stands, Bool.and_eq_false_iff, Bool.not_eq_false'] at hfalls
  exact hfalls

/-! ## 9. One-shot keys follow from permanence

  Because validity is judged when the admission was made, the key that made it
  need never be presented again. So it can be used once and destroyed, and it
  can be anonymous in the sense that matters here: nothing about the long-lived
  keys of the admitting identity has to appear, and no later holder of anything
  has to still exist.

  What anonymity may not reach is the **member**. Counting is by identity, so a
  one-shot key cannot enlarge the population — if it could, minting keys would
  buy votes, which is the Sybil boundary the whole denominator rests on. The key
  may be anonymous; the member it admits for may not. -/

/-- The member an admission counts for. -/
def memberOf (adm : Admitted) : Issuer := adm.by_

/-- **A grant open for one instant still admits.** `notBefore = expires` is a
    standing grant at exactly that instant, so a key minted to make one
    admission and then discarded has made a lasting one. Nothing obliges a key
    to outlive its use. -/
theorem a_one_shot_grant_still_admits
    (f : Format) (i : Issuer) (b : Binding) (made : Instant)
    (speaks : Format → Bool) (hspeaks : speaks f = true) :
    validlyAdmitted ⟨fun _ => some ⟨made, made, speaks⟩⟩ f ⟨i, made, b⟩ = true := by
  simp [validlyAdmitted, admits, standing, hspeaks]

/-- **Admissions count by identity, not by key.** Two admissions from one
    identity are one member's, whichever keys made them — so an anonymous or
    one-shot key adds nothing to the denominator. -/
theorem admissions_count_by_identity_not_by_key
    (x y : Admitted) (hsame : x.by_ = y.by_) : memberOf x = memberOf y := by
  simp [memberOf, hsame]

end Archival
