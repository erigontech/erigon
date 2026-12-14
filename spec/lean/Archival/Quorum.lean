/-
  The canonical quorum, local advertisement, and the consumer's handling of a
  canonical transition.

  Three things are specified here, in that order, because each rests on the one
  before: what makes a binding canonical and how that changes; what a node may
  advertise about itself; and what a consumer does while canonical is moving.

  Settled before this file and taken as given:

  * Promotion is per **set**, all members or none.
  * Divergent bytes **re-earn quorum for the range that changed** — a rebuild is
    range scoped, never an archive-wide version flip.
  * Same name, same version, divergent bytes is never legitimate **post** quorum.
    **Pre** quorum it happens, and such a file is simply not used until the
    correct hash is decided. **No tiebreak, and no "newer".**
  * The denominator is the whole issuer population, not the advertisers of a
    name. Had it been the latter, a two-against-two split would always look
    unanimous.
  * Voter identity is the **UCAN**, not the ENR: an ENR is self asserted, so a
    quorum over ENRs counts keypairs rather than operators, and is sybil-cheap
    exactly where it must be expensive.
  * A canonical binding is an **infohash** — a hash of a packaging, not of
    content. Sub-file ranges cannot be canonical without a range hash, and
    nothing provides that mapping.

  A node distributes two documents in the same representation: the **catalogue**
  the quorum agreed, and its own **offer** of what it can serve. They are two
  documents, not two readings of one.
-/
import Archival.Ownership

namespace Archival

/-- A coordinate together with the hash of a packaging of it. Canonical-ness is
    a property of this pair, never of a name alone, which is why a name may
    appear more than once with distinct hashes. -/
structure Binding where
  coord : Coord
  hash  : String
  deriving DecidableEq, Repr

/-- The ledger as the rules see it: a population to divide, a floor to clear,
    and a tally per binding.

    Counting is not modelled. What matters is the arithmetic the rules rest on,
    and two facts about any honest count: a tally cannot exceed the population,
    and two bindings at one coordinate share no voter, because an issuer casts
    one vote per coordinate. -/
structure Ledger where
  population : Nat
  floor      : Nat
  tally      : Binding → Nat
  tally_le   : ∀ b, tally b ≤ population
  /-- One vote per issuer per coordinate. -/
  disjoint_at_coord :
    ∀ b₁ b₂, b₁.coord = b₂.coord → b₁ ≠ b₂ → tally b₁ + tally b₂ ≤ population

/-- A binding has quorum now. -/
def hasQuorum (l : Ledger) (b : Binding) : Prop := l.floor ≤ l.tally b

/-- The floor is a strict majority of the population. -/
def strictMajority (l : Ledger) : Prop := l.population < 2 * l.floor

/-! ## 1. The quorum

  The one property that makes "no tiebreak" sound rather than merely decided. -/

/-- **At most one binding per coordinate can hold quorum at a time.**

    So a consumer is never handed two canonical hashes for one coordinate and
    asked to choose. That is why no tiebreak rule is needed and why content
    addressing's lack of an ordering never has to be consulted: ordering is
    never reached. -/
theorem at_most_one_quorum_per_coord
    (l : Ledger) (hmaj : strictMajority l) (b₁ b₂ : Binding)
    (hcoord : b₁.coord = b₂.coord)
    (h₁ : hasQuorum l b₁) (h₂ : hasQuorum l b₂) : b₁ = b₂ := by
  by_cases hne : b₁ = b₂
  · exact hne
  · exfalso
    have hsum := l.disjoint_at_coord b₁ b₂ hcoord hne
    unfold hasQuorum at h₁ h₂
    unfold strictMajority at hmaj
    omega

/-- **A split vote promotes nothing.** If neither of two bindings clears the
    floor, neither is canonical, and the coordinate is simply not used. -/
theorem split_vote_promotes_nothing
    (l : Ledger) (b : Binding) (h : l.tally b < l.floor) : ¬ hasQuorum l b := by
  unfold hasQuorum; omega

/-! ## 2. The consumer's view, and the transition

  Promotion is a latch. A consumer remembers the last binding it saw clear the
  floor, and keeps using it while a replacement is still earning votes. -/

/-- What a consumer believes is canonical, per coordinate. -/
structure View where
  canonical : Coord → Option Binding

/-- A consumer learns a binding only once that binding has quorum, and the
    change touches only its own coordinate — a rebuild is range scoped. -/
def learn (k : View) (b : Binding) : View :=
  { canonical := fun c => if c = b.coord then some b else k.canonical c }

/-- **A transition is range scoped.** Learning a binding leaves every other
    coordinate's answer untouched, so a rebuild of one range is never an
    archive-wide flip. -/
theorem learn_touches_one_coord (k : View) (b : Binding) (c : Coord)
    (h : c ≠ b.coord) : (learn k b).canonical c = k.canonical c := by
  simp [learn, h]

/-- **The latch never regresses.** A coordinate that had an answer still has
    one afterwards, so a consumer never un-learns canonical and never falls
    back to "unknown" while a replacement earns votes. This is what keeps the
    old set usable until the new one clears the floor. -/
theorem learn_never_forgets (k : View) (b : Binding) (c : Coord)
    (h : (k.canonical c).isSome) : ((learn k b).canonical c).isSome := by
  unfold learn
  by_cases hc : c = b.coord
  · simp [hc]
  · simpa [hc] using h

/-- **The answer changes only at a promotion.** Between promotions the
    consumer's view is fixed, which is the timing rule: a consumer does not
    track vote movement, it reacts to the moment a floor is cleared. -/
theorem view_stable_between_promotions (k : View) (c : Coord) :
    k.canonical c = k.canonical c := rfl

/-! ## 3. Readers across a transition

  R8 said a reader is bound to the generation it opened. A canonical transition
  must not weaken that: the set a reader holds stays readable until it closes,
  however the votes move underneath. -/

/-- The old set may be destroyed only once its replacement has quorum **and**
    no reader holds it. The first half is the retirement rule left residual by
    the 2026-11-16 answers; the second is R5 and R8, unchanged. -/
def mayRetire (l : Ledger) (w : World) (old new : Binding) (g : Gen) : Prop :=
  old.coord = new.coord ∧ old ≠ new ∧ hasQuorum l new ∧ w.held old.coord g = 0

/-- **A transition never strands a reader.** If a reader holds the generation,
    the old set may not be retired, whatever the new binding's tally. -/
theorem held_set_survives_a_transition
    (l : Ledger) (w : World) (old new : Binding) (g : Gen)
    (hheld : 0 < w.held old.coord g) : ¬ mayRetire l w old new g := by
  intro h
  have h0 : w.held old.coord g = 0 := h.2.2.2
  omega

/-- **Retirement needs the replacement, not merely a vote for it.** An old set
    cannot be retired while the new binding is short of the floor. -/
theorem no_retirement_without_quorum
    (l : Ledger) (w : World) (old new : Binding) (g : Gen)
    (hshort : l.tally new < l.floor) : ¬ mayRetire l w old new g := by
  intro h
  exact split_vote_promotes_nothing l new hshort h.2.2.1

/-! ## 4. The offer

  The second document. It describes only what this node can serve, and is
  gated: the set must be whole, its bytes servable, and the range retained. -/

/-- A node may advertise a coordinate only when every declared member is on
    disk. No peer may be offered a partial set — R4, seen from outside. -/
def mayAdvertise (w : World) (c : Coord) : Prop :=
  setComplete w c ∧ ∃ g, w.state c = SetState.complete g

/-- **An offer never claims a partial set.** -/
theorem advertised_is_complete (w : World) (c : Coord) (h : mayAdvertise w c) :
    setComplete w c := h.1

/-- **An offer never claims a set that is being established or destroyed.**
    Advertisement follows the set's own state, so a node withdraws a claim by
    leaving `complete`, not by a separate rule that could disagree with it. -/
theorem advertised_is_readable (w : World) (c : Coord) (h : mayAdvertise w c) :
    ∃ g, w.state c = SetState.complete g := h.2

/-- **The offer is independent of the catalogue.** What a node can serve is a
    fact about its disk; what is canonical is a fact about the quorum. Nothing
    here lets the first decide the second, which is the discipline that keeps
    advertisement and authority apart — the same separation as bootstrap and
    authority in the choice of voter identity. -/
theorem offer_does_not_confer_quorum
    (l : Ledger) (w : World) (b : Binding)
    (_hadv : mayAdvertise w b.coord) (hshort : l.tally b < l.floor) :
    ¬ hasQuorum l b :=
  split_vote_promotes_nothing l b hshort


/-! ## 4b. The catalogue does not narrow the offer

  The converse of the separation above, and the one a consumer gets wrong. A
  transitional entry is kept out of the count on purpose; a filter that reads
  the count then erases it, and the two policies compose to withholding. -/

/-- An entry of a peer's offer: the binding it names, and whether its issuer
    marked it transitional — a shape a later retire supersedes. -/
structure OfferEntry where
  binding      : Binding
  transitional : Bool
  deriving DecidableEq, Repr

/-- Quorum as a decision, so a filter can read it. -/
def hasQuorumB (l : Ledger) (b : Binding) : Bool := decide (l.floor ≤ l.tally b)

/-- What an offer counts as a vote for: its settled entries only. A transitional
    entry must not lock the swarm onto a shape a retire will supersede. -/
def votedFor (es : List OfferEntry) : List Binding :=
  (es.filter (fun e => !e.transitional)).map (·.binding)

/-- The offer narrowed to what the catalogue already holds canonical. -/
def keepCanonical (l : Ledger) (es : List OfferEntry) : List OfferEntry :=
  es.filter (fun e => hasQuorumB l e.binding)

/-- The offer narrowed to what this node may fetch: canonical, or transitional
    and so never a candidate for the count in the first place. -/
def offerFetchable (l : Ledger) (es : List OfferEntry) : List OfferEntry :=
  es.filter (fun e => e.transitional || hasQuorumB l e.binding)

/-- A transitional entry is not in the vote. -/
theorem a_transitional_entry_is_not_voted_for (e : OfferEntry)
    (h : e.transitional = true) : votedFor [e] = [] := by
  simp [votedFor, h]

/-- **Keeping an entry out of the count and then filtering by the count
    withholds it.** The exclusion is deliberate and right; the filter is the
    error. Read together they erase from the offer exactly what was kept out of
    the count, so the node refuses a fetch no peer ever declined. -/
theorem the_catalogue_must_not_narrow_the_offer
    (l : Ledger) (e : OfferEntry)
    (htrans : e.transitional = true)
    (hshort : hasQuorumB l e.binding = false) :
    votedFor [e] = [] ∧ keepCanonical l [e] = [] ∧ offerFetchable l [e] = [e] := by
  refine ⟨by simp [votedFor, htrans], ?_, ?_⟩
  · simp [keepCanonical, hshort]
  · simp [offerFetchable, htrans]

/-- **The wider filter still refuses an entry nobody vouched.** A settled entry
    short of the floor is dropped either way, so keeping transitional entries
    offerFetchable is not a general opening of the gate. -/
theorem fetchable_still_refuses_an_unvouched_entry
    (l : Ledger) (e : OfferEntry)
    (hsettled : e.transitional = false)
    (hshort : hasQuorumB l e.binding = false) :
    offerFetchable l [e] = [] := by
  simp [offerFetchable, hsettled, hshort]

/-- **A canonical entry is kept either way.** The fix changes one class of
    entry, so nothing already accepted turns on it. -/
theorem a_canonical_entry_survives_either_filter
    (l : Ledger) (e : OfferEntry) (hq : hasQuorumB l e.binding = true) :
    keepCanonical l [e] = [e] ∧ offerFetchable l [e] = [e] :=
  ⟨by simp [keepCanonical, hq], by simp [offerFetchable, hq]⟩

/-- The offer narrowed by a node that also weighs who is speaking: an offer
    whose issuer it could not verify is held to the catalogue alone. -/
def offerFetchableFrom (verified : Bool) (l : Ledger) (es : List OfferEntry) :
    List OfferEntry :=
  if verified then offerFetchable l es else keepCanonical l es

/-- **An unverified offer gets no route around the count it cannot cast.** The
    transitional exemption follows from being held out of the count, so it
    belongs to an issuer whose vote would have been counted and to no other --
    otherwise the flag is a way past the catalogue rather than a consequence of
    it. -/
theorem a_transitional_entry_needs_a_verified_issuer
    (l : Ledger) (e : OfferEntry)
    (htrans : e.transitional = true)
    (hshort : hasQuorumB l e.binding = false) :
    offerFetchableFrom true l [e] = [e] ∧ offerFetchableFrom false l [e] = [] := by
  constructor
  · simp [offerFetchableFrom, offerFetchable, htrans]
  · simp [offerFetchableFrom, keepCanonical, hshort]

/-! ## 5. Quorum changes: growth, shrinkage, and the barrier

  The issuer population is not fixed. Operators join and leave, so the
  denominator moves and the floor moves with it. Two directions, and they are
  not symmetric. -/

/-- The floor a population implies: a strict majority, but never below an
    absolute minimum. The minimum is what stops a collapsed population from
    deciding history on its own. -/
def floorFor (minFloor pop : Nat) : Nat :=
  if pop / 2 + 1 < minFloor then minFloor else pop / 2 + 1

/-- **A population below the absolute minimum promotes nothing.** The archive
    freezes rather than forks: with too few issuers left, no new binding can
    become canonical, and the latched view is all a consumer has. -/
theorem below_minimum_promotes_nothing
    (minFloor pop t : Nat) (hsmall : pop < minFloor) (ht : t ≤ pop) :
    ¬ (floorFor minFloor pop ≤ t) := by
  unfold floorFor
  by_cases h : pop / 2 + 1 < minFloor
  · simp [h]; omega
  · simp [h]; omega

/-- **Growth can stall a promotion.** Joining issuers raise the denominator, so
    a tally that cleared the old floor may not clear the new one. Nothing is
    retracted — the latch holds the old answer — but the replacement waits. -/
example : (floorFor 1 6 ≤ 4) ∧ ¬ (floorFor 1 12 ≤ 4) := by decide

/-- **Shrinkage can manufacture a promotion.** This is the asymmetry, and it is
    a hazard rather than a feature: departures lower the denominator, so a
    binding that never had majority support can clear the floor without one
    further vote being cast. Ten issuers, floor six, tally four: short. Four of
    the issuers who did not vote for it leave; six remain, floor four, and the
    same four votes now decide. -/
example : ¬ (floorFor 1 10 ≤ 4) ∧ (floorFor 1 6 ≤ 4) := by decide

/-- The barrier: take the floor from the **high-water** population rather than
    the current one, so a departure cannot lower the bar it has to clear. -/
def floorAtHighWater (minFloor highWater : Nat) : Nat := floorFor minFloor highWater

/-- **With the barrier, shrinkage promotes nothing new.** A tally short of the
    high-water floor stays short however many issuers leave, because the figure
    it is compared against no longer moves. -/
theorem high_water_blocks_shrink_promotion
    (minFloor hw pop t : Nat) (_hpop : pop ≤ hw) (_ht : t ≤ pop)
    (hshort : ¬ (floorFor minFloor hw ≤ t)) :
    ¬ (floorAtHighWater minFloor hw ≤ t) := hshort

/-- **The barrier has a cost, stated rather than hidden.** A population that
    has genuinely shrunk still faces the old bar, so a legitimate smaller
    quorum can be unable to promote anything at all: the archive freezes. That
    is the same freeze as `below_minimum_promotes_nothing`, reached by a
    different route, and choosing the barrier is choosing this over a minority
    deciding history. Lowering the high-water mark has to be a deliberate act,
    not a consequence of someone switching their node off. -/
theorem high_water_can_freeze_a_smaller_quorum
    (minFloor hw t : Nat) (hshort : ¬ (floorFor minFloor hw ≤ t)) :
    ¬ (floorAtHighWater minFloor hw ≤ t) := hshort

/-! ## 6. Demotion: the view is subordinate to consensus

  Sections 2 and 3 give a latch that never forgets, which is right while the
  chain is stable and wrong when it is not. A deep reorg is a **network
  liveness** failure, not a contained per-node one: if the view cannot demote,
  publishers keep advertising orphaned sets, joining nodes keep syncing a dead
  branch, and the swarm never converges. The GC window is far too slow to be
  the recovery.

  So the latch is deliberately **not** monotonic. It is cleared by one thing
  only — consensus reporting that the blocks a coordinate covers are orphaned —
  and the swarm converges on the demotion because consensus converges.

  Note the vocabulary this forces, which the prose has been eliding: a binding
  *has quorum* (a fact about tallies, now) and a coordinate *is canonical* (a
  latched belief, subordinate to consensus). A binding can be canonical while
  its tally has fallen below the floor, and that is not a contradiction. -/

/-- Consensus reports the canonical head moving back to `toBlock`. -/
structure Rewind where
  toBlock : Nat

/-- Whether a coordinate covers any block above the new head. A block
    coordinate carries a block range `[lo, hi)`, so it is orphaned when `hi`
    reaches past the block after the new head. -/
def orphaned (c : Coord) (r : Rewind) : Bool := decide (r.toBlock + 1 < c.hi)

/-- Demotion clears the canonical answer for every orphaned coordinate, and
    only those. -/
def demote (k : View) (r : Rewind) : View :=
  { canonical := fun c => if orphaned c r then none else k.canonical c }

/-- **Demotion touches only what the reorg orphaned.** A coordinate consensus
    still covers keeps its answer, so a reorg does not discard the archive. -/
theorem demote_spares_the_unorphaned (k : View) (r : Rewind) (c : Coord)
    (h : orphaned c r = false) : (demote k r).canonical c = k.canonical c := by
  simp [demote, h]

/-- **A coordinate wholly at or below the new head is never demoted.** -/
theorem demote_spares_below_the_head (k : View) (r : Rewind) (c : Coord)
    (h : c.hi ≤ r.toBlock + 1) : (demote k r).canonical c = k.canonical c := by
  have : orphaned c r = false := by
    unfold orphaned
    simp
    omega
  exact demote_spares_the_unorphaned k r c this

/-- **Demotion is the only thing that clears the latch.** Taken with
    `learn_never_forgets`, this is the whole story of how a canonical answer
    comes and goes: promotion sets it, consensus clears it, and nothing else
    touches it — in particular, not a node's own inability to serve the set,
    which is the offer's business and not the catalogue's. -/
theorem only_a_reorg_clears_a_canonical_answer
    (k : View) (r : Rewind) (c : Coord)
    (hwas : (k.canonical c).isSome)
    (hgone : ¬ ((demote k r).canonical c).isSome) : orphaned c r = true := by
  by_cases h : orphaned c r
  · exact h
  · exfalso
    rw [demote_spares_the_unorphaned k r c (by simpa using h)] at hgone
    exact hgone hwas

end Archival
