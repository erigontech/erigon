/-
  Residency: who actually holds the bytes, and until when.

  The quorum model answers what a population *believes* — a binding is
  canonical or it is not, counted per file, one vote per issuer. This file
  answers a different question about the same bytes: whether anyone still has
  them. The two are independent, and conflating them is what the model did
  before this file existed.

  Three differences from belief, and each is why this cannot be a reading of
  the ledger:

  * **Granularity.** Belief is per file. Residency is per **piece**: a node may
    hold part of a packaging and still contribute.
  * **Who the subject is.** `mayAdvertise` is a property of one node's disk,
    and it demands a *whole* set. Availability is a property of the
    **population**: the archive can be whole when no single node is.
  * **How it ends.** A binding leaves canonical only by re-earning quorum
    elsewhere. A holding lapses on its own, because it is a **lease** — the
    holder stops renewing and stops counting, and nobody has to judge it.
    That is deliberate: a mechanism that needed a node to decide another node
    had failed would put the failure decision inside the node.

  What is deliberately not here: sampling, challenge and repair (the prose
  spec's §13 onward). This states what residency *is* and what it does not
  imply, which is the part the quorum theorems were silently assuming.
-/
import Archival.Quorum

namespace Archival

/-- An index into a packaging's pieces. Pieces, not byte ranges: the piece is
    the smallest unit a packaging lets anyone verify. -/
abbrev Piece := Nat

/-- Time as the lease needs it, and no more: something to compare. -/
abbrev Instant := Nat

/-- How many pieces a packaging has. A property of the packaging, so it is
    indexed by the binding rather than by the coordinate. -/
abbrev Width := Binding → Piece

/-- An operator identity. The same identity that votes: residency claimed by a
    keypair nobody vouches for is as sybil-cheap here as a vote would be. -/
abbrev Issuer := Nat

/-- One issuer's claim on one binding: which pieces, and until when. -/
structure Holding where
  holds   : Piece → Bool
  expires : Instant

/-- A claim counts only while its lease stands. -/
def live (h : Holding) (now : Instant) : Prop := now ≤ h.expires

/-- Who claims what. `none` is the absence of a claim, which is distinct from a
    claim that has lapsed: the second one was made and can be renewed. -/
structure Swarm where
  claim : Issuer → Binding → Option Holding

/-- A piece is resident when some issuer holds it under a standing lease. -/
def pieceResident (s : Swarm) (b : Binding) (p : Piece) (now : Instant) : Prop :=
  ∃ i h, s.claim i b = some h ∧ live h now ∧ h.holds p = true

/-- A binding is available when every piece of it is resident somewhere. This
    is the property a consumer needs and the one no single node reports. -/
def available (s : Swarm) (w : Width) (b : Binding) (now : Instant) : Prop :=
  ∀ p, p < w b → pieceResident s b p now

/-- One issuer holds the whole packaging. The node-local notion, kept only to
    state what availability does *not* require. -/
def holdsEverything (s : Swarm) (w : Width) (b : Binding) (i : Issuer)
    (now : Instant) : Prop :=
  ∃ h, s.claim i b = some h ∧ live h now ∧ ∀ p, p < w b → h.holds p = true

/-! ## 1. The axis the quorum model does not have

  `setComplete` and `mayAdvertise` can only say that some one node has
  everything. Availability is weaker than that and still sufficient, which is
  the whole reason residency is counted per piece. -/

/-- **An archive can be available with no complete holder.**

    Two issuers, one piece each, and the binding is whole. Stated as an
    existence because it is a possibility claim: the point is that nothing in
    the model forces a complete holder to exist, so a rule that demanded one
    would be stricter than availability requires. -/
theorem availability_needs_no_complete_holder :
    ∃ (s : Swarm) (w : Width) (b : Binding) (now : Instant),
      available s w b now ∧ ∀ i, ¬ holdsEverything s w b i now := by
  let b : Binding := { coord := { kind := "headers", lo := 0, hi := 1 }, hash := "h" }
  let first : Holding := { holds := fun p => p == 0, expires := 10 }
  let second : Holding := { holds := fun p => p == 1, expires := 10 }
  refine ⟨{ claim := fun i _ => if i = 0 then some first else some second },
          fun _ => 2, b, 0, ?_, ?_⟩
  · intro p hp
    have hp2 : p < 2 := hp
    match p, hp2 with
    | 0, _ => exact ⟨0, first, by simp, by simp [live], by simp [first]⟩
    | 1, _ => exact ⟨1, second, by simp, by simp [live], by simp [second]⟩
  · intro i hi
    obtain ⟨h, hclaim, _, hall⟩ := hi
    by_cases h0 : i = 0
    · subst h0
      have hone := hall 1 (show (1 : Nat) < 2 by omega)
      simp at hclaim
      subst hclaim
      simp [first] at hone
    · have hzero := hall 0 (show (0 : Nat) < 2 by omega)
      simp [h0] at hclaim
      subst hclaim
      simp [second] at hzero

/-! ## 2. The lease ends on its own

  No node judges another. -/

/-- **A lapsed lease stops counting, with nothing else happening.** When the
    only issuer claiming a piece has let its lease run out, the piece is not
    resident — no revocation, no ban, no quorum on whether the holder failed. -/
theorem a_lapsed_lease_stops_counting
    (s : Swarm) (b : Binding) (p : Piece) (now : Instant)
    (sole : Issuer)
    (honly : ∀ i h, s.claim i b = some h → i = sole)
    (hsole : ∀ h, s.claim sole b = some h → h.expires < now) :
    ¬ pieceResident s b p now := by
  intro ⟨i, h, hclaim, hlive, _⟩
  have : i = sole := honly i h hclaim
  subst this
  have := hsole h hclaim
  exact absurd hlive (by simp [live]; omega)

/-- The lease a holder takes at an instant: quantised to the period, then two
    periods long. Quantised deliberately — see below. -/
def leaseEnd (period now : Instant) : Instant :=
  now / period * period + 2 * period

/-- **Two renewals in one period produce the same lease.**

    So an unchanged holding serialises to identical bytes, keeps its name and
    its info-hash, and a renewal costs the swarm nothing. Without the
    quantisation every renewal would mint a new document and every holder would
    churn once a period, which is a cost paid by everyone to express that
    nothing happened. -/
theorem same_period_same_lease (period a b : Instant)
    (hsame : a / period = b / period) :
    leaseEnd period a = leaseEnd period b := by
  simp [leaseEnd, hsame]

/-- **A lease outlives the period it was taken in.** Two periods long against a
    boundary at most one period away, so a holder renewing once per period is
    never briefly lapsed — the renewal window overlaps the standing lease
    rather than abutting it. -/
theorem a_lease_outlasts_its_period (period now : Instant) (hp : 0 < period) :
    now < leaseEnd period now := by
  have hmod : now % period < period := Nat.mod_lt _ hp
  have hdiv : period * (now / period) + now % period = now := Nat.div_add_mod now period
  have key : now < now / period * period + period := by
    calc now = period * (now / period) + now % period := hdiv.symm
      _ < period * (now / period) + period := Nat.add_lt_add_left hmod _
      _ = now / period * period + period := by rw [Nat.mul_comm]
  exact Nat.lt_of_lt_of_le key (Nat.add_le_add_left (by omega) _)

/-! ## 3. The two axes do not decide each other

  The mirror of `offer_does_not_confer_quorum`, and the direction that one did
  not cover. -/

/-- **Holding the bytes confers no belief.** An issuer that holds every piece of
    a binding, under a standing lease, has still not made it canonical. This is
    the same separation as the offer's, which matters because residency is the
    more tempting of the two to read as authority: it is a fact about bytes
    rather than a self-assertion. -/
theorem residency_does_not_confer_quorum
    (l : Ledger) (s : Swarm) (w : Width) (b : Binding) (now : Instant)
    (_hres : available s w b now) (hshort : l.tally b < l.floor) :
    ¬ hasQuorum l b :=
  split_vote_promotes_nothing l b hshort

/-- **Belief implies nothing about residency.** A binding can hold quorum while
    not one piece of it is held: the population agreed what the bytes are, and
    then everybody dropped them. The model must be able to state this, because
    it is the failure the prose spec defers rather than one it rules out. -/
theorem quorum_does_not_imply_availability :
    ∃ (l : Ledger) (s : Swarm) (w : Width) (b : Binding) (now : Instant),
      hasQuorum l b ∧ ¬ available s w b now := by
  let b : Binding := { coord := { kind := "headers", lo := 0, hi := 1 }, hash := "h" }
  refine ⟨{ population := 1, floor := 0, tally := fun _ => 0,
            tally_le := by intro _; omega,
            disjoint_at_coord := by intro _ _ _ _; omega },
          { claim := fun _ _ => none }, fun _ => 1, b, 0, ?_, ?_⟩
  · simp [hasQuorum]
  · intro hall
    obtain ⟨_, _, hclaim, _, _⟩ := hall 0 (show (0 : Nat) < 1 by omega)
    simp at hclaim

end Archival
