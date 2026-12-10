/-
  Reclamation: the node's own management of its disk, and what that leaves it
  able to advertise.

  The model had the archive's side of this — `Quorum.mayAdvertise` says a node
  may advertise only a set it holds whole and can serve — and nothing about the
  node ever *deciding* to give space back. So the advertisement looked like a
  property of the chain when it is a property of a disk, and the direction of
  the arrow was never stated.

  It runs one way. A node reclaims space for its own reasons, and what it can
  advertise follows. Today's erigon prune modes are one such policy; a node
  type that has never heard of them will still run out of disk, so the spec
  constrains the **effect** of reclaiming and says nothing about the choice.

  The policy is **node-local configuration**, not part of the archive manifest.
  The manifest describes what the population holds; what one node has decided
  to keep is its own business, and no peer reads it. It has an impact there all
  the same, because the node's offer is bounded by what it still holds.

  Reclaiming is not a protocol phase either: it **interleaves** with everything
  else the node does, and with itself. Nothing sequences it against a peer's
  read, which is the whole reason the ordering below is the safety argument — a
  window of dishonesty is not a theoretical one, it is a window a peer can land
  in.

  Three things follow.

  * **An advertisement follows the bytes, and never leads them.** Reduce the
    offer first, then delete. The other order leaves a window in which a peer
    is pointed at bytes that are gone, which is the publishing rule —
    a visible file is a verified file — read backwards.
  * **Reclaiming may not take what reading needs.** Read retention is the
    node's own floor. A policy free to cross it can starve the node of its own
    state, which no amount of population availability repairs.
  * **A node may always reclaim.** The archive's guarantee is a property of the
    population, maintained by leases that lapse on their own, so no node has to
    decide that another has failed before giving space back. A model that made
    reclaiming conditional on what peers still hold would put the failure
    decision inside the node, which `Residency` exists to avoid. That is why
    soundness below mentions only the node's own retention.
-/
import Archival.Retention

namespace Archival

/-- What the node says it has, and what it has. Two functions, because the
    whole question here is whether they agree. -/
structure Offer where
  advertised : Span → Bool
  held : Span → Bool

/-- An offer is honest when it advertises nothing it does not hold. The archive
    tolerates a node holding what it does not advertise; the reverse points a
    peer at nothing. -/
def honest (o : Offer) : Prop := ∀ s, o.advertised s = true → o.held s = true

/-- Drop a span from the advertisement, keeping the bytes. -/
def withdraw (o : Offer) (s : Span) : Offer :=
  { o with advertised := fun t => if t = s then false else o.advertised t }

/-- Delete the bytes, leaving the advertisement alone. -/
def release (o : Offer) (s : Span) : Offer :=
  { o with held := fun t => if t = s then false else o.held t }

/-- **Withdraw, then release, and the offer stays honest.** -/
theorem withdraw_then_release_stays_honest (o : Offer) (s : Span) (h : honest o) :
    honest (release (withdraw o s) s) := by
  intro t ht
  by_cases heq : t = s
  · simp [release, withdraw, heq] at ht
  · simp [release, withdraw, heq] at ht ⊢
    exact h t ht

/-- **Release before withdraw and the offer is dishonest.** The span is gone
    and still advertised, so a peer asking for it is told it is there. The
    window is as long as the gap between the two steps. -/
theorem release_before_withdraw_breaks_honesty :
    ∃ (o : Offer) (s : Span), honest o ∧ ¬ honest (release o s) := by
  refine ⟨{ advertised := fun _ => true, held := fun _ => true }, ⟨0, 1⟩, ?_, ?_⟩
  · intro _ _; rfl
  · intro h
    have hheld := h ⟨0, 1⟩ rfl
    simp [release] at hheld

/-- **Reclaiming one span does not disturb another.** The steps interleave with
    each other and with everything else the node does, so each pair has to be
    safe on its own rather than inside a quiet period. -/
theorem reclaiming_one_span_leaves_another_alone (o : Offer) (a b : Span) (hne : a ≠ b) :
    (release (withdraw o a) a).advertised b = o.advertised b
      ∧ (release (withdraw o a) a).held b = o.held b := by
  refine ⟨?_, ?_⟩ <;> simp [withdraw, release, Ne.symm hne]

/-- A node's reclamation configuration: which spans it is willing to give back.
    Opaque on purpose — it is the node's own decision, it lives in the node's
    config rather than in any manifest, and node types will differ. -/
structure Reclaim where
  gives : Span → Bool

/-- A configuration is sound for a retention when it never offers to give back
    what the node must still read from — entirely below the read frontier, the
    same line retirement and admission draw. It mentions the node's own
    retention and nothing else: reclaiming is never conditional on what peers
    hold. -/
def soundFor (q : Reclaim) (r : Retention) : Prop :=
  ∀ s, q.gives s = true → s.stop ≤ r.readFrom

/-- **A sound policy never takes what reading needs.** Whatever it gives back
    sits below the read frontier, so the read listing would have refused it
    anyway and reclaiming cannot change what the node can read. -/
theorem a_sound_policy_leaves_the_read_listing_alone
    (q : Reclaim) (r : Retention) (l : Listing) (s : Span)
    (hsound : soundFor q r) (hgives : q.gives s = true) :
    admit r.readFrom l s = l :=
  a_member_below_the_frontier_is_refused r.readFrom l s (hsound s hgives)


end Archival
