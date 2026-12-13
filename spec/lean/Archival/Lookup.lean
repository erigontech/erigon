/-
  Lookup: what an acquisition may conclude when the levels it can reach do not
  hold the coordinate it needs.

  Availability states what ONE level may answer about a coordinate it holds a
  listing for. This file states the complement, and the one the archive is for:
  a coordinate the local level does not hold is not thereby missing. It is
  somewhere, and getting it costs latency.

  The archive's defining property is that the whole canonical set is available
  from partial suppliers. Its correctness condition is coverage: the union of
  the offers a node can reach covers what the node needs. Two facts follow, and
  the code has been conflating them:

  * **What the catalogue names** is what exists. Only the catalogue can say a
    coordinate does not.
  * **What the reachable offers cover** is what is proximate. A need they miss
    is unreadable - a fetch not yet made, or a supplier not reached - and
    saying `absent` about it invents the fact that the data never existed.

  An acquisition that asks the suppliers it happens to reach and reports a gap
  has measured proximity and published it as existence. That is the same
  `unreadable`-into-`absent` conversion Availability forbids within a level,
  one level up.
-/
import Archival.Availability

namespace Archival

/-- The coordinates the canonical set names. This is what exists; nothing else
    is entitled to an opinion about that. -/
abbrev Catalogue := Listing

/-- What one supplier advertises: the coordinates it will serve. Reclamation's
    `Offer` is the same advertisement seen from the supplier's side, where
    honesty binds it to what that supplier holds. -/
abbrev Advertised := Listing

/-- The offers a node can consult now. A supplier that holds a coordinate but
    cannot be reached is simply not in here, which is the whole difficulty: the
    list records reachability, not existence. -/
abbrev Suppliers := List Advertised

/-- The union of the reachable offers - what MAPPING calls the coverage map,
    and what no single supplier has to equal. -/
def offered (ss : Suppliers) : Listing := ss.flatten

/-- Whether a listing covers a coordinate. -/
def holds (l : Listing) (c : Boundary) : Bool := l.any (fun s => covers s c)

/-- What an acquisition may conclude about a coordinate it needs. The order is
    the whole rule: reachable offers decide `value`, and only the catalogue
    decides `absent`. -/
def acquisition (cat : Catalogue) (ss : Suppliers) (c : Boundary) : Answer :=
  if holds (offered ss) c then Answer.value
  else if holds cat c then Answer.unreadable
  else Answer.absent

/-- **A coordinate the catalogue names and no reachable supplier offers is
    unreadable.** This is the rule a refusal breaks when it reports a gap
    because the registry it consulted has no entry and no peer advertised one.
    Neither is the catalogue, so neither is entitled to answer `absent`. -/
theorem a_coordinate_no_reachable_supplier_offers_is_unreadable
    (cat : Catalogue) (ss : Suppliers) (c : Boundary)
    (hcat : holds cat c = true) (hoff : holds (offered ss) c = false) :
    acquisition cat ss c = Answer.unreadable := by
  simp [acquisition, hcat, hoff]

/-- **Unreachability never answers `absent`.** However few suppliers a node can
    reach - none at all, in the worst case - a coordinate the catalogue names is
    never absent. The answer degrades to latency, never to a missing fact. -/
theorem unreachability_never_answers_absent
    (cat : Catalogue) (ss : Suppliers) (c : Boundary) (hcat : holds cat c = true) :
    acquisition cat ss c ≠ Answer.absent := by
  by_cases hoff : holds (offered ss) c = true <;> simp [acquisition, hcat, hoff]

/-- **`absent` means the catalogue does not name it.** The contrapositive of the
    rule above, and the only licence to report a coordinate missing. -/
theorem absent_means_the_catalogue_does_not_name_it
    (cat : Catalogue) (ss : Suppliers) (c : Boundary)
    (h : acquisition cat ss c = Answer.absent) :
    holds cat c = false := by
  by_cases hcat : holds cat c = true
  · exact absurd h (unreachability_never_answers_absent cat ss c hcat)
  · simpa using hcat

/-- **The union of the reachable offers covers what no single supplier does.**
    The archive's defining property: each supplier is partial, and the node
    still gets every coordinate it needs. A check that asks whether some ONE
    supplier covers the need is asking the wrong question. -/
theorem the_union_covers_what_no_single_supplier_does
    (cat : Catalogue) (s t : Span) (c d : Boundary)
    (hsc : covers s c = true) (hsd : covers s d = false)
    (htc : covers t c = false) (htd : covers t d = true) :
    acquisition cat [[s], [t]] c = Answer.value ∧
    acquisition cat [[s], [t]] d = Answer.value := by
  constructor <;> simp [acquisition, offered, holds, hsc, hsd, htc, htd]

/-- **Reaching one more supplier only ever improves the answer.** Promotion is
    how availability is cashed in, so the acquisition must be monotone in what
    it can reach: a supplier that offers the coordinate settles it, whatever the
    others say. -/
theorem reaching_a_supplier_that_offers_it_answers_value
    (cat : Catalogue) (ss : Suppliers) (o : Advertised) (c : Boundary)
    (ho : holds o c = true) :
    acquisition cat (o :: ss) c = Answer.value := by
  have : holds (offered (o :: ss)) c = true := by
    simp [offered, holds, List.flatten] at ho ⊢
    exact Or.inl ho
  simp [acquisition, this]

end Archival
