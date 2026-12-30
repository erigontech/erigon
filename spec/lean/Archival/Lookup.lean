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

/-! ### Obtainability is the acquisition's answer, not the resolver's constant

    A resolver satisfying a read asks two questions in order: do I hold this,
    and may I fetch it. The second is `acquisition`, answered by the catalogue
    and the reachable offers. A resolver that answers it from anything else - a
    constant, a retention window, a local policy - has put its own opinion where
    the only informed answer belongs, and sends a read the network would have
    served to local production instead.
-/

/-- A resolver's answer to "may I fetch this coordinate?". -/
abbrev Obtainable := Boundary → Bool

/-- Read off the reachable offers, which is where the answer lives. -/
def obtainableFromOffer (ss : Suppliers) : Obtainable :=
  fun c => holds (offered ss) c

/-- A resolver that never fetches, whatever is offered. -/
def obtainableNever : Obtainable := fun _ => false

/-- **Obtainability is what the acquisition answers.** Asking whether a fetch
    would supply a coordinate is asking whether acquisition answers `value`, so
    a resolver has no second source for it. -/
theorem obtainability_is_what_acquisition_answers (cat : Catalogue) (ss : Suppliers)
    (c : Boundary) :
    obtainableFromOffer ss c = true ↔ acquisition cat ss c = Answer.value := by
  unfold obtainableFromOffer acquisition
  cases holds (offered ss) c
  · cases holds cat c <;> simp
  · simp

/-- **A constant refusal denies a coordinate the suppliers offer.** The
    resolver and the offer disagree, and the offer is the one that knows. -/
theorem a_constant_refusal_denies_an_offered_coordinate :
    ∃ (ss : Suppliers) (c : Boundary),
      obtainableFromOffer ss c = true ∧ obtainableNever c = false :=
  ⟨[[{ start := 0, stop := 1 }]], 0, by decide, by decide⟩

/-- **Only an empty offer makes refusing everything right.** A resolver may
    answer no to every coordinate exactly when no reachable supplier offers
    any, which is a measurement and not a default. -/
theorem refusing_everything_requires_an_empty_offer (ss : Suppliers)
    (hempty : offered ss = []) (c : Boundary) :
    obtainableFromOffer ss c = obtainableNever c := by
  simp [obtainableFromOffer, obtainableNever, holds, hempty]

/-- The nearest level as a descent sees it: the span it answers for, and the
    lowest coordinate it happens to hold a record at. A level written sparsely
    records nothing at the opening of its own span, so the two differ. -/
structure Near where
  span        : Span
  firstRecord : Boundary

/-- Coverage read off the span the level answers for. -/
def nearCovers (n : Near) (c : Boundary) : Bool := covers n.span c

/-- Coverage read off the first record instead. The first record is an upper
    bound on the start of the span, never the start itself, so this is the
    narrower of the two. -/
def nearCoversByRecord (n : Near) (c : Boundary) : Bool :=
  decide (n.firstRecord ≤ c) && decide (c < n.span.stop)

/-- A descent: the nearest level, then the archive for what it does not cover.
    `coversNear` is the question the descent asks the nearest level, which is
    where this goes wrong. -/
def descend (coversNear : Near → Boundary → Bool) (n : Near)
    (cat : Catalogue) (ss : Suppliers) (c : Boundary) : Answer :=
  if coversNear n c then Answer.value else acquisition cat ss c

/-- **A level covers a span, not its first record.** Asking what the level
    holds a record at reports a coordinate inside its span as outside. -/
theorem the_first_record_is_not_the_coverage_start :
    ∃ (n : Near) (c : Boundary),
      nearCovers n c = true ∧ nearCoversByRecord n c = false := by
  exact ⟨{ span := ⟨4, 8⟩, firstRecord := 5 }, 4, by decide, by decide⟩

/-- **Descending past a level that covers the coordinate loses its answer.**
    The nearest level holds the value; measured by its first record it looks
    not to, and the descent asks suppliers for a coordinate they have no reason
    to offer. Whatever they answer, it is not the value that was already in
    hand - and where the coordinate is one no supplier can ever have, the
    descent refuses a read the node could serve. -/
theorem descending_past_a_covering_level_loses_its_answer
    (n : Near) (cat : Catalogue) (ss : Suppliers) (c : Boundary)
    (hcov : nearCovers n c = true)
    (hrec : nearCoversByRecord n c = false)
    (hmiss : holds (offered ss) c = false) :
    descend nearCovers n cat ss c = Answer.value ∧
    descend nearCoversByRecord n cat ss c ≠ Answer.value := by
  refine ⟨by simp [descend, hcov], ?_⟩
  simp only [descend, hrec, ite_false, acquisition, hmiss, Bool.false_eq_true, ite_false]
  split <;> simp

/-- **A record at the start of the span makes the two agree.** The converse, so
    the rule cannot be met by narrowing the span to the record: it is the
    coordinates between the two that the descent loses, and there are none
    when a level records a change at its own opening. -/
theorem a_record_at_the_start_makes_the_checks_agree (n : Near) (c : Boundary)
    (hstart : n.firstRecord = n.span.start) :
    nearCoversByRecord n c = nearCovers n c := by
  simp [nearCoversByRecord, nearCovers, covers, hstart]

/-- Coverage of a whole range, read off the span the level answers for. -/
def nearCoversRange (n : Near) (s : Span) : Bool :=
  decide (n.span.start ≤ s.start) && decide (s.stop ≤ n.span.stop)

/-- Whether a level holds a record anywhere in a range, which is what a read of
    a range falls back on where the span itself is not consulted. -/
def recordedIn (records : List Boundary) (s : Span) : Bool :=
  records.any (fun r => covers s r)

/-- **A range a level covers need hold no record.** A level records where
    something changed, so a range it covers throughout can hold no record at
    all, and a presence test over that range reports it as outside the span.
    The companion of `the_first_record_is_not_the_coverage_start` at the other
    end: narrowing by records loses coordinates wherever the level is sparse,
    not only at its opening. -/
theorem a_covered_range_may_hold_no_record :
    ∃ (n : Near) (records : List Boundary) (s : Span),
      nearCoversRange n s = true ∧ recordedIn records s = false :=
  ⟨{ span := ⟨4, 8⟩, firstRecord := 4 }, [4, 7], ⟨5, 6⟩, by decide, by decide⟩

/-- A supplier's advertisement as it arrives. Both halves name the same span:
    a catalogue that doubles as the consumer's own index spells it in that
    consumer's layout, a peer has no layout to spell and offers it bare. -/
structure Entry where
  span     : Span
  inLayout : Bool

/-- The offer an entry carries, whatever its spelling. -/
def offerOf (e : Entry) : Span := e.span

/-- Coverage decided on the spelling: only entries already in the consumer's
    own layout count. -/
def coveredBySpelling (es : List Entry) (c : Boundary) : Bool :=
  es.any (fun e => e.inLayout && covers e.span c)

/-- Coverage decided on the offer. -/
def coveredByOffer (es : List Entry) (c : Boundary) : Bool :=
  es.any (fun e => covers e.span c)

/-- Where the consumer keeps an entry it acquires. Idempotent, because the two
    spellings mix in one stream and a doubled layout names nothing. -/
def placed (e : Entry) : Entry := { e with inLayout := true }

/-- **Deciding coverage on the spelling can miss an offer.** A supplier that
    does not share the consumer's layout is dropped before its offer is read,
    so the coverage map is short by everything that supplier holds - and the
    acquisition reports a gap no supplier could have filled. -/
theorem deciding_coverage_on_the_spelling_can_miss_an_offer :
    ∃ (es : List Entry) (c : Boundary),
      coveredByOffer es c = true ∧ coveredBySpelling es c = false := by
  refine ⟨[⟨⟨0, 2⟩, false⟩], 1, ?_, ?_⟩ <;> simp [coveredByOffer, coveredBySpelling, covers]

/-- **The offer does not depend on the spelling.** Reading the span out of the
    entry admits both forms, which is what makes the coverage map the union of
    what the node can reach rather than of what it already spells. -/
theorem the_offer_does_not_depend_on_the_spelling (s : Span) (c : Boundary) :
    coveredByOffer [⟨s, true⟩] c = coveredByOffer [⟨s, false⟩] c := rfl

/-- **Placing an entry does not change which coordinate it is.** The layout is
    the consumer's own: it decides where the bytes go and never what they are,
    so an acquisition may rewrite the spelling and must not rewrite the offer. -/
theorem placing_preserves_the_offer (e : Entry) : offerOf (placed e) = offerOf e := rfl

/-- **Place at the boundary and the cheap check is the right one.** A node that
    places every entry as it admits it has one spelling from then on, so
    deciding on the spelling and deciding on the offer agree and no consumer
    downstream has to know there was ever another. A node that places at each
    use instead owes every consumer the same conversion, and the one that
    forgets reads a coordinate it holds as one nobody offers. -/
theorem placing_at_the_boundary_makes_the_checks_agree (es : List Entry) (c : Boundary) :
    coveredBySpelling (es.map placed) c = coveredByOffer es c := by
  simp [coveredBySpelling, coveredByOffer, placed, List.any_map, Function.comp_def]

/-- **Placing is idempotent.** An entry already spelled in the layout is left
    alone, so a stream mixing both forms converges instead of doubling. -/
theorem placing_is_idempotent (e : Entry) : placed (placed e) = placed e := rfl

/-- A file's two names: the identity its key is taken from, and the tree its
    bytes are kept in. -/
structure Placement where
  ident : Nat
  tree  : Nat

/-- A layout: where a name's bytes go, decided by the name alone. `none` marks
    the exception - a name the layout cannot place, whose tree then has to come
    from the directory the file was found in. -/
abbrev Layout := Nat → Option Nat

/-- A layout accounts for a file when it places that name in that tree. -/
def accounts (L : Layout) (p : Placement) : Prop := L p.ident = some p.tree

/-- **A total layout makes the identity determine the location.** With every
    name placed by the name alone, two files that share an identity are the
    same file, so a key on the identity is a key on the bytes. -/
theorem a_total_layout_makes_the_identity_determine_the_location
    (L : Layout) (p q : Placement)
    (hp : accounts L p) (hq : accounts L q) (h : p.ident = q.ident) :
    p.tree = q.tree := by
  have h1 : L q.ident = some p.tree := by rw [← h]; exact hp
  have h2 : some p.tree = some q.tree := by rw [← h1]; exact hq
  exact Option.some.inj h2

/-- **A name the layout cannot place does not determine its location.** The
    exception, stated: the tree comes from elsewhere, so one identity stands for
    two different files and the key on it is not a key on the bytes. -/
theorem an_unplaced_name_does_not_determine_its_location :
    ∃ (L : Layout) (p q : Placement),
      L p.ident = none ∧ p.ident = q.ident ∧ p.tree ≠ q.tree :=
  ⟨fun _ => none, ⟨0, 0⟩, ⟨0, 1⟩, rfl, rfl, by decide⟩

/-- A feature of a name a layout might be built from. -/
abbrev Feature := Nat → Nat

/-- **A feature both trees share cannot decide between them.** Reading the
    location off the extension is this case: files in different trees agree on
    it, so no layout built from it alone places both. Making the layout total
    needs a feature that differs across the trees, and the type token is one. -/
theorem a_shared_feature_cannot_decide_the_tree
    (F : Feature) (L : Layout) (p q : Placement)
    (hF : F p.ident = F q.ident) (hne : p.tree ≠ q.tree)
    (hbuilt : ∀ n m, F n = F m → L n = L m)
    (hp : accounts L p) (hq : accounts L q) : False := by
  have hsame : L p.ident = L q.ident := hbuilt _ _ hF
  have h2 : some p.tree = some q.tree := by rw [← hp, hsame]; exact hq
  exact hne (Option.some.inj h2)

/-- What a need names besides a coordinate: the dimension it is a need of. An
    acquisition that wants one listing per domain has one need per domain. -/
abbrev Dimension := Nat

/-- A two-stage acquisition: a fill closes the dimensions `fills` ranges over,
    then a gate checks every dimension in `demands`. `held` is what the node
    already has. -/
def gatePasses (demands : List Dimension) (fills held : Dimension → Bool) : Bool :=
  demands.all (fun d => held d || fills d)

/-- **A gate wider than its fill refuses on what it alone names.** The fill
    raises a hole only on the dimensions it ranges over, so a dimension only the
    gate names is met by what the node already holds and by nothing else. The
    refusal is then unconditional in the suppliers: however many are reached and
    whatever they offer, the answer does not change - which is the `unreadable`
    into `absent` conversion again, reached by disagreeing with oneself rather
    than by asking too few peers. -/
theorem a_gate_wider_than_its_fill_refuses_what_it_alone_names
    (demands : List Dimension) (fills held : Dimension → Bool) (d : Dimension)
    (hd : d ∈ demands) (hfills : fills d = false) (hheld : held d = false) :
    gatePasses demands fills held = false := by
  rw [Bool.eq_false_iff, ne_eq, gatePasses, List.all_eq_true]
  intro hall
  exact absurd (hall d hd) (by simp [hheld, hfills])

/-- **One set lets the fill satisfy the gate.** The converse, so the rule cannot
    be met by demanding nothing: where the fill ranges over exactly what the
    gate demands, every hole the gate would refuse on is one the fill closes. -/
theorem one_set_lets_the_fill_satisfy_the_gate
    (demands : List Dimension) (held : Dimension → Bool) :
    gatePasses demands (fun d => demands.contains d) held = true := by
  rw [gatePasses, List.all_eq_true]
  intro x hx
  simp
  exact Or.inr hx

/-- An axis reading is layout-derived when names the layout places alike are
    read alike. -/
def derivedFromLayout (L : Layout) (A : Nat → Option Nat) : Prop :=
  ∀ n m, L n = L m → A n = A m

/-- **The layout is its own axis.** Reading how to interpret a name's numbers
    off the same table that places the name makes the reading one per tree by
    construction, with no second table to drift from the first. -/
theorem the_layout_is_its_own_axis (L : Layout) : derivedFromLayout L L :=
  fun _ _ h => h

/-- **An axis read off the registry splits one tree.** A registry of the types
    this build names is coarser than the layout: files the layout puts in one
    tree disagree on it, because a type another build produces is placed and
    unnamed at once. An axis taken from it therefore reads two names in one tree
    two ways, and the unnamed one acquires the other tree's coordinate. -/
theorem an_axis_read_off_the_registry_splits_one_tree :
    ∃ (L : Layout) (R A : Nat → Nat),
      L 0 = L 1 ∧ R 0 ≠ R 1 ∧ (∀ a b, R a = R b → A a = A b) ∧ A 0 ≠ A 1 :=
  ⟨fun _ => some 0, id, id, rfl, by decide, fun _ _ h => h, by decide⟩

/-- What the node holds, by name. -/
abbrev Held := Nat → Bool

/-- What re-acquisition is owed: a name is covered when it is held at the
    generation the swarm serves. -/
def coveredNow (held stale : Held) (n : Nat) : Bool := held n && !stale n

/-- **A stale holding does not cover itself.** Judging a holding to be at the
    wrong generation and then counting it as coverage answers "we have this" for
    the one file that judgement says we do not, so the re-acquisition it was
    meant to order never happens. -/
theorem a_stale_holding_does_not_cover_itself
    (held stale : Held) (n : Nat) (hs : stale n = true) :
    coveredNow held stale n = false := by
  simp [coveredNow, hs]

/-- **A settled holding still covers.** The converse, so the rule cannot be met
    by re-acquiring everything: only the generation judgement withdraws
    coverage, and absent one the holding stands. -/
theorem a_settled_holding_still_covers
    (held stale : Held) (n : Nat) (hh : held n = true) (hs : stale n = false) :
    coveredNow held stale n = true := by
  simp [coveredNow, hh, hs]

/-- Whether a node holds a type's files. A node's configuration decides this
    one, and it differs between two nodes reading the same tree. -/
abbrev Residency := Nat → Bool

/-- How a build decides whether it names a type. The residency is a parameter
    so that a naming which consults it can be told from one which does not. -/
abbrev Naming := Residency → Nat → Bool

/-- A naming answers a question about the type, not about this node. -/
def independentOfResidency (N : Naming) : Prop := ∀ r s n, N r n = N s n

/-- **A naming read off the name ignores residency.** Deciding what a type is
    called from the name alone answers the same way on every node, so two nodes
    reading one tree agree about what is in it however much of it either
    holds. -/
theorem a_naming_read_off_the_name_ignores_residency (f : Nat → Bool) :
    independentOfResidency (fun _ n => f n) := fun _ _ _ => rfl

/-- **A naming taken from residency unnames an optional type.** A type whose
    files a node may be configured not to archive is then unnamed on exactly
    the nodes that omit it. Since an unnamed type is refused rather than
    skipped, the refusal falls on the configuration the optionality exists to
    permit. -/
theorem naming_from_residency_unnames_an_absent_type :
    ∃ N : Naming, ¬ independentOfResidency N := by
  refine ⟨fun r n => r n, ?_⟩
  intro h
  have := h (fun _ => false) (fun _ => true) 0
  simp at this

/-! ## Extension disposition

    What a node decides about one type, per node. Four independent questions
    that one boolean has been answering at once. -/

/-- A node's disposition toward one type. -/
structure Disposition where
  /-- Build the files during execution. -/
  produce : Bool
  /-- Keep the files, whether produced here or fetched. -/
  hold : Bool
  /-- Offer them to peers. -/
  advertise : Bool
  deriving DecidableEq

/-- Granted authority to offer a type, from the capability path. -/
abbrev Granted := Bool

/-- **Advertising is a claim about holding.** A node that offers what it does
    not hold has signed a statement no read can satisfy, so the offer must
    follow the holding rather than the wish. -/
def advertiseImpliesHold (d : Disposition) : Prop :=
  d.advertise = true -> d.hold = true

/-- **Producing is holding, until retention says otherwise.** A node that built
    a file has it; releasing it later is retention's decision and not this
    one. -/
def produceImpliesHold (d : Disposition) : Prop :=
  d.produce = true -> d.hold = true

/-- **An offer needs the grant.** Authority to advertise a type comes from the
    capability path, so a node may hold a type it is not entitled to offer. -/
def advertiseNeedsGrant (g : Granted) (d : Disposition) : Prop :=
  d.advertise = true -> g = true

/-- A disposition a node may hold. -/
def wellFormed (g : Granted) (d : Disposition) : Prop :=
  advertiseImpliesHold d /\ produceImpliesHold d /\ advertiseNeedsGrant g d

/-- **Holding does not require producing.** The fetched case: a node holds and
    serves a type it never built, which is what carries an extension whose
    contents it cannot interpret. -/
theorem holding_need_not_produce :
    wellFormed true { produce := false, hold := true, advertise := true } := by
  refine ⟨?_, ?_, ?_⟩ <;> intro _ <;> rfl

/-- **Producing does not require advertising.** A node may build a type for its
    own use and offer nothing, which is the ungranted and the private case
    alike. -/
theorem producing_need_not_advertise :
    wellFormed false { produce := true, hold := true, advertise := false } := by
  refine ⟨?_, ?_, ?_⟩ <;> intro h <;> first | rfl | exact absurd h (by simp)

/-- **One boolean cannot carry three answers.** A single flag standing for all
    three collapses the cases above into each other: read as `produce` it
    denies the fetched holding, and read as `advertise` it denies the private
    one. -/
theorem no_single_flag_decides_a_disposition :
    ∃ d e : Disposition, d.hold = e.hold /\ d.produce ≠ e.produce := by
  refine ⟨{ produce := false, hold := true, advertise := true },
          { produce := true, hold := true, advertise := false }, rfl, by simp⟩

/-- **A type not held answers `unreadable`.** The disposition decides what a
    read of an unheld type may say: never that the value is absent, because
    this node's configuration is not evidence about the chain. -/
def readAnswer (d : Disposition) : Answer :=
  if d.hold then Answer.value else Answer.unreadable

/-- **A disposition never answers `absent`.** Whatever a node decides about a
    type, its own decision cannot establish that a coordinate holds no
    value. -/
theorem a_disposition_never_answers_absent (d : Disposition) :
    readAnswer d ≠ Answer.absent := by
  unfold readAnswer
  cases d.hold <;> simp

/-! ### Horizons

    `hold` and `advertise` are not one window. A node may keep depth for its own
    processing and offer only a recent part of it. -/

/-- How far back each decision reaches, as a depth from the tip. -/
structure Windows where
  /-- Kept for this node's own reads. -/
  hold : Nat
  /-- Offered to peers. -/
  advertise : Nat
  /-- Built here, rather than fetched. An initializer reaches deep and a tip
      maintainer reaches barely at all, so this is a window like the others. -/
  produce : Nat

/-- A coordinate at depth `d` is inside a window of depth `w`. A window of `w`
    covers the `w` coordinates nearest the tip, so `0` covers none of them -
    the encoding that lets a horizon of zero mean "offer nothing" rather than
    "offer the tip". -/
def within (w d : Nat) : Bool := d < w

/-- **The offer sits inside the holding.** The boolean constraint read as
    depths: an advertised window reaching past the held one promises
    coordinates no read of this node can answer. -/
def advertiseWithinHold (w : Windows) : Prop := w.advertise <= w.hold

/-- **What you build, you hold.** Producing a depth and not keeping it would
    discard the work before anything could read or fetch it; releasing it later
    is retention's decision and not this one. -/
def produceWithinHold (w : Windows) : Prop := w.produce <= w.hold

/-- **Holding more than you offer is the point.** Depth kept for local
    processing need not be depth promised to peers, so the two windows differ
    on a node that is behaving correctly rather than only on a broken one. -/
theorem a_node_may_hold_past_what_it_offers :
    ∃ w : Windows, advertiseWithinHold w ∧ w.advertise < w.hold :=
  ⟨{ hold := 2, advertise := 1, produce := 0 }, Nat.le_of_lt (by decide), by decide⟩

/-- **One window is the degenerate case.** Deriving the offer from the holding
    is a legal disposition, so code that cannot tell them apart is not wrong
    about any coordinate - it is only unable to express the case above. -/
theorem one_window_is_a_legal_disposition (n : Nat) :
    advertiseWithinHold { hold := n, advertise := n, produce := n } := Nat.le_refl n

/-- **An offer past the holding cannot be met.** There is then a depth this
    node advertises and does not hold, which by the disposition rule reads
    `unreadable` - an offer whose own issuer cannot satisfy it. -/
theorem an_offer_past_the_holding_has_an_unsatisfiable_depth (w : Windows)
    (h : w.hold < w.advertise) :
    ∃ d, within w.advertise d = true ∧ within w.hold d = false := by
  refine ⟨w.hold, ?_, ?_⟩
  · simpa [within] using h
  · simp [within]

/-- **A private holding is an advertise horizon of zero.** Keeping a type for
    this node's own reads while offering none of it needs no state of its own:
    it is the least value the offer window can take, and it is within any
    holding. -/
theorem a_private_holding_is_an_advertise_horizon_of_zero (h : Nat) :
    advertiseWithinHold { hold := h, advertise := 0, produce := 0 } ∧
    ∀ d, within 0 d = false := by
  refine ⟨Nat.zero_le h, ?_⟩
  intro d
  simp [within]

/-- **Private still reads here.** A holding offered to nobody is still a
    holding, so the read answer is unchanged by the offer window - which is
    what distinguishes `advertise := 0` from not holding the type at all. -/
theorem a_private_holding_still_reads :
    readAnswer { produce := true, hold := true, advertise := false } =
      Answer.value := rfl

/-- **Producing and offering are unrelated.** Neither window bounds the other:
    a node may offer depth it fetched rather than built, which is the carrier,
    and build depth it offers to nobody, which is the private initializer. -/
theorem produce_and_advertise_do_not_bound_each_other :
    (∃ w : Windows, advertiseWithinHold w ∧ produceWithinHold w ∧ w.produce < w.advertise) ∧
    (∃ w : Windows, advertiseWithinHold w ∧ produceWithinHold w ∧ w.advertise < w.produce) := by
  constructor
  · exact ⟨{ hold := 2, advertise := 2, produce := 0 }, Nat.le_refl 2, Nat.zero_le 2, by decide⟩
  · exact ⟨{ hold := 2, advertise := 0, produce := 2 }, Nat.zero_le 2, Nat.le_refl 2, by decide⟩

/-! ### Progress is about a type, not a file

    A per-file state says where one file is in its import. How far a type has
    got toward its horizon is a different question, and the file states cannot
    answer it. -/

/-- How far a type has got toward the depth asked of it. -/
inductive Progress where
  /-- Nothing is wanted of this type. -/
  | idle
  /-- Wanted, and the depth is still being filled. -/
  | backfilling
  /-- Filled to the depth asked. -/
  | caughtUp
  /-- Filled as far as any supplier offers, which is short of the depth asked. -/
  | boundedBy (d : Nat)
  deriving DecidableEq

/-- What a count of held files can see. -/
def rollup : Progress -> Nat
  | .idle => 0
  | .backfilling => 0
  | .caughtUp => 1
  | .boundedBy _ => 1

/-- **A count of files cannot tell idle from backfilling.** Both hold nothing,
    so a consumer asking whether a type is usable yet gets the same answer from
    a type nobody wants and a type whose fill has not delivered a file - which
    is why progress has to be recorded for the type rather than derived from
    its files. -/
theorem a_file_count_cannot_tell_idle_from_backfilling :
    rollup Progress.idle = rollup Progress.backfilling ∧
    Progress.idle ≠ Progress.backfilling := ⟨rfl, by decide⟩

/-- **`boundedBy` is not `caughtUp`.** A type filled as far as anyone offers has
    stopped making progress without having reached the depth asked, so a
    consumer that cannot tell the two apart waits forever for a depth no
    supplier holds. -/
theorem bounded_is_not_caught_up (d : Nat) :
    Progress.boundedBy d ≠ Progress.caughtUp := by
  intro h
  exact Progress.noConfusion h

/-! ### Communicating the validation state

    This carries *state*, not meaning. What validated means for a file is
    specific to its type and to its trust root, and is out of scope here -
    except for core files, whose model is defined. What the mechanism owes
    everyone is that the state is declared and travels with the offer, so a
    consumer can act on it.

    Integrity is the one check that is not type-specific: the bytes are the ones
    the name binds. -/

/-- What an offer says about the content check. `undeclared` is the state of an
    offer that is silent about it, and it is not `vouched`. -/
inductive Attestation where
  | vouched
  | unvouched
  | undeclared
  deriving DecidableEq

/-- What a supplier offers about a file. -/
structure ContentOffer where
  /-- The bytes match the name's binding. Not type-specific; always checked. -/
  integrity : Bool
  /-- What the offer declares about the content check. -/
  attestation : Attestation

/-- What a consumer asks of an offer. Requiring a vouching is the whole of the
    policy: what a consumer does when it does not require one is its own
    business, not the mechanism's. -/
structure AcceptPolicy where
  requireAttested : Bool

/-- Only a declared vouching counts as one. -/
def isVouched : Attestation -> Bool
  | .vouched => true
  | _ => false

/-- A consumer may use an offer when its integrity holds, and when a vouching
    is declared if it asked for one. -/
def usable (o : ContentOffer) (p : AcceptPolicy) : Bool :=
  o.integrity && (!p.requireAttested || isVouched o.attestation)

/-- **An unvouched offer is usable by a consumer that did not ask.** A holder
    that cannot interpret a type still offers sound bytes, which is what makes
    storage nobody vouches for worth having. Whether that consumer then checks
    the contents itself is outside this. -/
theorem an_unvouched_offer_serves_a_consumer_that_did_not_ask :
    usable { integrity := true, attestation := Attestation.unvouched }
           { requireAttested := false } = true := rfl

/-- **Requiring a vouching refuses that same offer.** The requirement is the
    consumer's to make, and it is what it gives up in exchange for being able to
    use unvouched storage. -/
theorem requiring_a_vouching_refuses_an_unvouched_offer :
    usable { integrity := true, attestation := Attestation.unvouched }
           { requireAttested := true } = false := rfl

/-- **An undeclared attestation is not a vouching.** An offer silent about the
    content check is refused exactly as an explicit refusal to vouch would be:
    reading silence as assent would let an unchecked file pass as a checked
    one. -/
theorem an_undeclared_attestation_is_refused_like_an_unvouched_one :
    usable { integrity := true, attestation := Attestation.undeclared }
           { requireAttested := true } =
    usable { integrity := true, attestation := Attestation.unvouched }
           { requireAttested := true } := rfl

/-- **Integrity is not negotiable.** No policy accepts bytes that are not the
    ones the name binds, whatever the type says validating means. -/
theorem no_policy_accepts_broken_integrity (p : AcceptPolicy) (a : Attestation) :
    usable { integrity := false, attestation := a } p = false := by
  simp [usable]

/-! ### A grant and a window bound the offer, never the holding

    Holding is a local decision. Neither an external authority nor a supplier's
    retreat reaches it. -/

/-- Dropping the offer to nothing while leaving the holding alone. -/
def revoke (w : Windows) : Windows := { w with advertise := 0 }

/-- **Revocation takes the offer, not the holding.** Losing the grant makes a
    node a private holder: it may no longer say it has the data, and it still
    has it. -/
theorem revocation_leaves_the_holding
    (w : Windows) : (revoke w).hold = w.hold ∧ (revoke w).advertise = 0 :=
  ⟨rfl, rfl⟩

/-- **Revocation is the private transition.** It needs no state of its own,
    being the same move as choosing to offer nothing - the one driven from
    outside, the other from configuration. -/
theorem revocation_is_the_private_disposition (w : Windows)
    (hp : produceWithinHold w) : advertiseWithinHold (revoke w) ∧ produceWithinHold (revoke w) :=
  ⟨Nat.zero_le w.hold, hp⟩

/-- **A supplier's floor bounds acquisition, not retention.** When the depth
    anyone offers retreats, a coordinate already held stays held: the floor says
    what can still be fetched, and says nothing about what this node keeps. -/
theorem a_rising_floor_does_not_unhold (w : Windows) (floor : Nat)
    (d : Nat) (hheld : within w.hold d = true) :
    within w.hold d = true ∧ (within floor d = false -> within w.hold d = true) :=
  ⟨hheld, fun _ => hheld⟩

/-- **A retreating floor moves the bound, it does not finish it.** `boundedBy`
    reports where acquisition stops now, so it is not a terminal verdict: a
    consumer re-reads it rather than concluding the data is gone. -/
theorem a_bound_is_not_terminal (d e : Nat) (h : d ≠ e) :
    Progress.boundedBy d ≠ Progress.boundedBy e := by
  intro heq
  exact h (Progress.boundedBy.inj heq)

/-! ### Accumulation decides whether produce can be windowed

    The depth a type *outputs* and the depth of input it needs to get there are
    different numbers. For a type whose value at one range is computed from that
    range alone they coincide; for one that accumulates, producing anything at
    all needs the inputs from the start. Whether the type accumulates therefore
    has to be declared: it is what says if a produce window can be honoured. -/

/-- Whether a type's output at one depth depends on everything before it. -/
inductive Accumulation where
  /-- Each range is produced from its own inputs. -/
  | perRange
  /-- Producing any output requires the inputs from the start. -/
  | accumulates
  deriving DecidableEq

/-- The input depth producing `output` requires, where `full` is all of it. -/
def inputDepth : Accumulation -> (output full : Nat) -> Nat
  | .perRange, output, _ => output
  | .accumulates, _, full => full

/-- **Without accumulation you build only the window.** Input depth is the
    output depth, so a produce horizon means what it says and a tip maintainer
    is a complete implementation of the type. -/
theorem a_per_range_type_builds_only_its_window (output full : Nat) :
    inputDepth Accumulation.perRange output full = output := rfl

/-- **An accumulator builds from the start whatever it serves.** Even an output
    window of nothing needs the inputs in full, so there is no tip-only producer
    for such a type: the initial state has to be accumulated before anything can
    be maintained. -/
theorem an_accumulating_type_builds_from_the_start (full : Nat) :
    inputDepth Accumulation.accumulates 0 full = full := rfl

/-- **Output depth does not determine input depth.** Two types asked for the
    same output need different inputs, so the produce window alone does not say
    what producing costs - which is why accumulation is declared and not
    inferred from the window. -/
theorem output_depth_does_not_determine_input_depth (output full : Nat)
    (h : output < full) :
    inputDepth Accumulation.perRange output full ≠
    inputDepth Accumulation.accumulates output full := by
  simp only [inputDepth]
  exact Nat.ne_of_lt h

/-! ### Carriage: an extension travels in its own document

    Where an extension's files are named, as distinct from what a node decides
    about them. The decisions above are per node; this is per document, and it
    is forced by how a reader that has never heard of an extension behaves.

    A manifest reader validates strictly: a section it does not know is not
    skipped but rejects the document it arrived in. That is the right default
    for chain data, where an unrecognised section means the reader is too old to
    be trusted with the rest. It also means a section cannot be an extension
    point. Carrying an extension in the core document would make every reader
    lacking that extension's schema refuse the core data as well - the one thing
    carriage must never do. -/

/-- A section name in a document. -/
abbrev Section := Nat

/-- A document: which sections it carries. -/
abbrev Document := List Section

/-- What a reader does with a document. -/
inductive Readable where
  | accepted
  | rejected
  deriving DecidableEq, Repr

/-- A reader knows a set of section names and refuses any document carrying one
    it does not. Strictness is the chain-data default, not a choice carriage
    gets to make. -/
def readWith (known : Section -> Bool) (d : Document) : Readable :=
  if d.all known then Readable.accepted else Readable.rejected

/-- **An unknown section rejects the whole document.** Not the section: the
    document. This is why a reader cannot opt out of an extension by ignoring
    it. -/
theorem an_unknown_section_rejects_the_whole_document
    (known : Section -> Bool) (d : Document) (sec : Section)
    (hmember : sec ∈ d) (hunknown : known sec = false) :
    readWith known d = Readable.rejected := by
  have : d.all known = false := by
    rw [List.all_eq_false]
    exact ⟨sec, hmember, by simp [hunknown]⟩
  simp [readWith, this]

/-- **A core reader needs no extension schema.** A document carrying only
    sections the reader knows is accepted however many extensions exist
    elsewhere, because they are not in it. This is the whole of why carriage is
    split. -/
theorem a_core_document_reads_without_the_extension
    (known : Section -> Bool) (core : Document) (h : core.all known = true) :
    readWith known core = Readable.accepted := by
  simp [readWith, h]

/-- **Adding an extension to the core document breaks the core reader.** Stated
    as the mistake rather than the rule. It needs no assumption about the
    document it is added to, which is the point: a core document that read
    perfectly well is covered, because what decides the outcome is the appended
    section alone. -/
theorem an_extension_in_the_core_document_breaks_the_core_reader
    (known : Section -> Bool) (core : Document) (ext : Section)
    (hunknown : known ext = false) :
    readWith known (ext :: core) = Readable.rejected :=
  an_unknown_section_rejects_the_whole_document known (ext :: core) ext
    (List.mem_cons_self ..) hunknown

/-- A type token read as the two names it carries. `ns` is the namespace and
    `typ` the type within it; a token that groups with nothing names a namespace
    of one, so both are always present and there is no second case. -/
structure Qualified where
  /-- The namespace. One document, one grant, one horizon. -/
  ns : Section
  /-- The type within it. -/
  typ : Section
  deriving DecidableEq

/-- An extension's document is named by its namespace, which is also the
    capability segment that grants it. A type names a part inside the document
    and so cannot name a document of its own. -/
def documentFor (q : Qualified) : Section := q.ns

/-- **The namespace names the document.** The segment a grant narrows to is the
    name the document travels under, so a node that can state what it is
    entitled to offer can already say where to look for it. -/
theorem the_namespace_names_the_document (q : Qualified) :
    documentFor q = q.ns := rfl

/-- **The namespace does the grouping.** Two types in one namespace share one
    document, which is what makes a namespace the unit that travels, is granted
    and is held. A producer that builds the namespace in one pass cannot publish
    half of it, because half of it is not a document. -/
theorem types_of_one_namespace_share_a_document (n a b : Section) :
    documentFor ⟨n, a⟩ = documentFor ⟨n, b⟩ := rfl

/-- **Two namespaces never share a document.** A reader that knows one is not
    made to understand another, whatever either carries. -/
theorem two_namespaces_do_not_share_a_document
    (a b ta tb : Section) (h : a ≠ b) :
    documentFor ⟨a, ta⟩ ≠ documentFor ⟨b, tb⟩ := h

/-! ### A derived namespace reads from another

    A namespace is either a source or derived from one: `domains` is rebuilt by
    re-executing `blocks`, and so are the log and trace indices. It bounds what
    can be produced and it is what makes a derived holding reproducible, so
    dropping a source is not a local decision about the source alone.

    A namespace may read several, because one producer can require more than one
    input. Every one of them is needed, so the dependency is a conjunction and
    the graph branches. -/

/-- Where a namespace reads its data from. The empty list is a source. -/
abbrev Source := Section -> List Section

/-- Coverage of one namespace, as a predicate on coordinates. -/
abbrev Covers := Section -> Nat -> Bool

/-- Producing a derived namespace at a coordinate needs its source held there.
    A source namespace needs nothing beyond itself. -/
def producible (src : Source) (held : Covers) (ns : Section) (c : Nat) : Bool :=
  (src ns).all (fun from_ => held from_ c)

/-- **A derived namespace cannot be produced past its source.** The produce
    horizon of a derived namespace is bounded by what is held of the namespace it
    reads, so a produce depth asked for beyond it is not a policy to honour but
    an instruction that cannot be carried out. -/
theorem a_derived_namespace_cannot_be_produced_past_its_source
    (src : Source) (held : Covers) (ns from_ : Section) (c : Nat)
    (hmem : from_ ∈ src ns) (hgone : held from_ c = false) :
    producible src held ns c = false := by
  cases hp : producible src held ns c
  case false => rfl
  case true =>
    simp only [producible, List.all_eq_true] at hp
    have hheld := hp from_ hmem
    simp [hgone] at hheld

/-- **Every source a producer reads is required.** Holding some of what a
    producer needs does not let it run, so one missing input is enough however
    many others are there. This is what makes the branching graph a conjunction
    rather than a choice. -/
theorem every_source_is_required
    (src : Source) (held : Covers) (ns a b : Section) (c : Nat)
    (hsrc : src ns = [a, b]) (hhave : held a c = true) (hgone : held b c = false) :
    producible src held ns c = false := by
  simp [producible, hsrc, hhave, hgone]

/-- **A source is produced wherever it is asked for.** Nothing reaches through
    to another namespace, which is what makes the dependency a bound on the
    derived side only. -/
theorem a_source_namespace_is_always_producible
    (src : Source) (held : Covers) (ns : Section) (c : Nat)
    (hsrc : src ns = []) : producible src held ns c = true := by
  simp [producible, hsrc]

/-- Whether a derived holding could be rebuilt from what is still held. -/
def reproducible (src : Source) (held : Covers) (ns : Section) (c : Nat) : Bool :=
  producible src held ns c

/-- **Releasing a source strands the derived data that reads it.** A node that
    holds a derived namespace at a coordinate and releases its source there
    keeps files it can no longer rebuild. The release is therefore a decision
    about both namespaces, and the derived holding has to be withdrawn first or
    the node is holding something it cannot restore. -/
theorem releasing_a_source_strands_what_reads_it
    (src : Source) (held : Covers) (ns from_ : Section) (c : Nat)
    (hmem : from_ ∈ src ns) (hheld : held ns c = true)
    (hreleased : held from_ c = false) :
    held ns c = true ∧ reproducible src held ns c = false :=
  ⟨hheld, a_derived_namespace_cannot_be_produced_past_its_source src held ns from_ c hmem hreleased⟩

/-- Whether following sources from `ns` reaches a source within `k` steps. -/
def reachesSource (src : Source) : Nat -> Section -> Bool
  | 0, _ => false
  | k + 1, ns => (src ns).all (fun from_ => reachesSource src k from_)

/-- **A namespace that reads itself never reaches a source.** Nothing bounds it
    and nothing can build it, at any depth of search: the chain is not long, it
    does not end. This is why the dependency graph has to be acyclic for
    producibility to be a question with an answer. -/
theorem a_namespace_that_reads_itself_never_reaches_a_source
    (src : Source) (ns : Section) (hself : src ns = [ns]) :
    ∀ k, reachesSource src k ns = false := by
  intro k
  induction k with
  | zero => rfl
  | succ _ ih => simp [reachesSource, hself, ih]

/-- **Two namespaces that read each other never reach a source either.** The
    self-loop is not the only shape, so the rule is acyclicity and not
    irreflexivity. -/
theorem a_cycle_of_two_never_reaches_a_source
    (src : Source) (a b : Section) (hab : src a = [b]) (hba : src b = [a]) :
    ∀ k, reachesSource src k a = false ∧ reachesSource src k b = false := by
  intro k
  induction k with
  | zero => exact ⟨rfl, rfl⟩
  | succ _ ih => exact ⟨by simp [reachesSource, hab, ih.2], by simp [reachesSource, hba, ih.1]⟩

/-- **A source is reached at once.** The base of every terminating chain. -/
theorem a_source_is_reached_in_one_step
    (src : Source) (ns : Section) (hsrc : src ns = []) :
    reachesSource src 1 ns = true := by
  simp [reachesSource, hsrc]

/-- **A cycle down one branch is still a cycle.** Which branch hides it must not
    decide whether it is found, so the check follows every edge and not the
    first. -/
theorem a_cycle_in_one_branch_never_reaches_a_source
    (src : Source) (a b c : Section) (habc : src a = [b, c]) (hca : src c = [a]) :
    ∀ k, reachesSource src k a = false ∧ reachesSource src k c = false := by
  intro k
  induction k with
  | zero => exact ⟨rfl, rfl⟩
  | succ _ ih => exact ⟨by simp [reachesSource, habc, ih.2], by simp [reachesSource, hca, ih.1]⟩

/-- **A source reached by two paths is not a cycle.** A diamond is a legal shape,
    so a walk that records what it has seen without unwinding is too strict. -/
theorem a_source_reached_by_two_paths_still_reaches
    (src : Source) (a b c d : Section)
    (habc : src a = [b, c]) (hbd : src b = [d]) (hcd : src c = [d])
    (hd : src d = []) : reachesSource src 3 a = true := by
  simp [reachesSource, habc, hbd, hcd, hd]

/-! ### A type declares its constituents

    A type at a coordinate is an atomic set, and what that set is made of is
    declared by the type rather than being universal: a primary carries different
    accessors from type to type, and a type configured without history has none
    of the history members. So completeness is measured against what the type
    says it is made of, never against a fixed list or against what is on disk. -/

/-- A kind of file a type's set is made of. -/
inductive Constituent where
  | primary
  | primaryAccessor
  | existence
  | history
  | historyAccessor
  | historyIndex
  | historyIndexAccessor
  deriving DecidableEq, Repr

/-- What a type is made of. -/
abbrev Constituents := Section -> List Constituent

/-- Which constituents of one set are present. -/
abbrev Present := Constituent -> Bool

/-- A set is complete when every constituent its type declares is present. -/
def complete (cs : Constituents) (ns : Section) (present : Present) : Bool :=
  (cs ns).all present

/-- **A set missing one constituent is not complete.** The unit is the set, so a
    member removed on its own does not make a smaller holding - it makes a broken
    one, and the members left behind name a coordinate the type no longer
    holds. -/
theorem a_set_missing_one_constituent_is_not_complete
    (cs : Constituents) (ns : Section) (present : Present) (c : Constituent)
    (hmem : c ∈ cs ns) (hgone : present c = false) :
    complete cs ns present = false := by
  cases hp : complete cs ns present
  case false => rfl
  case true =>
    simp only [complete, List.all_eq_true] at hp
    have := hp c hmem
    simp [hgone] at this

/-- **A constituent a type does not declare is not missing.** A type configured
    without history is whole without it, so absence by declaration must not read
    as an incomplete set. -/
theorem an_undeclared_constituent_is_not_missing
    (cs : Constituents) (ns : Section) (c : Constituent) (hnot : c ∉ cs ns) :
    complete cs ns (fun d => !(d == c)) = true := by
  simp only [complete, List.all_eq_true]
  intro d hd
  have hne : d ≠ c := fun h => hnot (h ▸ hd)
  simp [hne]

/-- **Coverage is not read off one constituent.** A present primary beside an
    absent member says the set is broken, not that the type covers the
    coordinate: concluding coverage from a subset is how a broken set is
    reported as a holding. -/
theorem a_present_constituent_does_not_make_the_set_held
    (cs : Constituents) (ns : Section) (present : Present) (c d : Constituent)
    (hc : present c = true) (hdmem : d ∈ cs ns) (hd : present d = false) :
    present c = true ∧ complete cs ns present = false :=
  ⟨hc, a_set_missing_one_constituent_is_not_complete cs ns present d hdmem hd⟩

/-! ### A partial producer may not satisfy an offered range

    Coverage travels with the producer. A producer that maps only part of what
    it emits may fill a range the node merely reads, and may never fill one the
    node then claims, publishes or attests as whole: producing part of a range
    and reporting all of it is the same defect as reporting an unread catalogue
    as empty - the data looks present and is quietly short. -/

/-- A registered map, with the coverage it achieves over what it emits. -/
structure Producer where
  whole : Bool
  deriving DecidableEq, Repr

/-- Whether a producer may be planned for a range, given what the range is for. -/
def coverageAdmits (p : Producer) (offered : Bool) : Bool :=
  p.whole || !offered

/-- **A partial producer is refused for an offered range.** -/
theorem a_partial_producer_is_refused_for_an_offered_range
    (p : Producer) (hp : p.whole = false) :
    coverageAdmits p true = false := by
  simp [coverageAdmits, hp]

/-- **A partial producer may fill what is only read.** The refusal is on the
    claim, not on the producer, so a range the node keeps to itself is still
    worth filling partially. -/
theorem a_partial_producer_may_fill_what_is_only_read (p : Producer) :
    coverageAdmits p false = true := by
  simp [coverageAdmits]

/-- **Only a whole producer can fill an offered range.** The disjunction over a
    type's producers does not rescue a set of partial ones. -/
theorem an_offered_range_needs_some_whole_producer
    (ps : List Producer) (hps : ps.all (fun p => !p.whole) = true) :
    ps.any (fun p => coverageAdmits p true) = false := by
  simp [coverageAdmits] at *
  intro p hmem
  exact hps p hmem

/-! ### A read names a source and the form it is needed in

    A map that runs as of a past point reads that source's history; a map that
    runs on the state as it stands reads its values. Holding one is not holding
    the other, and that difference is what decides whether an invalidated range
    can be refilled at all. -/

/-- The form a source is needed in. -/
inductive Form where
  | values
  | history
  deriving DecidableEq, Repr

/-- A read: which source, in which form. -/
abbrev Read := Section × Form

/-- What a node holds, by source and form. -/
abbrev HoldsForm := Section -> Form -> Bool

/-- A producer runs only when every read it declares is held in the form it
    names. -/
def readsHeld (holds : HoldsForm) (rs : List Read) : Bool :=
  rs.all (fun r => holds r.1 r.2)

/-- **Holding a source's values is not holding its history.** The same namespace
    answers a values read and refuses a history read, so a node with every
    current value can still be unable to run a map that runs as-of. -/
theorem holding_the_values_is_not_holding_the_history
    (holds : HoldsForm) (ns : Section)
    (hv : holds ns Form.values = true) (hh : holds ns Form.history = false) :
    readsHeld holds [(ns, Form.values)] = true ∧
      readsHeld holds [(ns, Form.history)] = false := by
  constructor <;> simp [readsHeld, hv, hh]

/-- Which types a namespace carries. -/
abbrev Carries := Section -> List Section

/-- A namespace is brought about only when every type in it is. -/
def namespaceProducible (carries : Carries) (ns : Section) (typeProducible : Section -> Bool) : Bool :=
  (carries ns).all typeProducible

/-- **Every type in a namespace is required.** A namespace is held and offered
    whole, so one type short is not a narrower answer - it is an unsound one, and
    a walk that stops at the first type it can make reports an offer the node
    cannot honour. -/
theorem every_type_in_the_namespace_is_required
    (carries : Carries) (ns : Section) (typeProducible : Section -> Bool) (t : Section)
    (hmem : t ∈ carries ns) (hno : typeProducible t = false) :
    namespaceProducible carries ns typeProducible = false := by
  simp only [namespaceProducible, List.all_eq_false]
  exact ⟨t, hmem, by simp [hno]⟩

/-! ### Turning a namespace off is a sequence, not a flag

    Wiping a namespace and refusing it are four acts, and their order is what
    keeps anyone else from seeing a half-done one. The refusal is recorded
    first, so a restart cannot undo it; the offer comes off next, so no peer is
    left holding a name its supplier has dropped; the writing stops before the
    files go, so nothing refills above a cut nothing can fill below. -/

/-- The acts of turning a namespace off. -/
inductive Teardown where
  | record
  | withdraw
  | stopWriting
  | delete
  deriving DecidableEq, Repr

/-- Where each act sits in the order. -/
def teardownAt : Teardown -> Nat
  | .record => 0
  | .withdraw => 1
  | .stopWriting => 2
  | .delete => 3

/-- **The refusal is durable before the files go.** Deleting first and recording
    second leaves a crash window where the namespace comes back on over a range
    whose files are already gone. -/
theorem the_refusal_is_recorded_before_the_files_go :
    teardownAt .record < teardownAt .delete := by decide

/-- **The offer comes off before the files do.** A consumer must never be left
    holding a name whose supplier has already dropped it. -/
theorem the_offer_is_withdrawn_before_the_files_go :
    teardownAt .withdraw < teardownAt .delete := by decide

/-- **Writing stops before the files go.** A namespace still being written above
    the cut rebuilds the shape the cut left: a gap below, contiguous above. -/
theorem writing_stops_before_the_files_go :
    teardownAt .stopWriting < teardownAt .delete := by decide

/-- **Recording the refusal comes before withdrawing the offer.** The order is
    total, so there is one sequence and not a set of pairwise constraints. -/
theorem the_refusal_is_recorded_before_the_offer_comes_off :
    teardownAt .record < teardownAt .withdraw := by decide

/-! ### Storage is local plus archive

    A node's storage has two halves. The archive is the files: each carries a
    name, the name determines its bytes, and what one node holds another can
    verify and fetch. The local half is the database: it carries no names and
    nobody else can supply it, so an unwind over its range leaves nothing to
    recover it but execution. The halves read alike and offer differently. -/

/-- Which half of storage answers a read, if either. -/
inductive StorageHalf where
  | notHeld
  | localOnly
  | archived
  deriving DecidableEq, Repr

/-- Whether a read is already met. An offered result must rest on the archive
    half throughout, since an offer the node cannot honour from named,
    verifiable bytes is not an offer. -/
def satisfies (offered : Bool) (r : StorageHalf) : Bool :=
  match r with
  | StorageHalf.archived => true
  | StorageHalf.localOnly => !offered
  | StorageHalf.notHeld => false

/-- **An offered plan may not rest on local data.** The same read that answers a
    plan the node runs for itself refuses one whose result it will advertise. -/
theorem an_offered_plan_may_not_rest_on_local_data :
    satisfies true StorageHalf.localOnly = false ∧
      satisfies false StorageHalf.localOnly = true := by
  constructor <;> rfl

/-- **A plan that is not offered reads either half.** Refusing the local half
    outright would stop a node producing from its own database. -/
theorem a_plan_that_is_not_offered_reads_either_half (r : StorageHalf)
    (h : r ≠ StorageHalf.notHeld) : satisfies false r = true := by
  cases r <;> simp_all [satisfies]

/-- **The archive half answers either way.** Being offered narrows which half may
    answer and nothing else, so a named file is never refused for it. -/
theorem the_archive_half_answers_whether_offered_or_not (offered : Bool) :
    satisfies offered StorageHalf.archived = true := by
  rfl

/-- **Neither half holding it is a fault, not an absence.** A read nothing
    answers is refused whether or not the result would be offered. -/
theorem nothing_satisfies_a_read_neither_half_holds (offered : Bool) :
    satisfies offered StorageHalf.notHeld = false := by
  rfl

/-! ### A producer that extends its own frontier cannot fill a hole below it

    A producer's requirement on its own set is a precondition and not an edge,
    since an edge would make a namespace read itself. Which of the three
    requirements it is decides what ranges the producer can reach: one that
    extends the set forward from where it already stands has no way to stand at
    the bottom of a hole, because standing there means restoring the state that
    the hole is. -/

/-- What a producer requires of its own position. -/
inductive Own where
  | nothing
  | frontier
  deriving DecidableEq, Repr

/-- Whether a producer can be aimed at a range, given whether that range sits at
    the frontier of what it already holds. -/
def canReach (own : Own) (atFrontier : Bool) : Bool :=
  match own with
  | .frontier => atFrontier
  | _ => true

/-- **A forward producer cannot fill a hole below its frontier.** -/
theorem a_forward_producer_cannot_fill_below_its_frontier :
    canReach Own.frontier false = false := by
  simp [canReach]

/-- **A forward producer does fill at its frontier.** The refusal is about where
    the range sits, not about the producer. -/
theorem a_forward_producer_fills_at_its_frontier :
    canReach Own.frontier true = true := by
  simp [canReach]

/-- **A producer with no frontier requirement reaches any range its sources
    cover.** Rebuilding from history or from captured inputs does not depend on
    standing anywhere. -/
theorem a_producer_without_a_frontier_requirement_reaches_any_range
    (own : Own) (h : own ≠ Own.frontier) (atFrontier : Bool) :
    canReach own atFrontier = true := by
  cases own with
  | nothing => simp [canReach]
  | frontier => exact absurd rfl h

/-! ### Holding a dependency is the cheap case of acquiring it

    A producer's dependency is met by bringing it about, and a node that already
    holds it has nothing to bring about. Locality therefore decides what the step
    costs and not whether the dependency can be met at all, so a requirement
    written as a question about local holding refuses ranges an offer would have
    answered. That makes the set's own history a read like any other: the only
    requirement that is genuinely a precondition is the one no acquisition can
    satisfy, because standing somewhere cannot be fetched. -/

/-- How a dependency is brought about. -/
inductive Acquire where
  | alreadyHeld
  | fetch
  | produce
  | unavailable
  deriving DecidableEq, Repr

/-- Bringing a dependency about: what is held needs no step, what is offered is
    fetched, and only what is neither has to be produced. -/
def acquire (held offerable producible : Bool) : Acquire :=
  if held then .alreadyHeld
  else if offerable then .fetch
  else if producible then .produce
  else .unavailable

/-- Whether a dependency counts as met, however it was brought about. -/
def acquired (a : Acquire) : Bool := a != Acquire.unavailable

/-- A requirement stated as a question about local holding. -/
def heldGate (held : Bool) : Bool := held

/-- **Holding is the no-op case of acquiring, not a separate question.** What is
    held resolves to no step whatever else is true of it, which is the whole of
    what locality buys. -/
theorem holding_is_the_no_op_case (offerable producible : Bool) :
    acquire true offerable producible = Acquire.alreadyHeld := by
  simp [acquire]

/-- **A dependency that is not held is still met by an offer.** -/
theorem an_unheld_dependency_is_met_by_an_offer (producible : Bool) :
    acquire false true producible = Acquire.fetch := by
  simp [acquire]

/-- **A requirement that asks about holding refuses what an offer answers.** The
    gate and the acquisition disagree on exactly the coordinate history-on-demand
    exists for: not held, and offered. -/
theorem a_holding_requirement_refuses_what_an_offer_answers :
    heldGate false = false ∧ acquired (acquire false true false) = true := by
  constructor <;> decide

/-- **The two agree only where nothing is offered and nothing can be produced.**
    A gate on holding is sound just where acquisition has no other arm to take,
    which is why it survives until an offer appears. -/
theorem the_gate_matches_acquisition_only_without_recourse (held : Bool) :
    heldGate held = acquired (acquire held false false) := by
  cases held <;> decide

/-- **Only what is neither held nor offered has to be produced.** -/
theorem producing_is_the_last_resort :
    acquire false false true = Acquire.produce := by
  simp [acquire]

/-- **A dependency neither held, offered nor producible is unavailable.** The
    refusal survives; what changes is that it now takes measuring three answers
    rather than one. -/
theorem nothing_brings_about_what_has_no_source :
    acquired (acquire false false false) = false := by
  decide

/-- **Only a requirement on the producer's own position is a precondition.**
    Standing at the frontier is not something an offer can supply, so it bounds
    which ranges a producer reaches; everything a producer needs from elsewhere
    is a read, and a read is answered by acquiring it. -/
theorem only_a_position_requirement_is_a_precondition (atFrontier : Bool) :
    canReach Own.nothing atFrontier = true ∧ canReach Own.frontier false = false := by
  constructor <;> simp [canReach]

/-! ### The disjunction takes the cheapest producer, not the first

    While a producer's own history was a question about local holding, it
    doubled as a cost signal: a producer that already held what it needed won by
    being the only one that could run at all. Making that holding one answer
    among several removes the signal, so the choice among a type's producers has
    to rank what each leaves to be brought about, or a plan that re-runs a map
    is taken over one that reads what is already there. -/

/-- What a producer's reads leave to be brought about, counted by kind. -/
structure Cost where
  produces : Nat
  fetches : Nat
  deriving DecidableEq, Repr

/-- Running a map over a range costs more than obtaining what it would have
    emitted, so no number of fetches outweighs one production. -/
def cheaper (a b : Cost) : Bool :=
  (a.produces < b.produces) || (a.produces == b.produces && a.fetches < b.fetches)

/-- **No number of fetches outweighs one production.** -/
theorem a_production_outweighs_any_number_of_fetches (n : Nat) :
    cheaper { produces := 0, fetches := n } { produces := 1, fetches := 0 } = true := by
  simp [cheaper]

/-- **Having everything already is the cheapest plan there is.** This is what
    holding buys once it has stopped being a condition of running: the producer
    that asks for nothing wins, rather than being the only candidate. -/
theorem nothing_to_bring_about_is_the_cheapest (p f : Nat) (h : 0 < p + f) :
    cheaper { produces := 0, fetches := 0 } { produces := p, fetches := f } = true := by
  cases p with
  | zero => simp [cheaper]; omega
  | succ n => simp [cheaper]

/-- **Taking the first producer that can run is not taking the cheapest.** Two
    producers both able to run differ in what they leave to do, so an order that
    ignores the difference can take the dearer one. -/
theorem the_first_that_can_run_need_not_be_the_cheapest :
    cheaper { produces := 0, fetches := 1 } { produces := 2, fetches := 0 } = true ∧
      cheaper { produces := 2, fetches := 0 } { produces := 0, fetches := 1 } = false := by
  constructor <;> decide

/-! ### A read names the type, not only the namespace

    A namespace is held and offered whole, so holding is a question about the
    namespace. The form is not the only thing that narrows a read: a producer
    rebuilding one type from that type's own history asks about that type, and
    answering it from the namespace overstates what is there whenever the
    namespace carries a type whose history is missing. -/

/-- What a node holds, by namespace, type and form. -/
abbrev HoldsTyped := Section -> Section -> Form -> Bool

/-- Answering a type's read from the namespace's own answer. -/
def namespaceAnswer (h : HoldsTyped) (ns : Section) (_typ : Section) (f : Form) : Bool :=
  h ns ns f

/-- **A namespace answer can overstate a type.** The namespace holds its history
    and one of its types does not, so a read answered at namespace granularity
    admits a producer whose source is not there. -/
theorem a_namespace_answer_can_overstate_a_type :
    ∃ (h : HoldsTyped) (ns typ : Section),
      namespaceAnswer h ns typ Form.history = true ∧ h ns typ Form.history = false := by
  refine ⟨fun _ t _ => t == 0, 0, 1, ?_, ?_⟩ <;> decide

/-! ### One run serves every type it emits, and writes only what is missing

    Re-executing a range yields every output of that pass, so types wanting the
    same producer are satisfied by one run and the cost is paid once. Sharing the
    run is not sharing the write: a run emits outputs for types that already hold
    the range, and those must not be rewritten - the work is wasted, and nothing
    may rewrite the bytes of a file another party holds open. -/

/-- Which producer a type is to be run from. -/
abbrev ProducerOf := Section -> Section

/-- The runs a request needs: one per distinct producer, first ask first. -/
def runsFor (producerOf : ProducerOf) (wanted : List Section) : List Section :=
  wanted.foldl
    (fun acc t => if acc.contains (producerOf t) then acc else acc ++ [producerOf t]) []

/-- Whether a type already holds the range. -/
abbrev Holds := Section -> Bool

/-- What one run writes: the outputs it was asked for that are not already
    held. -/
def writes (asked : List Section) (holds : Holds) : List Section :=
  asked.filter (fun t => !holds t)

/-- **Types wanting one producer are satisfied by one run.** -/
theorem two_types_with_one_producer_make_one_run
    (producerOf : ProducerOf) (t1 t2 : Section) (hsame : producerOf t1 = producerOf t2) :
    (runsFor producerOf [t1, t2]).length = 1 := by
  simp [runsFor, hsame]

/-- **Types wanting different producers need different runs.** Sharing is per
    producer, never per request. -/
theorem two_types_with_different_producers_make_two_runs
    (producerOf : ProducerOf) (t1 t2 : Section) (hdiff : producerOf t2 ≠ producerOf t1) :
    (runsFor producerOf [t1, t2]).length = 2 := by
  simp [runsFor, hdiff]

/-- **An output already held is not written.** -/
theorem a_held_output_is_not_written
    (asked : List Section) (holds : Holds) (t : Section) (h : holds t = true) :
    t ∉ writes asked holds := by
  simp [writes, h]

/-- **An output that is missing is written.** Withholding the write is for what
    is already there, not for what was asked and is absent. -/
theorem a_missing_output_is_written
    (asked : List Section) (holds : Holds) (t : Section)
    (hmem : t ∈ asked) (h : holds t = false) :
    t ∈ writes asked holds := by
  simp [writes, h, hmem]

/-- **Sharing the run does not share the write.** One run answers both asks and
    writes only the one that is missing. -/
theorem sharing_a_run_does_not_share_the_write
    (producerOf : ProducerOf) (t1 t2 : Section) (holds : Holds)
    (hsame : producerOf t1 = producerOf t2)
    (hheld : holds t1 = true) (hmissing : holds t2 = false) :
    (runsFor producerOf [t1, t2]).length = 1 ∧ writes [t1, t2] holds = [t2] := by
  refine ⟨two_types_with_one_producer_make_one_run producerOf t1 t2 hsame, ?_⟩
  simp [writes, hheld, hmissing]

/-! ### Core is what execution needs, and only the rest may be dropped

    A namespace is core when execution cannot succeed without it, which is a
    question about the node and not about the shape of the file: a domain by
    layout can be a cache, and an index can be an execution input. The
    distinction earns its keep at the point a range cannot be reproduced, where
    one answer is open to an optional namespace and refused to a core one. -/

/-- Whether execution needs this namespace. -/
abbrev Core := Section -> Bool

/-- What a node may do with a range it cannot reproduce. -/
inductive Recourse where
  /-- Stop: the node cannot execute without it. -/
  | fail
  /-- Drop the range and stop offering the namespace above the floor. -/
  | disable
  deriving DecidableEq, Repr

/-- A namespace that cannot be reproduced over a range: core fails, optional
    narrows. -/
def recourse (core : Core) (ns : Section) : Recourse :=
  if core ns then .fail else .disable

/-- **A core namespace fails rather than narrowing.** Dropping what execution
    needs would leave a node that cannot execute still claiming to be one, so
    the bounded-availability exit is not open to it. -/
theorem a_core_namespace_fails_rather_than_narrowing
    (core : Core) (ns : Section) (hcore : core ns = true) :
    recourse core ns = .fail := by
  simp [recourse, hcore]

/-- **Only an optional namespace may be disabled.** Turning a namespace off is a
    statement that the node still works without it, which is exactly what being
    optional means. -/
theorem only_an_optional_namespace_may_be_disabled
    (core : Core) (ns : Section) (hopt : core ns = false) :
    recourse core ns = .disable := by
  simp [recourse, hopt]

/-- Whether the range is still there once the decision has been acted on.
    `resolved` says a producer could be pointed at the namespace at all, and
    `restores` whether its run writes the range rather than reproducing the
    namespace somewhere the range is not. With no plan the recourse decides, and
    a core namespace's recourse is to refuse, which touches nothing. -/
def rangeSurvives (core : Core) (ns : Section) (resolved restores : Bool) : Bool :=
  if resolved then restores else core ns

/-- **A resolution that does not restore the range drops what a refusal would
    keep.** For a core namespace the two disagree: with no plan the node refuses
    and the range stands, while a plan whose run reproduces the namespace
    elsewhere takes the range away. Resolving is not a licence to drop what
    `a_core_namespace_fails_rather_than_narrowing` keeps - the narrowing is
    reached without the recourse ever being asked. -/
theorem a_resolution_that_does_not_restore_drops_what_a_refusal_keeps
    (core : Core) (ns : Section) (hcore : core ns = true) :
    rangeSurvives core ns true false = false ∧
    rangeSurvives core ns false false = true := by
  simp [rangeSurvives, hcore]

/-- **An optional namespace loses the range either way.** The converse, so the
    rule above is about what execution needs and not about resolving: where the
    recourse is to narrow, a plan that does not restore the range reaches the
    same place the refusal does. -/
theorem an_optional_namespace_loses_the_range_either_way
    (core : Core) (ns : Section) (hopt : core ns = false) :
    rangeSurvives core ns true false = rangeSurvives core ns false false := by
  simp [rangeSurvives, hopt]

/-! ### A window bounds an offer, not the chain

    An auxiliary holding is a bounded availability guarantee: the same coverage
    offered for a month is a different offer from the same coverage offered
    indefinitely, and a consumer planning around it needs to know which. The
    window belongs to the document, so it is per namespace - the unit that
    travels - and never per file. -/

/-- A deadline after which a holding is no longer offered. `none` is an offer
    with no end. -/
abbrev Window := Option Nat

/-- Whether an offer still stands. -/
def offerStands (w : Window) (now : Nat) : Bool :=
  match w with
  | none => true
  | some deadline => now ≤ deadline

/-- **An offer with no window never lapses.** The absence of a window is the
    unbounded offer, which is what every holding was before one could be
    expressed. -/
theorem an_offer_without_a_window_never_lapses (now : Nat) :
    offerStands none now = true := rfl

/-- **A window stands up to its deadline and not past it.** Both directions, so
    the boundary is pinned rather than implied. -/
theorem a_window_stands_exactly_until_its_deadline (deadline now : Nat) :
    offerStands (some deadline) now = decide (now ≤ deadline) := rfl

/-- **A lapsed window withdraws the offer, it does not retract the catalogue.**
    Stated against its mistake: withdrawing the supplier leaves a coordinate the
    catalogue still names, which answers `unreadable`; letting the lapse reach
    the catalogue answers `absent`, turning this publisher's scheduling decision
    into a claim about the chain. -/
theorem a_lapsed_window_withdraws_the_supplier_not_the_catalogue
    (cat : Catalogue) (ss : Suppliers) (c : Boundary)
    (hgone : holds (offered ss) c = false) (hcat : holds cat c = true) :
    acquisition cat ss c = Answer.unreadable := by
  simp [acquisition, hgone, hcat]

/-- **A lapse let through to the catalogue answers `absent`.** The same
    withdrawal, differing only in whether it reached the catalogue, reports that
    the coordinate does not exist. -/
theorem a_lapse_that_reaches_the_catalogue_answers_absent
    (cat : Catalogue) (ss : Suppliers) (c : Boundary)
    (hgone : holds (offered ss) c = false) (hdropped : holds cat c = false) :
    acquisition cat ss c = Answer.absent := by
  simp [acquisition, hgone, hdropped]

/-! ### After an unwind, a range is refetched or rebuilt by which side it is on

    An unwind that cannot regenerate a derived file deletes it, because the
    content is wrong past the boundary and the history it would be rebuilt from
    is gone. That is the right move and it is not the whole move: the part of
    the deleted range below the boundary is still wanted and is now held by
    nobody, and re-execution will never reach it. Which side of the boundary a
    range sits on is what decides where it comes back from. -/

/-- Where a wanted range comes back from after an unwind. -/
inductive Reacquisition where
  /-- From the network: below the boundary, so nothing re-executes it. -/
  | refetch
  /-- Locally: inside the span the unwind replays. -/
  | rebuild
  /-- Not wanted, so neither. -/
  | withdrawn
  deriving DecidableEq

/-- How a coordinate is reacquired. The boundary is asked first: re-execution
    recovers a set, so what falls inside the replayed span is settled before
    retention is consulted at all. -/
def reacquire (wanted : Nat -> Bool) (boundary c : Nat) : Reacquisition :=
  if boundary ≤ c then Reacquisition.rebuild
  else if wanted c then Reacquisition.refetch
  else Reacquisition.withdrawn

/-- **A wanted range below the unwind is refetched.** Re-execution starts at the
    boundary and runs forward, so nothing it does reaches a coordinate below it:
    deleting such a range and leaving it to the rebuild leaves it gone. -/
theorem a_wanted_range_below_the_unwind_is_refetched
    (wanted : Nat -> Bool) (boundary c : Nat)
    (hwanted : wanted c = true) (hbelow : c < boundary) :
    reacquire wanted boundary c = Reacquisition.refetch := by
  simp [reacquire, hwanted, Nat.not_le.mpr hbelow]

/-- **A wanted range at or above the unwind is rebuilt.** It is inside the span
    the unwind replays, so asking the network for it would fetch what this node
    is about to produce. -/
theorem a_wanted_range_above_the_unwind_is_rebuilt
    (wanted : Nat -> Bool) (boundary c : Nat)
    (_hwanted : wanted c = true) (habove : boundary ≤ c) :
    reacquire wanted boundary c = Reacquisition.rebuild := by
  simp [reacquire, habove]

/-- **The replayed span is rebuilt whatever retention wants.** Execution recovers
    a set and cannot replay a span while skipping one coordinate inside it, so
    the floor has no say there. Consulting retention first would let it take a
    coordinate out of the set the replay is restoring, leaving the recovery
    unable to finish. -/
theorem the_replay_span_is_rebuilt_whatever_retention_wants
    (wanted : Nat -> Bool) (boundary c : Nat) (habove : boundary ≤ c) :
    reacquire wanted boundary c = Reacquisition.rebuild := by
  simp [reacquire, habove]

/-- **A range nobody wants is withdrawn, not left missing.** The third outcome
    is a decision too: a node that no longer wants a range stops claiming it,
    which is what keeps a gap from reading as data that went astray. Withdrawing
    is the retention exit and reaches only below the boundary: it says the node
    has stopped expecting the range, which is a different act from declining to
    serve bytes a name no longer matches. -/
theorem an_unwanted_range_is_withdrawn
    (wanted : Nat -> Bool) (boundary c : Nat)
    (hwanted : wanted c = false) (hbelow : c < boundary) :
    reacquire wanted boundary c = Reacquisition.withdrawn := by
  simp [reacquire, hwanted, Nat.not_le.mpr hbelow]

/-! ### Reacquisition is asked of a range, not of where the range starts

    A derived file covers a range, and a cut lands inside one of them. Reading
    the disposition off the range's first coordinate calls such a file "below
    the boundary" and sends the node to the network for it; what comes back
    carries the content past the cut, which is the content the cut removed. -/

/-- How a removed range is reacquired, asked of the whole range `[first, past)`.
    A range reaching past the boundary is the node's: part of its content lies
    inside the replayed span, and a supplier's copy carries that part. -/
def reacquireRange (wanted : Nat -> Bool) (boundary first past : Nat) : Reacquisition :=
  if boundary < past then Reacquisition.rebuild
  else if wanted first then Reacquisition.refetch
  else Reacquisition.withdrawn

/-- **A range that contains the cut is rebuilt, not refetched.** Stated against
    its mistake: such a range starts below the boundary, so asking where it
    starts answers `refetch`, and the copy that comes back reintroduces the
    content above the cut that the cut had just removed. -/
theorem a_range_containing_the_cut_is_rebuilt
    (wanted : Nat -> Bool) (boundary first past : Nat)
    (_hbelow : first < boundary) (habove : boundary < past) :
    reacquireRange wanted boundary first past = Reacquisition.rebuild := by
  simp [reacquireRange, habove]

/-- **Only a range wholly below the cut is refetched.** Re-execution starts at
    the boundary and runs forward, so a range ending at or before it is one
    nothing replays. -/
theorem only_a_range_wholly_below_the_cut_is_refetched
    (wanted : Nat -> Bool) (boundary first past : Nat)
    (hwanted : wanted first = true) (hwholly : past ≤ boundary) :
    reacquireRange wanted boundary first past = Reacquisition.refetch := by
  simp [reacquireRange, hwanted, Nat.not_lt.mpr hwholly]

/-- **The first coordinate misreads a range that contains the cut.** The two
    readings disagree exactly where it matters, which is why the range is what
    gets asked. -/
theorem the_first_coordinate_misreads_a_straddling_range
    (wanted : Nat -> Bool) (boundary first past : Nat)
    (hwanted : wanted first = true)
    (hbelow : first < boundary) (habove : boundary < past) :
    reacquire wanted boundary first ≠ reacquireRange wanted boundary first past := by
  simp [reacquire, reacquireRange, hwanted, habove, Nat.not_le.mpr hbelow]

/-- Whether the cut still bounds what the node fetches: it does until the
    node's own replay has reached the target it cut to. -/
def cutStands (boundary produced : Nat) : Bool := decide (produced < boundary)

/-- What a node fetches from an offer, asking the cut before its own narrowing. -/
def fetchesUnderACut (wanted : Nat -> Bool) (boundary produced c : Nat) : Bool :=
  if cutStands boundary produced && decide (boundary ≤ c) then false else wanted c

/-- **A range past a standing cut is not fetched.** `reacquire` assigns the
    replayed span to the rebuild, and that disposition is not spent at the cut:
    every offer arriving before the replay has reached the target asks about the
    same coordinate again, and nothing in between has moved which side of the
    boundary it falls on. -/
theorem a_range_past_a_standing_cut_is_not_fetched
    (wanted : Nat -> Bool) (boundary produced c : Nat)
    (hstands : produced < boundary) (habove : boundary ≤ c) :
    fetchesUnderACut wanted boundary produced c = false := by
  simp [fetchesUnderACut, cutStands, hstands, habove]

/-- **Retention does not lift the cut.** The narrowing is a policy, and a node
    keeping everything has none: asking what the node wants without asking the
    boundary fetches exactly the span the replay is about to produce. Stated
    against its mistake, because the unnarrowed node is the one that has no
    second question to fall back on. -/
theorem retention_does_not_lift_the_cut
    (boundary produced c : Nat) (hstands : produced < boundary) (habove : boundary ≤ c) :
    fetchesUnderACut (fun _ => true) boundary produced c = false
      ∧ (fun _ => true) c = true := by
  refine ⟨?_, rfl⟩
  simp [fetchesUnderACut, cutStands, hstands, habove]

/-- **The cut stops bounding once the replay reaches it.** The ceiling is the
    cut's, not a standing refusal: a node whose own production has reached the
    target holds that range again, and what it still needs is back to being the
    ordinary coverage question. Leaving the bound in place would stop the node
    ever taking the fleet's later files. -/
theorem the_cut_stops_bounding_once_the_replay_reaches_it
    (wanted : Nat -> Bool) (boundary produced c : Nat) (hreached : boundary ≤ produced) :
    fetchesUnderACut wanted boundary produced c = wanted c := by
  simp [fetchesUnderACut, cutStands, Nat.not_lt.mpr hreached]

/-- Retention measured from the tip. -/
def retentionFloor (tip depth : Nat) : Nat := tip - depth

/-- **Retention follows the unwind.** The floor is measured from the tip, and an
    unwind lowers the tip, so a range the node had let go can be wanted again
    afterwards. Keeping the pre-unwind floor would leave the node declining to
    reacquire exactly what the unwind has just brought back inside the
    window. -/
theorem an_unwind_lowers_the_retention_floor
    (tip tip' depth : Nat) (h : tip' ≤ tip) :
    retentionFloor tip' depth ≤ retentionFloor tip depth :=
  Nat.sub_le_sub_right h depth

/-- A range is retained while it sits at or above the floor. -/
def retains (tip depth c : Nat) : Bool := decide (retentionFloor tip depth ≤ c)

/-- **The answer that admitted a range does not keep it.** The floor is measured
    from the tip, so a range admitted while it sat above the floor falls below
    it as the tip advances. Asking only at admission leaves such a declaration
    standing for ever, neither held nor ever to be fetched: the question is a
    standing one, re-asked of what the node has already declared. -/
theorem the_admitting_answer_does_not_keep_a_range :
    ∃ tip tip' depth c,
      tip ≤ tip' ∧ retains tip depth c = true ∧ retains tip' depth c = false :=
  ⟨10, 20, 5, 6, by decide⟩

/-! ### The grant narrows to the extension, and never back

    An extension is a narrowing of the one grant, not a second namespace with a
    trust model of its own. Authority already narrows along a capability path,
    so this needs no machinery beside it - but it does need saying which way the
    narrowing runs, because getting it backwards would let a grant over one
    app's dataset speak for the chain. -/

/-- A capability path: its segments, outermost first. -/
abbrev Command := List Section

/-- Holding `held` is enough to do `wanted` when `held` is a prefix of it,
    by segment. Segment-wise, not textual: holding one path must not confer a
    longer name that merely starts with the same letters. -/
def commandCovers (held wanted : Command) : Bool := held.isPrefixOf wanted

/-- **The unnarrowed grant confers every extension.** Core is not a sibling of
    the extensions but the whole of which each is a part, which is what makes
    one grant enough for a publisher that serves everything. -/
theorem the_unnarrowed_grant_confers_every_extension (advertise typ : Section) :
    commandCovers [advertise] [advertise, typ] = true := by
  simp [commandCovers]

/-- **An extension grant does not confer the core.** The narrowing runs one
    way. A party entitled to advertise one type must not thereby speak for
    chain data, which is the whole reason the extension sits under the path
    rather than beside it. -/
theorem an_extension_grant_does_not_confer_the_core (advertise typ : Section) :
    commandCovers [advertise, typ] [advertise] = false := by
  simp [commandCovers]

/-- **One extension's grant says nothing about another's.** Two types are
    siblings, so neither covers the other and a limited supplier set stays
    limited to what it was granted. -/
theorem a_grant_of_one_extension_does_not_confer_another
    (advertise a b : Section) (h : a ≠ b) :
    commandCovers [advertise, a] [advertise, b] = false := by
  have hne : (a == b) = false := beq_eq_false_iff_ne.mpr h
  simp [commandCovers, List.isPrefixOf, hne]

/-- The capability path an extension is offered under. Built from the namespace
    alone: a type within it is deliberately not a segment. -/
def commandFor (advertise : Section) (q : Qualified) : Command :=
  [advertise, documentFor q]

/-- **A type is not a capability segment.** Two types in one namespace get the
    same command, so no grant can be written that distinguishes them. This is
    what closes the half-an-extension hazard at the source rather than policing
    it: a grant that serves part of a namespace is not expressible. -/
theorem a_grant_cannot_name_one_type_of_a_namespace
    (advertise n a b : Section) :
    commandFor advertise ⟨n, a⟩ = commandFor advertise ⟨n, b⟩ := rfl

/-- **A grant over a namespace confers every type in it.** The consequence for a
    holder: entitlement is to the namespace, so a publisher authorised for one
    type is authorised for the whole document it arrives in. -/
theorem a_namespace_grant_confers_its_types
    (advertise n a b : Section) :
    commandCovers (commandFor advertise ⟨n, a⟩)
      (commandFor advertise ⟨n, b⟩) = true := by
  simp [commandFor, documentFor, commandCovers, List.isPrefixOf]

end Archival
