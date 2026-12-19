/-
  Format: what one commitment record claims about the records around it.

  `Layers` says what a stack of files answers for a key. This file says which
  keys a single record obliges the store to answer at all, and where they sit.
  The two together are what a reproduction checks: a record names children,
  those names resolve through the layers, and every answer must be a record.

  **Not every child is a claim.** A record carries a child mask and a leaf
  mask. A nibble in both is a leaf stored inside the parent; only the nibbles
  in `child` and not in `leaf` carry a hash that asserts a separate record.
  Checking the child mask alone turns inline leaves into missing children.

  **A claimed child does not always sit one nibble deeper.** A claim carries an
  extension, and a root record carries one for itself, so the child's depth
  comes from its own path. Deriving it as the parent's depth plus one reads the
  wrong key and reports a child the store never had to hold.
-/

namespace Format

/-- One claim a record makes: the nibble it is filed under, and the extension
    stored beside its hash. -/
structure Claim where
  nib : Nat
  ext : List Nat
deriving Repr

/-- Which nibbles carry a hash that names a separate record. -/
def claimed (child leaf : Nat → Bool) (nib : Nat) : Bool := child nib && !leaf nib

/-- **A leaf child is not a claim.** Its value is inside the parent, so nothing
    is owed at that path. -/
theorem a_leaf_child_is_not_a_claim (child leaf : Nat → Bool) (nib : Nat)
    (hleaf : leaf nib = true) : claimed child leaf nib = false := by
  simp [claimed, hleaf]

/-- **Every other child is a claim.** The converse, so the rule cannot be met
    by checking a narrower set: a child that is not a leaf is owed a record. -/
theorem every_non_leaf_child_is_a_claim (child leaf : Nat → Bool) (nib : Nat)
    (hchild : child nib = true) (hleaf : leaf nib = false) :
    claimed child leaf nib = true := by
  simp [claimed, hchild, hleaf]

/-- Where a record's shape puts its claims. A root record carrying its own
    extension has exactly one claim, and it sits at that extension. -/
inductive Shape where
  | branch
  | rootExtension (ext : List Nat)
deriving Repr

def claimPath (parent : List Nat) : Shape → Claim → List Nat
  | Shape.branch, c => parent ++ c.nib :: c.ext
  | Shape.rootExtension ext, _ => ext

/-- **Two claims of one record name two paths.** So a claim is never met by
    another nibble's record, and a checker may report each on its own. -/
theorem distinct_nibbles_are_distinct_paths (parent : List Nat) (a b : Claim)
    (hnib : a.nib ≠ b.nib) :
    claimPath parent Shape.branch a ≠ claimPath parent Shape.branch b := by
  intro heq
  simp [claimPath] at heq
  exact hnib heq.1

/-- **A claimed child is not always one nibble deeper than its parent.** Both
    shapes witness it: an extension beside the hash, and a root extension that
    leaves the nibble out of the path entirely. A depth taken from the parent
    rather than from the child's own path addresses a key the store never
    had to hold. -/
theorem a_claimed_child_is_not_always_one_nibble_deeper :
    ∃ (parent : List Nat) (s : Shape) (c : Claim),
      (claimPath parent s c).length ≠ parent.length + 1 := by
  exact ⟨[], Shape.rootExtension [1, 2], ⟨1, []⟩, by decide⟩

end Format
