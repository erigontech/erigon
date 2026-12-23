# Soundness

This says what the proofs in `spec/lean` establish, and what someone trusts on
top of them. It follows the shape of
[EthLib's `SOUNDNESS.md`](https://github.com/ethereum/EthLib/blob/main/SOUNDNESS.md),
borrowed as **methodology** — this model does not depend on EthLib, does not
prove anything from primitives upward, and shares no code with it.

No proof here is absolute. A proof links a Lean definition to a theorem, and
both are assumed to match things outside Lean: the written spec the definition
encodes, the code that actually runs, and what a reader needs the statement to
mean. Each link is an assumption, and each is named below.

## Ways to use this model

- **P** — a Lean proof that imports it.
- **A** — an argument about the protocol that cites it, in review or in a
  design document.
- **E** — the Erigon implementation, which the model describes but does not
  constrain.
- **I** — another implementation built from the written spec.

## The gaps

| ID | Risk | What is in place | Applies to |
|----|------|------------------|------------|
| A1 | A definition does not match the written spec | Each definition names the requirement it encodes (R4–R9, §5, the 2026-11-16 and 2026-11-29 answers). Where the written material was inconsistent, the contradiction is recorded in `README.md` rather than resolved silently | P A E I |
| A2 | A theorem holds only under a hypothesis | Stated per theorem. The load-bearing one is `Ledger.disjoint_at_coord`: that two bindings at one coordinate share no voter. It is **assumed from the one-vote-per-issuer rule, not proved from any counting code**. EIP-8250 keyed nonces are a candidate discharge: a key derived from `(issuer, coordinate)` makes a second vote uninc­ludable rather than merely discouraged | P A |
| A3 | The model is too abstract to carry its conclusions across | A coordinate is a kind and a range; a binding's hash is a `String`; there is no version, no compression, no path. Conclusions transfer only as far as real names and hashes behave as modelled | A E I |
| **B1** | **The running code is not checked against the model** | A rule trace (`spec/ruletrace`) and a ledger recording which declaration carries which rule, with an evidence mark. The vocabulary now exists at runtime; **the conformance check still does not** — B3 to B6 are the specific ways it is missing | E |
| B2 | A model definition drifts from the code it describes | Nothing automatic. The model was written from the code and the docs on one day and will rot | E |
| B3 | A declaration claims rules it does not implement | Nothing. The claim unit is the traceability **row**, so every declaration in a row carries every rule in that row. One declaration was found carrying eighteen acquisition rules and not the position rule it actually encodes | E |
| B4 | A claim records association, not conformance | The ledger marks evidence `exercised`, `unmeasured` or `untested`, and a third of claims are not `exercised`. Nothing gates on the mark: it surfaces only when that declaration's code hash drifts | E |
| B5 | A test asserts what the model forbids | Nothing compares a test's expectation against the rules its declaration claims, so a test can pin a divergence and then defend it against correction | E |
| B6 | An ordering requirement has no home | `traced.Rule` names Lean declarations only, so a trace that records the order rules fired has nothing to cite. Ordering stated in Lean has to be flattened to a total order, which cannot express interleaving, a crash between two acts, or eventuality | E |
| C1 | Lean's kernel or the elaborator is wrong | Accepted, unmitigated, as everywhere | P A |
| C2 | A proof leans on a trusted evaluator rather than the kernel | No `native_decide`, no `axiom`, no `sorry` in any file. Checkable: `grep -c 'native_decide\|^axiom \|sorry' Archival/*.lean` | P A |
| C3 | A proof uses more of the axiom base than it needs | `#print axioms` reports only `propext` and `Quot.sound`; `shrink_needs_the_old_floor` depends on no axioms at all. No `Classical.choice` | P A |
| D1 | A proved statement is cited as more than it says | The theorem tables in `README.md` give the English for each, and several theorems exist precisely to state a **cost** rather than a guarantee | A |

## B1 is the one that matters

Every other gap is narrow or accepted. B1 is wide open, and there is direct
evidence of what it costs: the file-set lifecycle is specified in
`docs/plans/20261112-snapshot-set-lifecycle-spec.md`, modelled executably in
`node/components/storage/snapshot/setmodel`, and implemented on `Inventory` —
and **not one of its eleven verbs has a production caller**. Two failures on
2026-12-08 violated requirements that were specified, modelled and implemented,
because production does not go through any of them.

No test could have caught either: the model and the `Inventory` agree with each
other, and the code bypasses both. A trace is the only check that fails when a
component declines to participate.

So the next artefact is the observable event trace, and closing B1 is its
purpose. Until then these proofs say what the protocol **ought** to do, and
nothing about what any node **does**.

## What the proofs do not say

- Nothing about liveness in time: `idle_owner_blocks_everyone` and
  `agreed_denominator_can_stall` say a stall is *possible*, not how long it lasts.
- Nothing about the honesty of issuers. A quorum of colluding issuers promotes
  what it likes; the roster is the only defence and it is a configured one.
- Nothing about bytes. `at_most_one_quorum_per_coord` says one *binding* wins,
  and a binding is a hash of a packaging, not of content — so two packagings of
  identical content remain distinct bindings by construction.
