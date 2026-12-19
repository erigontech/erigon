# Reading this spec

Notes for whoever comes next, human or agent. The other documents say what the
system must do; this one says how the set fits together and where it will
mislead you.

## The four layers

| Layer | Artefacts | Answers |
| --- | --- | --- |
| 1. Informal spec | `LOOKUP.md`, `CACHING.md`, `AVAILABILITY.md`, `ANCHORING.md`, `RETENTION.md`, `OWNERSHIP.md`, `SOUNDNESS.md`, `MAPPING.md`, `VOCABULARY.md` | what the system must do, in prose, arguable without reading code |
| 2. Formal spec | `Archival/*.lean` | the same rules as propositions, each citing a section of layer 1 |
| 3. Traceability | `TRACEABILITY.md`, `implementations.json`, `spec/traced/`, `spec/trace/` | which declaration carries which rule, its code hash, and whether a test runs it |
| 4. Notes | this file | how to read the set, and what is not what it looks like |

They are meant to be coordinated, not merely coexist. A change in one obliges
the others: a new rule needs the prose section it was written against, a row in
the table, and a ledger entry. The driver enforces the part it can see — a row
naming absent code, a drifted hash, an untested claim — and nothing yet checks
that every rule cites prose that exists, so that one is on you.

Read them in order 1, 2, 3 on the way in. On the way out of a change, write
them in the same order: `AGENTS.md` § Spec-Driven Development has the cycle.

## Where to start

`LOOKUP.md`. Everything rests on one rule stated there — *a lookup must never
convert `unreadable` into `absent`* — and most of the failures the model has
caught are that rule broken somewhere new. `VOCABULARY.md` next, because
**binding**, **canonical** and **retire** each carry more than one meaning and
the documents rely on the distinctions.

## What will mislead you

**The module names are not a layering.** `Archival.Quorum` is imported by
`Residency`, which is imported by `Availability`, which is imported by
`Retention`, which is imported by `Reclamation` — but that is dependency order,
not conceptual order. Quorum is about belief, Residency about who holds bytes,
Availability about what one level may answer, Retention about what a node keeps,
Reclamation about giving disk back. Those are five separate questions that
happen to share vocabulary.

**Not everything here is protocol.** `Reclamation` models node-local
configuration: the policy lives in the node's own config, no peer reads it, and
it is in the spec only because its effect on what the node can advertise is
observable. If you are looking for what crosses the wire, that is the manifest
in `MAPPING.md`.

**A rule in the formal spec is not necessarily implemented.** `TRACEABILITY.md`
marks levels: **full** means the theorem holds of the code at the declaration
named, **partial** means it holds locally and the surrounding path undoes its
purpose. Some rules are **prospective** — written against a reading of a
failure that later measurement disproved. They are still true and still worth
barring; they simply have no claimant. `TODO.md` lists every unclaimed rule and
is generated, so do not edit it.

**A rule's wording is load-bearing in one direction only.** The theorem is what
is proved; the doc comment above it is prose and can be wrong. If the two
disagree, the theorem wins and the comment is a bug.

**This spec is deliberately partial, and bounded by components.** It covers the
archive, not Erigon, and each module answers one component's question — see
`TRACEABILITY.md` § Component alignment, which also names the two modules that
do not yet. Storage and execution have requirements and an informal spec only,
in `spec/METADATA.md`, and that is a finished state rather than a gap: they are
not getting formal rules until someone decides there is time for them. Where a rule needs a fact another component owns, it names the fact
as an input — the tip is the whole of what `Retention` takes from execution, one
`Boundary` parameter — and
does not model the owner. If you are looking for the chain, the stage loop or
the datadir, they are not here and are not meant to be. Adding them is the
failure mode: a spec that followed its inputs to their owners would specify the
system and pin nothing.

**A boundary is a line a span may straddle.** `admit` tests `f < s.stop`, not
`f ≤ s.start`, and the difference is the whole of a file that crosses the
frontier. The looser test is the one retirement uses — it removes a file only
when all of it is below the cutoff — and a rule that tightened it would refuse
what retirement keeps. Expect the same shape wherever a frontier meets a span.

## Working in Lean here

The toolchain is pinned in `lean-toolchain` (4.36.0) and `lake build` must be
clean with no `sorry`.

`omega` does not see arithmetic facts through this spec's abbrevs when the
terms are structure projections — `s.start < f` in context, goal `¬ f ≤ s.start`,
and it reports "No usable constraints found". Both `Availability.lean` and
`Retention.lean` hit it. Use the named lemma instead: `Nat.not_le.mpr`,
`Nat.ne_of_lt`, `Nat.lt_of_lt_of_le`. Reach for `decide` on closed arithmetic
and `simp [defn, hypothesis]` on the rest.

Keep proofs trivial on purpose. The value here is the statement, not the
argument: a theorem whose proof needs work is usually a definition that should
have been simpler.

## Working in the Go

`spec/traced/` is generated — `go doc ./spec/traced` is the readable record,
and editing the file is pointless because the next `-godoc` run overwrites it.
`spectrace -record` refuses without a measurement, because recording with
nothing measured replaces every verdict with silence.

Nothing is written beside the code. The table is the structure, and the
generated `<pkg>/spec_claims.go` is how a row reaches the package it claims — a claim
that stops resolving is a compile error rather than a comment to re-read.
