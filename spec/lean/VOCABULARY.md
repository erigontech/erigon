# Vocabulary

Terms that carry more than one meaning in the archival work. The table says
which meaning this spec intends and when to qualify it. It is not a dictionary
of permitted words, and it does not forbid the ordinary meaning elsewhere.

The format is adapted from
[EthLib's `WRITING.md`](https://github.com/ethereum/EthLib/blob/main/WRITING.md),
which is CC0. The content is ours: their table disambiguates their ambiguities,
and listing theirs here would not help a reader of this spec.

Writing the table found three collisions. Two are with established Ethereum
usage, and one is inside Erigon itself.

## Terms this spec fixes

| Term | What this spec means | Qualify when necessary |
| --- | --- | --- |
| **canonical** | The quorum-agreed binding for a coordinate: a latched belief, subordinate to consensus | **Collides with ecosystem usage**, where canonical is the only encoding a decoder accepts (RLP, SSZ). Write "canonical encoding" for that. And never use it for a current tally — a binding **has quorum**; a coordinate **is canonical**. A binding can be canonical while its tally sits below the floor |
| **binding** | A coordinate together with the hash of a packaging of it | **Collides with ecosystem usage**: a language binding, or the binding property of a commitment scheme. Write "the bindings" for the former and "binding property" for the latter |
| **retire** | In the set lifecycle: begin destroying a superseded set | **Collides inside Erigon**, where `BlockRetire` and `[snapshots] retire blocks` mean *produce* block snapshot files. Opposite senses. Write "retire a set" for destruction and "dump" or "produce" for the Erigon path |
| **set** | A primary, the accessors built from its bytes, and the metainfo that hashes them, as one unit with one identity | Write "file set" where a mathematical set could be read |
| **generation** | One establishment of a set at a coordinate. Successive generations at one coordinate may hold different bytes | Not a fork and not a version number. A name does not determine its bytes; a generation does |
| **coordinate** | A file kind and the range it covers | Not a path, a filename or a version. One coordinate, many spellings |
| **quorum** | Loosely, the whole mechanism. Precisely, either the **floor** a tally must clear or the **roster** that forms the denominator | Write "the floor" or "the roster". "Quorum grew" is ambiguous between the two |
| **roster** | The agreed population a promotion is measured against | Not whoever is currently reachable. Changing it is a protocol act, the equivalent of a fork |
| **promotion** | A binding clearing the floor | Not the consumer's latch, which is *canonical*. Promotion is instantaneous and can be lost; canonical is remembered |
| **demotion** | Consensus reporting that the blocks a coordinate covers are orphaned, clearing its canonical answer | Not a node losing the ability to serve a set, which is the offer's business |
| **offer** | What this node says it can serve | One of two documents. The other is the **catalogue**, what the quorum agreed. Same representation, different subject |
| **catalogue** | The agreed contents of the whole chain, subdivided per file | See **offer**. A node's offer never decides the catalogue |
| **soundness** | The trust gaps `SOUNDNESS.md` lists | Also the soundness of Lean's kernel, which is gap C1. Refer to a gap by its identifier |
| **fork** | A protocol upgrade, or a branch of the chain consensus abandoned | A roster change is *described as* the equivalent of a fork; it is not one. Say "roster change" |

## Why the collisions matter

**canonical** was already the subject of a recorded contradiction: the settled
answers used it for both a current tally and a latched belief. Fixing the word
is most of fixing the contradiction, and the model now keeps `Ledger` and `View`
apart so the two cannot be confused in a proof.

**retire** is the one to watch in code review. A reader who knows the set
lifecycle will read `retire blocks` as destruction when it means production,
and a reader who knows Erigon will read the spec's `Retire` as production when
it means destruction. Nothing in either name warns them.
