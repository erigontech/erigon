# Vocabulary

Terms that carry more than one meaning in the archival work. The table says
which meaning this spec intends and when to qualify it. It is not a dictionary
of permitted words, and it does not forbid the ordinary meaning elsewhere.

The format is adapted from
[EthLib's `WRITING.md`](https://github.com/ethereum/EthLib/blob/main/WRITING.md),
which is CC0. The content is ours: their table disambiguates their ambiguities,
and listing theirs here would not help a reader of this spec.

Writing the table found one genuine collision — **binding**, with established
Ethereum usage. Two other terms, **canonical** and **retire**, are not
collisions but general words used consistently at two layers, where the fix is
to name what they range over. See [the two majorities](#the-two-majorities)
and [retiring at two layers](#retiring-at-two-layers).

## Terms this spec fixes

| Term | What this spec means | Qualify when necessary |
| --- | --- | --- |
| **canonical** | **Adopted by majority vote.** The word is general, so always say *what* was adopted and *by which population*: the canonical **chain** is adopted by consensus; a canonical **binding** is adopted by the issuer roster | Never use it for a current tally — a binding **has quorum**, a coordinate **is canonical**. A binding can be canonical while its tally sits below the floor, because adoption is remembered and a tally is not. A third, unrelated sense is the canonical **encoding** of RLP or SSZ, the only form a decoder accepts; that one is worth keeping away from the others |
| **binding** | A coordinate together with the hash of a packaging of it | **Collides with ecosystem usage**: a language binding, or the binding property of a commitment scheme. Write "the bindings" for the former and "binding property" for the latter |
| **retire** | **Take out of active service, because the data now lives elsewhere.** Another general word, used at two layers: Erigon retires *block data* out of the DB into a snapshot file, so the DB can be pruned; the set lifecycle retires a *superseded set*, whose files go because a merged set already holds the data | Name the object, and say what survives. "Retire blocks into snapshots" relocates data and keeps it; "retire a superseded set" removes files whose data is held elsewhere. Neither destroys data, which is why the same verb fits both |
| **set** | A primary, the accessors built from its bytes, and the metainfo that hashes them, as one unit with one identity | Write "file set" where a mathematical set could be read |
| **part** | A member on disk at a coordinate still being established. It exists, but belongs to nothing readable, and becomes a member only when the whole group is released in one step. Written as `<name>.unverified` by a local producer, since verification is what promotes it; the torrent client's own parts keep `<name>.part` | Not a piece of a file and not a shard. A part is a whole member of an incomplete set, which is why a suffix is the right shape and a partial file under a final name is not |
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

## The two majorities

Canonical means adopted by majority vote, and the archival work has two
majorities, one above the other:

| | Population | Decides |
| --- | --- | --- |
| Chain | validators, through consensus | which chain is canonical |
| Archive | the issuer roster | which **packaging** of that chain's history is canonical |

They are the same idea at two layers, which is why the archive's answer is
**subordinate** to the chain's. When consensus changes its mind, the blocks a
coordinate covers can stop being part of the canonical chain, and the archive's
answer for that coordinate must go with them — that is demotion, and it is why
the latch is deliberately not monotonic. A roster majority cannot outvote a
validator majority about what the chain is; it only decides how the agreed
chain's history is packaged and named.

That reading also settles the recorded contradiction rather than merely
renaming it. "Adopted" is a settled state, not a running count — so canonical
is the latched belief, and the instantaneous tally needs the other words. The
model keeps `Ledger` and `View` apart so a proof cannot confuse them.

## Retiring at two layers

`retire` follows the same pattern as `canonical`: a general word, used
consistently, that needs its object named.

| | What is retired | Where the data then lives | What is removed |
| --- | --- | --- | --- |
| Erigon | block data in the DB | a snapshot file | the DB rows, by the prune that follows |
| Set lifecycle | a superseded file set | the merged set that superseded it | that set's files |

Both are "the copy you were serving is no longer the one that matters", and in
neither does data go. An earlier draft of this table called them opposite
senses — production against destruction — which was wrong: Erigon's retire is
not production, it is relocation, and `// E3 need to keep db smaller: earlier
retire -> earlier prune` says so.

The care needed is therefore smaller than it looked, but not nothing. A reader
who sees `retire` without an object cannot tell which layer is meant, and the
answer to "does this remove files?" differs between them.
