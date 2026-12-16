# Spec terms to code, with level of support

Spec vocabulary is free to differ from the code's, **provided this table
exists**. Each row names a spec concept, where it lives in the implementation,
and how far the implementation goes.

## Levels

| Level | Means |
| --- | --- |
| **full** | implemented and used on the production path |
| **partial** | used on some paths and not others, or on one axis of two |
| **unwired** | implemented, but no production caller |
| **implicit** | the behaviour exists, but not as a named concept that can be reasoned about |
| **absent** | not present, and ours to build |
| **upstream** | specified here, but the mechanism needs a protocol feature that does not exist yet. Not schedulable — design for it, do not plan on it |

Every level below was checked on 2026-12-08 against
`feat/snapshot-flow-app-integration`. A row marked *unverified* is a reading
that has not been confirmed by grep, and should be treated as a question.

## Inner workflow — one node's file sets

| Spec concept | In the code | Level | Note |
| --- | --- | --- | --- |
| a type's constituents | `snapshot.Members`, `SetMember`, `SetRole` | **partial** | declared from the schema that produces the set, per entity - accounts carries a `.bt` and a `.kvei`, commitment a `.kvi`. The spec says **constituent** where the code says `SetMember`, and **constituent role** where it says `SetRole` |
| file set as the unit | `snapshot.Inventory`, `set.go` | **unwired** | all eleven verbs exist; **no production caller**. Actors are issued in `flow/orchestrator.go` and `ops/merge.go` and used only as a `ProducedBy` tag and a log key |
| Establish / Add / Publish | `Inventory.Establish`, `.AddMember`, `.PublishSet` | **unwired** | 0 callers each |
| Retire / Invalidate / Finish | `Inventory.Retire`, `.Invalidate`, `.FinishSet` | **unwired** | 0 callers each |
| hold a generation (R8) | `Inventory.OpenSet` / `.CloseSet`; separately the aggregator's visible-file generations | **partial** | the aggregator does bind readers to a visible set; `SetHold` itself has 0 callers |
| no rewrite under a reader (R7) | `Downloader` invalidation sweeps accessors with the primary | **partial** | correct where it runs; nothing stops a *producer* writing a name a reader holds |
| ownership of a coordinate | `dumpRange`: `ComingByDownload`, `publishedByManifest` | **partial** | retire asks about data names, the index builder asks about index names, **merge paths and `db/state` ask nothing** |
| part (a member written, not yet confirmed) | the torrent client's `<name>.part` via `UsePartFiles`; local producers have none - they write the final name | **partial** | one filler has it, the others do not. A producer part needs its own suffix, agreed as **`.unverified`**, because `.part` is swept by `provider_unwind_finalize` and stripped by `datadir/reset`, and `.tmp` is swept by the file scanners |
| verification as the promotion gate | `integrity.BlockEntryCounts` (entry counts, accessor against primary) | **partial** | the checks exist and run from `erigon seg integrity`; nothing yet gates a rename on them |
| atomic establish/destroy (R4/R5) | `setmodel` refuses 11 of 11 scenarios; `Inventory` likewise | **unwired** | holds in the model and in the `Inventory`; production does not go through either |

## Outer workflow — agreement across nodes

| Spec concept | In the code | Level | Note |
| --- | --- | --- | --- |
| catalogue | `CanonicalView`, `canonical_view.go` | **full** | tally keyed `{name, hash}`, promotion latched, state persisted by `MarshalState` / `RestoreState` |
| offer | `chain.v2.<enr-fp>.<gen>.toml` | **full** | generated from inventory, then atomic-set, servable and retention gates |
| has quorum (a tally) | `CanonicalView.quorum()`, `Observe` | **full** | denominator is the whole issuer population |
| multisig writer, so the write is the vote | — | **absent** | an m-of-n multisig over the issuers makes the postbox write carry its own quorum evidence, puts the roster and floor on chain, makes a roster change require the current threshold (`shrink_needs_the_old_floor` by construction), and keeps `source_id` stable across signer rotation so the anchor chain stays continuous. Cost: liveness becomes signature gathering |
| **roster** (agreed population) | — | **absent** | `issuers` is filled by whoever has been `Observe`d, so the denominator is **discovered, not agreed** |
| roster change as a protocol act | — | **absent** | nothing enacts, bounds or records a population change |
| canonical (latched, adopted) | `CanonicalView.promoted` | **full** | monotonic within a chain, persisted |
| demotion, subordinate to consensus | `Demote`, `DemoteByRewindPredicate`, one caller on `CanonicalHeadRewound` | **partial** | **block axis only**. The predicate returns false for state-domain files, whose step ranges need a step-to-block binding — and more deeply, a state coordinate does not name the chain that produced it, so the binding alone would not make the orphaned generation distinguishable by name |
| no tiebreak on a split vote | `promoted` requires the floor; no ordering consulted | **full** | |
| retirement rule (old set goes when the new has quorum) | — | **absent** | recorded as residual in the 2026-11-16 answers; now stated in `Quorum.lean` |
| **whole canonical set available from partial suppliers** | — | **absent** | the archive's defining property. Its correctness condition is coverage: the union of offers covers the catalogue with margin. Nothing computes that union, so a coordinate no reachable supplier holds is indistinguishable from one nobody asked for |
| coverage map (catalogue joined with offers, replication count per coordinate) | — | **absent** | what an availability floor would be checked against. It also needs to mark the **anchor-bearing** ranges, whose loss costs the record of which bindings were ever canonical and not merely their own contents |
| permanent record as a derived view over chain history | — | **absent** | anchored decisions are transactions, so they live in the history the archive already serves: the catalogue is replayable from it, and `MarshalState` is then a cache of a conclusion rather than the only copy. Needs the anchor first |
| anchors chained to the current revolving root | — | **absent** | each anchored root must commit to its predecessor, so one live entry authenticates the series behind it. This is what lets the series be fetched from the archive without trusting the archive: it supplies bytes, the live root proves them. Without it an archive could serve any set of old anchors unchallenged |
| availability | — | **absent** | no notion of how many nodes serve a coordinate, and no floor for it |
| promotion is latched and persisted | `CanonicalView.promoted`, `MarshalState` / `RestoreState`, one caller in `node/eth/backend.go` | **full** | and it is the **mechanism**, not an optimisation: a range is voted on while it is near the live tip, when almost every node holds it, so the catalogue is the accumulation of decisions each taken at maximum participation |
| the promotion record is portable and self-evidencing | — | **absent** | `MarshalState` writes local JSON, trusted because it is our own disk. A joining node cannot inherit it and check that the floor was met, so it must re-derive from current offers — which for old ranges no longer exist |
| writing and reading an anchor | — | **absent** | and **not upstream**: EIP-8272's contract "is an ordinary contract … not installed by the protocol at activation", so a write is a plain 64-byte call and a read is a storage read. Deployable today, roll-ups first, and forward compatible if the EIP's `source_id` and `entry_hash` derivations are used. An anchor inherits the security of the chain it is written to |
| verifying an anchor off chain | — | **absent** | free and not window-bound: `entry_hash` and `storage_key` are plain keccak256 of published strings, so a node recomputes them and compares against state it holds. The `RECENT_ROOT_USABLE_WINDOW` check lives in the contract's validation path, not in storage |
| frame-level `VERIFY` of an anchor | — | **upstream** | EIP-8272 recent roots: issuers as a root source, the root committing to a promotion, `(source_id, slot)` dating the decision, reorg handling inherited. Slot-indexed — `i = S mod RECENT_ROOT_LENGTH` — so frame-referenceability spans 8191 slots (~27h) while a sparse writer's entries survive until an index collision; neither is a dependable permanent record, hence the chaining. **Draft, requires EIP-8141 and EIP-7843** |
| alternate quorum for a breaking format change | — | **absent** | re-packaging old ranges produces new bindings for ranges that are no longer fresh, so the ordinary vote-at-the-tip mechanism cannot serve them. Nothing defines who votes when the population that would ordinarily vote has dispersed |
| one vote per issuer per coordinate, enforced in the tally | `CanonicalView.observed` keys `{name, hash}` → issuer, so one issuer counts toward **two** hashes for one name | **absent** | ours to build, and small: the counter can refuse an issuer's second binding for a coordinate it has already voted on. Each node counts independently, so this needs no protocol change. It discharges `disjoint_at_coord` for the tally without preventing an issuer from *signing* two |
| the same rule enforced at inclusion | — | **upstream** | EIP-8250 keyed nonces: a key derived from `(issuer, coordinate)` makes a second vote unincludable, which is stronger because it stops the signing too. **Draft, requires EIP-7928, 7976, 8037, 8038 and 8141** |
| a vote window | — | **implicit** | participation in a range falls monotonically as the chain advances and nodes prune, so a promotion must be gathered while the range is still widely held. Nothing names or bounds that window |
| attestation separable from residency | — | **absent** | `CanonicalValidator` feeds a peer's advertisement in as its vote, so **the vote is the offer** — a node cannot say "I hold this" without also saying "this is canonical". Secondary to the portable record above |

## Tiers

| Spec concept | In the code | Level | Note |
| --- | --- | --- | --- |
| hot to colder (demotion) | `BlockRetire` / `DumpBlocks`, then prune via `CanDeleteTo` | **full** | this is what Erigon calls retire |
| colder to hot (promotion) | `StateCache`, admitted under `ForbidVisibilityLowering` | **full in code, off under test** | `UseStateCache` defaults true; **every soak launcher sets `USE_STATE_CACHE=false`**, so the guard is not armed in the soak |
| invalidation cascades upward | `visibilityLoweringForbidden` panics if a cold frontier lowers | **partial** | it *detects* the violation; nothing invalidates already-promoted entries |
| remote tier as a fill source | downloader, web seeds, torrents | **full** | |
| remote tier as a **read** tier | — | **absent** | Otto is the work in progress. Its absence is why a local hole is fatal: with no level to descend to, the visibility logic must treat an incomplete domain as a cap rather than as latency, and six fixes to that logic live inside the constraint |
| sub-file range commitment | — | **absent** | `proof_root` is the state-trie root recorded inside a file, checked against a header's `stateRoot`: a state anchor, not a commitment over file content. Until one exists a sub-file read is correct but not canonical, which is why partial state fetching is planned in Otto first — not chain critical — and why the boundary against chain-critical use has to be a stated rule |
| a miss is not a value | — | **absent** | `readCodeSize` returns 0 for an absent account, which is what a codeless account returns. This is how the 2026-12-08 visibility collapse surfaced as an EIP-7002 consensus error |

## What the table says

Three clusters stand out, and they are the agenda rather than a complaint.

- **The inner workflow is specified, modelled and unwired.** That is one change,
  not many: route the producers through the verbs.
- **The outer workflow's population is discovered.** Agreement is implemented
  over a denominator nobody agreed, which is the gap `Roster.lean` describes.
- **And its votes are residency claims.** Because nodes are expected to be
  partial, a catalogue built from offers describes only what a majority holds
  now, which is why attestation has to be separable from residency.
- **Three things are simply absent** and are the next design work: a readable
  remote tier, a commitment at sub-file granularity, and a read path that can
  say "missing" instead of returning a zero.

The first of those is load-bearing for the others. A domain does not need to be
wholly readable, only available at the cost of latency — but with no level to
descend to, the implementation must insist on local completeness, which is why
the visibility rules carry so much weight and why so many fixes have landed in
them.
