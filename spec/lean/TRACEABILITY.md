# Traceability: spec rule → code → test

The README names four artefacts and calls the fourth "an observable event trace,
so a running implementation can be shown to match it, or not". This is the start
of it: one row per rule, saying where the rule lives, what implements it, and
whether that implementation actually runs.

## Rule IDs are the Lean declarations

A rule is named `<Module>.<declaration>` — `Quorum.mayAdvertise`,
`Ownership.owner`. No separate numbering, because a hand-kept ID space drifts
from the thing it names, and the end state reads these out of the Lean AST.

In Go, nothing is written beside the code. A row here names the declaration,
and the generator turns that row into a `<pkg>/spec_claims.go` declaration in the
implementing package, so a claim that stops resolving is a compile error.

## The column that is not in the upstream process

**Production entry** — the call path that reaches the implementation on a real
node, not in a test. It is here because of a defect this table was written in
response to: the content-root and residency producers were implemented,
correct, and covered by passing tests, yet ran on no real node, because their
only caller was a test-harness binding. The live manifest carried roots on 0 of
517 entries. A row naming the function would have been truthful and still
missed it.

So the lint this is heading for is two checks, not one: *is the rule
implemented*, and *is the implementation reachable from a production entry
point*. A rule whose Production entry column is empty is not covered.

## A forward ratchet, not a replacement

Full coverage is expected to take about a year, so for that whole period most
rules will have no implementation. A check that treated that as a failure would
be switched off in a week. This one is asymmetric instead:

- **A rule no code claims is a TODO.** It costs nothing to carry and is never
  fatal. The spec is meant to run ahead of the code.
- **A rule that had a claim and no longer has one is refused.** Someone read
  that rule against that code once; losing the reading with nothing recording
  its absence is the failure the table exists to prevent.

The unit is the rule, not the declaration. Which code carries a rule may change
freely - a rename, a move, a better home - and `Drift` reports the departure for
reading. Whether *any* code carries it may not: a rule losing its last claim is
a **retraction**.

`-record` is the step that enforces this, because the ledger is what a
retraction would be measured against. Affirming a tree that dropped a rule would
make the loss the new record and leave nothing to compare against afterwards, so
recording refuses. Retracting on purpose means removing the rule from the spec,
which is a visible edit to a Lean file rather than a silent one to a table.

## An unclaimed rule is an output, not only a shortfall

`TODO.md` counts a rule outstanding when no row in this table claims it. The
row is the claim, which is why it is the only thing counted: a second
mechanism, however convenient, means two answers to one question.

Read as a backlog, that count is work owed. But a rule holds as a
statement of intended behaviour whether or not any code satisfies it, so the
list is also something to hand out: a rule can be given to a track that is not
this one as its requirement. The spec reaching the code late is a property of
the process, not a gap in it.

That is what makes a recorded deviation cheap. Where a boundary under review
elsewhere forces code that does not meet a rule, the entry names the rule, and
the other track inherits it as scope rather than rediscovering it. The
concessions in the implementing plan are written that way on purpose.

## Levels come from MAPPING.md, not from here

`MAPPING.md` already answers "where does this concept live, and how far does the
implementation go", with levels defined on 2026-12-08: **full**, **partial**,
**unwired** ("implemented, but no production caller"), **implicit**, **absent**,
**upstream**. This file uses those words and does not invent its own.

That matters more than it sounds. The first draft of this file defined a
separate set — `live`, `unreachable`, `unspecified` — and a "production entry"
column, not noticing that `unwired` already *is* that column, with the same
definition, applied since the day before. Two vocabularies for one question is
the defect this file complains about elsewhere, committed here first. The
production-entry column stays because naming the entry point is more useful
than a level alone, but the level is the shared word.

The two files divide as: **MAPPING.md** maps spec *concepts* to code, and
**this file** maps proven *rules* — named Lean declarations — to code, and
carries the check that the names still resolve.

## The check that runs

`spec/trace` asserts that every rule this table names is a declaration the Lean
spec actually makes, and that every declaration a row names is in the tree.
Rename a theorem and the row stops resolving; rename the Go declaration and the
generated `<pkg>/spec_claims.go` stops compiling.

The first iteration put the claim in a comment beside the code instead. A
comment has no structural standing: nothing stops one drifting from the code it
sits beside, and a claim that compiles, passes every check and records nothing
is worse than no claim at all. The structure is this table and the ledger beside
it.

What resolving does not catch is code that drifted from a rule while the mapping
stayed put. That is what the hash is for - and even then, exercised is not
correct.

### What the check now covers

Two things fail a test rather than rotting: a path or design-section citation
that does not resolve, and **a rule this table names that does not exist**. The
second was the hole: the header says rule IDs are the Lean declarations, and
nothing enforced it here, so twelve rows named a rule by its bare declaration
where no mechanical reader could resolve it. Those are qualified now, and
`TestEveryRuleTheTableNamesExists` keeps them that way.

Rule coverage as measured, not recalled: 33 of the 54 rules are named by this
table with a qualified ID. `Admission` is complete at 19 of 19 because it was
built under this process; the four modules that predate it are mostly untraced
- `Quorum` 8 rules absent, `Ownership` 7, `Roster` all 4, `Residency` 2. That
`Roster` has no rows is the sharpest of those, since `Roster.lean` names the
defect the admission design resolves.

## The driver

`go run ./spec/trace/cmd/spectrace -root . -cover cover.out`.

**The table is the structure.** Each row names the Go declaration that carries
its rules, and the driver resolves that name against the AST: a row naming code
that is not there fails.

**Change detection.** Each claim records the hash of its declaration's code,
taken from the printed AST with comments stripped and whitespace normalised. A
reworded doc comment or a reflow is not a change; a rewritten body is. That
closes the gap resolving alone could not: code can be rewritten under a standing
claim without anyone re-reading the rule, and from then on the row is folklore.
A changed hash voids the evidence recorded beside it.

**What the evidence is.** With a coverage profile, each claim records
`exercised`, `untested` or `unmeasured`. `-retest` goes further and answers the
question itself: for the packages whose claims drifted it runs the tests,
reports failures, and re-measures from the fresh profile. A changed
implementation raises one question - does a test still run this code, and does
it pass - and that is cheaper to answer than to ask.

| Finding | Fails | Means |
|---|---|---|
| table names absent code | yes, at **compile** time | the row's Go declaration does not exist |
| tests fail | yes | from `-retest`, for a package whose claim drifted |
| drifted | yes | hash, rules or evidence differ from the ledger |
| untested | yes | no test runs the code the row claims |
| dangling reference | yes | a row names a rule no Lean module declares |
| unmeasured | no | the profile cannot speak for it |
| unclaimed rule | no | no row names it; written to `TODO.md` by `-todo` |
| moved claim | no | advisory: the rule is claimed by another declaration now |

## Names are a build failure; evidence is a test failure

A check that fails a test is easy to not run. So the **name** half of this table
is also generated as Go: `-assert` writes a `<pkg>/spec_claims.go` into each package
holding claims, one reference per claimed declaration —

```go
var _ = firstTxNumOfStep
var _ = (*DomainRoTx).getLatest
```

The file sits in the claimed code's **own** package, which is what makes it
work: most claims name unexported declarations, and nothing outside the package
can refer to them. Rename or delete one and `go build ./...` fails at the
reference, before any test runs.

What cannot be moved to the compiler is everything that is not a name. Whether a
test runs the code, and whether the code has been rewritten under a standing
claim, are measurements of behaviour and of history; no reference can check
either, and they stay in the ledger and the drift report. The split is worth
stating because it bounds what a green build means here: **a green build says
the names still resolve, not that the claims still hold.**

Two limits. A **generic** declaration has no reference that compiles without
inventing an instantiation, so those are reported as unassertable rather than
faked — the table and the ledger still carry them. And the references are a
second copy of the name half, so they are generated, never hand-edited; a test
fails when the checked-in copy drifts from what the driver would write.

`spec/lean/implementations.json` is the ledger: one entry per claimed
declaration, with its rules, hash and evidence. `-record` rewrites it,
which is the act of saying the translations still hold - so it is a deliberate
step, not something the driver does on its own. A test fails while the
checked-in ledger and the tree disagree.

An unclaimed rule does not fail, by design: an unimplemented rule is a known
gap, and a build that went red for one would make the honest move - naming the
gap - the expensive one. `-todo` writes the gap list instead, and a test fails
when the checked-in copy drifts from what the driver would write, so a rename
cannot leave a phantom gap behind.

The unmeasured row exists because the driver's first real run produced findings
that were artefacts of the measurement, not of the code. Coverage counts
statements, so a claim on a `const` or a requirement value can never be
reached; a file outside the run's `-coverpkg` scope is absent from the profile,
which is silence rather than evidence of absence; and a profile is read by
line, so one taken before an edit describes nothing at the declaration's new
position. Reading any of the three as a violation drives the wrong fix -
adding a test to reach a constant, or chasing a test that already exists.

The third is worth naming because the hash is deliberately blind to comments: a
reworded doc comment shifts every line below it without changing a single
hash, which is correct for the claim and fatal for a profile taken beforehand.
So a declaration the profile does not describe is unmeasured, and `-retest`,
which generates the profile as it runs, is what settles the question.

### What the structural check found on its first run

Three rows that nothing had checked for weeks:

* `db/downloader/residency_view.go` `Holders` - the declaration is a method,
  `ResidencyView.Holders`, and the row named it unqualified. Nothing resolved
  it; nothing noticed.
* `node/components/snapshotauth/scid/didurl.go` `KeyFragment` and
  `State.AuthorityByFragment` - both deleted when the keyid model replaced the
  content-addressed one. The row went on claiming them.

The second is the case for doing this at all: the rule changed, the code
changed with it, and the table kept asserting a mapping to functions that no
longer existed. Both rows are corrected.

## Practices taken from Lean-to-Go work elsewhere

Three, with what we did about each:

* **A claim is worth what CI checks about it.** Hand-maintained traceability
  tables rot silently. Taken: the resolution tests plus the driver's non-zero
  exit, so a rename breaks a build rather than a reader's trust.
* **Share the inputs, not just the statements.** The strong version of this is a
  differential test where one side enumerates the cases and the other runs
  them, so drift fails. `spec/scenario` is half of it: the matrix and the
  outcomes are written in Go, so Lean and Go can still disagree without anyone
  noticing. Generating the matrix from the Lean definitions is the next step,
  not something we have.
* **A property that cannot fail against a plausible wrong implementation proves
  nothing.** Taken as a habit: mutate the implementation and watch the new test
  go red before trusting it. Done for the undefined-outcome check in
  `spec/scenario`.

The limit worth stating plainly: Lean's kernel guarantees the statement, never
its correspondence to the Go. Tags, coverage and scenario agreement are three
independent pieces of evidence for that correspondence; none of them is a
proof of it.

## The inner layer already had traceability, with two heads

`Archival/Ownership.lean` is not the only model of the set lifecycle.
`node/components/storage/snapshot/setmodel` is a second one — "an oracle, not
an implementation", importing nothing from the component so it cannot inherit
what the component does — with conformance tests in three packages
(`node/components/storage/snapshot`, `db/state`, `db/snapshotsync`) driving
production code against it. That is a stronger mechanism than this table.

The gap is that the two models name their rules differently and **nothing
checks they correspond**:

| The oracle's constant | Lean cites |
|---|---|
| `ReqMembershipDeclared` = `membership-declared-once` | — |
| `ReqMetainfoIsMember` = `metainfo-is-a-member` | — |
| `ReqAtomicEstablish` = `atomic-establish` | — |
| `ReqAtomicDestroy` = `atomic-destroy` | — |
| `ReqNoBirthDuringDeath` = `no-birth-during-death` | — |
| `ReqNoRewriteUnderRead` = `no-rewrite-under-reader` | `Ownership.rewrite_needs_no_reader` (R7) |
| `ReqGenerationBinding` = `generation-binding` | — |
| `ReqActorOwnsVerb` = `actor-owns-the-verb` | `owner`, `Ownership.owner_unique` (R9) |

Only two rows are filled, and only because those two were unambiguous on
reading. The rest are left blank rather than matched by the similarity of their
English, which is how a wrong row gets in. Two proven models of one subject
that cannot be shown to agree are worth less than one, so closing this is
worth more than mapping further `Quorum` rows.

## Archival.Quorum

| Rule | Design | Go | Production entry | Level |
|---|---|---|---|---|
| `Quorum.floorFor` | `VOCABULARY.md` § The two majorities | `db/snapshotsync/canonical_view.go` `CanonicalView.quorum` | `NewCanonicalView` ← `node/eth/backend.go` | **full** |
| `Quorum.learn` | `ANCHORING.md` § The catalogue is incremental | `db/snapshotsync/canonical_view.go` `CanonicalView.Observe` | `manifest_exchange` consumer gate | **full** |
| `Quorum.hasQuorum` | `AVAILABILITY.md` § Availability is a different axis | `db/snapshotsync/canonical_view.go` `CanonicalView.IsCanonical` | storage flow canonical oracle | **full** |
| `Quorum.demote` | `AVAILABILITY.md` § Availability is a different axis | `db/snapshotsync/canonical_view.go` `CanonicalView.Demote` | unwind path | **full** |
| `Quorum.offer_does_not_confer_quorum` | `AVAILABILITY.md` § Nodes are partial | `node/components/manifest_exchange/consumer_gate.go` `CanonicalValidator` | `Provider.SetCanonicalValidator` ← `node/eth/backend.go` | **partial** |
| `Quorum.OfferEntry`, `Quorum.hasQuorumB`, `Quorum.votedFor`, `Quorum.keepCanonical`, `Quorum.offerFetchable`, `Quorum.a_transitional_entry_is_not_voted_for`, `Quorum.the_catalogue_must_not_narrow_the_offer`, `Quorum.fetchable_still_refuses_an_unvouched_entry`, `Quorum.a_canonical_entry_survives_either_filter`, `Quorum.offerFetchableFrom`, `Quorum.a_transitional_entry_needs_a_verified_issuer` | `AVAILABILITY.md` § The catalogue does not narrow the offer | `node/components/manifest_exchange/consumer_gate.go` `transitionalOffer`, `CanonicalValidator` | `Provider.SetCanonicalValidator` ← `node/eth/backend.go` | **full** |
| `Quorum.mayAdvertise` | `AVAILABILITY.md` § Nodes are partial | `db/downloader/chaintoml_v2_servable_filter.go` `FilterManifestByServable` | publish round | **full** |
| `Quorum.ProofClaim`, `Quorum.HeaderRoots`, `Quorum.denies`, `Quorum.contradicts`, `Quorum.contradictsAnyRoot`, `Quorum.a_header_denies_only_a_root_it_records`, `Quorum.a_header_this_node_lacks_denies_nothing`, `Quorum.a_placed_root_the_header_denies_is_refused`, `Quorum.an_entry_recording_no_root_is_never_refused` | `CACHING.md` § Only the commitment binds state to a chain position | `db/downloader/chaintoml_v2.go` `anchorContradictsChain` | `AnchorValidator` ← `node/eth/backend.go` | **full** |
| `Quorum.CommitmentRecord`, `Quorum.claimOf`, `Quorum.a_record_without_its_blocks_end_is_unplaced`, `Quorum.a_record_short_of_its_blocks_end_is_unplaced`, `Quorum.a_record_at_its_blocks_end_is_placed` | `CACHING.md` § Only the commitment binds state to a chain position | `db/integrity/commitment_integrity.go` `CommitmentRootInfo.PartialBlock` | `extractBootstrapCommitmentAnchors` ← `node/components/storage/provider.go` | **full** |

`offer_does_not_confer_quorum` is **partial**, not full, and the demotion is the
point of citing the design. The theorem holds of the code at the line it is
tagged — a short tally is not quorum — but `AVAILABILITY.md` § Nodes are partial
shows the surrounding path defeats its purpose: `CanonicalValidator` votes the
advertisement itself, so the offer does not *confer* quorum yet every vote *is*
an offer. A rule can be locally satisfied and globally undone, and only the
prose caught it.

Section 4c's model is cleaner than the code it claims, in one way worth naming.
`claimOf` reads the block's end as an `Option`, so "never read" is a state of
its own; `CommitmentRootInfo` carries a bare `BlockMaxTxNum` and spells that
state as zero. The rule holds of both, and the sentinel is safe because txnum
zero is genesis alone — but a model that cannot express the absent case is the
reason the absent case answered *aligned* for as long as it did, and a reader
checking the rule against the code has to supply that step.

Unmapped in this increment: `Quorum.strictMajority`, `Quorum.at_most_one_quorum_per_coord`,
`Quorum.split_vote_promotes_nothing`, `mayRetire`, `Quorum.held_set_survives_a_transition`,
`Quorum.no_retirement_without_quorum`, `floorAtHighWater`,
`Quorum.high_water_blocks_shrink_promotion`, `Quorum.below_minimum_promotes_nothing`,
`Quorum.only_a_reorg_clears_a_canonical_answer`, and all of `Ownership` and `Roster`.
Unmapped means nobody has checked, not that it is absent.

## The distribution format has no Lean home

Implemented, tested and on the production path, with no rule to check it
against — so the gap is in the model, not the code. Carriage is the first part
of it to get rules: `Lookup`'s § Carriage says why an extension travels in its
own document, and the row above records it. Spec completeness is the
bar, so these are listed as omissions. "No rule" is not one of MAPPING.md's
levels because it is a statement about the spec side; the level column says how
the code stands.

Prose: `docs/plans/20261205-snapshot-distribution-and-manifest.md`.

| Subject | Prose § | Go | Level |
|---|---|---|---|
| Content root (SHA-256, 16 KiB blocks, zero-padded leaves) | §4 | `node/components/storage/snapshot/content_root.go` | **full** |
| A voted field needs its `(name, root)` key | §6 | `db/downloader/chaintoml_v2_identity_validate.go` | **full** |
| Chain anchor checked against our own chain | §7 | `node/components/manifest_exchange/anchors.go` | **full** |
| Residency: highest seq wins per issuer | §12 | `db/downloader/residency_view.go` | **full** |

## Composition

| Rules | Doc | Go | Evidence | Coverage |
|---|---|---|---|---|
| `Faculties.Faculty`, `Faculties.Built`, `Faculties.Member`, `Faculties.confers`, `Faculties.reports`, `Faculties.disagrees`, `Faculties.holders`, `Faculties.registration_confers_no_faculty`, `Faculties.a_named_hand_built_member_never_reports`, `Faculties.one_hand_built_member_leaves_the_switch_short`, `Faculties.framework_building_every_member_answers_every_name`, `Faculties.a_shared_id_answers_for_neither`, `Faculties.distinct_ids_answer_exactly_one` | `COMPOSITION.md` § Registration confers nothing | `node/nodebuilder/builder.go` `New`, `Builder.Registered`, `Registered` | `nodebuilder.New` ← `backend.New` at node start | **partial** |

`either_side_repairs_the_disagreement` stays unclaimed: the registry implements
one repair, and the rule is about there being two.

## Component alignment

A spec module is bounded by a component, so a module's Go column should stay
inside one. Where the modules stand against that today:

| Module | Component | |
|---|---|---|
| `Admission` | `node/components/snapshotauth` | aligned |
| `Availability` | `db/state` | aligned |
| `Ownership` | `node/components/storage` | aligned |
| `Residency` | `db/downloader` | aligned |
| `Retention` | `db/state` **+ `execution/stagedsync`** | crosses two |
| `Quorum` | `db/snapshotsync` **+ `db/downloader` + `node/components/manifest_exchange`** | crosses three |
| `Roster` | — | no code yet |
| `Reclamation` | `node/components/storage` | aligned |
| `Coordinates` | `db/state` **+ `db/kv`** | crosses two |

The two misalignments are work, not notes. `Retention` claims
`historyRetireCutoffs`, which lives in execution because the policy is applied
to a stage's progress — so either that rule belongs to an execution-bounded
module and `Retention` names the frontier at its boundary as it already names
the tip, or the policy function belongs on the storage side and the stage only
supplies the tip. `Quorum` spreads over three components because it mixes
counting votes with deciding what to serve, which are two questions.

Neither is resolved here. Recording them is how the boundary rule gets applied
to the set that predates it rather than only to what comes next.

Two components have no spec at all and are not getting formal rules yet:
**storage** and **execution**. `spec/METADATA.md` is their requirements and
informal spec, and stops there on purpose.

## Archival.Availability

The newest module, and the only one written from a production failure rather
than from a design doc. Soak cycle-006 leg M stopped the readable view 18 steps
below the files, named the wrong list as the cause, and then rejected a valid
block because the commitment it computed from that view disagreed with the
block's own root. Each of those is now a rule.

A list the cap admits and nothing in it can show used to stop the whole view
at nothing. The span that file covers is the only one the list cannot answer
for, so the view now stops at that file's start: a file still being written,
fetched or indexed is in exactly this state, and on a node whose only member
above the frontier is the one that just landed, stopping at nothing refuses
every read until the build finishes.

| Rule | Design | Go | Production entry | Level |
|---|---|---|---|---|
| `Availability.covers`, `Availability.verdictAt`, `Availability.an_arriving_member_clear_of_the_coordinate_does_not_change_the_verdict`, `Availability.an_arriving_member_covering_the_coordinate_is_unreadable` | `AVAILABILITY.md` § A verdict is about a coordinate | *unimplemented — no Go decl answers per coordinate yet* | — | **rule only** |
| `Availability.a_level_answers_below_the_span_it_cannot_show` | `AVAILABILITY.md` § A verdict is about a coordinate | `db/state/aggregator.go` `Aggregator.recalcVisibleFiles` | every file-change notification | **full** |
| `Availability.the_cause_is_the_level_that_lowers_the_starting_cap` | `AVAILABILITY.md` § A level answers three things | `db/state/aggregator.go` `Aggregator.recalcVisibleFiles` | every file-change notification | **full** |
| `Availability.gapAfter`, `Availability.a_gap_is_named_by_the_absent_range`, `Availability.a_contiguous_listing_names_no_gap` | `AVAILABILITY.md` § A consequence is not a cause | `db/state/dirty_files.go` `gapReport`, `visibilityRefusal` | `calcVisibleFiles` ← every file-change notification | **full** |
| `Availability.settle`, `Availability.waiting_resolves_an_arriving_member`, `Availability.waiting_does_not_resolve_a_hole` | `AVAILABILITY.md` § A level answers three things | `db/state/aggregator.go` `AggregatorRoTx.CheckFilesDBGap`, `node/components/storage/index_builder.go` `asPause`, `execution/execmodule/exec_module.go` `isSelfRepairingDatadir` | `SpawnExecuteBlocksStage` ← staged sync, `BuildMissedIndices` ← the storage lifecycle driver | **full** |
| `Availability.an_unreadable_level_faults_rather_than_rejects` | `AVAILABILITY.md` § A level answers three things | `db/state/aggregator.go` `Aggregator.CheckExecutable` | `SpawnExecuteBlocksStage` ← staged sync | **full** |
| `Availability.Supply`, `Availability.supplyAnswer`, `Availability.an_unread_catalogue_is_not_an_empty_one`, `Availability.an_unread_catalogue_faults_rather_than_rejects` | `AVAILABILITY.md` § A level answers three things | `node/components/storage/provider_unwind_history_ensure.go` `historyGapError` | `ensureHistoryForUnwindWalk` ← `Provider.Unwind` ← `SetHead` | **full** |
| `Lookup.Reacquisition`, `Lookup.reacquire`, `Lookup.a_wanted_range_below_the_unwind_is_refetched`, `Lookup.a_wanted_range_above_the_unwind_is_rebuilt`, `Lookup.an_unwanted_range_is_withdrawn`, `Lookup.the_replay_span_is_rebuilt_whatever_retention_wants`, `Lookup.reacquireRange`, `Lookup.a_range_containing_the_cut_is_rebuilt`, `Lookup.only_a_range_wholly_below_the_cut_is_refetched`, `Lookup.the_first_coordinate_misreads_a_straddling_range`, `Lookup.retentionFloor`, `Lookup.an_unwind_lowers_the_retention_floor` | `LOOKUP.md` § Extension disposition | `node/components/storage/provider_unwind_reacquire.go` `reacquisitionFor`; `node/components/storage/provider_unwind_state_plan.go` `coalesceRefills`; `node/eth/backend.go` `Ethereum.produceRefillRange` | `Provider.FinalizeUnwind` ← asks for the range the cut owes; the refetch half is still unrequested | **partial** |
| `Lookup.cutStands`, `Lookup.fetchesUnderACut`, `Lookup.a_range_past_a_standing_cut_is_not_fetched`, `Lookup.retention_does_not_lift_the_cut`, `Lookup.the_cut_stops_bounding_once_the_replay_reaches_it` | `LOOKUP.md` § Extension disposition | `node/components/storage/flow/orchestrator.go` `Orchestrator.DisownAbove`, `Orchestrator.aboveTheCut`, `Orchestrator.Wants`; `node/components/storage/provider_unwind_reacquire.go` `namesAPeerMaySupply` | `Provider.FinalizeUnwind` ← `SetHead`; `Orchestrator.requestGapsFor` ← every peer manifest | **full** |
| `Lookup.retains`, `Lookup.the_admitting_answer_does_not_keep_a_range` | `LOOKUP.md` § Obtainability is the acquisition's answer | `node/components/storage/flow/orchestrator.go` `Orchestrator.Unwanted`; `node/components/storage/lifecycle/withdraw.go` `Driver.withdrawUnretained` | `Driver.Sweep` ← the storage lifecycle driver's own clock | **full** |
| `Lookup.Command`, `Lookup.commandCovers`, `Lookup.the_unnarrowed_grant_confers_every_extension`, `Lookup.an_extension_grant_does_not_confer_the_core`, `Lookup.a_grant_of_one_extension_does_not_confer_another`, `Lookup.commandFor`, `Lookup.a_grant_cannot_name_one_type_of_a_namespace`, `Lookup.a_namespace_grant_confers_its_types` | `LOOKUP.md` § Extension disposition | `node/components/snapshotauth/authority.go` `CommandAdvertiseNamespace`, `CommandAttestNamespace`; `node/components/snapshotauth/ucan/command.go` `CommandCovers` | `CommandCovers` ← every delegation check; the namespace narrowings have no production caller yet | **unwired** |
| `Lookup.Section`, `Lookup.Document`, `Lookup.Readable`, `Lookup.readWith`, `Lookup.an_unknown_section_rejects_the_whole_document`, `Lookup.a_core_document_reads_without_the_extension`, `Lookup.an_extension_in_the_core_document_breaks_the_core_reader`, `Lookup.documentFor`, `Lookup.the_namespace_names_the_document`, `Lookup.two_namespaces_do_not_share_a_document`, `Lookup.Qualified`, `Lookup.types_of_one_namespace_share_a_document`, `Lookup.Source`, `Lookup.reachesSource`, `Lookup.a_namespace_that_reads_itself_never_reaches_a_source`, `Lookup.a_cycle_of_two_never_reaches_a_source`, `Lookup.a_source_is_reached_in_one_step`, `Lookup.Core`, `Lookup.Recourse`, `Lookup.recourse`, `Lookup.a_core_namespace_fails_rather_than_narrowing`, `Lookup.only_an_optional_namespace_may_be_disabled`, `Lookup.rangeSurvives`, `Lookup.a_resolution_that_does_not_restore_drops_what_a_refusal_keeps`, `Lookup.an_optional_namespace_loses_the_range_either_way`, `Lookup.releasing_a_source_strands_what_reads_it`, `Lookup.a_cycle_in_one_branch_never_reaches_a_source`, `Lookup.a_source_reached_by_two_paths_still_reaches`, `Lookup.Window`, `Lookup.offerStands`, `Lookup.an_offer_without_a_window_never_lapses`, `Lookup.a_window_stands_exactly_until_its_deadline`, `Lookup.a_lapsed_window_withdraws_the_supplier_not_the_catalogue`, `Lookup.a_lapse_that_reaches_the_catalogue_answers_absent` | `LOOKUP.md` § Extension disposition | `db/downloader/chaintoml_extension.go` `ExtensionToml`, `ParseExtensionToml`, `ChainExtensionFileName`, `ExtensionToml.OfferStands`; `node/components/storage/snapshot/extension_path.go` `Qualified`, `Core`, `Registration`, `Registration.qualify`, `buildRegistry`, `QualifyType`, `NamespaceForName`, `SourcesOf`, `validatedSources`, `requireEveryExtensionDeclaresASource`, `requireCoreReadsCoreOnly`, `WithReaders`, `withReadersIn`; `node/components/storage/snapshot/disposition.go` `Inventory.Advertises`; `node/components/storage/provider_unwind_state_plan.go` `resolveUnwindAction`, `namespacesToDisable` | `Provider.Unwind` ← `SetHead` mode B asks the registry for the recourse; nothing produces or reads an extension document yet | **partial** |
| `Availability.readable`, `Availability.a_member_below_the_frontier_is_refused` | `AVAILABILITY.md` § A level answers three things | `db/state/inverted_index.go` `admittedAbove` | every file-change notification | **full** |
| `Availability.coverageFrom`, `Availability.remnants`, `Availability.a_gap_below_the_frontier_does_not_stop_the_reader`, `Availability.a_listing_entirely_below_the_frontier_reaches_it`, `Availability.a_gap_spanning_the_frontier_is_a_hole`, `Availability.a_listing_that_never_reached_the_frontier_is_behind`, `Availability.a_gap_above_the_frontier_still_holes` | `AVAILABILITY.md` § A level answers three things | `db/state/history.go` `coverageEndFrom`, `db/state/aggregator.go` `Aggregator.recalcVisibleFiles`, `Aggregator.CheckExecutable` | every file-change notification, `HistoryRoTx.checkFilesDBGap` ← startup, `SpawnExecuteBlocksStage` ← stage loop | **full** |

## Archival.Lookup

Availability states what one level may answer about a listing it has. This
states the complement: what an acquisition may conclude when the levels it can
reach do not hold what it needs. Written from soak cycle-003 leg M, where a
mode-B unwind reported a history gap as a fact about the data while a reachable
peer was advertising the very file — the classifier that selected candidates
keyed on the `history/` subdirectory, which a peer's advertisement never
carries, so the peer-fill branch could not match whatever any peer offered.

| Rule | Design | Go | Production entry | Level |
|---|---|---|---|---|
| `Lookup.offered`, `Lookup.holds`, `Lookup.the_union_covers_what_no_single_supplier_does`, `Lookup.reaching_a_supplier_that_offers_it_answers_value` | `LOOKUP.md` § Coverage: the union of what you can reach | `node/components/storage/provider_unwind_history_ensure.go` `itemsForHoles`, `isHistoryOrIdxOrAccessor` | `Provider.Unwind` ← `SetHead` mode B | **full** |
| `Lookup.offerOf`, `Lookup.coveredByOffer`, `Lookup.coveredBySpelling`, `Lookup.placed`, `Lookup.deciding_coverage_on_the_spelling_can_miss_an_offer`, `Lookup.the_offer_does_not_depend_on_the_spelling`, `Lookup.placing_preserves_the_offer`, `Lookup.placing_is_idempotent` | `LOOKUP.md` § Coverage: the union of what you can reach | `node/components/storage/provider_unwind_history_ensure.go` `itemsForHoles`, `isHistoryOrIdxOrAccessor` | `Provider.Unwind` ← `SetHead` mode B | **full** |
| `Lookup.placing_at_the_boundary_makes_the_checks_agree` | `LOOKUP.md` § Identity and location | `node/components/storage/snapshot/inventory.go` `fileKey`, `replaceOrAppend` | `Inventory.AddFile` ← disk scan, bootstrap, the retire wire | **full** |
| `Lookup.placed`, `Lookup.placing_is_idempotent`, `Lookup.the_offer_does_not_depend_on_the_spelling` | `LOOKUP.md` § Identity and location | `db/snapshotsync/canonical_view.go` `canonicalName`, `CanonicalView.Observe`, `CanonicalView.IsCanonical`, `CanonicalSlot`; `db/snapshotsync/validate_advertisement.go` `ValidateAdvertisement` | `CanonicalValidator` ← peer manifest ingress | **full** |
| `Lookup.accounts`, `Lookup.a_total_layout_makes_the_identity_determine_the_location`, `Lookup.an_unplaced_name_does_not_determine_its_location`, `Lookup.a_shared_feature_cannot_decide_the_tree` | `LOOKUP.md` § Identity and location | `node/components/storage/snapshot/metadata.go` `SubdirForName`, `isConsensusStateName` | `RelPathForName` / `PathForName` ← stat, seed, download request, delete | **full** |
| `Lookup.gatePasses`, `Lookup.a_gate_wider_than_its_fill_refuses_what_it_alone_names`, `Lookup.one_set_lets_the_fill_satisfy_the_gate` | `LOOKUP.md` § Coverage: the union of what you can reach | `node/components/storage/provider_unwind_history_ensure.go` `findContiguityHoles` | `Provider.Unwind` ← `SetHead` mode B | **full** |
| `Lookup.derivedFromLayout`, `Lookup.the_layout_is_its_own_axis`, `Lookup.an_axis_read_off_the_registry_splits_one_tree` | `LOOKUP.md` § Identity and location | `node/components/storage/snapshot/metadata.go` `isStateTreeName`, `PopulateFromName`; `node/components/storage/lifecycle/validation.go` `BuildOnBatchValidationWithHook` | `Inventory.AddFile` ← disk scan, bootstrap, the manifest converter; `OnIndexing` ← the lifecycle sweep | **full** |
| `Lookup.independentOfResidency`, `Lookup.a_naming_read_off_the_name_ignores_residency`, `Lookup.naming_from_residency_unnames_an_absent_type` | `LOOKUP.md` § Identity and location | `node/components/storage/snapshot/metadata.go` `DomainForName`, `domainFromTypeString`; `node/components/manifest_exchange/convert.go` `v2ToPeerManifest`; `node/components/storage/provider_unwind_state_plan.go` `resolveUnwindAction` | `Provider.Unwind` ← `SetHead` mode B; the manifest converter | **full** |
| `Lookup.coveredNow`, `Lookup.a_stale_holding_does_not_cover_itself`, `Lookup.a_settled_holding_still_covers` | `LOOKUP.md` § Coverage: the union of what you can reach | `node/components/storage/flow/atomic_set.go` `staleCoordinates`; `node/components/storage/flow/orchestrator.go` `Orchestrator.requestGapsFor` | `PeerManifestReceived` → `DownloadRequested` | **full** |
| `Lookup.acquisition`, `Lookup.a_coordinate_no_reachable_supplier_offers_is_unreadable`, `Lookup.unreachability_never_answers_absent`, `Lookup.absent_means_the_catalogue_does_not_name_it` | `LOOKUP.md` § Coverage: the union of what you can reach | `node/components/storage/provider_unwind_history_ensure.go` `Provider.availableFiles`; `node/components/storage/flow/orchestrator.go` `Orchestrator.CatalogueEntries`, `Orchestrator.SetCatalogue` | `Provider.Unwind` ← `SetHead` mode B | **partial** |
| `Lookup.Near`, `Lookup.nearCovers`, `Lookup.nearCoversByRecord`, `Lookup.descend`, `Lookup.the_first_record_is_not_the_coverage_start`, `Lookup.descending_past_a_covering_level_loses_its_answer`, `Lookup.a_record_at_the_start_makes_the_checks_agree`, `Lookup.nearCoversRange`, `Lookup.recordedIn`, `Lookup.a_covered_range_may_hold_no_record` | `LOOKUP.md` § A level covers a range, not its first record | `node/components/storage/provider_unwind_history_ensure.go` `historyCoverage`, `walkDomainHistoryStart`, `walkNeedsHistoryFiles`, `walkStateDomains`; `node/components/storage/provider_unwind_conditions.go` `unwindConditions`, `historyProbe`; `db/state/domain.go` `DomainRoTx.HistoryCoverageStart`, `DomainRoTx.HistoryCoverageEnd`; `db/kv/state_history.go` `RequireStateHistory`, `StateHistoryProbe` | `Provider.Unwind` ← `SetHead` mode B | **full** |
| `Lookup.Windows`, `Lookup.a_node_may_hold_past_what_it_offers`, `Lookup.one_window_is_a_legal_disposition`, `Lookup.a_private_holding_is_an_advertise_horizon_of_zero` | `LOOKUP.md` § Extension disposition: four questions, not one flag | `node/components/storage/snapshot/disposition.go` `Disposition`, `DefaultDisposition`, `Inventory.AdvertisesNamespace`, `Inventory.Advertises`; `db/downloader/chaintoml_v2.go` `GenerateV2` | `RollingV2Publisher.Publish` ← the publisher sweep | **partial** |
| `Lookup.readAnswer`, `Lookup.a_disposition_never_answers_absent`, `Lookup.a_private_holding_still_reads` | `LOOKUP.md` § Extension disposition: four questions, not one flag | `db/kv/kv_interface.go` `ErrDomainUnreadable`; `db/state/domain.go` `DomainRoTx.GetLatestValSize`, `DomainRoTx.GetAsOf`, `DomainRoTx.getLatest`; `db/state/execctx/domain_shared.go` `SharedDomains.resolvePrevVal` | `TemporalTx.GetLatest` / `GetAsOf` ← the RPC and execution state readers | **full** |
| `Lookup.Attestation`, `Lookup.ContentOffer`, `Lookup.AcceptPolicy`, `Lookup.isVouched`, `Lookup.usable`, `Lookup.an_unvouched_offer_serves_a_consumer_that_did_not_ask`, `Lookup.requiring_a_vouching_refuses_an_unvouched_offer`, `Lookup.an_undeclared_attestation_is_refused_like_an_unvouched_one`, `Lookup.no_policy_accepts_broken_integrity` | `LOOKUP.md` § Communicating the validation state | `node/components/storage/snapshot/attestation.go` `Attestation`, `ParseAttestation`, `Attestation.IsVouched`, `ContentOffer`, `Disposition.Accepts`, `Disposition.VouchingSatisfied`; `db/downloader/chaintoml_v2.go` `ContentDeclaration`, `ChainTomlV2.RefuseUnattested`; `node/components/manifest_exchange/consumer_gate.go` `CanonicalValidator`; `node/components/storage/validation/validation.go` `ContentCheck`, `Chain.Attests`; `node/components/storage/validation/step.go` `StepChain.Attests`; `node/components/storage/lifecycle/validation.go` `advertise`; `db/downloader/chaintoml_v2.go` `GenerateV2` | `CanonicalValidator` ← each peer manifest received; `BuildOnBatchValidation` ← the step validation pass | **full** |
| `Lookup.Form`, `Lookup.Read`, `Lookup.HoldsForm`, `Lookup.readsHeld`, `Lookup.holding_the_values_is_not_holding_the_history`, `Lookup.Own`, `Lookup.canReach`, `Lookup.a_forward_producer_cannot_fill_below_its_frontier`, `Lookup.a_forward_producer_fills_at_its_frontier`, `Lookup.a_producer_without_a_frontier_requirement_reaches_any_range`, `Lookup.only_a_position_requirement_is_a_precondition` | `LOOKUP.md` § Extension disposition | `node/components/storage/snapshot/producer.go` `Read`, `OwnRead`; `node/components/storage/snapshot/resolve.go` `resolveReads`, `canBeAimedAtTheRange`, `InPlace` | `Provider.Unwind` ← `SetHead`; `ProduceCustomTraceRange` ← `flow.RangeRefillNeeded` | **partial** |
| `Lookup.Acquire`, `Lookup.acquire`, `Lookup.acquired`, `Lookup.heldGate`, `Lookup.holding_is_the_no_op_case`, `Lookup.an_unheld_dependency_is_met_by_an_offer`, `Lookup.a_holding_requirement_refuses_what_an_offer_answers`, `Lookup.the_gate_matches_acquisition_only_without_recourse`, `Lookup.producing_is_the_last_resort`, `Lookup.nothing_brings_about_what_has_no_source`, `Lookup.Cost`, `Lookup.cheaper`, `Lookup.a_production_outweighs_any_number_of_fetches`, `Lookup.nothing_to_bring_about_is_the_cheapest`, `Lookup.the_first_that_can_run_need_not_be_the_cheapest`, `Lookup.HoldsTyped`, `Lookup.namespaceAnswer`, `Lookup.a_namespace_answer_can_overstate_a_type` | `LOOKUP.md` § Holding a dependency is the cheap case of acquiring it | `node/components/storage/snapshot/producer.go` `Producer`; `node/components/storage/snapshot/resolve.go` `readsOf`, `produceVia`, `acquisitionCost`, `InPlace`; `node/components/storage/provider_unwind_conditions.go` `ownHistoryResidency` | `Provider.Unwind` ← `SetHead`; `ProduceCustomTraceRange` ← `flow.RangeRefillNeeded` | **full** |
| `Lookup.Carries`, `Lookup.namespaceProducible`, `Lookup.every_type_in_the_namespace_is_required` | `LOOKUP.md` § Extension disposition | `node/components/storage/snapshot/resolve.go` `resolveRead` | `Provider.Unwind` ← `SetHead`; `ProduceCustomTraceRange` ← `flow.RangeRefillNeeded` | **partial** |
| `Lookup.ProducerOf`, `Lookup.Holds`, `Lookup.runsFor`, `Lookup.writes`, `Lookup.two_types_with_one_producer_make_one_run`, `Lookup.two_types_with_different_producers_make_two_runs`, `Lookup.a_held_output_is_not_written`, `Lookup.a_missing_output_is_written`, `Lookup.sharing_a_run_does_not_share_the_write` | `LOOKUP.md` § Extension disposition | `node/components/storage/snapshot/resolve.go` `ResolveAll`, `shareRuns` | `Provider.Unwind` ← `SetHead`; `ProduceCustomTraceRange` ← `flow.RangeRefillNeeded` | **partial** |
| `Lookup.Producer`, `Lookup.coverageAdmits`, `Lookup.a_partial_producer_is_refused_for_an_offered_range`, `Lookup.a_partial_producer_may_fill_what_is_only_read`, `Lookup.an_offered_range_needs_some_whole_producer` | `LOOKUP.md` § Extension disposition | `node/components/storage/snapshot/producer.go` `Producer`; `node/components/storage/snapshot/resolve.go` `produceVia` | `Provider.Unwind` ← `SetHead`; `ProduceCustomTraceRange` ← `flow.RangeRefillNeeded` | **partial** |
| `Lookup.StorageHalf`, `Lookup.satisfies`, `Lookup.an_offered_plan_may_not_rest_on_local_data`, `Lookup.a_plan_that_is_not_offered_reads_either_half`, `Lookup.the_archive_half_answers_whether_offered_or_not`, `Lookup.nothing_satisfies_a_read_neither_half_holds` | `LOOKUP.md` § Extension disposition | `node/components/storage/snapshot/resolve.go` `StorageHalf`, `Conditions.satisfies`; `node/components/storage/provider_unwind_conditions.go` `stateHistoryResidency`; `db/kv/state_history.go` `RequireStateHistory`, `StateHistoryProbe`; `execution/stagedsync/stage_custom_trace.go` `requireReplayableRange` | `Provider.Unwind` ← `SetHead`; `ProduceCustomTraceRange` ← `flow.RangeRefillNeeded` | **partial** |
| `Lookup.Obtainable`, `Lookup.obtainableFromOffer`, `Lookup.obtainableNever`, `Lookup.obtainability_is_what_acquisition_answers`, `Lookup.a_constant_refusal_denies_an_offered_coordinate`, `Lookup.refusing_everything_requires_an_empty_offer` | `LOOKUP.md` § Obtainability is the acquisition's answer | `node/components/storage/provider_unwind_conditions.go` `unwindConditions`, `fetchProbe`; `node/components/storage/provider_unwind_offer.go` `offerCoversHistory`, `Provider.OffersHistoryAt` | `Provider.Unwind` ← `SetHead` mode B | **full** |
| `Lookup.Teardown`, `Lookup.teardownAt`, `Lookup.the_refusal_is_recorded_before_the_files_go`, `Lookup.the_offer_is_withdrawn_before_the_files_go`, `Lookup.writing_stops_before_the_files_go`, `Lookup.the_refusal_is_recorded_before_the_offer_comes_off` | `LOOKUP.md` § Extension disposition | `node/components/storage/provider_unwind_finalize.go` `Provider.FinalizeUnwind`; `node/components/storage/provider_unwind_disable.go` `Provider.withdrawNamespaces`, `Provider.stopProducing`, `Provider.persistNamespacesOff`; `node/components/storage/provider_unwind_state_plan.go` `namespacesToDisable`, `unwindDecision`; `db/kv/kvcfg/accessors_config.go` `SnapNamespaceOff`; `db/state/aggregator.go` `Aggregator.DisableDomain` | `Provider.FinalizeUnwind` ← `SetHead` mode B turns an irreproducible namespace off | **full** |
| `Lookup.Constituent`, `Lookup.Constituents`, `Lookup.Present`, `Lookup.complete`, `Lookup.a_set_missing_one_constituent_is_not_complete`, `Lookup.an_undeclared_constituent_is_not_missing`, `Lookup.a_present_constituent_does_not_make_the_set_held` | `LOOKUP.md` § Extension disposition | `node/components/storage/snapshot/membership.go` `Members`, `declaredAccessors` | `Members` ← the seed list and the integrity pass | **partial** |

Identity and location are the pair the spelling rules are about. The
inventory is where this node already places at its boundary: one entry per
identity, and the qualified spelling kept when it has it. That keeping was
load-bearing while the layout was partial — the extension cannot tell a
consensus-state segment from a block one, so the directory was the only
witness. Reading the role token instead makes the layout total, and the
identity now determines the location on its own.

The ledger was the last place spelled two ways. `CanonicalView` keyed a vote
on the advertised string, so a peer's bare `v2.1-accounts.403-404.v` and the
pinned genesis set's `history/…` form of one file were two coordinates and two
issuers backing it never aggregated; quorum 1 masked it, since the first
observation promotes whatever spelling arrived. It places at its own boundary
now — on observation, on genesis, and on every lookup — and so does the
advertisement filter, which emits each survivor verbatim so the caller still
matches the peer's own spelling. The slot a reversioning window groups on is
placed with it: the version prefix sits on the basename, so stripping it from
the whole path left a placed name its own slot. `db/snapshotsync` already
imported the placing helper, so the earlier reading that they live too high
for it was simply wrong.

The axis rule is the layout rule applied to the numbers. Ten state roles reach
an archive publisher's trees and this package names five of them, so rcache,
the four standalone inverted indices and any role another build produces were
placed correctly and read as block files, each one acquiring a block range from
its step numbers. The placement already carried the answer; asking the registry
instead was asking a coarser question. Measured on a hoodi archive tree: 92 of
its 552 state files.

The registry was coarser for a reason worth separating from the axis. One of
the ten roles, rcache, is a domain the node is configured to archive or not,
and the enumeration left it out because a node may not hold it. That conflates
what a role is called with what this node keeps: an unnamed role is refused,
not skipped, so the unwind's own mapping would have aborted on the domain
rather than passed over it. The enumeration now names every state domain
`kv` has, the boundary regeneration and the bootstrap accessor probe reach
rcache's files, and the pruned-history override treats it like the receipt
domain it caches — forward exec rewrites both. The four standalone inverted
indices name no domain and never will; the layout predicate, not the
enumeration, is what answers for them. The lifecycle dispatch was asking the
registry the same way: a file was grouped with its step only when the role
named a domain, so the four reached Advertisable down the singleton path with
the step chain never run. They carry a step range and the inventory already
groups a domainless step key against the block bucket, so the dispatch now asks
for a step range.

The published manifest carries the buckets, so a sender's enumeration is part
of the wire. A receiver now re-derives a file's bucket from its name rather
than trusting the list it arrived in, which is the placing rule applied to the
bucket: two builds whose enumerations differ otherwise file one file two ways,
and the receiver looks for its coverage under a bucket it did not put it in.

Generation and coverage are the same mistake in the acquisition. A coordinate
whose members are held at mixed generations has to be taken again as a whole,
and the code says so at the point it compares hashes — then asks the range
whether the coordinate is covered, and the stale holding supplies the coverage
that excuses leaving it stale. It had never fired for any named domain. The
symmetric half is that an unknown generation is not a wrong one: a holding with
no hash recorded says nothing, and treating it as a mismatch orders a refetch
of everything a node did not learn an infohash for.

The spelling rules are the same defect's other half. Every name in the
candidate set is used as a path downstream — the on-disk check, the download
request and the retire that follows all join it to the snap dir — so a name
carried through with the supplier's spelling stats, fetches and retires
somewhere the file never is. The layout is this node's own: the acquisition
reads the offer out of the advertisement and names the file where it keeps it.

A coverage check has a second way to answer `absent` about data a supplier
holds, and it does not involve the suppliers at all. The mode-B unwind gates
on one history file per walk domain per step, receipt included — mode-C/D
deflects an unaccompanied receipt straddler to a remove and opens a permanent
visible-set gap. The fill that closes those holes ranged over three domains
while the gate demanded four, so the two were derived from different arguments
and never checked against each other. Soak cycle-001 leg M: the fill logged
`holes="accounts@398, storage@398, code@398"` and the gate refused on
`receipt@398`, with the file advertised by a reachable peer the whole time.
The sets are now one set.

The last row is **partial** rather than full because of what the catalogue
is. `CanonicalView.Canonical` is genesis plus what quorum has promoted **on
this node** — it accumulates as manifests are observed, so a coordinate this
node has never seen voted on is still read as absent. That is a smaller gap
than asking the connected peers (the view persists across restarts, and an
entry stays once promoted), and it is the one the archive's own correctness
condition names: nothing yet computes the union of offers against the
catalogue with margin, so nothing can report how far short a node's view
falls. Retention of the fetched file is also still the bespoke
fetch-then-retire closure in `ensureHistory` rather than promote and retire in
the caching regime.

The blame rule is worth the row on its own. `recalcVisibleFiles` folds the cap
to a fixpoint, and it used to report the list that lowered on the *last* pass.
Every pass after the first runs under a cap some other list already cut, so
that report named a list whose own files were whole — and it cost a day of
reading the wrong files. A diagnostic that can name a non-cause is a spec
fault, not a logging nit, which is why the rule is about what a report may
conclude rather than about what the code must compute.

The frontier rules were **prospective** when the module was written. They were
drafted while the failure still looked like a retired coordinate coming back,
and the measurement then showed the missing span was named by the node's own
canonical view — a real hole below a frontier the code did not have. Giving the
aggregator the frontier is what turned them into claims: the missing span is a
remnant once the node's own retention is the thing measured against, and
`admittedAbove` is the filter that puts the coverage walk above it.

Writing that filter corrected the rule. The first draft refused a member whose
*start* was below the frontier, which would have refused a member straddling it
— and retirement keeps a straddling member, because it removes a file only when
all of it is below the cutoff step. Admission drawing the line elsewhere would
have left the straddler refused by one pass and kept by the other, so the rule
now reads "entirely below" and `Retention.mayAdmit` follows it.

`a_member_below_the_frontier_holes_the_listing` stays **prospective**: nothing
re-admits a member from below the frontier today, and the rule is there to bar
the shape rather than to describe code.

Three of the four `coverageFrom` rules exist because the first implementation
got the two degenerate shapes wrong in opposite directions — a listing with
nothing above the frontier read as reaching zero, which makes a node refuse its
own correct datadir, and a listing whose lowest member begins above the frontier
read as contiguous, which reads straight through a gap the node answers from.
Neither is visible from `coverage`, which is told nothing about retirement. A
zero frontier is **no policy** rather than a frontier at zero: there the list is
read as before, because nothing says how far retirement got.

**The remnant is what tells a lost range from one never held.** Correcting the
second shape overshot: the Go holed every listing beginning above the frontier,
while `a_gap_spanning_the_frontier_is_a_hole` had carried a member below it as a
hypothesis from the start. A bounded node bootstraps with values for every step
and history for only the newest, so its window names a range its history has
never reached, and nothing below that beginning says a retire pass ever ran
there. `remnants` makes the hypothesis a definition and
`a_listing_that_never_reached_the_frontier_is_behind` states the case the
over-strong reading denied. From the files alone the two shapes are otherwise
indistinguishable, which is the frontier's own point: it comes from the policy
and the tip, so a listing cannot be asked how far retirement got.

`CheckExecutable` joins this row because the clamp it is meant to catch reached
production without it: the check compared the files against the DB only, and a
view stopping below whole files on its own passed. `AssertFilesGap` already
asked that question and had no caller outside the offline integrity command.

**The cause-and-consequence rule applies among a level's members too.** The warning
a holed listing printed named the two files that bound the stop, both present and
whole, and never the range that was absent or why a file on disk could not fill it
— so a leg-M failure whose accounts values stopped eighteen steps below the files
left nothing to read but the names of innocent files. `gapReport` names the
boundary, how far the files reach, and one refusal per file above it, and stays
silent for a list that is only above the cap: that list is behind, and the cap is
already somebody else's consequence. `visibilityRefusal` holds the refusal reasons
once, so `checkForVisibility` and the report cannot disagree about what unreadable
means.

## Archival.Retention

Written 2026-12-10 from the same soak failure, after the measurement showed the
code had no notion of retention at all: a `--prune.mode=minimal` consumer took
the canonical catalogue as its wanted set, fetched an archive publisher's deep
`code` history, and each arrival joined the listing the cap is computed from
below the node's own frontier.

| Rule | Design | Go | Production entry | Level |
|---|---|---|---|---|
| `Retention.mayAdmit`, `Retention.holding_is_not_reading`, `Retention.a_served_span_is_not_in_the_read_listing` | `RETENTION.md` § Two retentions | `db/state/aggregator.go` `Aggregator.SetReadFrontier`, `db/state/inverted_index.go` `InvertedIndex.setReadFrontier` | `SpawnExecuteBlocksStage` ← staged sync | **full** |
| `Retention.frontierOf`, `Retention.an_archive_keeps_everything`, `Retention.a_bounded_class_keeps_only_its_window` | `RETENTION.md` § The frontier comes from the policy, not the disk | `execution/stagedsync/stage_execute.go` `historyRetireCutoffs` | `SpawnExecuteBlocksStage`, `PruneExecutionStage` ← staged sync | **full** |
| `Retention.an_offer_does_not_widen_read_retention`, `Retention.fetchable`, `Retention.a_consumer_fetches_nothing_below_its_frontier`, `Retention.narrowing_the_fetch_keeps_every_readable_member` | `RETENTION.md` § What the catalogue is for | `db/snapshotsync/preverified_filter.go` `PruneKeeper`, `NewPruneKeeper`, `PruneKeeper.Keeps`, `node/components/storage/consumer_retention.go` `consumerRetention`, `node/components/storage/flow/orchestrator.go` `Orchestrator.Wants`, `offeredFrom` | `Provider.Initialize` ← storage component, `FilterPreverifiedByPruneMode` ← bootstrap | **full** |
| `Retention.Spelling`, `Retention.decidesByMember`, `Retention.a_decision_that_reads_the_spelling_is_not_about_the_member`, `Retention.refusing_one_member_of_a_run_holes_it` | `RETENTION.md` § One file, one decision | `db/snapshotsync/snapshotsync.go` `isStateHistory`, `isStateHistoryRel`, `isStateSnapshot` | `FilterPreverifiedByPruneMode` ← bootstrap, `Orchestrator.Wants` ← storage component | **full** |
| `Retention.applyFrontier`, `Retention.the_record_does_not_follow_the_answer_down`, `Retention.a_rewind_lowers_the_answer`, `Retention.a_wider_window_lowers_the_answer`, `Retention.an_unbounded_answer_clears_the_record` | `RETENTION.md` § The frontier comes from the policy, not the disk | `db/state/aggregator.go` `Aggregator.SetReadFrontier`, `Aggregator.loadReadFrontiers` | `SpawnExecuteBlocksStage` ← staged sync, `Aggregator.OpenFolder` ← startup | **full** |

`SetReadFrontier` takes the same `kv.RetireCutoffs` that drive `Retire`, which
is what keeps the two halves of the rule in step: the set admission refuses is
exactly the set retirement removes. The frontier is a function of the prune mode
and the stage's progress, so nothing on disk is an input — a file present below
it does not move it, which is the whole point of the policy rules.

`an_offer_does_not_widen_read_retention` now has code. Refusing admission keeps
the reader correct and costs the disk and the bandwidth anyway, so the fetch is
refused too: `consumerRetention` turns the node's prune mode into the
orchestrator's `Wanted`, and the orchestrator supplies the only tip a consumer
has before it syncs — the highest block the offer itself reaches. The safety
half is `narrowing_the_fetch_keeps_every_readable_member`: whatever the frontier
admits is still fetched, so the saving cannot become a hole.

`mayFetch` is `serves || mayAdmit`, and `consumerRetention` implements it with
`serves` constantly false, because nothing yet configures what a node serves
beyond what it reads. That axis is where an archive contributor's deeper fetch
enters when it gains a configuration.

**Three implementations of what a node keeps, now two.** `Retention` is
formalised, so there should be one. There were three: `historyRetireCutoffs` in
`execution/stagedsync`, which `SetReadFrontier` and `Retire` both read;
`FilterPreverifiedByPruneMode` in `db/snapshotsync`, which derived its own
horizon for the bootstrap manifest; and the inline filter in `SyncSnapshots`,
which derives another for the running download loop.

The consumer fetch would have been a fourth. Instead the bootstrap filter's
per-file decision became `PruneKeeper`, which both manifest-side paths now ask —
the bootstrap manifest and the running consumer — so the collapse happened where
the fourth copy would have gone.

What remains is two answers in two different units. `historyRetireCutoffs` works
in txNums against the stage's progress, because that is what `Retire` selects
by; `PruneKeeper` works in file names against a tip, because a file that is not
on disk has no txNum coordinate the node can trust. They are the same policy read
in the two coordinate systems retention spans, and the boundary between them is
`Retention.frontierOf` applied to a tip either side can name.

`SyncSnapshots`' inline filter is the third, and its stated reason holds: it is
head-anchored and finer, pruning commitment and receipt history by their own
windows rather than by `History`, which it can do because the node has frozen
bodies on disk and can place each window in steps. `PruneKeeper` cannot, so its
`History` axis is all-or-nothing and subsumes commitment and rcache history on
the manifest path. The cost is a node that keeps commitment history refusing an
offered copy and rebuilding it by executing — slower, never wrong. Reading that
reason against the rule is what is left: the finer filter is the same policy at a
third coordinate system, steps, and the three should meet at `frontierOf`.

The same coarseness drops a domain file's own accessors, which live beside the
history accessors and which the node then rebuilds locally. That is the
bootstrap path's established trade and the running consumer now matches it,
rather than a choice this change made; a keeper that told a `.bt` from a `.vi`
would save the rebuild.

**The rewind rules were a bar on code that existed, the code moved, and then the
rule did.** `SpawnExecuteBlocksStage` passes the stage's current progress, so the
policy's answer falls whenever the tip falls and a deep rewind would re-admit
members retirement has removed — the leg-M shape from the other direction.

The first draft of the rule had a reader measure against the policy applied to
the tip's **high-water mark**, which needs execution to keep one more number.
That turned out to be the wrong number. `prune.EnsureNotChanged` permits
retention-window changes in both directions — the EIP-8252 default bump from
100k to 262144 applies itself — and widening does not bring already-retired
members back. So after a widening, the policy applied to the highest tip names a
range the node has nothing for, and a reader measuring against it reopens the
hole. `a_wider_window_lowers_the_answer` is that case, and it is why the rule is
now stated against a **recorded** frontier: what a reader needs is where the
members start, which is the highest answer the policy has ever given, not the
answer the policy gives to the highest tip.

`SetReadFrontier` records exactly that, per entity, raises it only, and
`loadReadFrontiers` restores it at `OpenFolder` before the gap check reads it. A
rewind keeps it, a restart keeps it, a widened window keeps it, and a narrowed
one raises it. Execution needs no new state, so the tip's high-water mark leaves
`spec/METADATA.md` as a requirement nothing needs rather than one nobody owns.

An unbounded answer is the one case that lowers the record, to zero: a node that
keeps everything has no frontier, and the range retirement already took then
reads as the hole it genuinely is for such a node.

What a rewind should *do* about such a target is not modelled here. Whether the
range can be read from is retention's question; refusing it is execution's, and
execution has no formal spec. `spec/METADATA.md` carries it as a requirement
instead — the retention form of an invariant Erigon already holds, that there is
no unwind beyond the data in the snapshots.

## Archival.Reclamation

| Rule | Design | Go | Production entry | Level |
|---|---|---|---|---|
| `Reclamation.withdraw_then_release_stays_honest`, `Reclamation.release_before_withdraw_breaks_honesty` | `RETENTION.md` § Reclamation is node-local | `node/components/storage/provider_reclaim.go` `Provider.reclaim` | `FinalizeUnwind` ← unwind commit | **full** |
| `Reclamation.withholding_an_undeliverable_span_restores_honouring` | `RETENTION.md` § Reclamation is node-local | `node/components/storage/lifecycle/driver_orphans.go` `Driver.reclaimUnusableMembers` | `Driver.Sweep` ← the storage lifecycle driver's own clock (hook unwired: the sweep cannot tell a primary that is coming from one that will not) | **partial** |
| `Reclamation.Reclaim`, `Reclamation.soundFor`, `Reclamation.a_sound_policy_leaves_the_read_listing_alone` | `RETENTION.md` § Reclamation is node-local | `node/components/storage/block_triple_sweep.go` `sweepIncompleteBlockTriples` | `Provider.Initialize` ← storage component at bootstrap | **partial** |

The boot sweep was the fourth implementation of what a node keeps, and the one
nobody counted, because it reads as build integrity rather than retention: a
block `.seg` range missing a member looked like a retire that aborted
mid-build. The block horizon prunes bodies and transactions and never headers,
so on a pruning node the ranges below it hold headers alone by design, and
removing them gave back exactly what reading needs.

`soundFor` is claimed at the coarse grain the bootstrap can answer: the sweep
reclaims nothing from a range that still has its headers. The rule's own form
is a span against the read frontier, which needs the block horizon, which needs
a chain tip the sweep has no source for before sync. Whether that is reached by
giving bootstrap a tip or by moving the sweep above it is open; until then the
claim holds in one direction only, which is why the level is partial.

`reclaiming_one_span_leaves_another_alone`, the withdraw/release ordering rules
and the whole `Roster` module stay unclaimed.

## Archival.Residency

Modelled 2026-12-09 — this was the `unspecified` entry marked "model first".
`Residency.lean` adds the axis the quorum model lacked: per piece, population
wide, ended by a lapsing lease rather than by anyone's judgement.

| Rule | Design | Go | Production entry | Level |
|---|---|---|---|---|
| `Residency.leaseEnd`, `Residency.same_period_same_lease`, `Residency.a_lease_outlasts_its_period` | `AVAILABILITY.md` § Availability is a different axis | `db/downloader/residency_publish.go` `residencyLeaseEnd` | `Downloader.startResidencyLoop` ← publish round | **full** |
| `Residency.pieceResident`, `Residency.a_lapsed_lease_stops_counting` | `AVAILABILITY.md` § Availability is a different axis | `db/downloader/residency.go` `ResidencyDoc.holds`, `db/downloader/residency_view.go` `ResidencyView.Holders` | `manifest_exchange` `observeResidency` | **full** |
| `Residency.Holding` | `AVAILABILITY.md` § The archive's defining property | `db/downloader/residency_build.go` `BuildResidency` | publish round | **full** |
| `Residency.available` | `AVAILABILITY.md` § The archive's defining property | — | — | **absent** |
| `Residency.quorum_does_not_imply_availability` | `AVAILABILITY.md` § Availability is a different axis | — | — | **absent** |

Two gaps. `available` is **absent and implementable**, which is a correction of
what this section said first.

The first version argued it was blocked: `CanonicalValidator` votes the
advertisement itself (`view.Observe(issuer, ChainTomlV2ToCanonicalItems(adv),
now)`), so the catalogue is the union of the offers, so coverage is total by
construction and the measure says nothing. Two things are wrong with that.

**The artefact is a replication count, not a boolean.** `AVAILABILITY.md` asks
for "the catalogue joined with the offers, carrying a replication count per
coordinate". Counts vary and they fall — that same document says entries lose
votes as nodes prune. Only coverage-as-a-boolean is vacuous under the coupling,
and even it is informative in the degenerate direction: one holder out of one
population reports no margin, which is true and worth knowing.

**Quorum is relative, so relativity is not the defect.** A quorum is always
measured against a declared population; one of one is a legitimate hundred
percent. Calling the derived number vacuous assumed the catalogue ought to be
absolute, and it never was.

What is actually shared between the two is **which** population. `quorum()`
takes `n := len(v.issuers)` and `snapcfg.QuorumConfig.F` is "the fraction of
**observed** authorised publishers", so today's quorum is a function of whom
this node has met — the vantage dependence `AVAILABILITY.md` warns the
availability floor would inherit. `Archival/Roster.lean` already models the
resolution: the population is agreed or configured, and changing it is a
separate protocol act.

So the ordering constraint is weaker than "blocked". A replication count can be
built now, read-only, and it is what the design asks for as the minimum — the
margin observable before a node prunes. The one requirement is that it derive
its denominator from the same place `quorum()` does, so the roster fix corrects
both at once instead of leaving a second population behind.

## Archival.Admission
`Admission.lean` answers the question `Residency.lean` left open and
`Roster.lean` only named: *which* population a count is measured against. The
role names the identities that may admit content to the archive, granted by the
trust anchor as a UCAN delegation whose subject is a `did#key`, and a
coordinate's denominator is pinned to the era it came into being.

| Rule | Design | Go | Production entry | Level |
|---|---|---|---|---|
| `Admission.Grant`, `Admission.admits` | `AVAILABILITY.md` § Which population a count is measured against | `node/components/snapshotauth/capabilities.go` `CapAdmit` | — | **unwired** |
| `Admission.ungranted_issuer_never_counts` | `AVAILABILITY.md` § Which population a count is measured against | — | — | **absent** |
| `Admission.wrong_format_does_not_count` | `AVAILABILITY.md` § Which population a count is measured against | — | — | **absent** |
| `Admission.era`, `Admission.graceOf`, `Admission.a_later_grant_does_not_count`, `Admission.grace_admits_a_late_adopter` | `AVAILABILITY.md` § Which population a count is measured against | — | — | **absent** |
| `Admission.population`, `Admission.replication`, `Admission.replication_le_population`, `Admission.pruning_lowers_the_count_not_the_denominator` | `AVAILABILITY.md` § The archive's defining property | — | — | **absent** |
| `Admission.population_depends_only_on_the_grants`, `Admission.every_grant_assignment_is_an_anchor` | `AVAILABILITY.md` § Which population a count is measured against | — | — | **absent** |
| `Admission.rootAnchor`, `Admission.a_root_holds_the_role`, `Admission.a_non_root_cannot_admit_by_default`, `Admission.a_single_root_is_a_population_of_one` | `AVAILABILITY.md` § Which population a count is measured against | — | — | **absent** |
| `Admission.KeyRef`, `Admission.holder` | `AVAILABILITY.md` § Which population a count is measured against | `node/components/snapshotauth/scid/didurl.go` `ParseDIDURL`, `DIDURL`, `ValidKeyID` | — | **partial** |
| `Admission.exercises`, `Admission.mayExercise`, `Admission.a_reference_the_grant_does_not_name_is_refused`, `Admission.no_override_is_the_identity_default`, `Admission.an_override_never_widens` | `AVAILABILITY.md` § Which population a count is measured against | `node/components/snapshotauth/admission.go` `AdmitKeyPolicy`, `AdmitArgs`, `AdmitPermitsKey`, `EvaluatePolicy` | — | **unwired** |
| `Admission.two_keys_of_one_identity_are_one_member`, `Admission.memberOf`, `Admission.admissions_count_by_identity_not_by_key` | `AVAILABILITY.md` § Which population a count is measured against | — | — | **absent** |
| `Admission.Admitted`, `Admission.validlyAdmitted`, `Admission.Revote`, `Admission.stands`, `Admission.an_admission_outlives_its_grant`, `Admission.only_a_revote_retracts_an_admission`, `Admission.a_one_shot_grant_still_admits` | `AVAILABILITY.md` § Which population a count is measured against | — | — | **absent** |

`CapAdmit` is **unwired on purpose** and says so in its own doc comment: the
name is registered because an unrecognised capability is rejected at parse time,
which would otherwise make it undelegatable later — the same reason
`CapAuxServe` exists. Nothing grants it and the quorum denominator still counts
observed issuers (`CanonicalView.quorum`'s `n := len(v.issuers)`), so the defect
`Roster.lean` names is open.

Four things the implementation cannot do yet, found by reading it rather than
assuming, and each one a prerequisite for a rule above:

* `CanonicalView.issuers` is a flat cumulative set with **no times** — persisted
  as a bare hex list — so "the voters as of instant T" is not reconstructible
  from it. It is also never pruned, while per-entry evidence expires, so N only
  rises.
* `observed[entry][issuer]` is **last**-seen and overwritten on every
  re-advertisement, so a coordinate's birth instant is destroyed by the next
  refresh.
* `GC(now)` drops a whole entry after `DefaultCanonicalGCWindow` (24h) of
  nobody advertising it, which makes that map a liveness cache rather than the
  history an era needs.
* `scid.State` carries `Authorities [][]byte` with no role attached, so the
  root-held default has nowhere to record itself.

A DID URL can now be parsed and its fragment resolved to an authority key
(`ParseDIDURL`, `KeyFragment`, `State.AuthorityByFragment`), which is what makes
an authority nameable as a key inside a rotating identity — before it, the only
spelling that pinned a key was `did:key`, whose identity can never rotate.

UCAN decides where the key reference may live, and it is not the audience: the
Delegation spec's principal alignment "MUST NOT take into account DID
fragments", which are "only intended to clarify which of a DID's keys was used
to sign a particular UCAN, not to limit which specific key is delegated
between". So an `aud` fragment is inert rather than unidiomatic — a conformant
verifier honours a grant to `did#k1` presented by `did#k2` of the same identity
— and the spec's own alternative, `did:key`, is a single frozen key. The two
together admit one key per identity for delegation purposes.
`a_reference_the_grant_does_not_name_is_refused` therefore cannot ride on the audience.
It rides in the delegation's `pol` over the invocation's `args`, which is where
the envelope already carries constraints on how a grant is used and which no
conformant verifier may ignore: `AdmitKeyPolicy` mints the predicate,
`AdmitArgs` supplies the argument, and `AdmitPermitsKey` answers the question a
verifier asks. Naming the key is an **override** — no policy is the identity's
default, so the common case carries no key bookkeeping.

The override names a key **id**, so `scid.ParseDIDURL` validates a DID URL
fragment as an id rather than as a digest, and `scid.DIDURL` spells one.
Resolving an id to the material currently behind it is the DID document's job
and has no implementation: the log's `state` block carries only
`network.nodeKeys`, with no named verification methods, so there is nothing to
resolve against. An earlier draft of this work made the fragment
content-addressed, which was wrong in the load-bearing direction — it pins the
material, so every roll would invalidate every grant naming it.

`spec/scenario` is the framework config these rules imply: every combination
the admission rules admit, each carrying the outcome the rules give it, so a
test harness configures itself from the spec rather than from whoever wrote the
test. 864 cases over seven dimensions — grant, window, format, override,
provenance, grant start, revote — with two outcomes apiece, because *may this
identity admit* and *does it enter this coordinate's denominator* are different
questions and a case can answer them differently.

Three properties the matrix holds itself to: every case has a defined outcome
(optionality with no outcome is a spec fault); denominator membership never
moves with the window or a revote, which is era pinning and non-lapsing stated
as a test; and the override dimension is checked against
`node/components/snapshotauth/admission.go` rather than given a second opinion
about it. Cases turning on a second identity or an era boundary are marked
`NeedsSwarm`: 672 of the 864. A single-publisher swarm is quorum 1 over the dev
root (`--snapshot.quorum=1 --snapshot.trust-roots=dev`), a legitimate
denominator of one, and it covers the remaining 192.

Nothing yet records that an admission, once validly made, stands until a
revote. The implementation's only retraction path is
`db/snapshotsync/canonical_view.go` `CanonicalView.Demote` on a chain rewind,
which is narrower than a revote: it is driven by a reorg rather than by the
population deciding.

`EvaluatePolicy` understands equality against a named argument and nothing
else. That is deliberate and preserves the existing invariant rather than
widening it: `node/components/snapshotauth/delegation_scid.go` refuses any
delegation carrying a policy, on the ground that "a policy only ever narrows a
grant, so one nothing evaluates must refuse rather than read as the grant
without it". An unreadable predicate is an error, never a false.

**The wiring step is that refusal.** A policy is a constraint on an exercise, so
it can only be checked where the arguments are — and
`node/components/snapshotauth/delegation_scid.go` verifies a delegation with no
invocation in hand. Until the arguments are threaded from the invocation into
the chain walk, a policy-carrying admission grant is refused at verification
rather than evaluated, so minting one would fail closed.

Granting *to* a `did#key` is not wired, and deliberately so: a fragmented
audience changes what a DID comparison means, and every site has to decide
whether it compares identities or keys. The two that would break first are exact
string comparisons on a whole DID — `node/components/snapshotauth/delegation_chain.go` `d.Audience ==
w.claim.Audience`, which ends the chain walk, and `node/components/snapshotauth/invocation.go` `inv.Audience
!= claim.Audience`, which refuses the invocation — so a fragmented audience
would stop matching a bare claim and fail closed. `node/components/snapshotauth/ucan/invocation.go` also
prefix-checks `DIDPrefix` on an audience. Alongside those, `ParseDID` is called
on a DID that may now carry a fragment in eleven more places: three in
`node/components/snapshotauth/forkcut.go`, and one each in
`node/components/snapshotauth/revocation.go`,
`node/components/snapshotauth/attestation.go`,
`node/components/snapshotauth/trustroots.go`,
`node/components/snapshotauth/authority.go` (`MintGrant`),
`node/components/snapshotauth/logresolver.go`,
`node/components/snapshotauth/ucanhttp/server.go` and
`node/components/swarmauth/hello.go`. Each is an identity-level or key-level
decision, not a mechanical substitution.

Worth recording how both rows got here: the first draft of this section claimed
`Holders` implemented `available` and that the lapsed-lease rule was
unimplemented. Reading the code corrected both — `holds` does enforce the lease,
and `available` has no implementation at all. A table filled in from memory is
worse than no table.

## Storage.Coordinates

Written 2026-12-11, below the archive rather than inside it. The archival
modules state spans without defining what a boundary is; this one defines it,
and is the first part of the storage requirements in `spec/METADATA.md` to carry
rules at all. [`COORDINATES.md`](COORDINATES.md) is the prose.

The rules are conversions, so the mapping is unusually direct — the Go has a
named declaration for nearly every one, which is the point: the conversions
existed, scattered, and nothing said which spelling a site owed.

| Rule | Design | Go | Production entry | Level |
|---|---|---|---|---|
| `Coordinates.stepOf`, `Coordinates.firstTxNum`, `Coordinates.lastTxNum`, `Coordinates.lastTxNum_is_before_next_first`, `Coordinates.step_contains_its_txNums` | `COORDINATES.md` § Two spellings of one boundary | `db/kv/kv_interface.go` `Step.ToTxNum`, `Step.LastTxNum`, `db/state/aggregator.go` `firstTxNumOfStep` | `Aggregator.CollateAndPrune` ← staged sync | **full** |
| `Coordinates.aligned`, `Coordinates.a_mid_step_end_is_strictly_inside_its_step` | `COORDINATES.md` § The handover is per txNum, the names are per step | `db/state/dirty_files.go` `FilesItem.IsRawTxN` | `calcVisibleFiles` ← every file-change notification | **full** |
| `Coordinates.alignment_must_not_gate_the_offer` | `COORDINATES.md` § The four depths are the setHead modes | `db/downloader/chaintoml_v2.go` `isCanonicalFile`, `GenerateV2` | `RollingV2Publisher.Publish` ← the publisher sweep | **full** |
| `Coordinates.firstStepNotInFiles`, `Coordinates.straddler_sits_above_the_last_fully_covered_step` | `COORDINATES.md` § "Not fully covered" and "not in files" are adjacent steps, not one step | `db/state/domain.go` `DomainRoTx.FirstStepNotInFiles`, `execution/stagedsync/stage_custom_trace.go` `firstStepNotInFiles` | `SpawnCustomTrace` ← staged sync | **full** |
| `Coordinates.lastFullyCovered` | `COORDINATES.md` § "Not fully covered" and "not in files" are adjacent steps, not one step | `db/state/aggregator.go` `lastFullyCoveredStep` | `AggregatorRoTx.StepsInFiles` ← prune and retire paths | **partial** |
| `Coordinates.answeredByFiles`, `Coordinates.answeredByWritable`, `Coordinates.lastCovered`, `Coordinates.the_handover_is_total_and_disjoint` | `COORDINATES.md` § The handover is per txNum, the names are per step | `db/state/domain.go` `DomainRoTx.getLatest` | `Tx.GetLatest` ← rpcdaemon and execution | **full** |
| `Coordinates.coverageOf`, `Coordinates.a_mid_step_end_straddles_its_step`, `Coordinates.a_writable_row_outranks_the_file_only_when_stamped_with_the_steps_last_txNum` | `COORDINATES.md` § A step's last txNum is not its first | `db/state/domain_stream.go` `DomainRoTx.pushDBCursors`, `CursorItem.setDBRow`, `CursorItem.advanceDB`, `DomainRoTx.debugIteratePrefixLatest` | `Tx.RangeAsOf` ← rpcdaemon state range | **full** |
| `Coordinates.coverageAfterUnwind`, `Coordinates.modes_c_and_d_cut_coverage_into_a_step` | `COORDINATES.md` § Coverage does not only rise | `db/state/merge.go` `Domain.dirtyFilesEndTxNumMinimax` | `Aggregator.recalcVisibleFiles` ← every file-change notification | **full** |
| `Coordinates.Span`, `Coordinates.spansOverlap`, `Coordinates.endsInsideStep`, `Coordinates.tail`, `Coordinates.the_frontier_test_does_not_look_at_where_a_span_begins`, `Coordinates.a_tail_must_be_anchored_at_the_frontier_not_the_step_start` | `COORDINATES.md` § A frontier is where coverage ends, not where a file begins | `db/state/dirty_files.go` `DirtyFiles.V4FrontierEndTxNForStep`, `db/state/domain.go` `Domain.domainRetireDestPaths`, `db/state/history.go` `History.historyRetireDestPaths` | `Aggregator.buildFiles` ← staged sync | **full** |
| `Coordinates.coverageEnd`, `Coordinates.coverageEndFrom`, `Coordinates.tiles` | `COORDINATES.md` § Completeness is three predicates | `db/state/history.go` `coverageEnd`, `db/snapshotsync/fileset/completeness.go` `CoverageEnd`, `Tiles` | `HistoryRoTx.checkFilesDBGap` ← every read and `updateForkChoice` | **full** |
| `Coordinates.pastTip`, `Coordinates.properSubsetOf`, `Coordinates.no_span_is_a_proper_subset_of_itself`, `Coordinates.a_partial_overlap_is_neither_past_tip_nor_a_proper_subset` | `COORDINATES.md` § Completeness is three predicates | `db/snapshotsync/fileset/rules.go` `StalePastTip`, `StaleNonMaximal` | `CullPlan` ← `calcVisibleFiles` ← every file-change notification | **full** |
| `Coordinates.containedIn`, `Coordinates.comparable`, `Coordinates.a_staggered_pair_is_not_comparable` | `COORDINATES.md` § Completeness is three predicates | `db/snapshotsync/fileset/completeness.go` `containedIn`, `Staggered`; `db/state/dirty_files.go` `DirtyFiles.reportStaggered` | `DirtyFiles.replace` ← collate and merge | **full** |
| `Coordinates.presence_does_not_bound_a_range` | `COORDINATES.md` § Completeness is three predicates | `node/components/storage/provider_unwind_conditions.go` `unwindConditions` | `resolveUnwindAction` ← `Provider.Unwind` | **full** |
| `Lookup.producible`, `Lookup.every_source_is_required`, `Lookup.a_derived_namespace_cannot_be_produced_past_its_source`, `Lookup.a_source_namespace_is_always_producible`, `Lookup.reproducible`, `Coordinates.a_derived_range_is_bounded_by_every_source`, `Coordinates.releasing_a_source_strands_what_reads_it` | `LOOKUP.md` § Extension disposition | `node/components/storage/snapshot/resolve.go` `resolveReads` | `Resolve` ← `resolveUnwindAction` ← `Provider.Unwind` | **partial** |
| `Ownership.owner`, `Ownership.owner_exists`, `Ownership.owner_unique`, `Ownership.published_is_the_downloaders` | `OWNERSHIP.md` § A published name is the downloader's | `node/components/storage/flow/orchestrator.go` `Orchestrator.IsPublished` | `Aggregator.buildFiles` ← staged sync, `dumpRange` ← block retire | **full** |
| `Ownership.unadvertisable`, `Ownership.an_unadvertisable_set_is_neither_readable_nor_gone`, `Ownership.the_metainfo_arrives_only_while_establishing` | `OWNERSHIP.md` § A data file with no metainfo is stranded | `db/snapshotsync/snapshots.go` `moveToMerged`, `MoveSupersededToMerged` | `RemoveOverlaps` ← block retire and merge, `merger.Merge` onDelete | **full** |
| `Ownership.rewrite_needs_no_reader` | `OWNERSHIP.md` § A member may not be rewritten under a reader | `node/components/storage/snapshot/set.go` `Inventory.RewriteMember` | — | **unwired** |
| `Ownership.release_is_group_wise` | `README.md` § What is proved | `node/components/storage/snapshot/atomic_set.go` `AccessorIndex.Has` | `Driver.Sweep` ← the storage lifecycle driver's own clock | **full** |
| `Ownership.no_reader_sees_a_part` | `README.md` § What is proved | `node/components/storage/snapshot/atomic_set.go` `PrimaryOnDisk` | `Driver.Sweep` ← the storage lifecycle driver's own clock | **full** |
| `Ownership.strandedClaim` | `OWNERSHIP.md` § A claim outlives the ownership it was taken under | `node/components/storage/snapshot/inventory.go` `Inventory.IsProducing` | `requestGapsFor` ← peer manifest, `Aggregator.buildFiles` ← staged sync | **full** |
| `Ownership.a_removal_can_always_retract_its_claim` | `OWNERSHIP.md` § A claim outlives the ownership it was taken under | `node/components/storage/snapshot/inventory.go` `Inventory.AbandonRebuild` | `FinalizeUnwind` ← unwind commit, `releaseCutNames` ← refill producer | **full** |
| `Ownership.a_stranded_claim_belongs_to_nobody` | `OWNERSHIP.md` § A claim outlives the ownership it was taken under | `node/components/storage/provider_unwind_finalize.go` `Provider.FinalizeUnwind` | `FinalizeUnwind` ← unwind commit | **full** |
| `Ownership.builder_may_not_establish_published` | `OWNERSHIP.md` § Where it is enforced | `db/state/aggregator.go` `Aggregator.ownedByDownloader`, `db/state/aggregator.go` `Aggregator.mergeOwnedByDownloader`, `db/snapshotsync/freezeblocks/block_snapshots.go` `dumpRange`, `db/snapshotsync/merger.go` `Merger.mergeInView` | `Aggregator.buildFiles` ← staged sync, `Aggregator.mergeLoopStep` ← merge loop, `dumpRange` ← block retire, `Merger.mergeInView` ← block merge | **full** |
| `Ownership.cutInto`, `Ownership.ownerAfterCut`, `Ownership.a_coordinate_the_cut_reached_is_the_builders`, `Ownership.publication_still_owns_what_the_cut_did_not_reach`, `Ownership.deferring_a_cut_coordinate_to_the_publisher_strands_it` | `OWNERSHIP.md` § A cut takes a coordinate back from the publisher | `node/components/storage/provider_download_ownership.go` `Provider.OwnedByDownloader` | `Aggregator.buildFiles` ← staged sync, `dumpRange` ← block retire | **full** |
| `Quorum.bytes_the_ledger_bound_elsewhere_hold_no_quorum` | `OWNERSHIP.md` § A cut takes a coordinate back from the publisher | `node/components/storage/swarm_hash_validator.go` `SwarmHashValidator.ValidateStep` | `Provider.Initialize` ← lifecycle batch validation | **full** |
| `Coordinates.an_anchored_tail_preserves_tiling` | `COORDINATES.md` § Completeness is three predicates | `db/state/domain.go` `Domain.domainRetireDestPaths`, `db/state/history.go` `History.historyRetireDestPaths` | `Aggregator.buildFiles` ← staged sync | **full** |
| `Coordinates.Constituent`, `Coordinates.Declared`, `Coordinates.Held`, `Coordinates.complete` | `COORDINATES.md` § Completeness is three predicates | `db/state/dirty_files.go` `checkForVisibility`, `missingConstituents`, `db/snapshotsync/fileset/completeness.go` `Complete` | `calcVisibleFiles` ← every file-change notification | **full** |
| `Coordinates.visible` | `COORDINATES.md` § Completeness is three predicates | `db/snapshotsync/fileset/completeness.go` `VisibleSpans`, `IncompleteSpans` | — | **unwired** |
| `Coordinates.exited`, `Coordinates.a_range_exits_type_complete`, `Coordinates.an_incomplete_span_is_not_an_absent_one` | `COORDINATES.md` § Visibility is a transition, not a recomputation | `db/state/dirty_files.go` `visibilityRefusal` | `calcVisibleFiles` ← every file-change notification | **full** |
| `Coordinates.retrieved`, `Coordinates.an_in_flight_range_does_not_lower_coverage` | `COORDINATES.md` § Visibility is a transition, not a recomputation | `db/state/dirty_files.go` `calcVisibleFiles` | `Aggregator.recalcVisibleFiles` ← every file-change notification | **full** |
| `Coordinates.reachOf` | `COORDINATES.md` § Visibility is a transition, not a recomputation | `db/state/dirty_files.go` `DirtyFiles.EndTxNumMax` | every ceiling and merge-range derivation | **full** |
| `Coordinates.a_ceiling_is_not_a_coverage_claim` | `COORDINATES.md` § Visibility is a transition, not a recomputation | `db/state/aggregator.go` `Aggregator.dirtyFilesEndTxNumMinimax` | `Aggregator.recalcVisibleFiles` ← every file-change notification | **full** |
| `Coordinates.an_incomplete_span_lowers_the_frontier_to_its_start` | `COORDINATES.md` § Visibility is a transition, not a recomputation | `db/state/aggregator.go` `Aggregator.recalcVisibleFiles`, `db/state/execctx/domain_shared.go` `GuardAggregatorForCache` | `NewExecModule` ← node startup | **full** |
| `Coordinates.covers`, `Coordinates.lagsBehind`, `Coordinates.a_lagging_set_is_complete_against_its_own_frontier` | `COORDINATES.md` § A set may be a subset of what is offered | `db/snapshotsync/fileset/completeness.go` `Range.Contains`, `LagsBehind` | — | **unwired** |
| `Coordinates.Offered`, `Coordinates.heldOnly`, `Coordinates.staleAgainstHeld`, `Coordinates.an_unheld_span_may_not_supersede_a_held_one` | `COORDINATES.md` § A set may be a subset of what is offered | `db/snapshotsync/fileset/completeness.go` `StaleNonMaximalHeld` | — | **unwired** |
| `Coordinates.boundedBySources` | `COORDINATES.md` § Completeness is three predicates | `db/snapshotsync/fileset/completeness.go` `BoundedBySources` | — | **unwired** |
| `Coordinates.Hierarchy`, `Coordinates.Mode`, `Coordinates.modeFor`, `Coordinates.modes_a_and_b_leave_coverage_alone` | `COORDINATES.md` § The four depths are the setHead modes | `cmd/integration/commands/regime_depths.go` `scanCommitmentKVFiles`, `rebuildTargetStep` | — | **unwired** |
| `Coordinates.Assigned`, `Coordinates.Resupplied`, `Coordinates.idOf`, `Coordinates.an_identifier_does_not_survive_an_unwind` | `COORDINATES.md` § An identifier does not survive an unwind | `db/rawdb/accessors_chain.go` `WriteBody`, `WriteRawBody` | `WriteRawBody` ← the bodies stage | **full** |
| `Coordinates.anchorAfter`, `Coordinates.denseEnd`, `Coordinates.a_dense_bound_is_short_by_the_orphaned_span` | `COORDINATES.md` § The two counters over a block's transactions | `db/rawdb/accessors_chain.go` `TruncateEthTxToSurvivingBodies`, `AppendCanonicalTxNums` | `Provider.Unwind` ← `debug_setHead`, `MakeBodiesCanonical` ← the bodies stage | **full** |
| `Coordinates.seedFromFiles`, `Coordinates.the_setup_seeding_cannot_repair_an_unwound_anchor` | `COORDINATES.md` § The agreement is established once, at set-up | `execution/stagedsync/rawdbreset/reset_stages.go` `FillDBFromSnapshots` | `postIndexed` ← node start below the files, `SpawnStageSnapshots` ← staged sync | **full** |
| `Coordinates.assignedTo`, `Coordinates.walking_past_a_hole_reads_another_block` | `COORDINATES.md` § An absent range is not the next block's | `db/rawdb/accessors_chain.go` `ForEachStoredTxn` | `ReadBodyWithTransactions`, `ReadRawBody`, `RawTransactionsRange`, `readStoredTxns` ← rpcdaemon, `DumpTxs` ← block retire | **full** |
| `Coordinates.rebase`, `Coordinates.rebase_opens_each_body_where_the_last_ended` | `COORDINATES.md` § The files are dense, the db is not | `db/snapshotsync/freezeblocks/block_snapshots.go` `DumpBodies`, `db/snaptype2/block_types.go` `TxsAmountBasedOnBodiesSnapshots` | `dumpBlocksRange` ← block retire, `TransactionsIdx` ← index build | **full** |
| `Coordinates.prefixFrom`, `Coordinates.atOrAbove`, `Coordinates.publishedRun`, `Coordinates.an_island_below_the_floor_does_not_displace_the_run` | `COORDINATES.md` § The published run is seeded at the floor, not the oldest file | `db/snapshotsync/snapshots.go` `truncateAtGap`, `completeFrom` | `recalcVisibleFiles` ← every file-change notification | **full** |
| `Coordinates.an_incomplete_span_is_not_an_absent_one` | `COORDINATES.md` § The published run is seeded at the floor, not the oldest file | `db/snapshotsync/snapshots.go` `keepUnindexedlyCovered`, `isIndexedOnDisk` | `RemoveOverlaps` ← block retire and merge | **full** |
| `Coordinates.freeAbove`, `Coordinates.a_head_bound_falls_under_a_later_survivor`, `Coordinates.the_surviving_bound_clears_every_span` | `COORDINATES.md` § A bound on identifiers comes from every body that survives | `db/rawdb/accessors_chain.go` `FirstFreeUnsafeTxNum`, `TruncateEthTxToSurvivingBodies`, `node/components/storage/provider_unwind_verify.go` `verifyPostUnwindDBImage` | `unwindDBPastBlock`, `Provider.Unwind` ← `debug_setHead` | **full** |
| `Coordinates.Published`, `Coordinates.shortOfItsRows`, `Coordinates.rows_before_the_body_is_the_only_safe_order` | `COORDINATES.md` § A body is published after the rows it names | `db/rawdb/accessors_chain.go` `WriteRawBody`, `WriteBody` | `WriteRawBodyIfNotExists` ← block insertion | **full** |

Three rows are worth reading past the level.

**`lastFullyCovered` is partial because the two disagree below one step.** The
Lean returns `none` when no step is wholly covered; `lastFullyCoveredStep`
returns step 0, which is also what it returns when step 0 *is* wholly covered.
A caller cannot tell the two apart from the return value, and its own test pins
that collapse deliberately. It is sound where every caller already knows there
is data, which is true of the prune and retire paths today. It is the kind of
difference that only shows up once a caller is added, so the rule records it
rather than the mapping claiming agreement.

**The ordering rule settled a divergence with `main`.** `main` stamped DB
cursors with `Step.ToTxNum` — the step's **first** txNum — under a doc comment
coherent only while every file is step-aligned, and a mid-step file is the normal
product of a mode C or D unwind. The rule named the step's last txNum, and
`DomainRoTx.pushDBCursors` now stamps `Step.LastTxNum`.

**No production declaration names a mode.** The four regions exist as thresholds
the unwind applies per file; `integration regime-depths` is a diagnostic command
that computes them offline, so the row is **unwired** by the definition this
file uses — implemented, no production caller. That is not a gap to close by
wiring the command in. What it says is that the taxonomy the soak legs are built
from has no counterpart the node itself can be asked about, so a check on which
region a target landed in has nowhere to live yet.

## Rpc.LongOperation

The first rules for anything under `rpc/`, and the first outside the archival
and storage domains. They were written from a protocol that already existed in
code: `debug_setHead` and `debug_setFork` have been resumable by operation id
for some time, and the lease is what closes the half that was missing — the node
had no way to tell a caller that stopped caring from one that was still waiting,
so it held every operation to completion.

| Rule | Design | Go | Production entry | Level |
|---|---|---|---|---|
| `LongOperation.Attachment`, `LongOperation.declaredOr`, `LongOperation.clearOfWait`, `LongOperation.honouredLease`, `LongOperation.a_lease_outlasts_the_wait_it_answers`, `LongOperation.a_declared_lease_is_honoured`, `LongOperation.no_declared_lease_falls_back` | `OPERATIONS.md` § The two bounds are not independent | `rpc/longop/registry.go` `Attachment.lease` | `Registry.attach` ← `Await` ← `DebugAPIImpl.SetHead` | **full** |
| `LongOperation.Liveness`, `LongOperation.livenessOf`, `LongOperation.only_a_named_operation_outlives_its_caller` | `OPERATIONS.md` § A name is what makes an operation askable | `rpc/longop/registry.go` `Registry.start`, `Registry.startBoundToCaller` | `Registry.attach` ← `Await` ← `DebugAPIImpl.SetHead` | **full** |
| `LongOperation.admissible`, `LongOperation.a_lease_without_a_name_is_refused`, `LongOperation.a_lease_with_a_name_is_admitted`, `LongOperation.an_unnamed_operation_without_a_lease_is_admitted` | `OPERATIONS.md` § A name is what makes an operation askable | `rpc/jsonrpc/debug_api.go` `leaseAttachment` | `DebugAPIImpl.SetHead`, `DebugAPIImpl.SetFork` ← `debug_setHead`, `debug_setFork` | **full** |
| `LongOperation.Disposition`, `LongOperation.disposition`, `LongOperation.renew`, `LongOperation.a_renewal_outruns_the_asking`, `LongOperation.a_standing_lease_keeps_the_operation`, `LongOperation.a_lapsed_lease_drops_the_operation`, `LongOperation.a_finished_operation_keeps_its_answer`, `LongOperation.a_lease_does_not_expire_an_answer` | `OPERATIONS.md` § Three dispositions, and an answer is not a lease | `rpc/longop/registry.go` `Registry.sweepLocked` | `Registry.sweep` ← `ensureSweeperLocked` ← `attach` ← `DebugAPIImpl.SetHead` | **full** |
| `LongOperation.AttachResult`, `LongOperation.attach`, `LongOperation.asking_again_is_not_a_second_operation`, `LongOperation.a_name_in_use_by_other_work_is_rejected`, `LongOperation.a_free_name_starts_one_operation` | `OPERATIONS.md` § A name is one operation | `rpc/longop/registry.go` `Registry.attach` | `Await` ← `DebugAPIImpl.SetHead`, `DebugAPIImpl.SetFork` | **full** |

**The lease is only sound because the work is abandonable.** `Provider.Unwind`
stages every irreversible filesystem change and applies it in `FinalizeUnwind`
after the transaction commits, and a failed commit calls `AbortUnwind` to drop
the staged operations. An operation whose cancellation could leave the datadir
unrecoverable must not be given a lease, and nothing in these rules enforces
that — it is a condition on which operations are registered, not on the
registry.
