# Implementing the extension model

Companion to `20261205-snapshot-distribution-and-manifest.md` § 12, which holds the model, and to
its N7, which says what has to be in the release-1 cut. This says how to get there.

The spec is written and builds: `spec/lean/Archival/Lookup.lean` plus `spec/lean/LOOKUP.md`
§ Extension disposition, § Communicating the validation state and § Accumulation. None of it is
claimed, because the code does not satisfy it yet. Every step below ends by claiming the rules it
makes true, which is what stops the spec and the code drifting apart.

## The cycle, per step

Spec-driven, so the rule comes before the fix:

1. The rule exists already — if a step needs one that does not, write it in Lean first and build it.
2. **Red**: a test that fails because the behaviour is missing, not because a name is.
3. **Green**: the least code that satisfies it.
4. **Record**: add the claim row, `go run ./spec/trace/cmd/spectrace -root . -retest -record -godoc
   -assert`, then `go test ./spec/...`.
5. `make lint` until clean, then push.

A step is not done until its claim row exists. A row that cannot be written honestly means the
step is not finished, whatever the tests say.

## The horizon unit

**Transaction numbers.** It is the coordinate the aggregator already keys on, and steps derive from
it, so a horizon in txNum covers state types and block types with one number.

For state types no conversion is needed: their names carry step ranges and a step is
`txNum / stepSize`, so the comparison is arithmetic. Two edges do need `rawdbv3.TxNumsReader` -
`prune`'s block-distance `BlockAmount`, and block-file ranges. That reader takes a `kv.Tx`, so a
horizon comparison at those edges is not a pure predicate, and **it can fail**: `MinExact` and
`MaxExact` return a found flag because the txnum index is itself prunable.

**Blocks are translatable wherever the core files are available**, and the txnum index is a core
file, so the failure is not a new path to design around: translation works exactly over the range
core covers. Asking about a block outside that range *is* the horizon question, and the model
already answers it - `unreadable`, not a horizon of zero.

A carrier is the one actor that cannot translate, because it holds and serves by name without
running the chain. It does not need to: it is not evaluating a block-expressed horizon.

**This was already resolved for block files, and the answer is reused rather than reinvented.**
`receipt_root_validator.go` meets the same problem - `FindBlockNum` returning `ok=false` while the
headers are loaded and the receipt domain is not - and returns `validation.ErrPause`, "validator
paused; retry on next sweep": transient, no quarantine tick. An unresolvable coordinate is a pause,
not a failure and not an absence.

It also carries a hazard to inherit with it. `commitment_validator.go` records the deadlock that
shape produced: "validator ErrPauses -> statePending stays > 0 -> InitialStateReady stays 0 ->
validator ErrPauses forever". A pause whose precondition sits downstream of what the pause blocks
never clears, so any new pause has to be checked against what it is waiting for.

## Steps

### S1 — The type-level record

The state widening of § 12.9. A per-type record holding the three horizons, the accumulation
property, whether a declared vouching is required, and progress (`idle`, `backfilling`,
`caughtUp`, `boundedBy`). Keyed by the **type token** the file name carries, so it covers domains,
standalone indices and block types with one key — the four indices name no domain.

Defaults reproduce today's behaviour exactly: core types produce in full, hold at `prune`, and
advertise what they hold.

- **Red**: a type the node holds and does not advertise is absent from the published manifest.
- **Exit**: core behaviour unchanged across the existing suites.
- **Claims**: the disposition rules, `one_window_is_a_legal_disposition`,
  `a_file_count_cannot_tell_idle_from_backfilling`, `bounded_is_not_caught_up`.

Everything else needs this, so it goes first.

**Landed** as `dab5d2f721`, at level **partial**: the record carries all three horizons but only
`advertise` is consulted, and `Progress` has no Go counterpart yet, so the two progress rules stay
unclaimed. `hold` waits on S4, which is where `prune` becomes the horizon's source.

### S2 — The read answer

A read of a type the node does not hold must not return "no value" with a nil error. A sentinel
error rather than a third return value: the signature already carries an error, and 202 call sites
do not need to change to learn one more fact. Callers that ignore it get a loud failure instead of
a silently wrong answer.

`commitment_convert.go` narrows a conversion view to commitment alone and is the one caller that
relies on the quiet behaviour; check it rather than assume.

- **Red**: `GetLatest` against `rcache` on a default node — the live defect, since the domain
  defaults to disabled and nothing turns it on outside the custom-trace stage.
- **Claims**: `a_disposition_never_answers_absent`, and extends the **partial**
  `unreachability_never_answers_absent` row from the flow layer to the read path.

**Landed** as `f8a49249ec`. The conversion view was not the caller that mattered: the write
prologue was. `Enabled=false` discards a domain at flush rather than at the memory batch, so a
write to an unheld type still serves in-batch readers, and the get-before-put had to resolve the
sentinel as "no previous value" instead of refusing. See TODO 1.

### S3 — The advertise gate and the declared attestation

`GenerateV2` consults the type record instead of emitting whatever carries a torrent hash, and the
terminal lifecycle state's two meanings separate into readable-here and publishable-to-peers,
collapsing for core. Entries carry the attestation state, with `undeclared` a distinct value. The
publish half checks the grant.

- **Red**: an entry silent about the content check is refused by a consumer that requires one.
- **Claims**: `advertiseWithinHold`, `a_private_holding_is_an_advertise_horizon_of_zero`,
  `a_private_holding_still_reads`, the attestation rules, `revocation_leaves_the_holding`.

**Landed (attestation half):** `Attestation` with `undeclared` as the zero value, so a manifest
predating the field declares nothing rather than a vouching; `TypeDisposition.Accepts` for a
consumer holding the bytes and `VouchingSatisfied` for a planner that has not fetched them;
`ContentDeclaration` carried by the three content sections; `ChainTomlV2.RefuseUnattested` wired
into `CanonicalValidator`, after the vote is counted - canonicality is what the swarm says about a
name, while refusing an offer is this node's own policy. An attestation this build cannot parse is
refused rather than defaulted.

**Landed (producer half):** `ContentCheck` marks a validator that checks what the bytes mean
rather than how they are shaped, and a chain's composition decides what a pass declares - one
holding a content check earns a vouching, one of structural checks vouches for nothing and says
so. Every builtin is structural, so a producer today declares `unvouched`: a true statement, and a
different one from the silence an older producer offers, which is the distinction a producer could
not previously express. `advertise` makes the advance and the recording one act, since the
declaration is only true because the chain just passed. `GenerateV2` emits it, omitting the field
when nothing is declared.

A consumer does not relay its supplier's declaration: its own chain runs on download, so what it
later offers is what it checked. An attestation is always the offering node speaking for itself.

**Landed (publishing only what is held):** a peer-advertised entry carries its supplier's torrent
hash, so a hash never meant this node had the bytes. The domain loop read `LocalFiles` and was
safe; blocks, caplin, meta and salt did not, and would offer a file the node could not serve. They
now ask per entry.

**Not landed, and why.** `GenerateV2` still does not require the terminal lifecycle state itself.
In production the seeding chain makes that near-redundant - a file is seeded only once
Advertisable, and seeing its `.torrent` promotes it - so a torrent hash already implies the state
both ways. Requiring it explicitly would make the invariant structural rather than procedural,
which is what `FileEntry.Advertisable`'s own comment asks for, and it is worth doing. Two things
should come first: a large number of tests seed `Local: true` as shorthand for "published" and
would all need to say `Advertisable: true`, and a restarted publisher currently cannot clear its
first-publish gate at all, because a validator that *pauses* is neither Advertisable nor
quarantined. Tightening the publish filter while that is open hardens a path that already has no
exit.

The terminal state does not want splitting. A lifecycle state is a forward ratchet per file -
`AdvanceTo` refuses to go backward - while an advertise horizon is reversible policy per type,
raised and lowered by configuration or by a grant being revoked. Modelling reversible policy as a
monotone state would be wrong. The two meanings separate as a composition instead: the state says
the file is good, the horizon says whether it is offered. What remains is the name, which still
says `Advertisable` for a state that now only means validated.

### S4 — Hold horizons for the four indices

`prune.Mode` names `Receipts` but has no axis for `logaddrs`, `logtopics`, `tracesfrom` or
`tracesto`, so there is no horizon to declare for them. Extend it. Prune already accepts a window
change in either direction, so the mutable-horizon behaviour comes for free on this axis.

This is where the unit conversion lands, since `prune` is expressed in blocks and the record holds
txNum. The conversion needs a `kv.Tx` and is available over the range the core files cover, which
is the range a node configuring a block-expressed horizon has by construction.

- **Claims**: `produceWithinHold`, `produce_and_advertise_do_not_bound_each_other`,
  `a_rising_floor_does_not_unhold`.

### S5 — Carriage and grants

The migration-afterwards set, and the reason any of this is in release 1: `auxiliary` out of
`ChainTomlV2`, an extension's files in their own document named by the capability segment, and
`/snapshot/advertise/<type>` and `/snapshot/attest/<type>` reserved as narrowings. The segment is
the type token the file name already carries, so there is no extension vocabulary to define and no
mapping to maintain; a parent segment is available if types ever need grouping. Free while v2 has
not shipped; afterwards it needs the breaking-format quorum `MAPPING.md` records as absent.

Format-only, so it carries little soak risk — nothing writes `auxiliary` today.

A new entry field currently has to be mirrored in three places: the struct, the `blockEntryKeys`
allowlist, and `normalizeBlocks`' hand-rolled field copying. The typed-blocks path decodes into an
untyped value, so the manifest-wide strict decode never sees it. Re-keying the carriage is the
moment to remove that duplication rather than extend it.

**Landed (carriage split):** `auxiliary` is out of `ChainTomlV2`, and an extension's files travel in
`chain.ext.<type>.<enr-fp>.<genID>.toml` — `ExtensionToml`, carrying the type token the file names
already use, so there is still no extension vocabulary and no mapping. The premise was checked by
experiment rather than taken from the comment: `ParseV2` on an unknown section returns
`unknown field(s)` and a nil manifest, so a section genuinely cannot be an extension point, and
carrying one in the core document would make every reader lacking its schema refuse the core data
too. That is now a rule — `Lookup`'s § Carriage — rather than a sentence in a struct comment.
`AuxiliaryFileEntry` became `ExtensionFileEntry`, which is the vocabulary correction the model
already made: extension says who processes the data, auxiliary says how long it is available.
Deliberately **unwired** — nothing produces or reads an extension document yet, and the producer
arrives with the worked examples in S7.

**Landed (grant narrowings):** `CommandAdvertiseType` and `CommandAttestType` narrow the two grants
to one type, in the idiom `/snapshot/attest` already uses for a content hash. `CommandCovers` needed
no change, which is what the model predicted: the unnarrowed grant confers every extension, an
extension grant confers nothing wider, and two types are siblings — all three now pinned as rules
and tested against the real matcher.

**Noted, not fixed — `snapshotauth.CapAuxServe`.** It is the replaced reading, a second capability
namespace for auxiliary data, and the right it pins is that serving an extension's bytes differs
from serving chain bytes. Retiring it needs that right expressed as a narrowing, and there is no
`/snapshot/serve` command to narrow: serving lives in the colon-namespaced capability vocabulary
while the narrowings live in the path vocabulary. **The rule to hand on is how those two
vocabularies relate** — until it is settled, removing `CapAuxServe` would leave the property
unexpressed rather than better expressed.

**Not landed:** the window. A document declaring a complete coverage list with a 30-day horizon is a
different offer from the same list with no expiry, and `ExtensionToml` cannot yet say which it is.
Also not landed: the grant narrowings reserved as capability segments, and the three-place field
mirroring (the struct, the `blockEntryKeys` allowlist, `normalizeBlocks`) this step was meant to
remove rather than extend.

### S6 — The conformance suite

The automation: one table-driven suite parameterised by a type descriptor, so registering a type
earns its tests rather than having them written. Per type it asserts the lifecycle reaches a
terminal state, the carriage round-trips, the advertise gate withholds, the horizons contain one
another, the read answer is `unreadable` when not held, and the type survives an unwind.

This comes before the worked examples, so that they are tested by it rather than beside it.

### S7 — The two worked examples

`rcache` and the `logaddrs`/`logtopics`/`tracesfrom`/`tracesto` group through the generic path,
with S6 green for both. They fail differently, which is the point of using both: one is
domain-shaped with an existing declaration, the other index-shaped with none.

### S8 — Unwind exercises them

Unwind is what exercises a lifecycle, stressing produce, hold, advertise and the read answer in one
operation. The four indices are absent from `AllDomains` and explicitly excluded from
`walkDomains`, on the stated grounds that they are "never consulted by either consumer" — true
today, and false the moment S9 queries them. So their lifecycle is unwritten rather than wrong, and
this is where it gets written.

- **Exit**: both types survive the soak's unwind modes, deep cases included.

### S9 — One Otto operation end to end

A log query answered from the index extension on a node configured for it, and reported unreadable
rather than empty on a node that is not. Otto consumes rather than contributes, so S1 to S3 have to
be on the reference branch before it can be exercised.

## TODO — concessions to the current factoring

Where a step cannot follow the spec, or follows it sub-optimally, because of a boundary that is
being settled elsewhere, it is recorded here rather than argued in the code. These are not defects
to fix in this track.

Each entry names the rule the code does not meet, because that rule is the useful output: a rule
holds as a statement of intended behaviour whether or not any code satisfies it yet, so an entry
here is a **requirement the other track can be pointed at**, not just a deferral. The spec reaching
the code late is a property of the process, not a gap in it.

1. **A write to an unheld type still lands in the memory batch, and the write prologue reads an
   unreadable answer as "no previous value".** `SharedDomains.resolvePrevVal` handles
   `kv.ErrDomainUnreadable` locally instead of refusing the write.
   - **Rule not met**: `Lookup.readAnswer` — a disposition that does not hold answers
     `unreadable`, and nothing downstream of that answer may proceed as though the type were held.
   - **Why**: the decision "is this type held" sits on the storage side while the write originates
     on the execution side, and no predicate crosses that boundary.
   - **Where it belongs**: the internal node composition review, which is refining exactly that
     boundary. The rule is its scope input: a held/unheld predicate the write side can ask, or a
     write path that does not reach an unheld type at all.
   - **Cost of leaving it**: none past the batch — the write is discarded at flush either way.

## Scope boundaries

- **What `validated` means** is specific to a type and its trust root, and is out of scope except
  for core files. The mechanism communicates the state; it does not define the check.
- **Managing need** is Otto's product area. This provides the interface and the two examples.
- **Core files are not made pluggable.** Produce is implicit there and the horizons coincide. The
  auxiliary types are the in-tree instance of the pluggable path, which is why they matter.
- **The bounded-availability window is not exercised.** Neither worked example has an expiry, so
  § 12.8 ships tested only by the first extension that actually has one.

## Soak interaction

S1 through S4 and S7 through S8 change behaviour the soak covers. The standing discipline applies:
develop in parallel, do not restart to pick up a fix, and batch only validated work. But this
batch is release-blocking, so a stop will be needed — and stopping a green run restarts a two-week
clock that has never been reached (best so far 63h). That is a release-timing decision, not an
engineering one.

S5 and S6 are safe to land mid-soak: one is a format change nothing writes yet, the other is tests.
