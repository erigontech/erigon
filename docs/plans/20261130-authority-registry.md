# The authority registry — distributed, quorum-agreed

Companion to `20261130-publisher-identity-scid.md`, which settles **who an
identity is**. This settles **which identities count**, and is the piece that
doc defers in its §4.4 and depends on in its §9.2.

Requirement, stated by the user 2026-11-30: the registry should be
**distributable**, so that it can be **quorum-agreed** rather than held by one
party. That turns out to be achievable, and the result needs no chain at all —
which keeps Otto working and keeps the HTTPS dependency out.

---

## 1. What it answers

One question: **which SCIDs are authorised, at a given time?**

That number is the denominator of every quorum we compute. Today it is each
node's private tally of what it has heard on the wire, which means two nodes
can disagree about whether the same catalogue reached quorum and neither is
wrong. A reader outside the network cannot compute it at all.

It is **not** a record of what was published, who holds which files, or which
catalogue is canonical. Those are the manifest's job and the existing
file-level quorum's job. §7 says why keeping them apart matters.

## 2. The circularity, and how it breaks

Quorum needs the authorised set. If the authorised set is itself agreed by
quorum, the definition eats itself.

It breaks the same way the identity log breaks it — **genesis bootstraps; it
does not outrank**:

1. **The registry is a log, not a document.** Append-only, one entry per
   membership change.
2. **Agreement is over a transition, not over a state.** Nobody votes on "the
   set is X". Entry *n* is signed by a quorum of the set named in entry *n−1*.
3. **Entry 0 is signed by the trust roots**, which are pinned configuration and
   therefore outside the loop. The initial set is whoever the trust roots
   delegated to — computable from documents a reader already holds.

A reader with the trust roots and the log computes the authorised set at any
time, offline, with no registry service and no chain. That is the whole design.

## 3. Entries

An entry records an **admission or a removal**, not a snapshot of the set. The
set at any point is the fold of entries up to it.

| Field | Why |
|---|---|
| previous entry hash | chains the log; an entry is only valid in one position |
| effective-from | so a removal can be dated, not only applied at HEAD |
| change | `admit <scid>` or `remove <scid>` |
| signatures | from members of the set in force at the previous entry |

Rules that matter:

- **Vote weight comes from the previous entry.** An identity cannot vote itself
  in, and a removed member cannot vote on its own removal.
- **Strict majority of the set in force**, `floor(N/2) + 1`. Not
  `ceil(F × N)` — at even N that threshold lets two disjoint halves both
  promote, which is the split-vote hazard already identified for file quorum.
- **Removal must not need the removed party's consent.** Majority-of-current
  gives that for free, and it is the property that makes revoking a
  compromised operator possible at all.
- **One signature per member per entry**, keyed by SCID, so a key rotation
  mid-vote cannot be counted twice (identity doc §5.4).

### Dated removal

`effective-from` exists because of the gap the identity doc flags in its §2.2:
removing at HEAD leaves everything the removed party did beforehand valid under
at-issuance resolution. When an operator turns out to have been compromised
earlier than anyone noticed, the set needs to say *from when* it stopped
counting, not merely that it stopped. A reader resolving a past catalogue then
applies the set as the log says it stood at that catalogue's issuance.

## 4. Dedup stays a read-time computation

The registry records **admissions**, not the deduped count. Collapsing SCIDs
whose authority sets intersect (identity doc §5.5) depends on the current state
of each identity's own log, which changes without any registry entry — an org
adopting a node changes the real count while the registry is untouched.

So `N` is computed, not stored:

```
N = |{ admitted SCIDs, effective at time T }  deduped by intersecting authority sets |
```

Storing a precomputed N would go stale silently, which is the worst available
failure for a denominator.

## 5. Distribution

Three surfaces, the same three the identity bundle uses (identity doc §8), for
the same reasons:

- **Torrent** — the log as its own content-addressed artefact, referenced by
  hash. It changes on membership events (rare), so it must not be inlined in
  anything that regenerates on retire.
- **ENR** — the hash of the registry head a node is working from. Cheap, and it
  makes disagreement visible: two peers advertising different heads have
  different denominators, which is worth knowing before debugging a quorum that
  will not form.
- **RPC** — `admin_` reports the head a node holds, the resolved set and the
  computed `N`. A node that cannot reach quorum currently says nothing; this is
  where it should be answerable.

Because the log is content-addressed and every entry is signed, a distributor
can withhold entries but cannot forge one — the same "censor but not lie"
property the resolver service relies on (identity doc §9.1). A reader detects
withholding by hearing a longer head from any honest peer.

## 6. Liveness, and the escape hatch

If more than half the set becomes unavailable — keys lost, operators gone — no
further entry can be signed and the registry freezes. This is the same failure
shape as pre-rotation freezing an identity log (identity doc §4.1), and it
needs the same kind of answer, designed rather than discovered.

**The trust roots can always sign an entry.** They anchor entry 0, and letting
them anchor a later one is the recovery path for a set that can no longer move
itself. It is consistent with what a trust root already is: pinned
configuration that the operator chose and can change.

⚠️ This makes the trust roots a standing authority over membership, not only a
bootstrap. That is a real concentration of power and should be visible — a
trust-root-signed entry is distinguishable from a quorum-signed one in the log,
and a reader can apply its own policy to it.

## 7. Two quorums, and they must not merge

| | Membership quorum | Content quorum |
|---|---|---|
| Over | who is authorised | a `(name, hash)` binding |
| Cadence | rare, high-stakes | continuous |
| Threshold | strict majority of current set | `Q = max(QFloor, ceil(F × N))` |
| Denominator | the previous entry | this registry |
| Voters | SCIDs in the set | SCIDs in the set |

The second consumes the first's output. Collapsing them — letting a catalogue
vote change membership, or requiring a membership quorum per file — breaks both:
membership would churn at file cadence, and a file would need a majority rather
than the configured fraction.

## 8. The chain is now optional even here

The identity doc's §4.4 reached for a chain contract because persistent SCIDs
make one possible. A distributed log gets the same four benefits without one:

| Wanted from a chain registry | Delivered by the log |
|---|---|
| public membership surface | the log is public and self-certifying |
| countable denominator | §4 |
| revocation with a publication guarantee | a removal entry propagates like any other |
| a cost to sybil | ⚠️ **not delivered** — see below |

**The exception is the one that matters.** Nothing in a distributed log makes
registration expensive, so it does not answer the operator who declines to
adopt and presents N disjoint identities (identity doc §5.5). What it does
instead is make admission a **decision by the existing members** rather than an
open write — which is a gate rather than a price, and is probably the better
answer for a network this size.

A chain mirror remains available later as an additional publication surface,
subject to the limit already recorded: the chain is the medium, not the
authority.

## 9. Open questions

1. **Does an admitted identity vote immediately, or after a delay?** Immediate
   admission lets a majority admit enough members to carry the next change in
   the same session.
2. **What happens to in-flight content votes when membership changes?**
   `N` changing mid-vote changes `Q`. Resolving at the registry head current
   when the content vote opened is the obvious rule; it needs stating.
3. **How does a reader discover it has a stale head?** Hearing a longer head is
   enough to detect withholding only if something makes it compare.
4. **Is `effective-from` trusted from the entry, or bounded by the entry's own
   position in the log?** An unbounded backdated removal can rewrite a lot of
   history at once.
5. **Where does the initial set come from in practice** — every identity the
   trust roots have delegated to, or an explicit entry 0 listing them? The
   second is auditable; the first needs no ceremony.

## 10. Build order

1. The log format, the fold to a set at time T, and verification from a pinned
   trust root. Offline, no network.
2. `N` computed with read-time dedup, replacing the wire-derived tally.
3. Distribution over the torrent surface; ENR head; `admin_` reporting.
4. Dated removal and the trust-root escape entry.

Steps 1 and 2 are what the resolver service (identity doc §9) needs; nothing
before them makes an external reader able to validate agreement.
