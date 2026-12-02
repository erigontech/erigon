# One tree: address, identity, authority and archive

A root chain, its forks, and the roll-ups confirmed on top of them are not
separate systems that happen to share code. They are one tree, and four things
we have been building separately are four views of that same tree:

| View | What the edge means |
|---|---|
| **Address** | where a chain sits: the transaction in its parent that confirmed it |
| **Identity** | an SCID whose genesis document names that parent edge |
| **Authority** | a grant from the parent's root to the child's root |
| **Archive** | which block range a node may speak about |

The trust model follows the tree. A consumer that pins the root chain's
identity has pinned the whole subtree below it, and can place every file it is
offered without configuring anything per fork or per roll-up.

## 1. The edge

A child chain is anchored at a **transaction in its parent** — for a roll-up,
the transaction that confirmed it; for a fork, the point it diverged.

That makes a chain's address a dotted path of those transactions, read from
the root down:

```
tx0            the root chain
tx0.tx1        a roll-up confirmed in tx1 of the root
tx0.tx1.tx2    a roll-up of that roll-up, confirmed in tx2
```

The path is verifiable rather than assigned: every element names a transaction
anyone holding the parent's archive can look up, and each one is the parent's
own record that the child exists.

`scid.ForkRef` now names that transaction — `AtTxNum` and `TxHash` alongside
the block, which is kept for the parallel block tree (§1a). Two children
confirmed in one block are different children and get different identities;
an edge that names only a block still reads back, with the transaction absent
rather than wrong.

## 1a. A transaction number is only meaningful under a path

Blocks are a view over transactions. Chains package transactions into blocks
differently, so the block structure cannot join two chains — the transaction
can. Erigon is already built this way: state lives in domain and history files
addressed by **txNum** (a step is a fixed span of them), and block files are a
separate index. Only block files need blocks at all.

**A fork bends this, and the bend is the important part.** A roll-up's
transactions are genuinely its own, anchored by the parent transaction that
confirmed it. A fork instead *continues* its parent's numbering: the fork's
transaction N and the canonical chain's transaction N can be different
transactions carrying the same number. They agree on a **prefix** — everything
up to the cut — and diverge after it.

So a txNum is not a global coordinate. Its full address is
**(chain path, txNum)**, and the path is a prefix of the numbering space:

```
tx0          + txNum 0..C     the shared history, stored once
tx0.tx1      + txNum C..      one child's continuation
tx0.tx2      + txNum C..      another child's, same numbers, different content
```

This is what the archive tree is: a trie keyed by chain path, where the shared
prefix is stored once and every divergence adds a branch. It is also why the
post-cut rule exists — a child listing pre-cut files is claiming bytes that
belong to its parent's prefix, not to it.

**Blocks get a parallel tree.** The transaction tree is the canonical one and
every chain has it. A chain that also has blocks gets a second tree beside it,
the same shape, carrying its block files and its block→transaction index. A
chain whose block structure differs from its parent's has its own parallel
tree and nothing has to reconcile the two; a chain with no blocks at all
simply has no parallel tree, and nothing downstream notices. That is what
lets `StepToBlock` disappear from the state path rather than be generalised:
the translation belongs inside one chain's own block tree, not between
chains.

## 2. Identity

A chain's identity is its SCID: `base58(sha256(genesis document))`, with an
append-only log on top of it. The genesis document carries the parent edge, so
**the identifier commits to the chain's position in the tree.** A chain cannot
claim a different parent without becoming a different identity.

Three roles, all the same mechanism:

- **Chain root** — the identity a chain's archive is published under. Kept
  cold; see §5.
- **Distributor** — a node that serves the archive. Its own identity, granted
  by a chain root.
- **Validator set** — the hosts that produce the chain. One identity binding
  several devp2p keys, not one identity per host.

The log distinguishes two key sets, and the difference is load-bearing:
`updateKeys` are the **authority** (who may extend the log and sign grants),
`nodeKeys` are the **binding** (which hosts are this identity right now).

## 3. Authority

The parent chain's root grants the child's root; the child's root grants its
distributors. A proof bundle carries the whole chain of grants plus every
issuer log needed to check it, so nothing is fetched and no root has to be
online.

Attenuation falls out of the command path: a child granted `/activate/snapshot`
cannot let its distributors advertise, and a child cannot pass on authority it
was never given. A grant keeps the subject it was issued over, so authority
flows down the tree and never sideways.

**The vote counts under the principal the parent named.** A fork or roll-up
running fifty distributors is one voice in the parent's quorum.

Built and covered: `fork_inherited_trust_test.go`,
`fork_validator_fleet_test.go`.

## 4. Archive

The flat archive is one tree, not a set of silos. A node's files continue its
parent's at the cut: everything before belongs to the ancestor that produced
it, everything after to the child.

That is already the publishing rule — a fork publisher may only speak about
post-cut files, because listing pre-cut files would be impersonating parent
canonicity.

So there is a **manifest hierarchy**, not one manifest per chain in isolation:
each node publishes a manifest covering its own range, and a consumer composes
the chain of them from the root down to get a complete history. A chain fork
is the degenerate case of this — one child, same rules, diverging at a block —
which is why it is the easier one to reason about and the right one to build
first. A roll-up is the general case and uses the same composition.

The join was missing: **the cut the archive enforces came from
`chain.Config.CutBlock`, the cut the identity commits to comes from the
genesis document's parent edge, and nothing checked that they agree.** A chain
whose two disagree can publish outside the range its identity was granted for.

Now closed. Any identity vouching for a peer that names a parent is a chain in
the tree, and must have been created at the same block the archive cuts at,
whichever hop of the grant chain it sits on. An identity that names no parent
— a distributor's own, for instance — says nothing here.
Covered: `TestForkTrust_CutMustMatchTheIdentitysEdge`, `forkcut_test.go`.

## 5. Why validators are bound at genesis

Every log entry rotates the authority key, and a grant or attestation signed
by a retired key stops verifying the moment it does. So:

- A **membership change** — adding or retiring a validator — voids every
  attestation that identity has outstanding. They have to be re-issued.
- The **grant from the parent survives**, because the parent signed it. A
  fleet that could void its own authority by changing its membership would be
  unusable.

A chain that knows its validator set when it is created binds those keys in
its genesis and never pays this. For a roll-up, that set is known at
confirmation time, so there is no reason not to.

Covered: `TestAttestation_MembershipChangeVoidsOutstandingOnes`,
`TestValidatorFleet_*`.

## 6. What this leaves open

1. **The dotted address itself** (§1): `ForkRef` now carries the confirming
   transaction, but nothing yet derives or stores `tx0.tx1.tx2` from it, and
   no file is addressed by path.
2. **Classify state files by txNum, not by block** (§1a). `BuildCopyPlan` and
   the post-cut validator translate a step to a block through `StepToBlock`,
   and a step missing from that map is conservatively rejected as a straddle.
   State files are already txNum-ranged: expressing the cut as a txNum removes
   both the translation and that whole rejection class — and it is the only
   form that can be expressed at all between chains whose block structures
   differ. Block files move to the parallel block tree, where the translation
   is a within-chain concern.
3. **Composing a manifest chain** (§4): a consumer holding a roll-up's
   manifest walks to its parent's and so on to the root. The pieces exist
   (`ParentSection`, the post-cut rule, the cut join) and nothing yet walks
   them as a hierarchy.
5. **A node's datadir carries one `chain.json`**, so it cannot resolve a
   sibling's spec — which is what actually blocks repeated fork creation, not
   the Controller. See `TestTier2_SiblingForkIsUnresolvableFromThisDatadir`.
6. **The fork-authority cascade** (`ForkAuthorityAccept`, `WalkForkAncestry`,
   `CapForkedFromPrefix`) predates this model and has no production caller.
   The grant chain replaces it; it should be removed rather than ported.
