-------------------------- MODULE PartialSpanReplacement --------------------------
(***************************************************************************)
(* The third class of file, beside the retention set and the cache set: the  *)
(* partial span a trim leaves behind, and what replaces it.                  *)
(*                                                                          *)
(* An unwind cuts a canonical range at its target and emits a stub under a   *)
(* name of its own; the merge ladder then assembles the canonical name from  *)
(* that stub, so the binding this node would offer names a generation no     *)
(* issuer voted for. Offering a candidate is not the fault - withholding     *)
(* every file it assembled, a node would never put one forward. The class    *)
(* needs a replacement process.                                             *)
(*                                                                          *)
(* Promotion is the roster's act, canonical is this node's latch, and the    *)
(* latch follows afterwards: what the node may be held to is what it has     *)
(* learned. `matches` is drawn, not computed - deriving bytes is the build   *)
(* model's and counting votes is `Archival/Quorum.lean`'s.                   *)
(*                                                                          *)
(* A refinement of `Chain`: a coordinate is a position, so the cut happens   *)
(* because the chain reorged below it and the chain's reorg bound bounds it. *)
(* Argument and history in `README.md`.                                     *)
(***************************************************************************)

EXTENDS Naturals

CONSTANTS
    MaxBlock,        \* positions are 0..MaxBlock, which closes the system
    MaxReorgs,       \* bound on reorgs, and so on cuts, so liveness is checkable
    ReorgRespectsFinality,
    ReplacementRuns, \* FALSE models a node that never replaces a losing copy
    WithholdOnLearned,  \* FALSE models offering a binding already learned to be lost
    MaxInconclusive,  \* bound on probes that cannot tell, so liveness is checkable
    RouteOnDifference \* FALSE models unwinding without probing first

VARIABLES
    head, safe, finalized, reorgs,  \* the anchor, refined from Chain
    state,      \* per coordinate: what covers it here
    promoted,   \* per coordinate: a binding here has cleared the floor
    matches,    \* per coordinate: this node holds the generation that binding names
    \* Per coordinate: the latched answer is the currently promoted binding.
    \* `Quorum.lean`'s latch is an Option and never empties, so FALSE covers
    \* both never-learned and overtaken-by-a-later-promotion.
    learned,
    mergeOnly,  \* per coordinate: the difference is how the data is tiled, not what it is
    probe,      \* per coordinate: what trying the swap established
    advertised, \* per coordinate: offered to peers
    inconclusive

C == INSTANCE Chain

chainVars == <<head, safe, finalized, reorgs>>
fileVars == <<state, promoted, matches, learned, mergeOnly, probe, advertised, inconclusive>>
vars == <<head, safe, finalized, reorgs,
          state, promoted, matches, learned, mergeOnly, probe, advertised, inconclusive>>

ChainStep == C!ChainNext /\ UNCHANGED fileVars
Extends   == C!Extend /\ UNCHANGED fileVars
MarksSafe == (\E s \in 0..MaxBlock : C!MarkSafe(s)) /\ UNCHANGED fileVars
Finalizes == (\E f \in 0..MaxBlock : C!Finalize(f)) /\ UNCHANGED fileVars

(***************************************************************************)
(* One name per block, so a name is also a chain position. It already was     *)
(* one - Spanned reads names as an ordering and Follow covers them lowest     *)
(* first - and leaving it implicit is what let the model carry a position     *)
(* with no chain behind it.                                                   *)
(***************************************************************************)
Coords == 1..MaxBlock

(***************************************************************************)
(* Held is an aligned file. CutStub is the partial span, covering the head    *)
(* step under a name of its own, so the canonical name is covered by nothing  *)
(* while it stands. Rebuilt is the canonical name carrying bytes assembled    *)
(* here.                                                                      *)
(***************************************************************************)
NotTried    == "NotTried"
NoAnswer    == "NoAnswer"
DataDiffers == "DataDiffers"
Probes == {NotTried, NoAnswer, DataDiffers}

Held    == "Held"
CutStub == "CutStub"
Rebuilt == "Rebuilt"
\* Nothing covers the name and execution has not reached it. One state, two
\* causes: a trim took the data off, or the chain has not produced it yet. They
\* are observably the same - nothing is held and nothing may be offered - and
\* the same forward path ends both, which is why there is no fifth kind.
Removed == "Removed"
StateKinds == {Held, CutStub, Rebuilt, Removed}

TypeOK ==
    /\ C!ChainTypeOK
    /\ state      \in [Coords -> StateKinds]
    /\ promoted   \in [Coords -> BOOLEAN]
    /\ matches    \in [Coords -> BOOLEAN]
    /\ learned    \in [Coords -> BOOLEAN]
    /\ mergeOnly  \in [Coords -> BOOLEAN]
    /\ probe      \in [Coords -> Probes]
    /\ advertised \in [Coords -> BOOLEAN]
    /\ inconclusive \in 0..MaxInconclusive

\* The offer names a coordinate whose canonical binding names a generation
\* this node does not hold. Read off the latch, not the tally: a binding with
\* quorum the node has not learned of is nothing for it to be wrong about.
Undeliverable(n) == learned[n] /\ ~matches[n]

\* A node that covers nothing, under a chain at block zero. Nothing is
\* promoted because no binding can clear the floor at a coordinate the chain
\* has not produced, and nothing is offered because nothing is held.
Init ==
    /\ C!ChainInit
    /\ state      = [n \in Coords |-> Removed]
    /\ promoted   = [n \in Coords |-> FALSE]
    /\ matches    = [n \in Coords |-> FALSE]
    /\ learned    = [n \in Coords |-> FALSE]
    /\ mergeOnly  = [n \in Coords |-> FALSE]
    /\ probe      = [n \in Coords |-> NotTried]
    /\ advertised = [n \in Coords |-> FALSE]
    /\ inconclusive = 0

(***************************************************************************)
(* The cut. The file stops at the target, a stub takes the head step, and    *)
(* this node no longer holds whatever the canonical binding names. Driven by  *)
(* the chain, not chosen. A step of the node's own, which is why no invariant *)
(* here forbids coverage above the head: a reorg the node did not choose      *)
(* leaves a window only its reaction closes.                                  *)
(***************************************************************************)
Cut(n) ==
    /\ state[n] = Held
    /\ n > head
    /\ state' = [state EXCEPT ![n] = CutStub]
    /\ matches' = [matches EXCEPT ![n] = FALSE]
    /\ advertised' = [advertised EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<chainVars, promoted, learned, mergeOnly, probe, inconclusive>>

(***************************************************************************)
(* The replacement the class was missing a rule for. The merge ladder takes   *)
(* the stub as an ordinary input and assembles the canonical name from it,    *)
(* which is what stops the name determining its bytes. It happens whether or  *)
(* not anything is tracking where the pieces came from.                       *)
(***************************************************************************)
Merge(n) ==
    /\ state[n] = CutStub
    /\ state' = [state EXCEPT ![n] = Rebuilt]
    /\ UNCHANGED <<chainVars, promoted, matches, learned, mergeOnly, advertised, probe, inconclusive>>

(***************************************************************************)
(* The tally falls below the floor, as it does once enough issuers have cut  *)
(* the range. Promotion can be lost; canonical is remembered - so the latch  *)
(* keeps its answer, which keeps the old set usable while a replacement      *)
(* earns votes.                                                              *)
(***************************************************************************)
PromotionLost(n) ==
    /\ promoted[n]
    /\ ~matches[n]
    /\ promoted' = [promoted EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<chainVars, state, matches, learned, mergeOnly, probe, inconclusive, advertised>>

(***************************************************************************)
(* A binding clears the floor, naming this node's generation or another. The *)
(* latch follows in a later step, never this one.                            *)
(*                                                                          *)
(* Guarded on nothing being promoted here: one vote per issuer per coordinate *)
(* means two bindings can never both clear the floor                         *)
(* (`at_most_one_quorum_per_coord`), so a replacement is reached through      *)
(* PromotionLost rather than by promoting over the top.                      *)
(***************************************************************************)
Promote(n) ==
    /\ ~promoted[n]
    \* No binding clears the floor at a coordinate the chain has not produced.
    /\ n <= head
    /\ promoted' = [promoted EXCEPT ![n] = TRUE]
    /\ learned' = [learned EXCEPT ![n] = FALSE]
    /\ \/ matches' = [matches EXCEPT ![n] = TRUE]
       \/ matches' = [matches EXCEPT ![n] = FALSE]
    \* Whether losing means holding other data or the same data tiled another
    \* way follows from which generation was promoted, not from a choice the
    \* node makes afterwards.
    /\ \/ mergeOnly' = [mergeOnly EXCEPT ![n] = TRUE]
       \/ mergeOnly' = [mergeOnly EXCEPT ![n] = FALSE]
    \* A probe answers about one binding. Promoting another at the coordinate
    \* makes the answer stale, which is why the code's adoption request carries
    \* the canonical version it was checked against.
    /\ probe' = [probe EXCEPT ![n] = NotTried]
    /\ UNCHANGED <<chainVars, state, advertised, inconclusive>>

Learn(n) ==
    /\ promoted[n]
    /\ ~learned[n]
    /\ learned' = [learned EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<chainVars, state, promoted, matches, mergeOnly, advertised, probe, inconclusive>>

\* The publish gate. A coordinate with no canonical answer yet may be offered:
\* that is how a candidate is put forward. A binding this node has learned and
\* lost is withheld.
Advertise(n) ==
    /\ ~advertised[n]
    /\ state[n] \in {Held, Rebuilt}
    /\ ~(WithholdOnLearned /\ Undeliverable(n))
    /\ advertised' = [advertised EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<chainVars, state, promoted, matches, learned, mergeOnly, probe, inconclusive>>

Withhold(n) ==
    /\ advertised[n]
    /\ WithholdOnLearned
    /\ Undeliverable(n)
    /\ advertised' = [advertised EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<chainVars, state, promoted, matches, learned, mergeOnly, probe, inconclusive>>

(***************************************************************************)
(* The replacement, and the only arm that ends the matter: the canonical     *)
(* generation arrives and the file is swapped for it.                        *)
(*                                                                          *)
(* Trying the swap is also how the node learns whether a swap can work -     *)
(* nothing before that step tells a tiling difference from a data one, so    *)
(* the model may not read mergeOnly as something the node already knows.     *)
Probing(n) ==
    /\ ReplacementRuns
    /\ Undeliverable(n)
    /\ probe[n] # DataDiffers

(* The tiling case: the bytes check out, so the swap stands.                 *)
FetchSwapsIt(n) ==
    /\ Probing(n)
    /\ mergeOnly[n]
    /\ state' = [state EXCEPT ![n] = Held]
    /\ matches' = [matches EXCEPT ![n] = TRUE]
    /\ probe' = [probe EXCEPT ![n] = NotTried]
    /\ UNCHANGED <<chainVars, promoted, learned, mergeOnly, advertised, inconclusive>>

(* The data case: nothing to swap to. Only the staged copy goes, the live    *)
(* files are untouched, and the answer now stands.                           *)
FetchFindsTheDataDiffers(n) ==
    /\ Probing(n)
    /\ ~mergeOnly[n]
    /\ probe' = [probe EXCEPT ![n] = DataDiffers]
    /\ UNCHANGED <<chainVars, state, promoted, matches, learned, mergeOnly, advertised, inconclusive>>

(* And the case that keeps the rule honest: the probe did not finish. A check   *)
(* that could not run has compared nothing and says nothing about whose data is *)
(* right, so it has to be retried rather than taken for an answer - treating it *)
(* as one latches a transient and the name is never fetched again. Bounded so   *)
(* liveness stays checkable: the model assumes the check eventually answers.     *)
FetchCannotTell(n) ==
    /\ Probing(n)
    /\ ~mergeOnly[n]
    /\ inconclusive < MaxInconclusive
    /\ probe' = [probe EXCEPT ![n] = NoAnswer]
    /\ inconclusive' = inconclusive + 1
    /\ UNCHANGED <<chainVars, state, promoted, matches, learned, mergeOnly, advertised>>

(***************************************************************************)
(* The recovery, and a construct above the fetch rather than its peer. State  *)
(* and storage come off down to the unwind point and the node re-executes     *)
(* from there, writing each file as it reaches it.                           *)
(*                                                                          *)
(* The two arms are not interchangeable. Re-deriving fixes what the data is, *)
(* never how this node tiles it - the tiling comes from its own step          *)
(* boundaries, which running again does not change - so it leaves at most a   *)
(* tiling difference and only a fetch closes one.                            *)
(*                                                                          *)
(* And it is one act over a target, not a decision per coordinate: everything *)
(* above the point comes off, so choosing it for one drags the rest through.  *)
(***************************************************************************)
Spanned(t) == {n \in Coords : n >= t}

(* The unwind is taken on what the probe established, not on a difference the   *)
(* node is assumed to have classified for itself. Without routing it is taken   *)
(* on the bare difference, which is the defect: no probe, so a tiling           *)
(* difference is re-derived too.                                               *)
NeedsRederiving(n) ==
    /\ Undeliverable(n)
    /\ IF RouteOnDifference THEN probe[n] = DataDiffers ELSE TRUE

(* Step one and two of the macro, which are one act on this node: the tip goes  *)
(* down and the data above it comes off. The name the target lands inside keeps *)
(* its head step as a stub; the names wholly above are simply gone until        *)
(* execution comes back to them.                                               *)
(*                                                                            *)
(* Nothing is re-derived here. That is the point of reading the unwind as a    *)
(* The unwind. It removes the data, sets the tip, restarts consensus and exits  *)
(* - four parts, all of them inside the one call, and getting the data back is  *)
(* not among them. One action here because the call does not wait: what follows *)
(* is the node coming forward again, and the archive's part in that is a        *)
(* separate action below.                                                      *)
(***************************************************************************)
Unwind(t) ==
    /\ ReplacementRuns
    /\ t <= head
    /\ \E n \in Spanned(t) : NeedsRederiving(n)
    /\ \E n \in Spanned(t) : state[n] # Removed
    /\ state' = [n \in Coords |->
            IF n = t THEN CutStub
            ELSE IF n \in Spanned(t) THEN Removed
            ELSE state[n]]
    /\ matches' = [n \in Coords |->
            IF n \in Spanned(t) THEN FALSE ELSE matches[n]]
    /\ advertised' = [n \in Coords |->
            IF n \in Spanned(t) THEN FALSE ELSE advertised[n]]
    \* What the probe established was about data that has just come off, so it
    \* says nothing about whatever the resync produces. A fresh one has to run.
    /\ probe' = [n \in Coords |->
            IF n \in Spanned(t) THEN NotTried ELSE probe[n]]
    /\ UNCHANGED <<chainVars, promoted, learned, mergeOnly, inconclusive>>

(***************************************************************************)
(* The archive following the node's tip back up. Syncing is a mode of the    *)
(* node, not of the archive: it covers a range once the tip reaches it, which *)
(* is the ordinary production path. Lowest first, because the tip comes       *)
(* forward.                                                                  *)
(*                                                                          *)
(* What comes back is this node's own generation again, re-derived from      *)
(* agreed inputs - so what can remain is the tiling, which is why mergeOnly   *)
(* holds afterwards. It reaches the stub too, and the race between that and   *)
(* the merge ladder is the hazard this module is named for.                  *)
(***************************************************************************)
Follow(n) ==
    /\ state[n] # Held
    /\ n <= head
    /\ \A m \in Coords : m < n => state[m] = Held
    /\ state' = [state EXCEPT ![n] = Held]
    /\ mergeOnly' = [mergeOnly EXCEPT ![n] = TRUE]
    \* Same reason the tip move clears it: a probe answers about particular
    \* bytes, and the resync has just replaced them.
    /\ probe' = [probe EXCEPT ![n] = NotTried]
    /\ UNCHANGED <<chainVars, promoted, matches, learned, advertised, inconclusive>>

ArchiveNext ==
    \/ \E n \in Coords : Cut(n)
    \/ \E n \in Coords : Merge(n)
    \/ \E n \in Coords : PromotionLost(n)
    \/ \E n \in Coords : Promote(n)
    \/ \E n \in Coords : Learn(n)
    \/ \E n \in Coords : Advertise(n)
    \/ \E n \in Coords : Withhold(n)
    \/ \E n \in Coords : FetchSwapsIt(n)
    \/ \E n \in Coords : FetchFindsTheDataDiffers(n)
    \/ \E n \in Coords : FetchCannotTell(n)
    \/ \E t \in Coords : Unwind(t)
    \/ \E n \in Coords : Follow(n)

Next == ChainStep \/ ArchiveNext

\* Only the node's own actions are fair: obliging the cut or the roster's
\* promote/lose cycle would say the environment owes the node something.
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(Extends)
    /\ WF_vars(MarksSafe)
    /\ WF_vars(Finalizes)
    /\ \A n \in Coords : WF_vars(Merge(n))
    \* Strong, throughout: each is enabled only intermittently, and under weak
    \* fairness a coordinate churned often enough is never looked at or replaced
    \* at all - which would make the node's own business conditional on the
    \* roster holding still.
    /\ \A n \in Coords : SF_vars(Learn(n))
    /\ \A n \in Coords : SF_vars(Withhold(n))
    /\ \A n \in Coords : SF_vars(FetchSwapsIt(n))
    /\ \A n \in Coords : SF_vars(FetchFindsTheDataDiffers(n))
    /\ \A t \in Coords : SF_vars(Unwind(t))
    \* Likewise: under weak fairness a node unwound often enough never covers
    \* the range at all.
    /\ \A n \in Coords : SF_vars(Follow(n))

\* The refinement obligation: every behaviour of this module, read through
\* the three positions alone, is a behaviour the forkchoice contract allows.
RefinesChain == C!ChainSpec

(***************************************************************************)
(* It may offer a candidate while nothing there has quorum, and it may be    *)
(* behind the ledger, but it does not go on offering a binding it has learned *)
(* and lost. Liveness and not an invariant: the gate runs at publish time, so *)
(* an invariant would forbid a window no implementation can close.           *)
(***************************************************************************)
ALostNameStopsBeingOffered ==
    \A n \in Coords :
        (advertised[n] /\ Undeliverable(n))
            ~> (~advertised[n] \/ ~Undeliverable(n))

\* A stub covers the head step until the node has run forward past it, so one
\* that stands for ever is a file class with no exit rather than a step on the
\* way to one.
AStubIsReplaced ==
    \A n \in Coords : state[n] = CutStub ~> state[n] # CutStub

(***************************************************************************)
(* The replacement process itself: a copy that lost does not merely stop      *)
(* being offered, the canonical generation comes in - or the node has dropped *)
(* a range it still owes. Resolved rather than matching, because promoting a  *)
(* replacement resolves it too; that is unfair, so the behaviours where the   *)
(* latched answer stands are explored and there only replacement resolves it. *)
(***************************************************************************)
ALosingCopyIsReplaced ==
    \A n \in Coords : Undeliverable(n) ~> ~Undeliverable(n)

(***************************************************************************)
(* A tiling difference is not a reason to re-derive: the replay would tile it *)
(* the same way, so that arm never finishes the case.                         *)
(*                                                                           *)
(* Over the act, not each coordinate, because the act is one - a merge-only   *)
(* coordinate may be dragged through an unwind another needed, and refusing   *)
(* that would refuse the node its recovery. What a tiling difference may not  *)
(* be is the reason.                                                          *)
(*                                                                           *)
(* The consequent names ~mergeOnly rather than reusing the routing guard: a   *)
(* guard that routes on nothing would satisfy a property written in terms of  *)
(* itself.                                                                    *)
(***************************************************************************)
NoUnwindForTilingAlone ==
    (\E t \in Coords : Unwind(t))
        => (\E n \in Coords : Undeliverable(n) /\ ~mergeOnly[n])

AMergeOnlyDifferenceIsSwapped == [][NoUnwindForTilingAlone]_vars

\* A stub is never offered under the canonical name: it promises only what
\* its own name says, which is what keeps the trim from creating a mismatch
\* on its own.
AStubIsNeverOffered ==
    \A n \in Coords : state[n] = CutStub => ~advertised[n]

\* Nor a range whose data has come off: between the tip moving and the resync
\* reaching a coordinate the node holds nothing for it.
ARemovedRangeIsNeverOffered ==
    \A n \in Coords : state[n] = Removed => ~advertised[n]

(***************************************************************************)
(* Whatever came off is covered again. Held, not merely not-Removed: a node  *)
(* that stopped at the cut would satisfy the weaker form while leaving every  *)
(* range above it uncovered for good. The unwind cannot discharge this - the  *)
(* call exits first, so only the ordinary forward path makes it true.         *)
(***************************************************************************)
CoverageFollowsTheTip ==
    \A n \in Coords : state[n] # Held ~> state[n] = Held

=============================================================================
