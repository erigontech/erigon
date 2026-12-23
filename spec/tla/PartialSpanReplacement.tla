-------------------------- MODULE PartialSpanReplacement --------------------------
(***************************************************************************)
(* The third class of file, beside the retention set and the cache set: the   *)
(* partial span a trim leaves behind, and what replaces it.                   *)
(*                                                                           *)
(* An unwind cuts a canonical range at its target and emits a stub for the    *)
(* head step under a name of its own, so the stub is never offered under the  *)
(* canonical name. The merge ladder then assembles that name out of the stub  *)
(* plus re-collated pieces, and those bytes are not the ones the fleet had.   *)
(*                                                                           *)
(* Holding bytes of its own is not by itself a fault. While no consensus has  *)
(* settled the name, this node's copy is a candidate, and offering it is how  *)
(* a candidate comes to be considered at all - a node that withheld every     *)
(* file it had assembled would never put one forward. What the class needs is *)
(* a replacement process: once the name settles on bytes this node does not   *)
(* have, its copy has to go and the settled one has to come in.               *)
(*                                                                           *)
(* Settlement is observed, not known. A name the fleet has settled is one     *)
(* this node learns about afterwards, so what it may be held to is what it    *)
(* has seen.                                                                 *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    Names,           \* canonical names a trim can cut
    MaxUnwinds,      \* bound on cuts, so liveness is checkable
    ReplacementRuns, \* FALSE models a node that never replaces a losing copy
    WithholdOnSeen,  \* FALSE models advertising a settlement already seen to be lost
    MaxInconclusive,  \* bound on probes that cannot tell, so liveness is checkable
    RouteOnDifference \* FALSE models unwinding without probing first

VARIABLES
    state,      \* per name: what covers it here
    settled,    \* per name: whether the fleet has agreed what the name means
    matches,    \* per name: this node's bytes are the agreed ones
    seen,       \* per name: this node has observed the settlement
    mergeOnly,  \* per name: the difference is how the data is tiled, not what it is
    replacedBy, \* per name: which arm last replaced it
    probe,      \* per name: what trying the swap established
    advertised, \* per name: offered to peers
    unwinds,
    inconclusive

vars == <<state, settled, matches, seen, mergeOnly, replacedBy, probe, advertised, unwinds, inconclusive>>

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

NoArm   == "NoArm"
ByFetch == "ByFetch"
ByUnwind == "ByUnwind"
Arms == {NoArm, ByFetch, ByUnwind}

Held    == "Held"
CutStub == "CutStub"
Rebuilt == "Rebuilt"
StateKinds == {Held, CutStub, Rebuilt}

TypeOK ==
    /\ state      \in [Names -> StateKinds]
    /\ settled    \in [Names -> BOOLEAN]
    /\ matches    \in [Names -> BOOLEAN]
    /\ seen       \in [Names -> BOOLEAN]
    /\ mergeOnly  \in [Names -> BOOLEAN]
    /\ replacedBy \in [Names -> Arms]
    /\ probe      \in [Names -> Probes]
    /\ advertised \in [Names -> BOOLEAN]
    /\ unwinds    \in 0..MaxUnwinds
    /\ inconclusive \in 0..MaxInconclusive

(***************************************************************************)
(* A name whose bytes the fleet has agreed, where this node holds other ones, *)
(* is undeliverable: a peer asking for it would be told to expect bytes this  *)
(* node does not have. Before settlement there is nothing to be wrong about.  *)
(***************************************************************************)
Undeliverable(n) == settled[n] /\ ~matches[n]

Init ==
    /\ state      = [n \in Names |-> Held]
    /\ settled    = [n \in Names |-> TRUE]
    /\ matches    = [n \in Names |-> TRUE]
    /\ seen       = [n \in Names |-> TRUE]
    /\ mergeOnly  = [n \in Names |-> FALSE]
    /\ replacedBy = [n \in Names |-> NoArm]
    /\ probe      = [n \in Names |-> NotTried]
    /\ advertised = [n \in Names |-> TRUE]
    /\ unwinds    = 0
    /\ inconclusive = 0

(***************************************************************************)
(* The cut. The aligned file stops at the target and a stub takes the head    *)
(* step, so the canonical name is no longer covered and no longer offered.    *)
(* Whatever the fleet had agreed for it, this node no longer holds.           *)
(***************************************************************************)
Cut(n) ==
    /\ unwinds < MaxUnwinds
    /\ state[n] = Held
    /\ state' = [state EXCEPT ![n] = CutStub]
    /\ matches' = [matches EXCEPT ![n] = FALSE]
    /\ advertised' = [advertised EXCEPT ![n] = FALSE]
    /\ unwinds' = unwinds + 1
    /\ UNCHANGED <<settled, seen, mergeOnly, replacedBy, probe, inconclusive>>

(***************************************************************************)
(* The replacement the class was missing a rule for. The merge ladder takes   *)
(* the stub as an ordinary input and assembles the canonical name from it,    *)
(* which is what stops the name determining its bytes. It happens whether or  *)
(* not anything is tracking where the pieces came from.                       *)
(***************************************************************************)
Merge(n) ==
    /\ state[n] = CutStub
    /\ state' = [state EXCEPT ![n] = Rebuilt]
    /\ UNCHANGED <<settled, matches, seen, mergeOnly, replacedBy, advertised, unwinds, probe, inconclusive>>

(***************************************************************************)
(* Unsettling is what the cut does to the fleet's agreement, once enough of   *)
(* the fleet has cut the same range: the name is open again and this node's   *)
(* copy is one candidate among others.                                        *)
(***************************************************************************)
Unsettle(n) ==
    /\ settled[n]
    /\ ~matches[n]
    /\ settled' = [settled EXCEPT ![n] = FALSE]
    /\ seen' = [seen EXCEPT ![n] = FALSE]
    \* What the probe answered was about the settlement that is now gone.
    /\ probe' = [probe EXCEPT ![n] = NotTried]
    /\ UNCHANGED <<state, matches, mergeOnly, replacedBy, advertised, unwinds, inconclusive>>

(***************************************************************************)
(* The fleet settles the name, either on this node's bytes or on another's.   *)
(* Settling is not observed in the same step: this node learns of it          *)
(* afterwards, which is the whole of what it can be held to.                  *)
(***************************************************************************)
Settle(n) ==
    /\ ~settled[n]
    /\ settled' = [settled EXCEPT ![n] = TRUE]
    /\ seen' = [seen EXCEPT ![n] = FALSE]
    /\ \/ matches' = [matches EXCEPT ![n] = TRUE]
       \/ matches' = [matches EXCEPT ![n] = FALSE]
    \* Whether losing means holding other data or the same data tiled another
    \* way is settled with the name, not chosen by the node afterwards.
    /\ \/ mergeOnly' = [mergeOnly EXCEPT ![n] = TRUE]
       \/ mergeOnly' = [mergeOnly EXCEPT ![n] = FALSE]
    \* A probe answers about one settlement. Re-settling the name makes the
    \* answer stale, which is why the code's adoption request carries the
    \* canonical version it was checked against.
    /\ probe' = [probe EXCEPT ![n] = NotTried]
    /\ UNCHANGED <<state, replacedBy, advertised, unwinds, inconclusive>>

Observe(n) ==
    /\ settled[n]
    /\ ~seen[n]
    /\ seen' = [seen EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<state, settled, matches, mergeOnly, replacedBy, advertised, unwinds, probe, inconclusive>>

(***************************************************************************)
(* The publish gate. An unsettled name may be offered: that is how a candidate *)
(* is put forward. A settlement this node has seen and lost is withheld.       *)
(***************************************************************************)
Advertise(n) ==
    /\ ~advertised[n]
    /\ state[n] \in {Held, Rebuilt}
    /\ ~(WithholdOnSeen /\ seen[n] /\ Undeliverable(n))
    /\ advertised' = [advertised EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<state, settled, matches, seen, mergeOnly, replacedBy, unwinds, probe, inconclusive>>

Withhold(n) ==
    /\ advertised[n]
    /\ WithholdOnSeen
    /\ seen[n]
    /\ Undeliverable(n)
    /\ advertised' = [advertised EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<state, settled, matches, seen, mergeOnly, replacedBy, unwinds, probe, inconclusive>>

(***************************************************************************)
(* The replacement, and the only arm that ends the matter. The agreed bytes    *)
(* arrive from outside and the file is swapped for them, so what the node      *)
(* holds afterwards is what the fleet agreed rather than another candidate of  *)
(* its own. Without it the node has quietly dropped a range it still owes.     *)
(***************************************************************************)
(* Trying the swap is also how the node finds out whether a swap can work. It  *)
(* fetches the agreed bytes and checks them against what it derived; nothing   *)
(* before that step can tell a tiling difference from a difference in the data *)
(* itself. So the cheap arm is the probe, and the model may not read mergeOnly *)
(* as something the node already knows.                                        *)
Probing(n) ==
    /\ ReplacementRuns
    /\ seen[n]
    /\ Undeliverable(n)
    /\ probe[n] # DataDiffers

(* The tiling case: the bytes check out against what the node derived, so the  *)
(* swap stands and the name is settled business.                               *)
FetchSwapsIt(n) ==
    /\ Probing(n)
    /\ mergeOnly[n]
    /\ state' = [state EXCEPT ![n] = Held]
    /\ matches' = [matches EXCEPT ![n] = TRUE]
    /\ replacedBy' = [replacedBy EXCEPT ![n] = ByFetch]
    /\ probe' = [probe EXCEPT ![n] = NotTried]
    /\ UNCHANGED <<settled, seen, mergeOnly, advertised, unwinds, inconclusive>>

(* The data case: the agreed bytes do not agree with what this node derived, so *)
(* there is nothing to swap to. Only the staged copy goes; the live files are   *)
(* untouched, so the name is no better off and the answer now stands.           *)
FetchFindsTheDataDiffers(n) ==
    /\ Probing(n)
    /\ ~mergeOnly[n]
    /\ probe' = [probe EXCEPT ![n] = DataDiffers]
    /\ UNCHANGED <<state, settled, matches, seen, mergeOnly, replacedBy, advertised, unwinds, inconclusive>>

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
    /\ UNCHANGED <<state, settled, matches, seen, mergeOnly, replacedBy, advertised, unwinds>>

(***************************************************************************)
(* The recovery, and not the fetch's peer but a construct above it. An unwind  *)
(* is a local act over the running node: state and storage come off down to    *)
(* the unwind point, whatever is needed to make a checkpoint there is fetched, *)
(* and the node re-executes from it, writing each file as it reaches it.       *)
(*                                                                            *)
(* So it contains fetches of its own, and they are not this module's other     *)
(* arm. Those fetches build the checkpoint the replay starts from - which      *)
(* range comes from a peer and which from the replay is `reacquire`'s          *)
(* question, asked per range inside this one act. The other arm swaps a single *)
(* agreed file in. One supplies an input, the other supplies the answer.       *)
(*                                                                            *)
(* What re-deriving fixes is what the data is, never how this node tiles it:   *)
(* the tiling comes from this node's own step boundaries and merge schedule,   *)
(* which running again does not change. So it leaves at most a tiling          *)
(* difference, and only a fetch closes one - which is why neither arm stands   *)
(* in for the other.                                                          *)
(*                                                                            *)
(* It does not pass through the stub: writing files as execution reaches them  *)
(* is the whole of the recovery. A stub is what a trim leaves while execution  *)
(* has not come back yet, which is the perturbation and not the repair.        *)
(*                                                                            *)
(* And it is one act over a target, not a decision per name. Everything above  *)
(* the point comes off, so choosing this arm for one name drags every name     *)
(* above it through the same removal and replay. That is the cost the routing  *)
(* is about, and a per-name reading of it hides the cost entirely.             *)
(***************************************************************************)
Spanned(t) == {n \in Names : n >= t}

(* The unwind is taken on what the probe established, not on a difference the   *)
(* node is assumed to have classified for itself. Without routing it is taken   *)
(* on the bare difference, which is the defect: no probe, so a tiling           *)
(* difference is re-derived too.                                               *)
NeedsRederiving(n) ==
    /\ seen[n]
    /\ Undeliverable(n)
    /\ IF RouteOnDifference THEN probe[n] = DataDiffers ELSE TRUE

RecoverByUnwind(t) ==
    /\ ReplacementRuns
    /\ \E n \in Spanned(t) : NeedsRederiving(n)
    /\ state' = [n \in Names |->
            IF n \in Spanned(t) THEN Held ELSE state[n]]
    /\ mergeOnly' = [n \in Names |->
            IF n \in Spanned(t) THEN TRUE ELSE mergeOnly[n]]
    /\ advertised' = [n \in Names |->
            IF n \in Spanned(t) THEN FALSE ELSE advertised[n]]
    /\ replacedBy' = [n \in Names |->
            IF n \in Spanned(t) THEN ByUnwind ELSE replacedBy[n]]
    \* What the probe established was about data the replay has just replaced,
    \* so it says nothing about the new copy. A fresh one has to run.
    /\ probe' = [n \in Names |->
            IF n \in Spanned(t) THEN NotTried ELSE probe[n]]
    /\ UNCHANGED <<settled, matches, seen, unwinds, inconclusive>>

Next ==
    \/ \E n \in Names : Cut(n)
    \/ \E n \in Names : Merge(n)
    \/ \E n \in Names : Unsettle(n)
    \/ \E n \in Names : Settle(n)
    \/ \E n \in Names : Observe(n)
    \/ \E n \in Names : Advertise(n)
    \/ \E n \in Names : Withhold(n)
    \/ \E n \in Names : FetchSwapsIt(n)
    \/ \E n \in Names : FetchFindsTheDataDiffers(n)
    \/ \E n \in Names : FetchCannotTell(n)
    \/ \E t \in Names : RecoverByUnwind(t)

(***************************************************************************)
(* Only the node's own actions are fair. The cut is the perturbation it        *)
(* suffers, and settling and re-opening a name are the fleet's to do, so       *)
(* obliging any of them to happen would state that the environment owes the    *)
(* node something. Made fair, re-opening also lets the fleet churn a name for  *)
(* ever instead of the node ever replacing its copy, which says nothing about  *)
(* whether the replacement process works.                                     *)
(***************************************************************************)
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A n \in Names : WF_vars(Merge(n))
    \* The node reads the fleet's agreement repeatedly rather than once, so it
    \* catches a settlement that is there whenever it looks. Weak fairness would
    \* let re-opening take the name away between two looks for ever, which
    \* models a node that gives up rather than one that polls.
    /\ \A n \in Names : SF_vars(Observe(n))
    \* Strong fairness, because these are only enabled while the name is settled
    \* and lost, and the fleet re-opening it takes that away again. Under weak
    \* fairness a name churned often enough is never replaced at all, which
    \* would make the replacement process conditional on the fleet holding
    \* still. Once the node has seen it has lost, getting round to it is its
    \* own business.
    /\ \A n \in Names : SF_vars(Withhold(n))
    /\ \A n \in Names : SF_vars(FetchSwapsIt(n))
    /\ \A n \in Names : SF_vars(FetchFindsTheDataDiffers(n))
    /\ \A t \in Names : SF_vars(RecoverByUnwind(t))

(***************************************************************************)
(* What a node can be held to. It may offer a candidate while the name is open, *)
(* and it may be behind the fleet, but it does not go on offering a settlement  *)
(* it has seen and lost.                                                        *)
(*                                                                             *)
(* This is a liveness property and not an invariant, twice over. Settlement is  *)
(* observed, so a node is behind for a while however it is written; and the     *)
(* gate runs at publish time, so between learning and the next publish the      *)
(* stale offer stands. An invariant here would forbid a window no              *)
(* implementation can close, which is a statement about the model rather than   *)
(* about the system.                                                           *)
(***************************************************************************)
ALostNameStopsBeingOffered ==
    \A n \in Names :
        (advertised[n] /\ seen[n] /\ Undeliverable(n))
            ~> (~advertised[n] \/ ~Undeliverable(n))

(***************************************************************************)
(* A stub covers the head step until the node has run forward past it, so one *)
(* that stands for ever is a file class with no exit rather than a step on the *)
(* way to one.                                                                *)
(***************************************************************************)
AStubIsReplaced ==
    \A n \in Names : state[n] = CutStub ~> state[n] # CutStub

(***************************************************************************)
(* The replacement process itself. A copy that lost the settlement does not    *)
(* merely stop being offered - the agreed one comes in, or the node has         *)
(* dropped a range it still owes.                                               *)
(*                                                                             *)
(* Resolved, rather than matching, because the fleet re-opening the name        *)
(* resolves it too: while nothing is settled this node's copy is a candidate    *)
(* and there is nothing for it to match. Re-opening is the fleet's to do and    *)
(* not fair, so the behaviours where the settlement stands are explored, and    *)
(* there only the replacement resolves it.                                      *)
(***************************************************************************)
ALosingCopyIsReplaced ==
    \A n \in Names : Undeliverable(n) ~> ~Undeliverable(n)

(***************************************************************************)
(* A difference in how the data is tiled is not a reason to re-derive it. The  *)
(* swap closes a tiling difference and the replay cannot: the node would run   *)
(* again and tile it the same way, so the arm is not merely expensive for this *)
(* case but never finishes it.                                                 *)
(*                                                                            *)
(* Stated over the act and not over each name, because the act is one. A       *)
(* name whose difference is merge-only may still be dragged through an unwind  *)
(* some other name needed - that is collateral, and refusing it would be       *)
(* refusing the node its recovery. What a tiling difference may not be is the  *)
(* reason: no unwind runs unless some name is losing on the data itself.       *)
(*                                                                            *)
(* The consequent names ~mergeOnly directly rather than reusing the guard,     *)
(* which is the whole point - a guard that routes on nothing would satisfy a    *)
(* property written in terms of itself.                                        *)
(***************************************************************************)
NoUnwindForTilingAlone ==
    (\E n \in Names : replacedBy'[n] # replacedBy[n] /\ replacedBy'[n] = ByUnwind)
        => (\E n \in Names : seen[n] /\ Undeliverable(n) /\ ~mergeOnly[n])

AMergeOnlyDifferenceIsSwapped == [][NoUnwindForTilingAlone]_vars

(***************************************************************************)
(* A stub is never offered under the canonical name: it promises only what    *)
(* its own name says, which is what keeps the trim from creating a mismatch    *)
(* on its own.                                                                *)
(***************************************************************************)
AStubIsNeverOffered ==
    \A n \in Names : state[n] = CutStub => ~advertised[n]

=============================================================================
