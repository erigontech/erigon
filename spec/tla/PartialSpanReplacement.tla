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
    RouteOnDifference \* FALSE models unwinding for any difference, merge-only included

VARIABLES
    state,      \* per name: what covers it here
    settled,    \* per name: whether the fleet has agreed what the name means
    matches,    \* per name: this node's bytes are the agreed ones
    seen,       \* per name: this node has observed the settlement
    mergeOnly,  \* per name: the difference is how the data is tiled, not what it is
    replacedBy, \* per name: which arm last replaced it
    advertised, \* per name: offered to peers
    unwinds

vars == <<state, settled, matches, seen, mergeOnly, replacedBy, advertised, unwinds>>

(***************************************************************************)
(* Held is an aligned file. CutStub is the partial span, covering the head    *)
(* step under a name of its own, so the canonical name is covered by nothing  *)
(* while it stands. Rebuilt is the canonical name carrying bytes assembled    *)
(* here.                                                                      *)
(***************************************************************************)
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
    /\ advertised \in [Names -> BOOLEAN]
    /\ unwinds    \in 0..MaxUnwinds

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
    /\ advertised = [n \in Names |-> TRUE]
    /\ unwinds    = 0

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
    /\ UNCHANGED <<settled, seen, mergeOnly, replacedBy>>

(***************************************************************************)
(* The replacement the class was missing a rule for. The merge ladder takes   *)
(* the stub as an ordinary input and assembles the canonical name from it,    *)
(* which is what stops the name determining its bytes. It happens whether or  *)
(* not anything is tracking where the pieces came from.                       *)
(***************************************************************************)
Merge(n) ==
    /\ state[n] = CutStub
    /\ state' = [state EXCEPT ![n] = Rebuilt]
    /\ UNCHANGED <<settled, matches, seen, mergeOnly, replacedBy, advertised, unwinds>>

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
    /\ UNCHANGED <<state, matches, mergeOnly, replacedBy, advertised, unwinds>>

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
    /\ UNCHANGED <<state, replacedBy, advertised, unwinds>>

Observe(n) ==
    /\ settled[n]
    /\ ~seen[n]
    /\ seen' = [seen EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<state, settled, matches, mergeOnly, replacedBy, advertised, unwinds>>

(***************************************************************************)
(* The publish gate. An unsettled name may be offered: that is how a candidate *)
(* is put forward. A settlement this node has seen and lost is withheld.       *)
(***************************************************************************)
Advertise(n) ==
    /\ ~advertised[n]
    /\ state[n] \in {Held, Rebuilt}
    /\ ~(WithholdOnSeen /\ seen[n] /\ Undeliverable(n))
    /\ advertised' = [advertised EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<state, settled, matches, seen, mergeOnly, replacedBy, unwinds>>

Withhold(n) ==
    /\ advertised[n]
    /\ WithholdOnSeen
    /\ seen[n]
    /\ Undeliverable(n)
    /\ advertised' = [advertised EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<state, settled, matches, seen, mergeOnly, replacedBy, unwinds>>

(***************************************************************************)
(* The replacement process. A copy that lost the settlement goes and the      *)
(* agreed one comes in, which is the only way a withheld name becomes          *)
(* serveable again. Without it the node has quietly dropped a range it is     *)
(* still expected to cover.                                                   *)
(***************************************************************************)
ReplaceByFetch(n) ==
    /\ ReplacementRuns
    /\ seen[n]
    /\ Undeliverable(n)
    /\ RouteOnDifference /\ mergeOnly[n]
    /\ state' = [state EXCEPT ![n] = Held]
    /\ matches' = [matches EXCEPT ![n] = TRUE]
    /\ replacedBy' = [replacedBy EXCEPT ![n] = ByFetch]
    /\ UNCHANGED <<settled, seen, mergeOnly, advertised, unwinds>>

(***************************************************************************)
(* The other arm. Holding other data, rather than the same data tiled another *)
(* way, means what this node derived from it is wrong too, so the file cannot  *)
(* simply be swapped: the node has to unwind to before the range and derive it *)
(* again. That is the expensive arm, and it is the perturbation this module's  *)
(* own cut models, so taking it for a difference that does not need it is how  *)
(* a node makes more cut names for itself.                                     *)
(***************************************************************************)
ReplaceByUnwind(n) ==
    /\ ReplacementRuns
    /\ seen[n]
    /\ Undeliverable(n)
    /\ (~mergeOnly[n] \/ ~RouteOnDifference)
    /\ state' = [state EXCEPT ![n] = Held]
    /\ matches' = [matches EXCEPT ![n] = TRUE]
    /\ replacedBy' = [replacedBy EXCEPT ![n] = ByUnwind]
    /\ UNCHANGED <<settled, seen, mergeOnly, advertised, unwinds>>

Next ==
    \/ \E n \in Names : Cut(n)
    \/ \E n \in Names : Merge(n)
    \/ \E n \in Names : Unsettle(n)
    \/ \E n \in Names : Settle(n)
    \/ \E n \in Names : Observe(n)
    \/ \E n \in Names : Advertise(n)
    \/ \E n \in Names : Withhold(n)
    \/ \E n \in Names : ReplaceByFetch(n)
    \/ \E n \in Names : ReplaceByUnwind(n)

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
    /\ \A n \in Names : SF_vars(ReplaceByFetch(n))
    /\ \A n \in Names : SF_vars(ReplaceByUnwind(n))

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
(* cheap arm swaps the file; the expensive one unwinds, and unwinding is what  *)
(* cuts canonical ranges in the first place, so spending it on a difference    *)
(* that does not need it is a node making work it will have to recover from.   *)
(***************************************************************************)
MergeOnlyCostsNoUnwind ==
    \A n \in Names :
        (mergeOnly[n] /\ replacedBy'[n] # replacedBy[n]) => replacedBy'[n] = ByFetch

AMergeOnlyDifferenceIsSwapped == [][MergeOnlyCostsNoUnwind]_vars

(***************************************************************************)
(* A stub is never offered under the canonical name: it promises only what    *)
(* its own name says, which is what keeps the trim from creating a mismatch    *)
(* on its own.                                                                *)
(***************************************************************************)
AStubIsNeverOffered ==
    \A n \in Names : state[n] = CutStub => ~advertised[n]

=============================================================================
