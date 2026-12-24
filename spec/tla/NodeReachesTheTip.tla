-------------------------- MODULE NodeReachesTheTip --------------------------
(***************************************************************************)
(* A node joins the fleet and catches up. The question is whether it always   *)
(* does, and the answer must not depend on an archive being there: a node     *)
(* syncs from genesis by executing blocks, and an archive only makes that     *)
(* cheaper. `_NoArchive` is that statement as a config - it switches the      *)
(* archive off entirely and still has to pass.                                *)
(*                                                                           *)
(* A refinement of `Chain`. The node reads the anchor and never writes to it. *)
(*                                                                           *)
(* Syncing is not carried as a state. It is a node sitting below the chain    *)
(* head, however it got there, so it is derived - which is what makes the     *)
(* four causes one shape: a fresh join, a restart behind the last flush, a    *)
(* wipe, and an unwind all leave the node in the same place and differ only   *)
(* in how they got there.                                                     *)
(*                                                                           *)
(* `Start` is that observation as a single action. What a node's tip becomes  *)
(* when it comes up is the greater of where it was and what its files cover,  *)
(* so a fresh node with no files starts at genesis and a restarted one        *)
(* resumes from its files. The reset is forward-only, which is what makes the *)
(* trim belong inside the unwind rather than after it: leave the files above  *)
(* the tip and the next start undoes the unwind.                              *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    MaxBlock,
    MaxReorgs,
    ReorgRespectsFinality,
    Nodes,            \* at least two: an archive is another node's files
    MaxStarts,        \* bound on starts, so liveness is checkable
    MaxUnwinds,       \* bound on unwinds, same reason
    RetireDistance,   \* files may hold up to the anchor less this
    ArchiveAssists,   \* FALSE models a fleet with no archive to sync from
    TrimInsideUnwind  \* FALSE models an unwind that moves the tip and not the files

VARIABLES
    head, safe, finalized, reorgs,  \* the anchor, refined from Chain
    live,     \* per node: it is up
    tip,      \* per node: where its coverage ends - the one non-monotone quantity
    filesTo,  \* per node: what its files cover, and what a start resumes from
    starts,
    unwinds

C == INSTANCE Chain

chainVars == <<head, safe, finalized, reorgs>>
nodeVars == <<live, tip, filesTo, starts, unwinds>>
vars == <<head, safe, finalized, reorgs, live, tip, filesTo, starts, unwinds>>

Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b

(***************************************************************************)
(* The last block files may hold. Retire is an offset to the anchor like      *)
(* every other archive position, so a node cannot publish what a reorg could  *)
(* still contradict.                                                          *)
(***************************************************************************)
RetireBound == C!Behind(RetireDistance)

(***************************************************************************)
(* Syncing is a mode of the node, not a state it carries, and not something   *)
(* the archive has: the archive covers a range once the node's tip reaches it. *)
(***************************************************************************)
Syncing(n) == live[n] /\ tip[n] < head

(***************************************************************************)
(* What some other live node can serve. An archive is not a separate kind of  *)
(* thing here - it is the files another node already holds, which is why      *)
(* turning it off is one constant and not a different model.                  *)
(***************************************************************************)
Servers(n) == {m \in Nodes : m # n /\ live[m]}
ArchiveOffer(n) ==
    IF ~ArchiveAssists THEN 0
    ELSE IF Servers(n) = {} THEN 0
    ELSE CHOOSE v \in {filesTo[m] : m \in Servers(n)} :
            \A m \in Servers(n) : filesTo[m] <= v

TypeOK ==
    /\ C!ChainTypeOK
    /\ live    \in [Nodes -> BOOLEAN]
    /\ tip     \in [Nodes -> 0..MaxBlock]
    /\ filesTo \in [Nodes -> 0..MaxBlock]
    /\ starts  \in 0..MaxStarts
    /\ unwinds \in 0..MaxUnwinds

Init ==
    /\ C!ChainInit
    /\ live    = [n \in Nodes |-> FALSE]
    /\ tip     = [n \in Nodes |-> 0]
    /\ filesTo = [n \in Nodes |-> 0]
    /\ starts  = 0
    /\ unwinds = 0

ChainStep == C!ChainNext /\ UNCHANGED nodeVars
Extends   == C!Extend /\ UNCHANGED nodeVars
MarksSafe == (\E s \in 0..MaxBlock : C!MarkSafe(s)) /\ UNCHANGED nodeVars
Finalizes == (\E f \in 0..MaxBlock : C!Finalize(f)) /\ UNCHANGED nodeVars

(***************************************************************************)
(* Coming up: a fresh join and a restart are the same step, separated only by *)
(* what is on disk. The reset is forward-only, which is `FillDBFromSnapshots` *)
(* advancing progress to what the files cover and never lowering it.          *)
(***************************************************************************)
Start(n) ==
    /\ ~live[n]
    /\ starts < MaxStarts
    /\ live' = [live EXCEPT ![n] = TRUE]
    /\ tip' = [tip EXCEPT ![n] = Max(tip[n], filesTo[n])]
    /\ starts' = starts + 1
    /\ UNCHANGED <<chainVars, filesTo, unwinds>>

Stop(n) ==
    /\ live[n]
    /\ live' = [live EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<chainVars, tip, filesTo, starts, unwinds>>

(***************************************************************************)
(* Starting from scratch: the datadir goes, so both the tip and the files do. *)
(* It is the same gap as every other cause, which is the point of having it   *)
(* here rather than as an injected fault.                                     *)
(***************************************************************************)
Wipe(n) ==
    /\ ~live[n]
    /\ tip[n] + filesTo[n] > 0
    /\ tip' = [tip EXCEPT ![n] = 0]
    /\ filesTo' = [filesTo EXCEPT ![n] = 0]
    /\ UNCHANGED <<chainVars, live, starts, unwinds>>

(***************************************************************************)
(* The slow path, and the one that is always there: execute the next block.   *)
(* Nothing gates it on a peer or on a file, which is why convergence does not  *)
(* depend on an archive existing.                                             *)
(***************************************************************************)
Execute(n) ==
    /\ live[n]
    /\ tip[n] < head
    /\ tip' = [tip EXCEPT ![n] = tip[n] + 1]
    /\ UNCHANGED <<chainVars, live, filesTo, starts, unwinds>>

(***************************************************************************)
(* The fast path: take another node's files and let the forward-only reset    *)
(* carry the tip up with them. This is the whole of what an archive buys - it *)
(* closes the same gap the slow path closes, in one step instead of many.      *)
(***************************************************************************)
Seed(n) ==
    /\ live[n]
    /\ ArchiveOffer(n) > filesTo[n]
    /\ filesTo' = [filesTo EXCEPT ![n] = ArchiveOffer(n)]
    /\ tip' = [tip EXCEPT ![n] = Max(tip[n], ArchiveOffer(n))]
    /\ UNCHANGED <<chainVars, live, starts, unwinds>>

(***************************************************************************)
(* A node turns what it has executed into files, bounded by the retire        *)
(* offset so nothing is published that a reorg could still contradict.        *)
(***************************************************************************)
Produce(n) ==
    /\ live[n]
    /\ filesTo[n] < Min(tip[n], RetireBound)
    /\ filesTo' = [filesTo EXCEPT ![n] = filesTo[n] + 1]
    /\ UNCHANGED <<chainVars, live, tip, starts, unwinds>>

(***************************************************************************)
(* An unwind removes the data and sets the tip, in one act. The trim is part  *)
(* of that act rather than a step after it: with the files left above the     *)
(* tip, the next start's forward-only reset puts the tip back and the unwind  *)
(* never happened.                                                            *)
(***************************************************************************)
Unwind(n, k) ==
    /\ live[n]
    /\ unwinds < MaxUnwinds
    /\ k < tip[n]
    /\ tip' = [tip EXCEPT ![n] = k]
    /\ filesTo' = [filesTo EXCEPT ![n] =
                     IF TrimInsideUnwind THEN Min(filesTo[n], k) ELSE filesTo[n]]
    /\ unwinds' = unwinds + 1
    /\ UNCHANGED <<chainVars, live, starts>>

NodeNext ==
    \/ \E n \in Nodes : Start(n)
    \/ \E n \in Nodes : Stop(n)
    \/ \E n \in Nodes : Wipe(n)
    \/ \E n \in Nodes : Execute(n)
    \/ \E n \in Nodes : Seed(n)
    \/ \E n \in Nodes : Produce(n)
    \/ \E n \in Nodes, k \in 0..MaxBlock : Unwind(n, k)

Next == ChainStep \/ NodeNext

(***************************************************************************)
(* Executing is strongly fair: it is enabled only while the node is both up   *)
(* and behind, and stopping keeps taking that away, so weak fairness would    *)
(* let a node that is stopped often enough never catch up at all. Starting is *)
(* fair so a node that went down comes back. Stopping, wiping and unwinding   *)
(* are not fair - they are things that happen to a node, never work it owes.  *)
(* Nor is seeding: an archive that must be used would not be an optimization. *)
(***************************************************************************)
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(Extends)
    /\ WF_vars(MarksSafe)
    /\ WF_vars(Finalizes)
    /\ \A n \in Nodes : SF_vars(Execute(n))
    /\ \A n \in Nodes : WF_vars(Start(n))

RefinesChain == C!ChainSpec

(***************************************************************************)
(* A node never has files covering more than it has executed. This is where   *)
(* the trim has to be inside the unwind: break that and the files sit above   *)
(* the tip, which is both a claim to serve what the node no longer has and    *)
(* the input the next start resets the tip from.                              *)
(***************************************************************************)
FilesNeverAboveTip == \A n \in Nodes : filesTo[n] <= tip[n]

(***************************************************************************)
(* Nothing is published that a reorg could still contradict.                  *)
(***************************************************************************)
FilesStayBelowRetire == \A n \in Nodes : filesTo[n] <= Max(RetireBound, 0)

(***************************************************************************)
(* The question. Stated per block rather than against the head, because the    *)
(* head advances for ever and no node holds "my tip equals the head" for long. *)
(* The escape is a node that has gone away: liveness is owed by nodes that are *)
(* in the fleet, not by ones that have left it.                                *)
(***************************************************************************)
EveryLiveNodeReachesTheTip ==
    \A n \in Nodes, b \in 1..MaxBlock :
        (live[n] /\ b <= finalized) ~> (tip[n] >= b \/ ~live[n])

=============================================================================
