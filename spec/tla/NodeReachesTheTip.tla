-------------------------- MODULE NodeReachesTheTip --------------------------
(***************************************************************************)
(* A node joins the fleet and catches up. The answer must not depend on an   *)
(* archive being there - a node syncs from genesis by executing blocks and an *)
(* archive only makes that cheaper, which `_NoArchive` states as a config.   *)
(*                                                                          *)
(* A refinement of `Chain`: the node reads the anchor, never writes it.      *)
(*                                                                          *)
(* Syncing is derived, not carried - a node below the head, however it got   *)
(* there. That is what makes a fresh join, a restart behind the last flush,  *)
(* a wipe and an unwind one shape. `Start` is that observation as one action: *)
(* the tip becomes the greater of where it was and what its files cover.     *)
(*                                                                          *)
(* An unwind is two durable acts, not one. The cut commits the tip; the trim *)
(* removes the files above it afterwards. A stop in between is an ordinary   *)
(* interleaving here, and it is the interleaving the forward-only reset reads *)
(* as coverage: the files still hold what the node has disowned, so the next  *)
(* start raises the tip back over them. The record of the target is what      *)
(* survives the stop and bounds that reset.                                  *)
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
    TrimInsideUnwind, \* FALSE models an unwind that moves the tip and not the files
    RecordUnwindIntent \* FALSE models a cut whose target is never written down

VARIABLES
    head, safe, finalized, reorgs,  \* the anchor, refined from Chain
    live,     \* per node: it is up
    tip,      \* per node: where its coverage ends - the one non-monotone quantity
    filesTo,  \* per node: what its files cover, and what a start resumes from
    pending,  \* per node: the trim this process still owes - in memory, lost on stop
    unwindTo, \* per node: the same target written down, and so surviving a stop
    starts,
    unwinds

C == INSTANCE Chain

chainVars == <<head, safe, finalized, reorgs>>
nodeVars == <<live, tip, filesTo, pending, unwindTo, starts, unwinds>>
vars == <<head, safe, finalized, reorgs, live, tip, filesTo, pending, unwindTo,
          starts, unwinds>>

Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b

\* No unwind outstanding. A block number would make "none" indistinguishable
\* from a target of that block, and a target of 0 is a legitimate unwind.
NoIntent == MaxBlock + 1

\* The last block files may hold. Retire is an offset to the anchor like
\* every other archive position, so a node cannot publish what a reorg could
\* still contradict.
RetireBound == C!Behind(RetireDistance)

\* Syncing is a mode of the node, not a state it carries, and not something
\* the archive has: the archive covers a range once the node's tip reaches it.
Syncing(n) == live[n] /\ tip[n] < head

\* What some other live node can serve. An archive is not a separate kind of
\* thing here - it is the files another node already holds, which is why
\* turning it off is one constant and not a different model.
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
    /\ pending  \in [Nodes -> 0..NoIntent]
    /\ unwindTo \in [Nodes -> 0..NoIntent]
    /\ starts  \in 0..MaxStarts
    /\ unwinds \in 0..MaxUnwinds

Init ==
    /\ C!ChainInit
    /\ live    = [n \in Nodes |-> FALSE]
    /\ tip     = [n \in Nodes |-> 0]
    /\ filesTo = [n \in Nodes |-> 0]
    /\ pending  = [n \in Nodes |-> NoIntent]
    /\ unwindTo = [n \in Nodes |-> NoIntent]
    /\ starts  = 0
    /\ unwinds = 0

ChainStep == C!ChainNext /\ UNCHANGED nodeVars
Extends   == C!Extend /\ UNCHANGED nodeVars
MarksSafe == (\E s \in 0..MaxBlock : C!MarkSafe(s)) /\ UNCHANGED nodeVars
Finalizes == (\E f \in 0..MaxBlock : C!Finalize(f)) /\ UNCHANGED nodeVars

\* Coming up: a fresh join and a restart are the same step, separated only by
\* what is on disk. The reset is forward-only, which is `FillDBFromSnapshots`
\* advancing progress to what the files cover and never lowering it.
Start(n) ==
    /\ ~live[n]
    /\ starts < MaxStarts
    /\ live' = [live EXCEPT ![n] = TRUE]
    \* The reset carries the tip up to what the files cover. A standing record
    \* names files the node has already disowned, so it bounds the resume: the
    \* tip comes up to the frontier only as far as the record allows.
    /\ tip' = [tip EXCEPT ![n] =
                 IF unwindTo[n] = NoIntent
                 THEN Max(tip[n], filesTo[n])
                 ELSE Min(Max(tip[n], filesTo[n]), unwindTo[n])]
    \* Resuming is re-staging: the trim the dead process owed is owed again.
    /\ pending' = [pending EXCEPT ![n] = unwindTo[n]]
    /\ starts' = starts + 1
    /\ UNCHANGED <<chainVars, filesTo, unwindTo, unwinds>>

\* Going down, by any cause. The staged trim is this process's own list and
\* goes with it; the record is in the datadir and does not.
Stop(n) ==
    /\ live[n]
    /\ live' = [live EXCEPT ![n] = FALSE]
    /\ pending' = [pending EXCEPT ![n] = NoIntent]
    /\ UNCHANGED <<chainVars, tip, filesTo, unwindTo, starts, unwinds>>

\* Starting from scratch: the datadir goes, so both the tip and the files do.
\* It is the same gap as every other cause, which is the point of having it
\* here rather than as an injected fault.
Wipe(n) ==
    /\ ~live[n]
    /\ tip[n] + filesTo[n] > 0
    /\ tip' = [tip EXCEPT ![n] = 0]
    /\ filesTo' = [filesTo EXCEPT ![n] = 0]
    /\ pending' = [pending EXCEPT ![n] = NoIntent]
    /\ unwindTo' = [unwindTo EXCEPT ![n] = NoIntent]
    /\ UNCHANGED <<chainVars, live, starts, unwinds>>

\* The slow path, and the one that is always there: execute the next block.
\* Nothing gates it on a peer or on a file, which is why convergence does not
\* depend on an archive existing.
Execute(n) ==
    /\ live[n]
    /\ tip[n] < head
    /\ tip' = [tip EXCEPT ![n] = tip[n] + 1]
    /\ UNCHANGED <<chainVars, live, filesTo, pending, unwindTo, starts, unwinds>>

\* The fast path: take another node's files and let the forward-only reset
\* carry the tip up with them. This is the whole of what an archive buys - it
\* closes the same gap the slow path closes, in one step instead of many.
Seed(n) ==
    /\ live[n]
    /\ ArchiveOffer(n) > filesTo[n]
    /\ filesTo' = [filesTo EXCEPT ![n] = ArchiveOffer(n)]
    /\ tip' = [tip EXCEPT ![n] = Max(tip[n], ArchiveOffer(n))]
    /\ UNCHANGED <<chainVars, live, pending, unwindTo, starts, unwinds>>

\* A node turns what it has executed into files, bounded by the retire
\* offset so nothing is published that a reorg could still contradict.
Produce(n) ==
    /\ live[n]
    /\ filesTo[n] < Min(tip[n], RetireBound)
    /\ filesTo' = [filesTo EXCEPT ![n] = filesTo[n] + 1]
    /\ UNCHANGED <<chainVars, live, tip, pending, unwindTo, starts, unwinds>>

\* The cut: the tip commits, and the files above it are now the node's to
\* remove rather than to serve. The removal is separate work, so the cut
\* writes the target down as well as staging it - the staged list dies with
\* the process and the written one is what a resume has to go on.
UnwindCut(n, k) ==
    /\ live[n]
    /\ unwinds < MaxUnwinds
    /\ pending[n] = NoIntent
    /\ unwindTo[n] = NoIntent
    /\ k < tip[n]
    /\ tip' = [tip EXCEPT ![n] = k]
    /\ pending' = [pending EXCEPT ![n] = k]
    /\ unwindTo' = [unwindTo EXCEPT ![n] =
                       IF RecordUnwindIntent THEN k ELSE NoIntent]
    /\ unwinds' = unwinds + 1
    /\ UNCHANGED <<chainVars, live, filesTo, starts>>

\* The trim, and the discharge of what the cut owed. `TrimInsideUnwind` FALSE
\* keeps the owing standing for ever, which is the unwind that moves the tip
\* and not the files.
UnwindTrim(n) ==
    /\ live[n]
    /\ pending[n] # NoIntent
    /\ TrimInsideUnwind
    /\ filesTo' = [filesTo EXCEPT ![n] = Min(filesTo[n], pending[n])]
    /\ pending' = [pending EXCEPT ![n] = NoIntent]
    /\ unwindTo' = [unwindTo EXCEPT ![n] = NoIntent]
    /\ UNCHANGED <<chainVars, live, tip, starts, unwinds>>

NodeNext ==
    \/ \E n \in Nodes : Start(n)
    \/ \E n \in Nodes : Stop(n)
    \/ \E n \in Nodes : Wipe(n)
    \/ \E n \in Nodes : Execute(n)
    \/ \E n \in Nodes : Seed(n)
    \/ \E n \in Nodes : Produce(n)
    \/ \E n \in Nodes, k \in 0..MaxBlock : UnwindCut(n, k)
    \/ \E n \in Nodes : UnwindTrim(n)

Next == ChainStep \/ NodeNext

(***************************************************************************)
(* Executing is strongly fair: enabled only while the node is up and behind,  *)
(* and stopping keeps taking that away. Starting is weakly fair so a node     *)
(* that went down comes back. Stopping, wiping and cutting are not fair,      *)
(* nor is seeding - an archive that must be used is not an optimization.      *)
(* Trimming is fair, and is the one action here that is fair without being a  *)
(* choice: the cut already made it, and a node that owes it owes it until it  *)
(* is done.                                                                  *)
(***************************************************************************)
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(Extends)
    /\ WF_vars(MarksSafe)
    /\ WF_vars(Finalizes)
    /\ \A n \in Nodes : SF_vars(Execute(n))
    /\ \A n \in Nodes : WF_vars(Start(n))
    /\ \A n \in Nodes : WF_vars(UnwindTrim(n))

RefinesChain == C!ChainSpec

\* Files never cover more than the node has executed, except while a record
\* says the node has disowned the excess and still owes its removal. Files
\* above the tip with nothing saying so are both a claim to serve what the
\* node lacks and the input the next start resets from - the second is the
\* worse half, because the reset reads them as coverage and raises the tip
\* back over the range the cut removed.
FilesNeverAboveTip ==
    \A n \in Nodes : filesTo[n] <= tip[n] \/ unwindTo[n] # NoIntent

\* Nothing is published that a reorg could still contradict.
FilesStayBelowRetire == \A n \in Nodes : filesTo[n] <= Max(RetireBound, 0)

\* The question. Per block, not against the head, which advances for ever.
\* The escape is a node that has left: liveness is owed by nodes in the fleet.
EveryLiveNodeReachesTheTip ==
    \A n \in Nodes, b \in 1..MaxBlock :
        (live[n] /\ b <= finalized) ~> (tip[n] >= b \/ ~live[n])

\* The cut's other half is owed, not optional. A stop between the two loses the
\* staged list, so the only thing that can bring the trim back is the record;
\* without one the owing is discharged by nothing and the files stay up. Same
\* escape as the tip question: a node that has left owes the fleet nothing, and
\* while it is gone the record is what keeps the files it left accounted for.
EveryCutIsEventuallyTrimmed ==
    \A n \in Nodes :
        (live[n] /\ unwindTo[n] # NoIntent) ~> (unwindTo[n] = NoIntent \/ ~live[n])

=============================================================================
