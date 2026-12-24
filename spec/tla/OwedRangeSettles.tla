---------------------------- MODULE OwedRangeSettles ----------------------------
(***************************************************************************)
(* The governed set of ranges, as the chain's finality and the archive's      *)
(* offsets move it. P6 has two edges and one question behind both: a range    *)
(* the node is expected to cover reaches an exit, either by being held again  *)
(* or by falling below the floor. A range that is owed for ever is the shape  *)
(* of the worst open defect, and a range still declared below the prune point *)
(* is an entry stranded mid-lifecycle.                                        *)
(*                                                                           *)
(* This is a refinement of `Chain`: the two markers are not variables here.   *)
(* Both are the finalized tip less a policy distance, so the pair translates  *)
(* behind the anchor rather than moving independently, and `ChainSpec` is     *)
(* checked as a property to show this model only ever does what the           *)
(* forkchoice contract allows.                                                *)
(*                                                                           *)
(* The governed set is derived from those markers, so a range cannot stop     *)
(* being expected by ceasing to be held - which is the whole content of the   *)
(* top edge.                                                                  *)
(*                                                                           *)
(* This is the retention set, and it is not the only set of files a node      *)
(* holds. A cache set sits beside it: available while an operation needs it   *)
(* and discardable afterwards, with membership following use and a size       *)
(* budget rather than chain position. Nothing about it is modelled here, and  *)
(* deliberately so - a cache member is not owed, not advertised, and its      *)
(* eviction is not a gap, so folding it into a derived governed set would     *)
(* make correct eviction read as a range gone missing.                        *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    MaxBlock,         \* positions are 0..MaxBlock, which closes the system
    MaxReorgs,        \* bound on reorgs, so liveness is checkable
    ReorgRespectsFinality,
    PublishDistance,  \* how far behind finality the archive's frontier sits
    PruneDistance,    \* how far behind finality the floor sits
    MaxUnwinds,       \* bound on unwinds, so liveness is checkable
    WithholdCutRange, \* FALSE models the merge ladder republishing a cut name
    SweepKeepsOwed,   \* FALSE models a sweep that drops an entry not yet on disk
    PruneExit,        \* FALSE models retention with no exit below the floor
    WithdrawReadsOnly \* FALSE models retention withdrawing inside the replay span

(***************************************************************************)
(* The ordering of the offsets is a property of the constants and of no       *)
(* reachable state. A prune distance inside the publish distance puts the     *)
(* floor above the frontier, so the archive publishes ranges it then prunes;  *)
(* checked here, that costs no exploration at all.                           *)
(***************************************************************************)
ASSUME PruneDistance > PublishDistance

VARIABLES
    head, safe, finalized, reorgs,  \* the anchor, refined from Chain
    entry,     \* per range: where its entry has got to
    cut,       \* per range: an unwind cut it, so its name was rebuilt
    inSpan,    \* per range: re-execution reaches it, so a rebuild can answer
    unwinds

C == INSTANCE Chain

chainVars == <<head, safe, finalized, reorgs>>
archiveVars == <<entry, cut, inSpan, unwinds>>
vars == <<head, safe, finalized, reorgs, entry, cut, inSpan, unwinds>>

(***************************************************************************)
(* One range per block, so a range index is also a chain position. The ratio  *)
(* is not what any property here turns on, and carrying it as a constant      *)
(* would multiply the state space to say nothing.                             *)
(***************************************************************************)
Ranges == 1..MaxBlock

(***************************************************************************)
(* Absent is a range nothing is declared for; it is the state above the        *)
(* frontier, and the state a sweep that drops an owed entry puts it back into. *)
(***************************************************************************)
Absent == "Absent"
Owed   == "Owed"
Held   == "Held"
Exited == "Exited"
EntryStates == {Absent, Owed, Held, Exited}

(***************************************************************************)
(* Both markers are the anchor less a distance rather than quantities of      *)
(* their own, which is what stops an unwind or a prune from moving them. Only *)
(* the chain moves them, and only one way.                                    *)
(***************************************************************************)
FleetTip == C!Behind(PublishDistance)
PruneAt  == C!Behind(PruneDistance)

(***************************************************************************)
(* Governed is derived rather than carried. An entity set is never a given:   *)
(* it follows from chain position and the offsets, and it is not monotone     *)
(* under unwind.                                                             *)
(***************************************************************************)
Governed == {r \in Ranges : r > PruneAt /\ r <= FleetTip}

(***************************************************************************)
(* The node tip is where coverage ends, not where a file begins: the lowest  *)
(* governed range the node does not hold, less one. It is derived for the     *)
(* same reason - a frontier read off the files is a second answer to a        *)
(* question the coverage already settles.                                     *)
(***************************************************************************)
Unheld == {r \in Governed : entry[r] # Held}
NodeTip ==
    IF Unheld = {} THEN FleetTip
    ELSE (CHOOSE r \in Unheld : \A s \in Unheld : r <= s) - 1

(***************************************************************************)
(* A cut range can be fetched again only if the name was withheld. When the  *)
(* merge ladder rebuilds that name from other pieces the bytes cannot match,  *)
(* so no peer can answer for it and the gap has no way to close.              *)
(***************************************************************************)
Fillable(r) == WithholdCutRange \/ ~cut[r]

(***************************************************************************)
(* Retention decides what reads can reach, and nothing more. A range the      *)
(* replay still owes is not the read side's to release: execution recovers a  *)
(* set, so letting the floor take one range out of that set from underneath   *)
(* it leaves the recovery unable to finish. Once the range is held the        *)
(* recovery is done with it and the floor may take it.                        *)
(***************************************************************************)
Withdrawable(r) ==
    /\ entry[r] \in {Owed, Held}
    /\ ~(WithdrawReadsOnly /\ inSpan[r] /\ entry[r] = Owed)

TypeOK ==
    /\ C!ChainTypeOK
    /\ entry    \in [Ranges -> EntryStates]
    /\ cut      \in [Ranges -> BOOLEAN]
    /\ inSpan   \in [Ranges -> BOOLEAN]
    /\ unwinds  \in 0..MaxUnwinds

Init ==
    /\ C!ChainInit
    /\ entry    = [r \in Ranges |-> Absent]
    /\ cut      = [r \in Ranges |-> FALSE]
    /\ inSpan   = [r \in Ranges |-> FALSE]
    /\ unwinds  = 0

(***************************************************************************)
(* The chain's own steps. They leave this model's variables alone: the        *)
(* archive reads the anchor and never writes to it, which is the one-way      *)
(* relation that keeps the environment free of feedback.                      *)
(***************************************************************************)
ChainStep == C!ChainNext /\ UNCHANGED archiveVars
Extends   == C!Extend /\ UNCHANGED archiveVars
MarksSafe == (\E s \in 0..MaxBlock : C!MarkSafe(s)) /\ UNCHANGED archiveVars
Finalizes == (\E f \in 0..MaxBlock : C!Finalize(f)) /\ UNCHANGED archiveVars

(***************************************************************************)
(* A range enters the inventory because the frontier has reached it, not      *)
(* because the node chose to want it. The step exists only because the entry  *)
(* is a record the node keeps and can lose - the expectation itself is the    *)
(* derived governed set, and no step of the node's creates or removes it.     *)
(***************************************************************************)
Declare(r) ==
    /\ r \in Governed
    /\ entry[r] = Absent
    /\ entry' = [entry EXCEPT ![r] = Owed]
    /\ UNCHANGED <<chainVars, cut, inSpan, unwinds>>

(***************************************************************************)
(* The recovery is the actions, and there are two of them. Below the unwind   *)
(* boundary re-execution never reaches the range, so the only arm is the      *)
(* network; inside the span it is produced by replaying, so the network would *)
(* be asked for what the node is about to make. Which arm applies is settled  *)
(* by where the range starts, not by what it costs.                           *)
(***************************************************************************)
Refetch(r) ==
    /\ entry[r] = Owed
    /\ r > PruneAt
    /\ ~inSpan[r]
    /\ Fillable(r)
    /\ entry' = [entry EXCEPT ![r] = Held]
    /\ UNCHANGED <<chainVars, cut, inSpan, unwinds>>

(***************************************************************************)
(* Re-execution restores a set, not a range: it cannot replay a span and skip *)
(* one range inside it, so every in-span range comes back together. It is not *)
(* guarded by the prune point for the same reason - what the replay produces  *)
(* is settled by the span, and retention has no say inside it.                *)
(***************************************************************************)
Rebuild ==
    /\ \E r \in Ranges : entry[r] = Owed /\ inSpan[r]
    /\ entry' = [r \in Ranges |->
                   IF entry[r] = Owed /\ inSpan[r] THEN Held ELSE entry[r]]
    /\ UNCHANGED <<chainVars, cut, inSpan, unwinds>>

(***************************************************************************)
(* An unwind lowers the node's coverage and nothing else. It cannot move      *)
(* either marker now that both are read off the anchor, so every range it     *)
(* drops stays governed and becomes owed. Whether the cut is transitory is    *)
(* then the only question.                                                    *)
(***************************************************************************)
Unwind(k) ==
    /\ unwinds < MaxUnwinds
    /\ k \in PruneAt..FleetTip
    /\ \E r \in Ranges : r >= k /\ entry[r] = Held
    /\ entry'  = [r \in Ranges |-> IF r >= k /\ entry[r] = Held THEN Owed ELSE entry[r]]
    /\ cut'    = [r \in Ranges |-> IF r >= k /\ entry[r] = Held THEN TRUE ELSE cut[r]]
    \* The boundary falls inside range k, so that range starts below it and the
    \* replay never reaches its start. Everything above it is wholly in the span.
    /\ inSpan' = [r \in Ranges |-> IF r > k /\ entry[r] = Held THEN TRUE ELSE inSpan[r]]
    /\ unwinds' = unwinds + 1
    /\ UNCHANGED chainVars

(***************************************************************************)
(* The exit, as a standing re-evaluation rather than an effect of the step   *)
(* that moved the floor. Whether a range is withdrawable depends on what else *)
(* is going on - a replay owing it says not yet - so the question has to be   *)
(* asked again rather than answered once as the floor goes by. That the floor *)
(* is now derived makes the point sharper: there is no step to hang a         *)
(* one-shot effect on at all.                                                 *)
(***************************************************************************)
Withdraw(r) ==
    /\ PruneExit
    /\ r <= PruneAt
    /\ Withdrawable(r)
    /\ entry' = [entry EXCEPT ![r] = Exited]
    /\ UNCHANGED <<chainVars, cut, inSpan, unwinds>>

(***************************************************************************)
(* The driver reconciles what is declared against what is on disk. The arm    *)
(* that matters is the one it must not take: an owed entry has nothing on     *)
(* disk yet and still has to survive the sweep. Guarded by the constant       *)
(* because a sweep that keeps it has no effect worth a step.                  *)
(***************************************************************************)
Sweep ==
    /\ ~SweepKeepsOwed
    /\ \E r \in Ranges : entry[r] = Owed
    /\ entry' = [r \in Ranges |-> IF entry[r] = Owed THEN Absent ELSE entry[r]]
    /\ UNCHANGED <<chainVars, cut, inSpan, unwinds>>

ArchiveNext ==
    \/ \E r \in Ranges : Declare(r)
    \/ \E r \in Ranges : Refetch(r)
    \/ Rebuild
    \/ \E k \in 0..MaxBlock : Unwind(k)
    \/ \E r \in Ranges : Withdraw(r)
    \/ Sweep

Next == ChainStep \/ ArchiveNext

(***************************************************************************)
(* Declaring and filling are fair, and so are the chain steps that move the   *)
(* markers - without the anchor advancing every liveness property below is    *)
(* vacuous. An unwind is not fair: it is a perturbation the node suffers, not *)
(* work it owes, so the interesting behaviours are the ones where it happens  *)
(* at all. Nor is a reorg, for the same reason one level up.                  *)
(***************************************************************************)
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(Extends)
    /\ WF_vars(MarksSafe)
    /\ WF_vars(Finalizes)
    /\ \A r \in Ranges : WF_vars(Declare(r))
    /\ \A r \in Ranges : WF_vars(Refetch(r))
    /\ WF_vars(Rebuild)
    /\ \A r \in Ranges : WF_vars(Withdraw(r))

(***************************************************************************)
(* The refinement itself: everything this model does, the forkchoice contract *)
(* allows. It is what stops the archive's view of the chain from drifting     *)
(* from the chain's own, which is the drift two models carrying their own     *)
(* notion of position cannot even express.                                    *)
(***************************************************************************)
RefinesChain == C!ChainSpec

(***************************************************************************)
(* Both markers only ever rise, now as a consequence of the derivation rather *)
(* than a property of two free variables. The node's coverage is the one      *)
(* quantity that goes backwards, which is why it is derived from the entries  *)
(* rather than carried as a third marker an unwind would have to lower.       *)
(***************************************************************************)
MarkersRise ==
    /\ FleetTip' >= FleetTip
    /\ PruneAt'  >= PruneAt

TipsAreMonotone == [][MarkersRise]_vars

(***************************************************************************)
(* The floor never passes the frontier. With both read off one anchor this   *)
(* follows from the ASSUME above, and checking it is how a later change to    *)
(* the derivation gets caught rather than discovered.                         *)
(***************************************************************************)
FloorBelowFrontier == PruneAt <= FleetTip

(***************************************************************************)
(* An exit is one way. An entry that has left does not come back, which is    *)
(* what makes the prune point's monotonicity mean something for the entry.    *)
(***************************************************************************)
ExitIsFinal == \A r \in Ranges : entry[r] = Exited => entry'[r] = Exited

ExitIsOneWay == [][ExitIsFinal]_vars

(***************************************************************************)
(* The top edge as a step property: nothing stops being expected because it   *)
(* stopped being held. A range still above the prune point that was owed is   *)
(* owed in the next state too, unless it was filled or it exited.             *)
(***************************************************************************)
OwedSurvives ==
    \A r \in Ranges :
        (entry[r] = Owed /\ r > PruneAt') => entry'[r] # Absent

AnOwedRangeIsNeverDropped == [][OwedSurvives]_vars

(***************************************************************************)
(* The node never claims to hold a range the frontier has not reached.        *)
(***************************************************************************)
HeldMeansReached == \A r \in Ranges : entry[r] = Held => r <= FleetTip

(***************************************************************************)
(* Execution recovers a complete set, so while a range inside the replay span *)
(* is still owed, nothing may withdraw it. This is where two requirements     *)
(* meet: the prune exit is a read-side release, and the replay's set is not   *)
(* the read side's to shrink.                                                 *)
(***************************************************************************)
RecoveryKeepsItsSet ==
    \A r \in Ranges :
        (inSpan[r] /\ entry[r] = Owed) => entry'[r] # Exited

ExecutionRecoversACompleteSet == [][RecoveryKeepsItsSet]_vars

(***************************************************************************)
(* The question both edges answer. An owed range settles: it is held again,   *)
(* or it falls below the floor and leaves. An unwind is a perturbation the    *)
(* node recovers from, and stating it per range rather than against the       *)
(* frontier is what makes it checkable - the frontier advances for ever, so   *)
(* no node holds "my coverage equals the tip" for long.                       *)
(***************************************************************************)
EveryOwedRangeSettles ==
    \A r \in Ranges :
        entry[r] = Owed ~> (entry[r] = Held \/ entry[r] = Exited)

(***************************************************************************)
(* The bottom edge. An entry whose range has fallen below the prune point     *)
(* reaches its exit rather than staying declared for a range the node is no   *)
(* longer expected to cover.                                                  *)
(***************************************************************************)
EveryPrunedRangeExits ==
    \A r \in Ranges :
        (r <= PruneAt /\ entry[r] \in {Owed, Held}) ~> (entry[r] = Exited)

=============================================================================
