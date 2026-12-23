---------------------------- MODULE OwedRangeSettles ----------------------------
(***************************************************************************)
(* The governed set of ranges, as the prune point and the two tips move it.  *)
(* P6 has two edges and one question behind both: a range the node is        *)
(* expected to cover reaches an exit, either by being held again or by        *)
(* falling below the floor. A range that is owed for ever is the shape of     *)
(* the worst open defect, and a range still declared below the prune point    *)
(* is an entry stranded mid-lifecycle.                                        *)
(*                                                                           *)
(* The governed set is not a variable. It is derived from chain position and  *)
(* the prune point, so a range cannot stop being expected by ceasing to be    *)
(* held - which is the whole content of the top edge.                         *)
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
    MaxRange,         \* ranges are 1..MaxRange, which closes the system
    MaxUnwinds,       \* bound on unwinds, so liveness is checkable
    MaxPrunes,        \* bound on prune steps, same reason
    WithholdCutRange, \* FALSE models the merge ladder republishing a cut name
    SweepKeepsOwed,   \* FALSE models a sweep that drops an entry not yet on disk
    PruneExit,        \* FALSE models retention with no exit below the floor
    WithdrawReadsOnly \* FALSE models retention withdrawing inside the replay span

VARIABLES
    fleetTip,  \* the attestation high-water mark: monotone by construction
    pruneAt,   \* the prune point: monotone, and the bottom edge of the set
    entry,     \* per range: where its entry has got to
    cut,       \* per range: an unwind cut it, so its name was rebuilt
    inSpan,    \* per range: re-execution reaches it, so a rebuild can answer
    unwinds,
    prunes

vars == <<fleetTip, pruneAt, entry, cut, inSpan, unwinds, prunes>>

Ranges == 1..MaxRange

(***************************************************************************)
(* Absent is a range nothing is declared for; it is the state above the fleet *)
(* tip, and the state a sweep that drops an owed entry puts it back into.     *)
(***************************************************************************)
Absent == "Absent"
Owed   == "Owed"
Held   == "Held"
Exited == "Exited"
EntryStates == {Absent, Owed, Held, Exited}

(***************************************************************************)
(* Governed is derived rather than carried. An entity set is never a given:   *)
(* it follows from chain position and the prune flags, and it is not monotone *)
(* under unwind.                                                             *)
(***************************************************************************)
Governed == {r \in Ranges : r > pruneAt /\ r <= fleetTip}

(***************************************************************************)
(* The node tip is where coverage ends, not where a file begins: the lowest  *)
(* governed range the node does not hold, less one. It is derived for the     *)
(* same reason - a frontier read off the files is a second answer to a        *)
(* question the coverage already settles.                                     *)
(***************************************************************************)
Unheld == {r \in Governed : entry[r] # Held}
NodeTip ==
    IF Unheld = {} THEN fleetTip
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
(* set, so letting the floor take one range out of that set from underneath it *)
(* leaves the recovery unable to finish. Once the range is held the recovery  *)
(* is done with it and the floor may take it.                                 *)
(***************************************************************************)
Withdrawable(r) ==
    /\ entry[r] \in {Owed, Held}
    /\ ~(WithdrawReadsOnly /\ inSpan[r] /\ entry[r] = Owed)

TypeOK ==
    /\ fleetTip \in 0..MaxRange
    /\ pruneAt  \in 0..MaxRange
    /\ entry    \in [Ranges -> EntryStates]
    /\ cut      \in [Ranges -> BOOLEAN]
    /\ inSpan   \in [Ranges -> BOOLEAN]
    /\ unwinds  \in 0..MaxUnwinds
    /\ prunes   \in 0..MaxPrunes

Init ==
    /\ fleetTip = 0
    /\ pruneAt  = 0
    /\ entry    = [r \in Ranges |-> Absent]
    /\ cut      = [r \in Ranges |-> FALSE]
    /\ inSpan   = [r \in Ranges |-> FALSE]
    /\ unwinds  = 0
    /\ prunes   = 0

(***************************************************************************)
(* The fleet tip rises because the fleet attested, never because this node    *)
(* did anything. The range it opens is owed from the moment it exists.        *)
(***************************************************************************)
FleetAdvances ==
    /\ fleetTip < MaxRange
    /\ fleetTip' = fleetTip + 1
    /\ entry' = [entry EXCEPT ![fleetTip + 1] = Owed]
    /\ UNCHANGED <<pruneAt, cut, inSpan, unwinds, prunes>>

(***************************************************************************)
(* The recovery is the actions, and there are two of them. Below the unwind   *)
(* boundary re-execution never reaches the range, so the only arm is the      *)
(* network; inside the span it is produced by replaying, so the network would *)
(* be asked for what the node is about to make. Which arm applies is settled  *)
(* by where the range starts, not by what it costs.                           *)
(***************************************************************************)
Refetch(r) ==
    /\ entry[r] = Owed
    /\ r > pruneAt
    /\ ~inSpan[r]
    /\ Fillable(r)
    /\ entry' = [entry EXCEPT ![r] = Held]
    /\ UNCHANGED <<fleetTip, pruneAt, cut, inSpan, unwinds, prunes>>

(***************************************************************************)
(* Re-execution restores a set, not a range: it cannot replay a span and skip *)
(* one range inside it, so every in-span range comes back together. It is not *)
(* guarded by the prune point for the same reason - what the replay produces   *)
(* is settled by the span, and retention has no say inside it.                 *)
(***************************************************************************)
Rebuild ==
    /\ \E r \in Ranges : entry[r] = Owed /\ inSpan[r]
    /\ entry' = [r \in Ranges |->
                   IF entry[r] = Owed /\ inSpan[r] THEN Held ELSE entry[r]]
    /\ UNCHANGED <<fleetTip, pruneAt, cut, inSpan, unwinds, prunes>>

(***************************************************************************)
(* An unwind lowers the node's coverage and nothing else. It does not touch   *)
(* the fleet tip or the prune point, so every range it drops stays governed   *)
(* and becomes owed. Whether the cut is transitory is then the only question. *)
(***************************************************************************)
Unwind(k) ==
    /\ unwinds < MaxUnwinds
    /\ k \in pruneAt..fleetTip
    /\ \E r \in Ranges : r >= k /\ entry[r] = Held
    /\ entry'  = [r \in Ranges |-> IF r >= k /\ entry[r] = Held THEN Owed ELSE entry[r]]
    /\ cut'    = [r \in Ranges |-> IF r >= k /\ entry[r] = Held THEN TRUE ELSE cut[r]]
    \* The boundary falls inside range k, so that range starts below it and the
    \* replay never reaches its start. Everything above it is wholly in the span.
    /\ inSpan' = [r \in Ranges |-> IF r > k /\ entry[r] = Held THEN TRUE ELSE inSpan[r]]
    /\ unwinds' = unwinds + 1
    /\ UNCHANGED <<fleetTip, pruneAt, prunes>>

(***************************************************************************)
(* The prune point rises past one range, and that is all it does. It does not  *)
(* retire the entry itself: a range the replay still owes is not withdrawable  *)
(* at the moment the floor crosses it, and an exit taken only on the crossing  *)
(* would then never be taken at all.                                           *)
(***************************************************************************)
Prune ==
    /\ prunes < MaxPrunes
    /\ pruneAt < fleetTip
    /\ pruneAt' = pruneAt + 1
    /\ prunes' = prunes + 1
    /\ UNCHANGED <<fleetTip, entry, cut, inSpan, unwinds>>

(***************************************************************************)
(* The exit itself, as a standing re-evaluation rather than an effect of the  *)
(* step that moved the floor. Whether a range is withdrawable depends on what  *)
(* else is going on - a replay owing it says not yet - so the question has to  *)
(* be asked again rather than answered once as the floor goes by.              *)
(***************************************************************************)
Withdraw(r) ==
    /\ PruneExit
    /\ r <= pruneAt
    /\ Withdrawable(r)
    /\ entry' = [entry EXCEPT ![r] = Exited]
    /\ UNCHANGED <<fleetTip, pruneAt, cut, inSpan, unwinds, prunes>>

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
    /\ UNCHANGED <<fleetTip, pruneAt, cut, inSpan, unwinds, prunes>>

Next ==
    \/ FleetAdvances
    \/ \E r \in Ranges : Refetch(r)
    \/ Rebuild
    \/ \E k \in 0..MaxRange : Unwind(k)
    \/ Prune
    \/ \E r \in Ranges : Withdraw(r)
    \/ Sweep

(***************************************************************************)
(* Filling and the fleet's own progress are fair; pruning is fair because the *)
(* bottom edge is only a question once the floor has actually risen. An       *)
(* unwind is not fair: it is a perturbation the node suffers, not work it     *)
(* owes, so the interesting behaviours are the ones where it happens at all.  *)
(***************************************************************************)
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(FleetAdvances)
    /\ \A r \in Ranges : WF_vars(Refetch(r))
    /\ WF_vars(Rebuild)
    /\ WF_vars(Prune)
    /\ \A r \in Ranges : WF_vars(Withdraw(r))

(***************************************************************************)
(* Both markers only ever rise. The node's coverage is the one quantity that  *)
(* goes backwards, which is why it is derived from the entries rather than    *)
(* carried as a third marker that an unwind would have to remember to lower.  *)
(***************************************************************************)
MarkersRise ==
    /\ fleetTip' >= fleetTip
    /\ pruneAt'  >= pruneAt

TipsAreMonotone == [][MarkersRise]_vars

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
        (entry[r] = Owed /\ r > pruneAt') => entry'[r] # Absent

AnOwedRangeIsNeverDropped == [][OwedSurvives]_vars

(***************************************************************************)
(* The node never claims to hold a range the fleet has not reached.          *)
(***************************************************************************)
HeldMeansReached == \A r \in Ranges : entry[r] = Held => r <= fleetTip

(***************************************************************************)
(* Execution recovers a complete set, so while a range inside the replay span  *)
(* is still owed, nothing may withdraw it. This is where two requirements meet: *)
(* the prune exit is a read-side release, and the replay's set is not the read  *)
(* side's to shrink.                                                           *)
(***************************************************************************)
RecoveryKeepsItsSet ==
    \A r \in Ranges :
        (inSpan[r] /\ entry[r] = Owed) => entry'[r] # Exited

ExecutionRecoversACompleteSet == [][RecoveryKeepsItsSet]_vars

(***************************************************************************)
(* The question both edges answer. An owed range settles: it is held again,   *)
(* or it falls below the floor and leaves. An unwind is a perturbation the    *)
(* node recovers from, and stating it per range rather than against the fleet *)
(* tip is what makes it checkable - the tip advances for ever, so no node     *)
(* holds "my coverage equals the tip" for long.                               *)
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
        (r <= pruneAt /\ entry[r] \in {Owed, Held}) ~> (entry[r] = Exited)

=============================================================================
