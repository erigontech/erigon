---------------------------- MODULE FirstManifestPublish ----------------------------
(***************************************************************************)
(* The storage file lifecycle, as the sweep driver and the first-publish    *)
(* gate run it. The rules this module carries are about reachable states    *)
(* and orderings rather than about what a function answers, which is why     *)
(* they are here and not in spec/lean: Lean states what a predicate decides, *)
(* TLC explores the interleavings a restart produces.                        *)
(*                                                                          *)
(* The property that matters is not that every file is published. It is     *)
(* that the gate always reaches a decision: a file that can never be         *)
(* advertised has to settle as failed, because a wait with no exit stops the *)
(* node rather than failing it.                                              *)
(*                                                                          *)
(* This is a refinement of `Chain`. The file set is not a given here: a file *)
(* covers a position and exists because retirement reached it, so the set    *)
(* the gate waits on grows behind the anchor rather than being handed to the *)
(* model as a constant. `ChainSpec` is checked as a property to show this    *)
(* module only ever does what the forkchoice contract allows.                *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    MaxBlock,              \* positions are 0..MaxBlock, which closes the system
    MaxReorgs,             \* bound on reorgs, so liveness stays checkable
    ReorgRespectsFinality,
    RetireDistance,        \* how far behind finality retirement writes files
    QuarantineThreshold,   \* consecutive handler failures before a file is skipped
    StuckPauseSweeps,      \* sweeps on one pause reason before the gate stops waiting
    MaxRestarts,           \* bound on process restarts, so liveness is checkable
    OneShotRedownload,     \* FALSE models a re-fetch arm that does not track its attempt
    StuckPauseFix          \* FALSE models the gate before the pause exit existed

VARIABLES
    head, safe, finalized, reorgs,  \* the anchor, refined from Chain
    state,        \* per file: how far the import has got
    failures,     \* per file: consecutive handler failures
    quarantined,  \* per file: driver has stopped retrying
    pausedFor,    \* per file: sweeps spent paused on one reason, 0 = not paused
    settled,      \* per file: what the first-publish gate has concluded
    gate,         \* whether the first manifest has been published
    wedged,       \* per file: its handler is waiting on state that is not coming
    refetched,    \* per file: the gate has already spent its one re-fetch
    restarts

C == INSTANCE Chain

chainVars == <<head, safe, finalized, reorgs>>
storeVars == <<state, failures, quarantined, pausedFor, settled, gate, wedged, refetched, restarts>>
vars == <<head, safe, finalized, reorgs,
          state, failures, quarantined, pausedFor, settled, gate, wedged, refetched, restarts>>

(***************************************************************************)
(* One file per block, so a file index is also a chain position. The ratio    *)
(* is not what any property here turns on, and carrying it as a constant      *)
(* would multiply the state space to say nothing.                             *)
(***************************************************************************)
Files == 1..MaxBlock

(***************************************************************************)
(* Where retirement has reached: the anchor less a policy distance, as every  *)
(* archive position is. Nothing here may move it.                             *)
(***************************************************************************)
RetireBound == C!Behind(RetireDistance)

(***************************************************************************)
(* Absent -> Declared -> Downloaded -> Indexed -> Advertisable. Absent is a   *)
(* position retirement has not reached, which is why the gate's wait set is   *)
(* derived from state rather than being the whole of Files. The in-progress   *)
(* states the Go enum carries (Downloading, Indexing, Validating) are not     *)
(* modelled: a sweep dispatches a handler and sees its outcome, so no other   *)
(* action can observe the file between the two.                               *)
(***************************************************************************)
Absent       == "Absent"
Declared     == "Declared"
Downloaded   == "Downloaded"
Indexed      == "Indexed"
Advertisable == "Advertisable"
States == {Absent, Declared, Downloaded, Indexed, Advertisable}

Waiting   == "Waiting"
Published == "Published"

Unknown == "Unknown"
Good    == "Good"
Failed  == "Failed"
SettleStates == {Unknown, Good, Failed}

TypeOK ==
    /\ C!ChainTypeOK
    /\ state       \in [Files -> States]
    /\ failures    \in [Files -> 0..QuarantineThreshold]
    /\ quarantined \in [Files -> BOOLEAN]
    /\ pausedFor   \in [Files -> 0..StuckPauseSweeps]
    /\ settled     \in [Files -> SettleStates]
    /\ gate        \in {Waiting, Published}
    /\ wedged      \in [Files -> BOOLEAN]
    /\ refetched   \in [Files -> BOOLEAN]
    /\ restarts    \in 0..MaxRestarts

Init ==
    /\ C!ChainInit
    /\ state       = [f \in Files |-> Absent]
    /\ failures    = [f \in Files |-> 0]
    /\ quarantined = [f \in Files |-> FALSE]
    /\ pausedFor   = [f \in Files |-> 0]
    /\ settled     = [f \in Files |-> Unknown]
    /\ gate        = Waiting
    \* A wedge is a fact about state that is not coming, so it is drawn once and
    \* a restart does not clear it. Every combination is explored.
    /\ wedged      \in [Files -> BOOLEAN]
    /\ refetched   = [f \in Files |-> FALSE]
    /\ restarts    = 0

(***************************************************************************)
(* The chain moves on its own and this module reads it. A chain step changes  *)
(* nothing here, so a file comes into existence through this node's own       *)
(* Declare rather than inside the step that moved the anchor.                 *)
(***************************************************************************)
ChainStep == C!ChainNext /\ UNCHANGED storeVars
Extends   == C!Extend /\ UNCHANGED storeVars
MarksSafe == (\E s \in 0..MaxBlock : C!MarkSafe(s)) /\ UNCHANGED storeVars
Finalizes == (\E f \in 0..MaxBlock : C!Finalize(f)) /\ UNCHANGED storeVars

Declare(f) ==
    /\ state[f] = Absent
    /\ f <= RetireBound
    /\ state' = [state EXCEPT ![f] = Declared]
    /\ UNCHANGED <<chainVars, failures, quarantined, pausedFor, settled, gate, wedged, refetched, restarts>>

(***************************************************************************)
(* What the driver holds against one file: its failure count, its quarantine  *)
(* and its pause. A successful handler clears all three, and so does the      *)
(* ChangeSet that any entry change notifies - clearFailure and the wake       *)
(* handler's clearFailures do the same thing.                                 *)
(***************************************************************************)
ClearsDriverRecords(f) ==
    /\ failures'    = [failures EXCEPT ![f] = 0]
    /\ quarantined' = [quarantined EXCEPT ![f] = FALSE]
    /\ pausedFor'   = [pausedFor EXCEPT ![f] = 0]

(***************************************************************************)
(* A file arriving on disk is MarkLocal, which changes the entry and so       *)
(* notifies. Every notify in the inventory is guarded by the change actually  *)
(* having happened - MarkLocal returns early when the entry is already local, *)
(* AdvanceTo when it is already at the target, RecordAttestation when the     *)
(* value is the same - so a ChangeSet is an effect of a change and never an   *)
(* event in its own right. That is why there is no ChangeSet action here: the *)
(* clearing it causes belongs to each action that changes the entry.          *)
(***************************************************************************)
Download(f) ==
    /\ state[f] = Declared
    /\ state' = [state EXCEPT ![f] = Downloaded]
    /\ ClearsDriverRecords(f)
    /\ UNCHANGED <<chainVars, settled, gate, wedged, refetched, restarts>>

Succeeds(f, next) ==
    /\ state' = [state EXCEPT ![f] = next]
    /\ ClearsDriverRecords(f)
    /\ UNCHANGED <<chainVars, settled, gate, wedged, refetched, restarts>>

(***************************************************************************)
(* A failure ticks the counter and quarantines on the threshold. It also     *)
(* ends any pause: a reason that changed is progress, so the pause record no  *)
(* longer describes what the file is waiting on.                             *)
(***************************************************************************)
Fails(f) ==
    /\ failures' = [failures EXCEPT ![f] =
                      IF failures[f] < QuarantineThreshold THEN failures[f] + 1 ELSE failures[f]]
    /\ quarantined' = [quarantined EXCEPT ![f] = failures'[f] = QuarantineThreshold]
    /\ pausedFor' = [pausedFor EXCEPT ![f] = 0]
    /\ UNCHANGED <<chainVars, state, settled, gate, wedged, refetched, restarts>>

(***************************************************************************)
(* A pause is neither progress nor failure, so it ticks no quarantine        *)
(* counter. Nothing else bounds it, which is the whole difficulty: the only   *)
(* thing that grows is how long it has been waiting.                          *)
(***************************************************************************)
Pauses(f) ==
    /\ pausedFor' = [pausedFor EXCEPT ![f] =
                       IF pausedFor[f] < StuckPauseSweeps THEN pausedFor[f] + 1 ELSE pausedFor[f]]
    /\ UNCHANGED <<chainVars, state, failures, quarantined, settled, gate, wedged, refetched, restarts>>

(***************************************************************************)
(* A wedged handler can only pause. That is what separates a pause from a     *)
(* slow success: it reports state that is not coming, so no number of retries *)
(* changes the answer. Modelling the pause as one outcome a handler might pick *)
(* each sweep hides the defect, because fairness then obliges it to eventually *)
(* pick another, and the counter saturating turns the pause into a stutter.    *)
(***************************************************************************)
Outcomes(f, next) ==
    IF wedged[f] THEN Pauses(f)
    ELSE \/ Succeeds(f, next)
         \/ Fails(f)
         \/ Pauses(f)

Dispatch(f) ==
    /\ ~quarantined[f]
    /\ \/ /\ state[f] = Downloaded
          /\ Outcomes(f, Indexed)
       \/ /\ state[f] = Indexed
          /\ Outcomes(f, Advertisable)

(***************************************************************************)
(* The gate's self-healing arm: what a validator rejected is demoted and      *)
(* fetched again, which is MarkNotLocal and so notifies. The watcher spends   *)
(* this once per file and then concludes, which is what refetched records.    *)
(* With OneShotRedownload FALSE the attempt is not tracked, and then a file    *)
(* whose handler cannot succeed is demoted, re-fetched and re-rejected for     *)
(* ever - each round a real entry change, so each round clearing the failure   *)
(* count the quarantine exit depends on.                                       *)
(***************************************************************************)
Refetch(f) ==
    /\ quarantined[f]
    /\ ~(OneShotRedownload /\ refetched[f])
    /\ refetched' = [refetched EXCEPT ![f] = TRUE]
    /\ state' = [state EXCEPT ![f] = Declared]
    /\ ClearsDriverRecords(f)
    /\ UNCHANGED <<chainVars, settled, gate, wedged, restarts>>

(***************************************************************************)
(* A restart keeps what is on disk and loses what was in memory. Only the    *)
(* Local and Advertisable flags are persisted, so a file that had reached     *)
(* Indexed comes back as Downloaded and is indexed again; failure counts,     *)
(* quarantines, pauses and the gate's own conclusions do not survive. What    *)
(* retirement has already written stays written, so a declared file does not  *)
(* go back to being a position nothing covers.                                *)
(***************************************************************************)
Restart ==
    /\ restarts < MaxRestarts
    /\ restarts' = restarts + 1
    /\ state' = [f \in Files |->
                   CASE state[f] = Advertisable -> Advertisable
                     [] state[f] = Absent       -> Absent
                     [] state[f] = Declared     -> Declared
                     [] OTHER                   -> Downloaded]
    /\ failures'    = [f \in Files |-> 0]
    /\ quarantined' = [f \in Files |-> FALSE]
    /\ pausedFor'   = [f \in Files |-> 0]
    /\ settled'     = [f \in Files |-> Unknown]
    /\ gate'        = Waiting
    /\ UNCHANGED <<chainVars, wedged, refetched>>

(***************************************************************************)
(* The gate waits on the inventory as it stands, which is every file          *)
(* retirement has declared and not the whole position space. A file declared  *)
(* while the gate is still waiting joins the wait, because the sweep reads the *)
(* inventory each pass rather than a set snapshotted at startup; one declared  *)
(* after the gate published is an ordinary publish and not the first one.      *)
(***************************************************************************)
InInventory == {f \in Files : state[f] # Absent}

(***************************************************************************)
(* The gate's exits, one file at a time. Advertised settles good and         *)
(* quarantined settles failed; the third exit is the one that did not exist, *)
(* and without it a validator that keeps pausing is waited on forever.        *)
(***************************************************************************)
Settle(f) ==
    /\ gate = Waiting
    /\ f \in InInventory
    /\ settled[f] = Unknown
    /\ \/ /\ state[f] = Advertisable
          /\ settled' = [settled EXCEPT ![f] = Good]
       \/ /\ quarantined[f]
          /\ settled' = [settled EXCEPT ![f] = Failed]
       \/ /\ StuckPauseFix
          /\ pausedFor[f] >= StuckPauseSweeps
          /\ settled' = [settled EXCEPT ![f] = Failed]
    /\ UNCHANGED <<chainVars, state, failures, quarantined, pausedFor, gate, wedged, refetched, restarts>>

Publish ==
    /\ gate = Waiting
    /\ \A f \in InInventory : settled[f] # Unknown
    /\ gate' = Published
    /\ UNCHANGED <<chainVars, state, failures, quarantined, pausedFor, settled, wedged, refetched, restarts>>

StoreNext ==
    \/ \E f \in Files : Declare(f)
    \/ \E f \in Files : Download(f)
    \/ \E f \in Files : Dispatch(f)
    \/ \E f \in Files : Refetch(f)
    \/ \E f \in Files : Settle(f)
    \/ Publish
    \/ Restart

Next == ChainStep \/ StoreNext

(***************************************************************************)
(* Weak fairness on every action that makes progress. A paused handler is    *)
(* fair as modelled: Dispatch stays enabled and keeps being taken, and        *)
(* choosing the pause arm every time is a fair behaviour - which is exactly   *)
(* the shape of a validator waiting on state that is not coming.              *)
(***************************************************************************)
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(Extends)
    /\ WF_vars(MarksSafe)
    /\ WF_vars(Finalizes)
    /\ \A f \in Files : WF_vars(Declare(f))
    /\ \A f \in Files : WF_vars(Download(f))
    /\ \A f \in Files : WF_vars(Dispatch(f))
    /\ \A f \in Files : WF_vars(Settle(f))
    /\ WF_vars(Publish)

(***************************************************************************)
(* The refinement obligation: every behaviour of this module, read through    *)
(* the three positions alone, is a behaviour the forkchoice contract allows.  *)
(***************************************************************************)
RefinesChain == C!ChainSpec

(***************************************************************************)
(* Outside a restart, nothing clears a file's failure count without the       *)
(* file's recorded state changing. This is the structural fact every notify   *)
(* in the inventory is guarded to produce, and the reason an unexplained      *)
(* clear is a modelling error rather than a system behaviour.                  *)
(***************************************************************************)
ClearAccompaniesAChange ==
    \A f \in Files :
        (failures[f] > 0 /\ failures'[f] = 0 /\ restarts' = restarts)
            => state'[f] # state[f]

ClearIsNeverFree == [][ClearAccompaniesAChange]_vars

(***************************************************************************)
(* A file the gate called good must actually have been advertised: the gate  *)
(* may give up on a file, never invent one.                                  *)
(***************************************************************************)
GoodMeansAdvertised ==
    \A f \in Files : settled[f] = Good => state[f] = Advertisable

(***************************************************************************)
(* Quarantine is the driver's own exit: a file it has stopped retrying must   *)
(* not still be counted as making progress.                                   *)
(***************************************************************************)
QuarantineHasNoPendingPause ==
    \A f \in Files : quarantined[f] => pausedFor[f] = 0

(***************************************************************************)
(* A file exists because retirement reached its position. Nothing in the      *)
(* lifecycle may conjure one above the bound, which is what makes the file    *)
(* set derived rather than a second answer to where coverage ends.            *)
(***************************************************************************)
NoFileAboveTheRetireBound ==
    \A f \in Files : state[f] # Absent => f <= RetireBound

(***************************************************************************)
(* The property the soak was discovering the expensive way. Every file the   *)
(* gate waits on reaches a conclusion, so the gate reaches one too.           *)
(***************************************************************************)
GateAlwaysDecides == <>(gate = Published)

=============================================================================
