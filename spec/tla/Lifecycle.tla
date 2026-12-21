---------------------------- MODULE Lifecycle ----------------------------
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
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    Files,                 \* the initial set the gate waits on
    QuarantineThreshold,   \* consecutive handler failures before a file is skipped
    StuckPauseSweeps,      \* sweeps on one pause reason before the gate stops waiting
    MaxRestarts,           \* bound on process restarts, so liveness is checkable
    MaxChangeSets,         \* bound on external file-change stimuli, likewise
    StuckPauseFix          \* FALSE models the gate before the pause exit existed

VARIABLES
    state,        \* per file: how far the import has got
    failures,     \* per file: consecutive handler failures
    quarantined,  \* per file: driver has stopped retrying
    pausedFor,    \* per file: sweeps spent paused on one reason, 0 = not paused
    settled,      \* per file: what the first-publish gate has concluded
    gate,         \* whether the first manifest has been published
    wedged,       \* per file: its handler is waiting on state that is not coming
    restarts,
    changeSets

vars == <<state, failures, quarantined, pausedFor, settled, gate, wedged, restarts, changeSets>>

(***************************************************************************)
(* Declared -> Downloaded -> Indexed -> Advertisable. The in-progress states *)
(* the Go enum carries (Downloading, Indexing, Validating) are not modelled: *)
(* a sweep dispatches a handler and sees its outcome, so no other action can *)
(* observe the file between the two.                                         *)
(***************************************************************************)
Declared     == "Declared"
Downloaded   == "Downloaded"
Indexed      == "Indexed"
Advertisable == "Advertisable"
States == {Declared, Downloaded, Indexed, Advertisable}

Waiting   == "Waiting"
Published == "Published"

Unknown == "Unknown"
Good    == "Good"
Failed  == "Failed"
SettleStates == {Unknown, Good, Failed}

TypeOK ==
    /\ state       \in [Files -> States]
    /\ failures    \in [Files -> 0..QuarantineThreshold]
    /\ quarantined \in [Files -> BOOLEAN]
    /\ pausedFor   \in [Files -> 0..StuckPauseSweeps]
    /\ settled     \in [Files -> SettleStates]
    /\ gate        \in {Waiting, Published}
    /\ wedged      \in [Files -> BOOLEAN]
    /\ restarts    \in 0..MaxRestarts
    /\ changeSets  \in 0..MaxChangeSets

Init ==
    /\ state       = [f \in Files |-> Declared]
    /\ failures    = [f \in Files |-> 0]
    /\ quarantined = [f \in Files |-> FALSE]
    /\ pausedFor   = [f \in Files |-> 0]
    /\ settled     = [f \in Files |-> Unknown]
    /\ gate        = Waiting
    \* A wedge is a fact about state that is not coming, so it is drawn once and
    \* a restart does not clear it. Every combination is explored.
    /\ wedged      \in [Files -> BOOLEAN]
    /\ restarts    = 0
    /\ changeSets  = 0

Download(f) ==
    /\ state[f] = Declared
    /\ state' = [state EXCEPT ![f] = Downloaded]
    /\ UNCHANGED <<failures, quarantined, pausedFor, settled, gate, wedged, restarts, changeSets>>

(***************************************************************************)
(* A handler that succeeds clears the file's failure count, its quarantine   *)
(* and its pause together, which is what clearFailure does.                  *)
(***************************************************************************)
Succeeds(f, next) ==
    /\ state'       = [state EXCEPT ![f] = next]
    /\ failures'    = [failures EXCEPT ![f] = 0]
    /\ quarantined' = [quarantined EXCEPT ![f] = FALSE]
    /\ pausedFor'   = [pausedFor EXCEPT ![f] = 0]
    /\ UNCHANGED <<settled, gate, wedged, restarts, changeSets>>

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
    /\ UNCHANGED <<state, settled, gate, wedged, restarts, changeSets>>

(***************************************************************************)
(* A pause is neither progress nor failure, so it ticks no quarantine        *)
(* counter. Nothing else bounds it, which is the whole difficulty: the only   *)
(* thing that grows is how long it has been waiting.                          *)
(***************************************************************************)
Pauses(f) ==
    /\ pausedFor' = [pausedFor EXCEPT ![f] =
                       IF pausedFor[f] < StuckPauseSweeps THEN pausedFor[f] + 1 ELSE pausedFor[f]]
    /\ UNCHANGED <<state, failures, quarantined, settled, gate, wedged, restarts, changeSets>>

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
(* A ChangeSet for a file clears everything the driver was holding against   *)
(* it, which is how a quarantine is lifted. It is an external stimulus, so    *)
(* it is bounded: the node cannot make one happen, and a model where one can  *)
(* arrive forever starves every counter the driver keeps.                     *)
(***************************************************************************)
ChangeSet(f) ==
    /\ changeSets < MaxChangeSets
    /\ changeSets' = changeSets + 1
    /\ failures'    = [failures EXCEPT ![f] = 0]
    /\ quarantined' = [quarantined EXCEPT ![f] = FALSE]
    /\ pausedFor'   = [pausedFor EXCEPT ![f] = 0]
    /\ UNCHANGED <<state, settled, gate, wedged, restarts>>

(***************************************************************************)
(* A restart keeps what is on disk and loses what was in memory. Only the    *)
(* Local and Advertisable flags are persisted, so a file that had reached     *)
(* Indexed comes back as Downloaded and is indexed again; failure counts,     *)
(* quarantines, pauses and the gate's own conclusions do not survive.         *)
(***************************************************************************)
Restart ==
    /\ restarts < MaxRestarts
    /\ restarts' = restarts + 1
    /\ state' = [f \in Files |->
                   CASE state[f] = Advertisable -> Advertisable
                     [] state[f] = Declared     -> Declared
                     [] OTHER                   -> Downloaded]
    /\ failures'    = [f \in Files |-> 0]
    /\ quarantined' = [f \in Files |-> FALSE]
    /\ pausedFor'   = [f \in Files |-> 0]
    /\ settled'     = [f \in Files |-> Unknown]
    /\ gate'        = Waiting
    /\ UNCHANGED <<wedged, changeSets>>

(***************************************************************************)
(* The gate's exits, one file at a time. Advertised settles good and         *)
(* quarantined settles failed; the third exit is the one that did not exist, *)
(* and without it a validator that keeps pausing is waited on forever.        *)
(***************************************************************************)
Settle(f) ==
    /\ gate = Waiting
    /\ settled[f] = Unknown
    /\ \/ /\ state[f] = Advertisable
          /\ settled' = [settled EXCEPT ![f] = Good]
       \/ /\ quarantined[f]
          /\ settled' = [settled EXCEPT ![f] = Failed]
       \/ /\ StuckPauseFix
          /\ pausedFor[f] >= StuckPauseSweeps
          /\ settled' = [settled EXCEPT ![f] = Failed]
    /\ UNCHANGED <<state, failures, quarantined, pausedFor, gate, wedged, restarts, changeSets>>

Publish ==
    /\ gate = Waiting
    /\ \A f \in Files : settled[f] # Unknown
    /\ gate' = Published
    /\ UNCHANGED <<state, failures, quarantined, pausedFor, settled, wedged, restarts, changeSets>>

Next ==
    \/ \E f \in Files : Download(f)
    \/ \E f \in Files : Dispatch(f)
    \/ \E f \in Files : ChangeSet(f)
    \/ \E f \in Files : Settle(f)
    \/ Publish
    \/ Restart

(***************************************************************************)
(* Weak fairness on every action that makes progress. A paused handler is    *)
(* fair as modelled: Dispatch stays enabled and keeps being taken, and        *)
(* choosing the pause arm every time is a fair behaviour - which is exactly   *)
(* the shape of a validator waiting on state that is not coming.              *)
(***************************************************************************)
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A f \in Files : WF_vars(Download(f))
    /\ \A f \in Files : WF_vars(Dispatch(f))
    /\ \A f \in Files : WF_vars(Settle(f))
    /\ WF_vars(Publish)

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
(* The property the soak was discovering the expensive way. Every file the   *)
(* gate waits on reaches a conclusion, so the gate reaches one too.           *)
(***************************************************************************)
GateAlwaysDecides == <>(gate = Published)

=============================================================================
