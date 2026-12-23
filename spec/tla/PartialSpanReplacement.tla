-------------------------- MODULE PartialSpanReplacement --------------------------
(***************************************************************************)
(* The third class of file, beside the retention set and the cache set: the  *)
(* partial span a trim leaves behind. An unwind cuts a canonical range at    *)
(* its target and emits a stub for the head step under a name of its own, so *)
(* the stub cannot be mistaken for the aligned file it replaces. The question *)
(* is what happens next, because the stub is transitory and whatever replaces *)
(* it inherits a promise it may not be able to keep.                          *)
(*                                                                           *)
(* A name must determine its bytes. The merge ladder rebuilds the canonical   *)
(* name out of the stub plus re-collated pieces, and those bytes are not the  *)
(* ones the name promises anywhere else in the fleet. Whether the node        *)
(* notices is the whole of it.                                                *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    Names,                 \* canonical names a trim can cut
    MaxUnwinds,            \* bound on cuts, so liveness is checkable
    ProvenanceTracked,     \* TRUE marks a file built over a cut, so the gate knows
    CanonicalKnowsTheName, \* whether a canonical set holds the name to compare with
    AdoptionAvailable      \* whether the canonical copy can be fetched back

VARIABLES
    state,      \* per name: what covers it here
    tainted,    \* per name: the bytes behind it are not the ones it promises
    advertised, \* per name: offered to peers
    withheld,   \* per name: kept out of the manifest
    unwinds

vars == <<state, tainted, advertised, withheld, unwinds>>

(***************************************************************************)
(* Held is the aligned file whose bytes are the ones the name promises.      *)
(* CutStub is the partial span: it covers the head step under a name of its  *)
(* own, so the canonical name is covered by nothing while it stands.         *)
(* Rebuilt is the canonical name carrying bytes assembled here.              *)
(***************************************************************************)
Held    == "Held"
CutStub == "CutStub"
Rebuilt == "Rebuilt"
StateKinds == {Held, CutStub, Rebuilt}

TypeOK ==
    /\ state      \in [Names -> StateKinds]
    /\ tainted    \in [Names -> BOOLEAN]
    /\ advertised \in [Names -> BOOLEAN]
    /\ withheld   \in [Names -> BOOLEAN]
    /\ unwinds    \in 0..MaxUnwinds

Init ==
    /\ state      = [n \in Names |-> Held]
    /\ tainted    = [n \in Names |-> FALSE]
    /\ advertised = [n \in Names |-> FALSE]
    /\ withheld   = [n \in Names |-> FALSE]
    /\ unwinds    = 0

(***************************************************************************)
(* The cut. The aligned file stops at the target and a stub takes the head   *)
(* step, so the canonical name is no longer covered and no longer offered.   *)
(* The stub is not tainted: it promises only what its own name says.         *)
(***************************************************************************)
Cut(n) ==
    /\ unwinds < MaxUnwinds
    /\ state[n] = Held
    /\ state' = [state EXCEPT ![n] = CutStub]
    /\ advertised' = [advertised EXCEPT ![n] = FALSE]
    /\ unwinds' = unwinds + 1
    /\ UNCHANGED <<tainted, withheld>>

(***************************************************************************)
(* The replacement. The merge ladder takes the stub as an ordinary input and *)
(* assembles the canonical name from it, which is what makes the name stop   *)
(* determining its bytes. This is the rule the class was missing: the        *)
(* replacement happens whether or not anything is tracking where the pieces  *)
(* came from.                                                                *)
(***************************************************************************)
Merge(n) ==
    /\ state[n] = CutStub
    /\ state' = [state EXCEPT ![n] = Rebuilt]
    /\ tainted' = [tainted EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<advertised, withheld, unwinds>>

(***************************************************************************)
(* The publish gate. Provenance answers from the file itself; comparing with *)
(* a canonical set answers only for a name that set holds. With neither, a   *)
(* name whose bytes were assembled here goes out as though they were the     *)
(* ones it promises.                                                         *)
(***************************************************************************)
Detectable(n) == ProvenanceTracked \/ CanonicalKnowsTheName

Publish(n) ==
    /\ ~advertised[n]
    /\ ~withheld[n]
    /\ state[n] \in {Held, Rebuilt}
    /\ IF tainted[n] /\ Detectable(n)
         THEN /\ withheld' = [withheld EXCEPT ![n] = TRUE]
              /\ UNCHANGED advertised
         ELSE /\ advertised' = [advertised EXCEPT ![n] = TRUE]
              /\ UNCHANGED withheld
    /\ UNCHANGED <<state, tainted, unwinds>>

(***************************************************************************)
(* Adoption is the way back: the canonical copy is fetched, so the name      *)
(* carries the bytes it promises again and becomes offerable. Withholding is *)
(* the state the node passes through, never the one it settles in.           *)
(***************************************************************************)
Adopt(n) ==
    /\ AdoptionAvailable
    /\ tainted[n]
    /\ state' = [state EXCEPT ![n] = Held]
    /\ tainted' = [tainted EXCEPT ![n] = FALSE]
    /\ withheld' = [withheld EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<advertised, unwinds>>

Next ==
    \/ \E n \in Names : Cut(n)
    \/ \E n \in Names : Merge(n)
    \/ \E n \in Names : Publish(n)
    \/ \E n \in Names : Adopt(n)

(***************************************************************************)
(* The cut is the perturbation and everything after it is the recovery, so   *)
(* the cut is the one action that is not fair.                              *)
(***************************************************************************)
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A n \in Names : WF_vars(Merge(n))
    /\ \A n \in Names : WF_vars(Publish(n))
    /\ \A n \in Names : WF_vars(Adopt(n))

(***************************************************************************)
(* The property the whole class exists for. A peer asking for an advertised  *)
(* name must be told to expect bytes this node has.                          *)
(***************************************************************************)
AdvertisedMeansDeliverable ==
    \A n \in Names : advertised[n] => ~tainted[n]

(***************************************************************************)
(* A stub covers the head step until the node has run forward past it. It is *)
(* transitory by construction, so one that stands for ever is a file class    *)
(* with no exit rather than a step on the way to one.                         *)
(***************************************************************************)
AStubIsReplaced ==
    \A n \in Names : state[n] = CutStub ~> state[n] # CutStub

(***************************************************************************)
(* Withholding is not an answer, only a refusal to give a wrong one. A name   *)
(* held back has to become serveable again, or the node has quietly dropped   *)
(* a range it is still expected to cover.                                     *)
(***************************************************************************)
EveryWithheldNameBecomesDeliverable ==
    \A n \in Names : withheld[n] ~> ~tainted[n]

(***************************************************************************)
(* A stub is never offered under the canonical name: it promises only what   *)
(* its own name says, which is what keeps the trim from creating a mismatch   *)
(* on its own.                                                               *)
(***************************************************************************)
AStubIsNeverOffered ==
    \A n \in Names : state[n] = CutStub => ~advertised[n]

=============================================================================
