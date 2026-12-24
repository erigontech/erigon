-------------------------------- MODULE Chain --------------------------------
(***************************************************************************)
(* The anchor every other model hangs off: the three positions a forkchoice  *)
(* update carries, and nothing else about consensus.                         *)
(*                                                                           *)
(* The transitions here are the most permissive relation consistent with     *)
(* that contract, which is what makes the module extensible. A model with    *)
(* real consensus in it - epochs, attestations, a fault bound - refines this  *)
(* one by constraining them, and checks `Chain!Spec` to show it still only   *)
(* does what the contract allows. Nothing downstream has to change when that *)
(* arrives, because nothing downstream may read more than these three.       *)
(*                                                                           *)
(* The scope test from PROPERTIES.md applies to this module as its own       *)
(* statement: a model may compare positions against head, safe and finalized *)
(* and do nothing else with them. There is deliberately no action here whose  *)
(* guard asks why a block finalized.                                          *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    MaxBlock,   \* positions are 0..MaxBlock, which closes the system
    MaxReorgs,  \* bound on reorgs, so liveness stays checkable
    ReorgRespectsFinality \* FALSE models a chain that reorgs below finality

VARIABLES
    head,       \* the forkchoice head: the only position that may fall
    safe,
    finalized,
    reorgs

chainVars == <<head, safe, finalized, reorgs>>

(***************************************************************************)
(* Zero means a marker is unset rather than a position at block zero, which  *)
(* is the state a node is left in when an unwind clears one. It is not       *)
(* ordered against anything, so each half of the ordering is conditional.     *)
(***************************************************************************)
Unset == 0

ChainTypeOK ==
    /\ head \in 0..MaxBlock
    /\ safe \in 0..MaxBlock
    /\ finalized \in 0..MaxBlock
    /\ reorgs \in 0..MaxReorgs

ChainOrdered ==
    /\ finalized # Unset => finalized <= safe
    /\ safe # Unset => safe <= head

ChainInit ==
    /\ head = 0
    /\ safe = Unset
    /\ finalized = Unset
    /\ reorgs = 0

Extend ==
    /\ head < MaxBlock
    /\ head' = head + 1
    /\ UNCHANGED <<safe, finalized, reorgs>>

(***************************************************************************)
(* A reorg may reach any block the chain has not finalized. Safe falls with   *)
(* it when the reorg goes below it: the contract calls safe unlikely to be    *)
(* reorged, not impossible, so forbidding that here would constrain consensus *)
(* from a module that is not allowed to know about it.                        *)
(*                                                                           *)
(* A reorg below finality is a consensus failure and out of scope, and it is  *)
(* the assumption every one-way exit downstream rests on. It is a guard here  *)
(* rather than a comment, and `ReorgRespectsFinality` is what makes it an      *)
(* assumption that can be checked instead of asserted.                        *)
(***************************************************************************)
Reorg(t) ==
    /\ reorgs < MaxReorgs
    /\ t < head
    /\ ReorgRespectsFinality => t >= finalized
    /\ head' = t
    /\ safe' = IF safe > t THEN t ELSE safe
    /\ finalized' = IF finalized > t THEN t ELSE finalized
    /\ reorgs' = reorgs + 1

MarkSafe(s) ==
    /\ s > safe
    /\ s <= head
    /\ safe' = s
    /\ UNCHANGED <<head, finalized, reorgs>>

Finalize(f) ==
    /\ f > finalized
    /\ f <= safe
    /\ finalized' = f
    /\ UNCHANGED <<head, safe, reorgs>>

ChainNext ==
    \/ Extend
    \/ \E t \in 0..MaxBlock : Reorg(t)
    \/ \E s \in 0..MaxBlock : MarkSafe(s)
    \/ \E f \in 0..MaxBlock : Finalize(f)

(***************************************************************************)
(* Extending and finalizing are fair because the anchor must keep advancing:  *)
(* without that every liveness property downstream is vacuous, since a marker *)
(* that may stall for ever obliges nothing. Reorging is not fair - it is      *)
(* something the chain does to the node, never work the chain owes.           *)
(***************************************************************************)
ChainSpec ==
    /\ ChainInit
    /\ [][ChainNext]_chainVars
    /\ WF_chainVars(Extend)
    /\ WF_chainVars(\E s \in 0..MaxBlock : MarkSafe(s))
    /\ WF_chainVars(\E f \in 0..MaxBlock : Finalize(f))

(***************************************************************************)
(* Finality is one-way at the chain, which is the half of the anchor every    *)
(* downstream exit rests on. What a node believes finality to be is a         *)
(* different quantity and is not monotone: an unwind below a marker clears    *)
(* it. That belongs to whatever models the node, not here.                    *)
(***************************************************************************)
FinalizedRises == finalized' >= finalized
FinalityIsOneWay == [][FinalizedRises]_chainVars

(***************************************************************************)
(* Every position the archive maintains is the finalized tip less a policy    *)
(* distance, so the structure translates behind the anchor rather than        *)
(* deforming. A model states its markers with this and supplies the distances *)
(* as constants, which puts their ordering in an ASSUME: if the prune         *)
(* distance sits inside the publish distance the archive publishes ranges it  *)
(* then prunes, and that is a configuration error rather than a reachable     *)
(* state.                                                                     *)
(***************************************************************************)
Behind(d) == IF finalized > d THEN finalized - d ELSE 0

TheChainAdvances == <>(finalized > 0)

=============================================================================
