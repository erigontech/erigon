-------------------------------- MODULE Chain --------------------------------
(***************************************************************************)
(* The anchor every other model hangs off: the three positions a forkchoice  *)
(* update carries, and nothing else about consensus.                        *)
(*                                                                          *)
(* The transitions are the most permissive relation consistent with that    *)
(* contract, so a model with real consensus in it refines this one by        *)
(* constraining them. Downstream may compare positions against the three and *)
(* do nothing else: no guard here asks why a block finalized.               *)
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

\* Zero means a marker is unset rather than a position at block zero, which
\* is the state a node is left in when an unwind clears one. It is not
\* ordered against anything, so each half of the ordering is conditional.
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
(* A reorg may reach any block the chain has not finalized, and safe falls    *)
(* with it: the contract calls safe unlikely to be reorged, not impossible.   *)
(* A reorg below finality is a consensus failure and out of scope - a guard   *)
(* rather than a comment, so the assumption downstream exits rest on can be   *)
(* checked.                                                                   *)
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

\* Extending and finalizing are fair because a marker that may stall for ever
\* makes every downstream liveness property vacuous. Reorging is not: the
\* chain does it to the node, it is never work the chain owes.
ChainSpec ==
    /\ ChainInit
    /\ [][ChainNext]_chainVars
    /\ WF_chainVars(Extend)
    /\ WF_chainVars(\E s \in 0..MaxBlock : MarkSafe(s))
    /\ WF_chainVars(\E f \in 0..MaxBlock : Finalize(f))

\* Finality is one-way at the chain. What a *node* believes finality to be is
\* a different, non-monotone quantity - an unwind clears it - and belongs to
\* whatever models the node.
FinalizedRises == finalized' >= finalized
FinalityIsOneWay == [][FinalizedRises]_chainVars

(***************************************************************************)
(* Every position the archive maintains is the finalized tip less a policy   *)
(* distance, so the structure translates behind the anchor rather than       *)
(* deforming. Distances come in as constants, which puts their ordering in an *)
(* ASSUME: a prune distance inside the publish distance is a configuration    *)
(* error, not a reachable state.                                              *)
(***************************************************************************)
Behind(d) == IF finalized > d THEN finalized - d ELSE 0

TheChainAdvances == <>(finalized > 0)

=============================================================================
