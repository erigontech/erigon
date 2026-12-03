# Caplin: attester duties and attestations through a chain stall

## Overview
- Problem: head in epoch H, no blocks after it, wall clock in H+3 or later (a real chain stall). Caplin:
  - drops all attestation and aggregate gossip once the clock is 8 slots past `HighestSeen()` (`withHeadSlotReady`, `cl/phase1/network/registry/register.go:79-83`, applied to both topics at :53 and :60);
  - ignores attestations and aggregates past H+2 (`validationEpochRange`, `cl/phase1/network/services/attestation_service.go:50-64`);
  - answers 503 for attester duties past H+2 (`cl/beacon/handler/duties_attester.go:163-166`) and for pre-Fulu proposer duties past H+2 (`duties_proposer.go:180-182`).
  Caplin validators cannot attest until a block lands, and Caplin does not relay other clients' stall attestations.
- Goal: under one gate, accept and relay stall-epoch attestations and aggregates, and serve attester duties and proposer duties (all forks) for epochs past H+2 from the head advanced through the empty slots.
- Gate, one definition used everywhere:
  - `HighestSeen() <= headSlot` (no block seen past the served head; the rule `validationEpochRange` already uses at `attestation_service.go:61`);
  - a stall signal from forward sync: within the last epoch, a forward-sync round asked at least one peer and received no block past the head (new, Task 1);
  - the epoch is within the stall horizon: `E <= (headSlot + maxTargetCheckpointBlockAge*SlotsPerEpoch) / SlotsPerEpoch` (`forkchoice.go:73`, value 4), checked explicitly so a warm checkpoint cache and a cold one give the same answer;
  - duty endpoints additionally keep `headLag()` nil (`sync_tolerance.go`).
- Origin: follow-up agreed in the #26870 review; design picked by the owner on 2026-11-30 (option "Codex D+"); plan revised after an external review (13 findings, 12 applied).

## Context (from discovery)
- Gossip validation already takes committees past head+1 from the fork-choice target checkpoint state: `beaconCommittee` -> `HeadStateHasTargetShuffling` false -> `TargetBeaconCommittee` (`attestation_service.go:67-117`, `forkchoice/on_attestation.go:113-142`). `buildCheckpointState` advances the base state with `ProcessSlots` to the epoch start (`forkchoice/utils.go:402-411`). Cached in `checkpointStates` (max 10), single-flight, max 2 concurrent target builds. `claimBuild` may be nil (`on_attestation.go:162`).
- `maxTargetCheckpointBlockAge` is checked only when a build starts (`on_attestation.go:192`); cache hits and joined flights skip it.
- `HighestSeen()` moves only in `OnBlock` (`on_block.go:474-476`).
- Forward sync: `cl/phase1/stages/forward_sync.go` (`ErrForwardSyncStale` at :29-31, :311-373); the stage loop enters forward sync while `seenEpoch < targetEpoch` (`clstages.go:353-371`). `args.atForwardSyncTip` (`clstages.go:363-365`) is not a stall signal.
- No peer Status is kept (`sentinel/handshake/handshake.go:181-209`, `sentinel/handlers/heartbeats.go:129-157`).
- Already advancing a head copy with only `headLag()`: attestation data (`attestation_producer.go:127-184`), block production (`block_production.go:945-985`), Fulu proposer duties (`duties_proposer.go:177`, 32-epoch cap at :85), and any cross-fork target (`targetVersion.After(s.Version())`, :177).
- Attester duties fill committees inside `ViewHeadStateWithIdentity` (`duties_attester.go:160-210`). A fork-choice replay can enter the head view again (`fork_graph/fork_graph_disk.go:446`); a nested read with a waiting writer deadlocks (`synced_data.go:205`).
- Subnet for submitted attestations and committee subscriptions uses the served head's committee count: `pool.go:176` (v1), `pool.go:259` (v2), `committee_subscription.go:96`; gossip checks the target checkpoint's count.
- The gossip decoder always builds `SingleAttestation` (`attestation_service.go:245-250`), so gossip tests use Electra or later fixtures. Pre-Electra gossip decoding is a pre-existing gap, out of scope.
- Test fixtures: the fork-choice mock reports head shuffling true and returns "not implemented" for target committees (`forkchoice/mock_services/forkchoice_mock.go:370`). A real-store handler fixture exists: `cl/beacon/handler/payload_preparation_integration_test.go:209`.
- Tests that pin today's behaviour: `TestGetAttesterDutiesHeadSeedBounds` (`duties_attester_lookahead_test.go:38`, rows `clock_2_request_3`, `beyond_old_head_cap`); `TestAttestationProcessMessageAllowsSecondEpochWhenNoLaterBlockSeen` (`attestation_service_test.go:901`, H+3 assert at :941); `TestAttestationProcessMessageRejectsBeyondNextEpochDespiteForkchoiceHavingSeenIt` (:1333) and `TestElectraAttestationChecksEpochRangeBeforeStructuralIndex` (:1362), both closed-gate cases that stay; `TestAggregateAndProofRejectsBeyondNextEpochDespiteForkchoiceHavingSeenIt` (`aggregate_and_proof_service_test.go:325`); `TestGetDutiesProposerFutureEpochBounds` (`duties_proposer_test.go:873`); the H+3 cross-fork test at `duties_proposer_test.go:563`.

## Development Approach
- **testing approach**: TDD. Every behaviour change starts with a red test in the real code path; record the assert that fired and the value it saw. Write all acceptance tests of a shared change before the change, so each shows its own red.
- One task, one commit. Before each commit: tests of the touched packages and configured lint on them and their callers (`GOEXPERIMENT=jsonv2 go tool -modfile=golangci-lint.mod golangci-lint run --config .golangci.yml <pkgs>`).
- Behaviour for E <= H+2 does not change on any path. The 32-epoch proposer cap, the clock+1 bound and every 400 stay.
- No code comments. No test skips.
- Ponytail review before each PR handoff.
- Five stacked PRs (owner, 2026-12-01: a big job is split into smaller PRs), see What Goes Where.

## Testing Strategy
- Packages: `cl/phase1/stages`, `cl/phase1/network/registry`, `cl/phase1/network/services`, `cl/phase1/forkchoice`, `cl/beacon/handler`, `cl/validator/committee_subscription`.
- Stall fixtures use a real fork-choice store and fork graph, not the mock, so slot advancement, the age bound and duties-gossip agreement run for real.
- Expected values come from an independent computation on a head copy advanced with `transition.DefaultMachine.ProcessSlots`: `GetBeaconCommitee` for committees; `GetBeaconProposerIndices` before Fulu and `ProposerIndexFromLookahead` from Fulu on.
- Gossip tests feed wire bytes through the decoder and the registered pubsub condition, Electra and Fulu.
- `-race` on the touched packages before each PR.

## Progress Tracking
- `[x]` when done; ➕ for a found task; ⚠️ for a blocker.

## Solution Overview
- Stall signal (Task 1): forward sync records the clock slot of its latest round that queried at least one peer and received no block past the head; any round that receives a newer block clears it. `StallObserved()` is true while that slot is within the last epoch. Owner: the narrowest component both the registry and the handler already reach (fork-choice store or synced data); the implementer picks and names it in the commit. After the PR 1 review, ChainTipSync's range poll records the signal too, once the clock is more than 8 slots past the head, so it holds from slot H+9 and not only from forward sync in epoch H+2; each mark keeps the highest seen slot sampled before its request.
- Gossip (Tasks 2-4): attestation and aggregate topics pass the readiness condition when the gate holds; `validationEpochRange` raises the upper bound from H+2 to `min(clockEpoch, horizonEpoch)` when the gate holds. The existing target-checkpoint path computes the committees. The clock-relative window (current or previous clock epoch, EIP-7045) comes from open PR #26754 (`inGossipSlotWindow`, both topics); PR A is blocked by it (owner, 2026-11-30).
- Duties (Tasks 5-9): the served-head path of proposer duties checks the gate for E > H+2 before it dispatches to any advance (Fulu, cross-fork, pre-Fulu); pre-Fulu takes the existing copy-and-advance path instead of the 503. Attester duties for E > H+2 read identity and gate inside the head view, release it, then fill committees from `TargetBeaconCommittee({E, headRoot}, slot, idx, nil)`; its errors answer 503. Submission and subscription use the target committee count for E > H+2.
- Decisions:
  - Committee source for attester duties: the fork-choice target checkpoint state. Rejected: a per-request copy and advance in the handler. Reason: one cache, single-flight, duties equal gossip validation by construction. Risk: the 2-build limit can answer 503 under a burst; clients retry.
  - Horizon: 4 epochs past the head block (`maxTargetCheckpointBlockAge`), checked explicitly. Rejected: raising it (a DoS guard on target builds). Proposer duties keep the 32-epoch cap but also need the gate past H+2.
  - Gate scope: E > H+2 only. Reason: existing behaviour stays; gating H+2 would answer 503 at epoch boundaries while a seen block waits for head publication. Pre-existing risk, not widened: H+2 duties can be stale in that window; the dependent root then changes.
  - Stall signal from forward-sync block requests. Rejected: peer Status (unauthenticated, not stored), and `HighestSeen` alone (cannot tell a stall from a sync). Risk: forward-sync peers that withhold blocks make a lagging node look stalled; the gate then serves duties for missed slots, as Fulu proposer duties, attestation data and block production already do today without any signal.
  - Not applied (external review): requiring `headLag()` in gossip. Gossip already checks target and finalized ancestry (`attestation_service.go:470-478`), and votes for our head on any branch are valid fork-choice input.
  - Clock window: not implemented here; #26754 adds it. Owner decision 2026-11-30: narrow Task 3, PR A merges after #26754. Risk: until #26754 lands, a stall-epoch aggregate from an older epoch is accepted inside the 4-epoch horizon.
  - Consensus-core empty active set: the handler answers 503; the core deviation is reverted as pre-existing and has no live effect.
  - Horizon definition: the fork-choice age check is the single definition used by stall validation.
  - `/eth/v1/node/syncing` does not change.

## Technical Details
- `horizonEpoch(headSlot) = (headSlot + maxTargetCheckpointBlockAge*SlotsPerEpoch) / SlotsPerEpoch`, one exported definition used by services and handler.
- `validationEpochRange` gets the stall flag as an argument; callers read `StallObserved()`.
- Readiness condition for the two topics: `HighestSeen()+8 >= clockSlot || (HighestSeen() <= headSlot && StallObserved())`. Other topics keep `waitReady`.
- `dependent_root` for E > H+2: `getDependentRoot` already returns the head root when the dependent slot is past the head; no change.

## What Goes Where
- PR 1: Tasks 1-2 (stall signal, gossip readiness).
- PR 2: Task 3 (validation range for stall epochs); blocked by #26754 (clock window).
- PR 3: Tasks 5-6 (proposer duties gate before dispatch, pre-Fulu advance).
- PR 4: Task 7 (attester duties through a stall).
- PR 5: Tasks 8-9 (subnet from the target committee count, duties and gossip agree).
- Each PR: its own mutation pass, `-race`, trial merge with main and ponytail review before it opens; Task 4 is PR 2's gate.
- Post-Completion: a devnet stall run (manual).

## Implementation Steps

### Task 1: Stall signal from forward sync
**Files:**
- Modify: `cl/phase1/stages/forward_sync.go`
- Modify: the signal owner (fork-choice store or synced data) and its interface and mock
- Create or modify: tests next to both
- [x] read how forward sync behaves when peers return no newer block (round loop, `ErrForwardSyncStale` path) and write the finding in the commit message
- [x] red tests: peers > 0 return nothing past head -> `StallObserved()` true; a round with a newer block -> false; zero peers -> false; signal older than one epoch -> false
- [x] record and invalidate the signal in forward sync; expose `StallObserved()`
- [x] tests and lint for touched packages

### Task 2: Readiness exception for attestation and aggregate topics
**Files:**
- Modify: `cl/phase1/network/registry/register.go`
- Create or modify: `cl/phase1/network/registry` test
- [x] red test through the registered condition: clock 9+ slots past `HighestSeen`, gate open -> message passes; gate closed -> dropped as today
- [x] add the condition from Technical Details to the two registrations only
- [x] tests and lint

### Task 3: Validation range for stall epochs
**Files:**
- Modify: `cl/phase1/network/services/attestation_service.go`, `aggregate_and_proof_service.go`
- Modify: `attestation_service_test.go`, `aggregate_and_proof_service_test.go`
- [x] write first, see each red on the old code: attestation for H+3 in a stall (Electra and Fulu, wire bytes, real fork-choice store) accepted with the committee of the advanced head; aggregate for H+3 accepted
- [x] closed-gate regressions (pass on the old code, must stay green): `HighestSeen > headSlot`; no stall signal; E past the horizon; same slot refused with a warm and a cold checkpoint cache
- [x] implement the range change (no clock window: #26754 owns it)
- [x] update `TestAttestationProcessMessageAllowsSecondEpochWhenNoLaterBlockSeen` (H+3 assert at :941), keep its H+2 checks; keep the two closed-gate tests at :1333 and :1362; update `TestAggregateAndProofRejectsBeyondNextEpochDespiteForkchoiceHavingSeenIt` only if its gate is open
- [x] tests and lint

### Task 4: PR A gate
- [ ] after rebasing on #26754 (or once it merges): test that an aggregate for H+3 with the clock in H+5 is ignored
- [ ] mutation: revert each production hunk of Tasks 1-3, run the whole package, name the red `file:line`
- [ ] `-race` on stages, registry, services, forkchoice; trial merge with main and rerun; ponytail review

### Task 5: Proposer duties gate before dispatch
**Files:**
- Modify: `cl/beacon/handler/duties_proposer.go`, `duties_proposer_test.go`
- [x] red tests, gate closed, E = H+3: Fulu head -> 503 (today 200); cross-fork H+3 (extend the test at :563) -> 503 (today 200)
- [x] check the gate in the served-head path before `prepareProposerDutiesForTarget` dispatch, for E > H+2
- [x] gate open: Fulu expected from `ProposerIndexFromLookahead` of an independently advanced copy
- [x] tests and lint

### Task 6: Pre-Fulu proposer duties through a stall
**Files:**
- Modify: `cl/beacon/handler/duties_proposer.go`, `duties_proposer_test.go`
- [x] red test: Bellatrix head in H, clock in H+3, gate open -> 200 with proposers of an independently advanced copy (today 503)
- [x] take the copy-and-advance branch instead of the 503 at :180 when the gate is open
- [x] update `TestGetDutiesProposerFutureEpochBounds` rows that pin the old 503 with an open gate
- [x] tests and lint

### Task 7: Attester duties through a stall
**Files:**
- Modify: `cl/beacon/handler/duties_attester.go`, `duties_attester_lookahead_test.go`
- [x] red test with a real fork-choice store: head in H, clock in H+3, gate open, duties for H+3 -> 200 with committees of an independently advanced copy, pre-Fulu and Fulu (today 503)
- [x] read head identity and gate inside the view, release it, then fill from `TargetBeaconCommittee({E, headRoot}, slot, idx, nil)` outside the view; errors -> 503
- [x] tests: gate closed -> 503; E past the horizon -> 503 with warm and cold cache; empty validator list follows the same gate; dependent_root is the head root; a concurrent head publication during the request does not deadlock (`-race`, timeout)
- [x] update `TestGetAttesterDutiesHeadSeedBounds` rows `clock_2_request_3`, `beyond_old_head_cap`
- [x] tests and lint

### Task 8: Subnet from the target committee count
**Files:**
- Modify: `cl/beacon/handler/pool.go`, `cl/validator/committee_subscription/committee_subscription.go` and their tests
- [x] red test: stall with an activation that changes the committee count between H and H+3; a duty-derived attestation submitted through the v2 pool endpoint gets `wrong subnet` today; expect published
- [x] derive the subnet inside the attestation validation for v1 and v2 submission, so the submission publishes to the subnet its own validation used and a count-only probe cannot skip the signature and build-claim controls
- [x] subscription: compute the subnet from the client-supplied `CommitteesAtSlot` instead of a fork-choice lookup
- [x] tests and lint

### Task 9: Duties and gossip agree
**Files:**
- Create: one test in `cl/beacon/handler`
- [x] test with a real store: the committee an attester duty names is the committee gossip validation accepts for that validator's attestation, and the attestation is published
- [x] mutation pass over Tasks 5-8; `-race` on handler, services, forkchoice, committee_subscription; trial merge with main; ponytail review

### Task 10: Verify acceptance criteria
- [x] every red named with its assert and value
- [x] all touched packages green with `-race`; lint clean

### Task 11: [Final] Plan bookkeeping
- [x] mark done and move this plan to `docs/plans/completed/`

## Post-Completion
- Manual: devnet or kurtosis run with block production halted for 3+ epochs: Caplin validators get attester duties, their attestations publish and peers accept them, production resumes.
- Report with the PRs: the forward-sync signal limit (withholding peers), pre-existing H+2 staleness, 503 under the 2-build limit, pre-Electra gossip decoding gap (pre-existing).
