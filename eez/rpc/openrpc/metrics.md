# EEZ metrics

Prometheus metrics of the EEZ roles, served at the node's metrics endpoint (`--metrics`, path `/debug/metrics/prometheus`). A node exports the metrics of the roles it runs. The counters and histograms of the answer latency, the fronts, the composer, the poster and the prover client, and `eez_attester_rejections_total`, appear with their first value: one that has recorded nothing is absent. Counters count since the process started.

## Follower

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `eez_l1_head` | gauge | | L1 block derivation runs to |
| `eez_l1_scanned` | gauge | | Last L1 block read |
| `eez_l1_finalized` | gauge | | L1's finalized block |
| `eez_l1_lag_blocks` | gauge | | `eez_l1_head` less `eez_l1_scanned` |
| `eez_l2_cursor` | gauge | | Last L2 block derived |
| `eez_l2_safe` | gauge | | Safe L2 head |
| `eez_l2_finalized` | gauge | | Finalized L2 head |
| `eez_l2_peers` | gauge | | L2 peers |
| `eez_l2_blocks_derived_total` | counter | | L2 blocks derived from L1 |
| `eez_l1_reorgs_total` | counter | | L1 reorgs derivation rewound over |
| `eez_divergences_total` | counter | | Divergences of the local chain from L1's settlements |
| `eez_sync_seconds` | histogram | | Duration of each derivation pass |
| `eez_sync_phase` | gauge | `phase` | 1 for the current phase of `eez_followerStatus`, 0 for the others |
| `eez_head_adopted_total` | counter | | Signed heads adopted, the previous head kept canonical |
| `eez_head_rewound_total` | counter | | Signed heads adopted, the previous head dropped |
| `eez_head_held_total` | counter | | Signed-head decisions held |
| `eez_head_ahead_total` | counter | | Signed heads waiting for derivation |
| `eez_head_fetch_failures_total` | counter | | Failed fetches of a signed head's blocks |
| `eez_head_rejected_total` | counter | | Signed heads not followed, once per head and reason |

## Signed-head overlay

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `eez_p2p_peers` | gauge | | Overlay peers |
| `eez_p2p_message_received_total` | counter | | Messages received |
| `eez_p2p_message_accepted_total` | counter | | Messages accepted |
| `eez_p2p_message_ignored_total` | counter | | Messages ignored |
| `eez_p2p_message_rejected_total` | counter | | Messages rejected |
| `eez_p2p_inbound_dropped_total` | counter | | Verified heads dropped while the follower was busy |

## Sequencer

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `eez_sequencer_blocks_total` | counter | `kind`: `live`, `future`, `sync` | Blocks produced |
| `eez_sequencer_head` | gauge | | Latest block produced |
| `eez_sequencer_off_grid_skips_total` | counter | | Sync blocks skipped off the grid |
| `eez_sequencer_trigger_failures_total` | counter | | Schedule events that failed |
| `eez_sequencer_witness_failures_total` | counter | | Blocks left without a witness, which no attester can prove |
| `eez_sequencer_heads_signed_total` | counter | | Heads signed |
| `eez_sequencer_heads_skipped_total` | counter | | Heads not signed |
| `eez_sequencer_heads_dropped_total` | counter | | Signed heads the publisher did not take |
| `eez_sequencer_announcement_failures_total` | counter | | Unsafe-block announcements not signed |

## Answer latency

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `eez_sequencer_answer_seconds` | histogram | `kind`: `live`, `future`, `sync_plain`, `sync` | From issuing a ticket to taking a composer's answer |

## Cross-chain fronts

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `eez_ingress_held_total` | counter | `direction`: `inbound`, `outbound` | Submissions of cross-chain transactions the held pool took, one it already held counted again |
| `eez_ingress_refused_total` | counter | `direction`; `reason`, the `reason` of `eez.ingress.refused` | Cross-chain transactions refused |

## Composer

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `eez_held_queued` | gauge | `direction` | Held transactions waiting for a Sync slot |
| `eez_held_in_flight` | gauge | `direction` | Held transactions built into a block, or past their nonce, held until that is final |
| `eez_held_exits_total` | counter | `reason`: `refused`, `behind_refused`, `attempts`, `exclusions`, `cannot_compose`, `nonce_spent`, `behind_evicted` | Held transactions that left the pool unsettled: the prover refused their batch for them, or for one ahead of them in their sender's nonce chain; their blocks or bundles failed, or their bundles missed their target, too often; they could not compose; their nonce is final, spent outside this composer's blocks, by another composer's batch included; one ahead of them was evicted. Those a replacement with higher fees took the place of are not counted |
| `eez_composer_sync_slots_total` | counter | `outcome`: `built`, `nothing`, `late`, `not_ready`, `failed` | Rich Sync tickets, by the outcome `eez_composerStatus` names for the latest |

## Poster

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `eez_poster_sent_total` | counter | `kind`: `effects`, `anchor`, `chunk` | Postings handed to L1, those whose send ended without an answer included |
| `eez_poster_send_failures_total` | counter | | Postings not sent |
| `eez_poster_verdicts_total` | counter | `verdict`: `settled`, `settled_partially`, `failed`, `dropped` | Verdicts on sent postings, but those on a batch rebuilt or watched anew since: `settled` whole; `settled_partially`; `failed`, landed but reverted or settling nothing; `dropped`, not landed and no longer able to |

## Prover client

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `eez_prover_attest_seconds` | histogram | `attester`: address | From asking for a window's proof to its attestation |
| `eez_prover_failures_total` | counter | `attester` | Windows the prover refused, left unanswered or attested wrongly, each once whatever its retries; not those cancelled because enough other attesters had answered |

## Attester

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `eez_attester_blocks_validated_total` | counter | | Blocks validated |
| `eez_attester_windows_validated_total` | counter | | Windows valid in shadow mode |
| `eez_attester_windows_signed_total` | counter | | Windows signed |
| `eez_attester_clients_banned_total` | counter | | Clients banned for malformed requests |
| `eez_attester_rejections_total` | counter | `code`: gRPC status code | Requests rejected, but the refusals of normal operation |
| `eez_attester_block_seconds` | summary | | Execution of each block |
| `eez_attester_finalize_seconds` | summary | | A settlement's gates and L1 reads, up to its signature |
