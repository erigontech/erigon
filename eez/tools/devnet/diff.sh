#!/usr/bin/env bash
# T-CI-2: start the eez-rollup0 Kurtosis devnet, follow it with Erigon and
# require Erigon's L2 to equal the reference's up to safe (T-NET-2), with a
# mid-wave restart (T-NET-6) and the sequencer overlay (T-NET-8).
#
#   ROLLUP0           eez-rollup0 checkout with its eez-core-protocol submodule
#   ERIGON, EEZ       erigon and eez binaries under test
#   OUT               directory for the logs and the diff report
#   MODE              remote (default): the follower reads the enclave's L1
#                     over RPC; all-in-one: Erigon joins the enclave's L1 as
#                     an execution and consensus node and runs the EEZ chain
#                     beside it (T-NET-16)
#   KURTOSIS_ENCLAVE  enclave name, default eez-erigon
#   EEZ_SKIP_NODE_BUILD, EEZ_SKIP_PROOF_SIGNER_BUILD, EEZ_SKIP_DEPLOY_BUILD
#                     passed to start.sh; set to 1 when the images are pulled
#
# Requires kurtosis, docker, cast, forge, jq and curl.
set -euo pipefail

: "${ROLLUP0:?}" "${ERIGON:?}" "${EEZ:?}" "${OUT:?}"
# start.sh and the waves read it too.
export KURTOSIS_ENCLAVE="${KURTOSIS_ENCLAVE:-eez-erigon}"
ENCLAVE=$KURTOSIS_ENCLAVE
MODE="${MODE:-remote}"
case $MODE in remote | all-in-one) ;; *) echo "MODE $MODE: remote or all-in-one" >&2; exit 2 ;; esac
K="$ROLLUP0/testing/kurtosis"
DATADIR="$OUT/erigon"
ERIGON_RPC=http://127.0.0.1:18545
mkdir -p "$OUT"
# shellcheck source=eez/tools/devnet/lib.sh
. "$(dirname "$0")/lib.sh"
read -ra PORTS < <(node_ports 0)

NODE_PID=
trap '[ -z "$NODE_PID" ] || stop_node "$NODE_PID"' EXIT
following() { rpc "$ERIGON_RPC" eez_followerStatus '[]' 2> /dev/null | jq -e '.result.safe' > /dev/null; }
start_erigon() {
	start_node erigon "$ERIGON_RPC" --datadir "$DATADIR" "${L1_SIDE[@]}" "${PORTS[@]}" --eez.sequencer.rpc "$FOLLOWER"
	until_true 240 following || fail "follower did not start"
}

# A wave that fails leaves fewer effects to compare; the 0x45 count below
# catches a run without any.
wave() {
	log "wave $1"
	EEZ_WAVE_MODE="$1" EEZ_WAVE_COUNT=3 bash "$K/scripts/cross-chain-wave.sh" >> "$OUT/waves.log" 2>&1 \
		|| echo "wave $1 failed, see waves.log" | tee -a "$OUT/waves.log"
}

devnet_args ""

log "starting the devnet"
bash "$K/start.sh" "$OUT/args.yaml" > "$OUT/start.log" 2>&1 || { tail -50 "$OUT/start.log"; fail "start.sh"; }
# shellcheck disable=SC1091
source "$K/ports.sh" > /dev/null
# eez-node is the enclave's only reference L2 node; it starts the chain, so
# it has no peers and derives from L1 alone.
node_service=$(kurtosis service inspect "$KURTOSIS_ENCLAVE" eez-node)
grep -Eq '^[[:space:]]*EEZ_SYNC_L1_ONLY: 1$' <<< "$node_service" || fail "eez-node does not run with EEZ_SYNC_L1_ONLY=1"
read_deployment
L1=$EEZ_DEVNET_L1_RPC FOLLOWER=$EEZ_DEVNET_L2_RPC

L1_SIDE=(--eez.l1.rpc "$L1" --http.port 18545 "--http.api=eth,debug,eez")
if [ "$MODE" = all-in-one ]; then
	join_l1
	log "erigon init: L1 $l1_chain, peers ${L1_SIDE[*]:2:4}"
	init_l1 "$DATADIR"
fi
log "erigon init: registry $registry from L1 block $deploy_block, rollup $rollup_id"
init_chain erigon "$DATADIR"

start_erigon
[ "$(block "$ERIGON_RPC" 0x0)" = "$(block "$FOLLOWER" 0x0)" ] || fail "genesis differs"
log "follower up"
sleep 60

wave mixed

# T-NET-6: stop Erigon during a wave; its safe block stays canonical and it
# resumes from its checkpoint.
wave mixed-pure &
wave_pid=$!
sleep 90
read -r safe_num safe_hash < <(block "$ERIGON_RPC" safe)
log "restart at safe block $safe_num"
stop_node "$NODE_PID"
start_erigon
wait "$wave_pid"
grep -q "resuming from checkpoint" "$OUT/erigon.log" || fail "no resume from the checkpoint"
[ "$(block "$ERIGON_RPC" "$(hex "$safe_num")")" = "$safe_num $safe_hash" ] || fail "pre-restart safe block $safe_num replaced"

wave mixed-pure
wave inbound

log "waiting for finality"
for _ in $(seq 120); do
	read -r ef _ < <(block "$ERIGON_RPC" finalized)
	read -r rf _ < <(block "$FOLLOWER" finalized)
	[ "$ef" -gt 0 ] && [ "$rf" -gt 0 ] && break
	sleep 10
done
sleep 30

# T-NET-8: latest follows the sequencer within one block. A Sync slot lands
# several blocks at once, so a reading can fall between the reference's import
# and Erigon's; one slot gives a reading outside that window.
latest_close() {
	read -r ref_latest _ < <(block "$FOLLOWER" latest)
	read -r erigon_latest _ < <(block "$ERIGON_RPC" latest)
	[ $((ref_latest - erigon_latest)) -le 1 ] && [ $((erigon_latest - ref_latest)) -le 1 ]
}
until_true 12 latest_close || fail "latest $erigon_latest, reference $ref_latest"

# Safe and finalized are blocks of the reference chain.
for tag in safe finalized; do
	read -r n h < <(block "$ERIGON_RPC" "$tag")
	[ "$n" -gt 0 ] || fail "no $tag block"
	[ "$(block "$FOLLOWER" "$(hex "$n")")" = "$n $h" ] || fail "$tag block $n differs"
	log "$tag $n $h"
done

# T-NET-2 up to safe.
same_as_follower

system_txs=0
for n in $(seq 0 "$SAFE"); do
	k=$(rpc "$ERIGON_RPC" eth_getBlockByNumber "[\"$(hex "$n")\",true]" | jq '[.result.transactions[] | select(.type == "0x45")] | length')
	system_txs=$((system_txs + k))
done
[ "$system_txs" -gt 0 ] || fail "no 0x45 transaction up to safe"
log "pass: blocks 0..$SAFE identical, $system_txs 0x45 transactions"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
	echo "Erigon equals eez-rollup0 over L2 blocks 0..$SAFE ($system_txs type-0x45 transactions)." >> "$GITHUB_STEP_SUMMARY"
fi
