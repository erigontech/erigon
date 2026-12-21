#!/usr/bin/env bash
# T-CMP-10: an Erigon composer process on the reference's eez-sequencer, over
# compose.v1. The sequencer takes its blocks, deposits and withdrawals go
# through its fronts, it stops and the sequencer goes on alone, then it joins
# again. Its chain must equal the reference follower's up to safe.
#
# With JOIN_L1=1 the composer process runs the L1 it composes on in its own
# node, joining the enclave's L1 as an execution and consensus peer, and its
# fronts forward to that L1 in process.
#
#   ROLLUP0           eez-rollup0 checkout, for its devnet args
#   ERIGON, EEZ       erigon and eez binaries under test
#   OUT               directory for the logs
#   KURTOSIS_ENCLAVE  enclave name, default eez-quorum
#   KEEP_ENCLAVE      1 leaves the enclave running
#   REUSE_ENCLAVE     1 uses the enclave a KEEP_ENCLAVE run left
#   JOIN_L1           1 runs the L1 in the composer's node
#
# Requires kurtosis, docker, cast, jq, curl and openssl.
set -euo pipefail

: "${ROLLUP0:?}" "${ERIGON:?}" "${EEZ:?}" "${OUT:?}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENCLAVE="${KURTOSIS_ENCLAVE:-eez-quorum}"
JOIN_L1="${JOIN_L1:-0}"
DATADIR="$OUT/erigon"
ERIGON_RPC=http://127.0.0.1:18545
# Pure-L2 transactions go to the node that builds the blocks.
USER_RPC=$ERIGON_RPC
L1_FRONT_ADDR=127.0.0.1:18999
L2_FRONT_ADDR=127.0.0.1:18998
# The fee recipient of Erigon's blocks, apart from the sequencer's own.
BENEFICIARY=0x000000000000000000000000000000000000e712
mkdir -p "$OUT"
# shellcheck source=eez/tools/devnet/lib.sh
. "$HERE/lib.sh"
read -ra PORTS < <(node_ports 0)

NODE_PID=
cleanup() {
	[ -z "$NODE_PID" ] || stop_node "$NODE_PID"
	rm -rf "$OUT/enclave"
	kurtosis enclave dump "$ENCLAVE" "$OUT/enclave" > /dev/null 2>&1 || true
	[ "${KEEP_ENCLAVE:-0}" = 1 ] || kurtosis enclave rm -f "$ENCLAVE" > /dev/null 2>&1 || true
}
trap cleanup EXIT

devnet_args "  sequencer_key: \"$sequencer_key\""
start_enclave
SEQUENCER=$(url eez-sequencer l2-rpc)
COMPOSE=$(url eez-sequencer compose)
# How erigon reaches the L1 and serves the EEZ chain's JSON-RPC.
L1_SIDE=(--eez.l1.rpc "$L1" --http.port 18545 "--http.api=eth,debug,eez")
if [ "$JOIN_L1" = 1 ]; then
	join_l1
	init_l1 "$DATADIR"
fi
init_chain erigon "$DATADIR"

# joined prints how often the sequencer logged the join of Erigon's composer.
joined() {
	kurtosis service logs -a "$ENCLAVE" eez-sequencer 2> /dev/null \
		| grep -F '"event_name":"eez.sequencer.composer.joined"' | grep -cF '"name":"erigon"' || true
}
joined_past() { [ "$(joined)" -gt "$1" ]; }

start_composer() {
	start_node erigon "$ERIGON_RPC" --datadir "$DATADIR" "${L1_SIDE[@]}" "${PORTS[@]}" \
		--eez.composer --eez.composer.sequencer "$COMPOSE" --eez.sequencer.address "$sequencer_address" \
		--eez.composer.name erigon --eez.composer.feerecipient "$BENEFICIARY" \
		--eez.composer.l1front "$L1_FRONT_ADDR" --eez.composer.l2front "$L2_FRONT_ADDR"
}

log "waiting for the relay's proposer duties"
until_true 1800 relay_has_duties || fail "the relay has no proposer duties"
start_composer
[ "$(block "$ERIGON_RPC" 0x0)" = "$(block "$SEQUENCER" 0x0)" ] || fail "genesis differs from the reference sequencer's"
until_true 300 joined_past 0 || fail "erigon did not join the reference sequencer"
log "erigon joined the reference sequencer"
if [ "$JOIN_L1" = 1 ]; then
	until_true 600 l1_synced 2> /dev/null || fail "erigon's L1 does not reach the enclave's head"
	log "erigon's L1 is at the enclave's head"
fi

target=$(head_number)
until_true 900 settled_past "$target" || fail "blocks up to $target not settled"
log "settled past $target"

log "pure L2: a transfer to erigon"
transfer_through "$ERIGON_RPC"
[ "$(beneficiary "$TRANSFER_BLOCK")" = "$BENEFICIARY" ] || fail "block $TRANSFER_BLOCK carrying the transfer is not erigon's"
log "the transfer landed in block $TRANSFER_BLOCK, erigon's"

log "inbound: bridge deposit through the L1 front"
deposit_through "http://$L1_FRONT_ADDR"
log "outbound: withdrawal through the L2 front"
withdraw_through "http://$L2_FRONT_ADDR"
target=$(head_number)
until_true 300 settled_past "$target" || fail "effects up to $target not settled"
log "effects settled past $target"

log "stopping erigon"
before=$(joined)
alone=$(block "$SEQUENCER" latest | cut -d' ' -f1)
stop_node "$NODE_PID"
until_true 60 reached "$SEQUENCER" $((alone + 6)) || fail "the sequencer stopped at block $(block "$SEQUENCER" latest) without its composer"
start_composer
until_true 120 joined_past "$before" || fail "erigon did not join again"
caught_up() { reached "$ERIGON_RPC" $((alone + 6)); }
until_true 120 caught_up || fail "erigon has not the blocks built while it was down"
[ "$(beneficiary $((alone + 4)))" != "$BENEFICIARY" ] || fail "block $((alone + 4)) is erigon's, which was down"
log "erigon joined again, past the sequencer's own blocks"
withdraw_through "http://$L2_FRONT_ADDR"
target=$(head_number)
until_true 300 settled_past "$target" || fail "effects up to $target not settled"
log "a withdrawal through the restarted erigon is paid and settled"

same_as_follower
built=$(count erigon 'event=eez.composer.block.built')
rich=$(count erigon 'event=eez.composer.block.built .*kind=sync ')
[ "$built" -gt "$rich" ] && [ "$rich" -ge 3 ] || fail "erigon built $built blocks, $rich of them rich Sync"
taken=0
for n in $(seq 1 "$SAFE"); do
	[ "$(beneficiary "$n")" != "$BENEFICIARY" ] || taken=$((taken + 1))
done
log "pass: blocks 0..$SAFE equal the reference follower's; erigon built $built blocks, $rich of them rich Sync, and $taken are the chain's"
