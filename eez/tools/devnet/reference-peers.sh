#!/usr/bin/env bash
# T-NET-18 and T-NET-17: Erigon followers in peers mode behind the reference's
# eez-sequencer, whose blocks an Erigon composer process builds over compose.v1
# as in reference-sequencer.sh.
#
# T-NET-18: once L1 has finalized settlements past a transfer, a deposit and a
# withdrawal, a follower starts in peers mode with the reference sequencer and
# follower as trusted devp2p peers. It must take the history up to the L2 block
# L1 finalized from them, seed derivation at that L1 block, and equal the
# reference follower up to safe. Stopped until L1's finalized root is more
# than 1,024 blocks past its own finalized block, it must resync from that
# block. An all-in-one follower, whose L1 restarts at the finality it stored,
# may instead seed at its finalized block and derive up to the root.
#
# T-NET-17: the same follower dials the sequencer's overlay and follows its
# signed heads within one L2 block. While the builder is stopped no bundle
# lands: a block the sequencer replaces must be adopted. A second follower that
# expects another sequencer address adopts no unsafe head while its safe head
# advances.
#
# With ALL_IN_ONE=1 the first follower also runs the enclave's L1 and peers
# through --eez.staticpeers.
#
#   ROLLUP0           eez-rollup0 checkout, for its devnet args
#   ERIGON, EEZ       erigon and eez binaries under test
#   OUT               directory for the logs
#   KURTOSIS_ENCLAVE  enclave name, default eez-quorum
#   KEEP_ENCLAVE      1 leaves the enclave running
#   REUSE_ENCLAVE     1 uses the enclave a KEEP_ENCLAVE run left
#   ALL_IN_ONE        1 runs the first follower as an all-in-one node
#
# Requires kurtosis, docker, cast, jq, curl and openssl.
set -euo pipefail

: "${ROLLUP0:?}" "${ERIGON:?}" "${EEZ:?}" "${OUT:?}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENCLAVE="${KURTOSIS_ENCLAVE:-eez-quorum}"
ALL_IN_ONE="${ALL_IN_ONE:-0}"
DATADIR="$OUT/erigon"
ERIGON_RPC=http://127.0.0.1:18545
USER_RPC=$ERIGON_RPC
L1_FRONT_ADDR=127.0.0.1:18999
L2_FRONT_ADDR=127.0.0.1:18998
F1_RPC=http://127.0.0.1:18645
F1_L1_RPC=http://127.0.0.1:18845
F2_RPC=http://127.0.0.1:18745
F1_OVERLAY=19100
F2_OVERLAY=19200
mkdir -p "$OUT"
# shellcheck source=eez/tools/devnet/lib.sh
. "$HERE/lib.sh"
read -ra PORTS < <(node_ports 0)
read -ra F1_PORTS < <(node_ports 100)
read -ra F2_PORTS < <(node_ports 200)

COMPOSER_PID=
F1_PID=
F2_PID=
NODE_PID=
BUILDER_STOPPED=
cleanup() {
	local pid
	[ -z "$BUILDER_STOPPED" ] || kurtosis service start "$ENCLAVE" "$BUILDER_STOPPED" > /dev/null 2>&1 || true
	for pid in $F2_PID $F1_PID $COMPOSER_PID; do stop_node "$pid"; done
	rm -rf "$OUT/enclave"
	kurtosis enclave dump "$ENCLAVE" "$OUT/enclave" > /dev/null 2>&1 || true
	[ "${KEEP_ENCLAVE:-0}" = 1 ] || kurtosis enclave rm -f "$ENCLAVE" > /dev/null 2>&1 || true
}
trap cleanup EXIT

devnet_args "  sequencer_key: \"$sequencer_key\"\n  peers: true"
start_enclave
SEQUENCER=$(url eez-sequencer l2-rpc)
COMPOSE=$(url eez-sequencer compose)
services=$(kurtosis enclave inspect --full-uuids "$ENCLAVE")
builder_service=$(awk '$2 ~ /^el-[0-9]+-.*builder/ {print $2}' <<< "$services" | head -1)
[ -n "$builder_service" ] || fail "no builder execution client"

COMPOSER_SIDE=(--eez.l1.rpc "$L1" --http.port 18545 "--http.api=eth,debug,eez")
rm -rf "$DATADIR"
init_chain erigon "$DATADIR"
start_composer() {
	start_node erigon "$ERIGON_RPC" --datadir "$DATADIR" "${COMPOSER_SIDE[@]}" "${PORTS[@]}" \
		--eez.composer --eez.composer.sequencer "$COMPOSE" --eez.sequencer.address "$sequencer_address" \
		--eez.composer.name erigon --eez.composer.l1front "$L1_FRONT_ADDR" --eez.composer.l2front "$L2_FRONT_ADDR"
	COMPOSER_PID=$NODE_PID
}

log "waiting for the relay's proposer duties"
until_true 1800 relay_has_duties || fail "the relay has no proposer duties"
start_composer
[ "$(block "$ERIGON_RPC" 0x0)" = "$(block "$SEQUENCER" 0x0)" ] || fail "genesis differs from the reference sequencer's"
log "erigon's composer process is up"

log "history: a transfer, a deposit and a withdrawal"
transfer_through "$ERIGON_RPC"
deposit_through "http://$L1_FRONT_ADDR"
withdraw_through "http://$L2_FRONT_ADDR"
history=$(head_number)

# finalized_root prints the number of the L2 block that L1's finalized block
# settles the rollup at.
finalized_root() {
	local h n
	h=$(cast call --rpc-url "$L1" --block finalized "$registry" 'rollups(uint64)(address,bytes32,uint256)' "$rollup_id" | sed -n 2p | lower) || return 1
	n=$(rpc "$ERIGON_RPC" eth_getBlockByHash "[\"$h\",false]" | jq -re '.result.number') || return 1
	printf '%d\n' "$n"
}
finalized_past() {
	local n
	n=$(finalized_root 2> /dev/null) && [ "$n" -ge "$1" ]
}
until_true 2400 finalized_past "$history" || fail "L1 has not finalized a settlement past block $history"
root=$(finalized_root)
log "L1 finalized the rollup at block $root, past the history up to $history"

# reference_enode prints the enode of reference node $1 at the host address of
# its published devp2p port.
reference_enode() {
	local key at
	key=$(kurtosis service logs -a "$ENCLAVE" "$1" 2> /dev/null | grep -o 'enode://[0-9a-f]\{128\}' | tail -1) || return 1
	at=$(kurtosis port print "$ENCLAVE" "$1" p2p 2> /dev/null) || return 1
	[ -n "$key" ] && echo "$key@${at#*://}"
}
# overlay_peer prints the sequencer's overlay address at the host address of
# its published port.
overlay_peer() {
	local id at
	id=$(kurtosis service logs -a "$ENCLAVE" eez-sequencer 2> /dev/null | grep -F 'overlay listening on' | tail -1 \
		| grep -o '"peer_id":"[^"]*"' | cut -d'"' -f4) || return 1
	at=$(kurtosis port print "$ENCLAVE" eez-sequencer overlay 2> /dev/null) || return 1
	at=${at#*://}
	[ -n "$id" ] && echo "/ip4/${at%:*}/tcp/${at##*:}/p2p/$id"
}
sequencer_enode=$(reference_enode eez-sequencer) || fail "no enode of the reference sequencer"
follower_enode=$(reference_enode eez-follower) || fail "no enode of the reference follower"
overlay=$(overlay_peer) || fail "the reference sequencer has no overlay address"
log "reference peers: $sequencer_enode, $follower_enode; overlay $overlay"

# The first follower, standalone or all-in-one.
if [ "$ALL_IN_ONE" = 1 ]; then
	join_l1
	f1_side=()
	for ((i = 0; i < ${#L1_SIDE[@]}; i++)); do
		case ${L1_SIDE[i]} in
			--http.port) f1_side+=(--http.port "${F1_L1_RPC##*:}") i=$((i + 1)) ;;
			--eez.http.port) f1_side+=(--eez.http.port "${F1_RPC##*:}") i=$((i + 1)) ;;
			--eez.port) f1_side+=(--eez.port 30699) i=$((i + 1)) ;;
			*) f1_side+=("${L1_SIDE[i]}") ;;
		esac
	done
	f1_side+=(--eez.staticpeers "$sequencer_enode,$follower_enode")
	rm -rf "$OUT/f1"
	init_l1 "$OUT/f1"
else
	f1_side=(--eez.l1.rpc "$L1" --http.port "${F1_RPC##*:}" "--http.api=eth,debug,eez" --trustedpeers "$sequencer_enode,$follower_enode")
	rm -rf "$OUT/f1"
fi
init_chain f1 "$OUT/f1"
start_f1() {
	L1ONLY=false start_node f1 "$F1_RPC" --datadir "$OUT/f1" "${f1_side[@]}" "${F1_PORTS[@]}" \
		--eez.sequencer.address "$sequencer_address" --eez.p2p.listen "/ip4/127.0.0.1/tcp/$F1_OVERLAY" --eez.p2p.peers "$overlay"
	F1_PID=$NODE_PID
}
start_f1
log "follower f1 up in peers mode"
f1_l1_synced() {
	local own head
	own=$(cast block-number --rpc-url "$F1_L1_RPC") && head=$(cast block-number --rpc-url "$L1") && [ "$own" -ge $((head - 1)) ]
}
if [ "$ALL_IN_ONE" = 1 ]; then
	until_true 900 f1_l1_synced 2> /dev/null || fail "f1's L1 does not reach the enclave's head"
	log "f1's L1 is at the enclave's head"
fi

# seeded_after prints "<l1 block> <l2 block>" of the first seed of derivation
# that node $1 logged past line $2.
seeded_after() {
	tail -n +$(($2 + 1)) "$OUT/$1.log" | grep -m1 'event=eez.node.sync.seeded' \
		| sed -E 's/.*l1Block=([0-9]+).*l2Block=([0-9]+).*/\1 \2/'
}
seeded() { [ -n "$(seeded_after "$1" "$2")" ]; }
safe_past() { [ "$(block "$1" safe | cut -d' ' -f1)" -ge "$2" ]; }
until_true 1200 seeded f1 0 || { tail -30 "$OUT/f1.log"; fail "f1 did not seed derivation from L1 finality"; }
read -r f1_l1 f1_l2 < <(seeded_after f1 0)
grep -q 'event=eez.node.sync.mode .*mode=peers' "$OUT/f1.log" || fail "f1 did not boot in peers mode"
grep -q 'event=eez.node.sync.rewound' "$OUT/f1.log" || fail "f1 synced no history from peers"
! grep -q 'deriving from the registry deploy block' "$OUT/f1.log" || fail "f1 derived from the registry deploy block"
[ "$f1_l2" -ge "$root" ] || fail "f1 seeded at L2 block $f1_l2, below L1's finalized root $root"
log "T-NET-18: f1 synced history from peers to L2 block $f1_l2 and derives from L1 block $f1_l1"

# settled_on succeeds once the safe block of the node at $1 is at least $2
# and is the block L1 settled the rollup at.
settled_on() {
	local n h
	read -r n h < <(block "$1" safe)
	[ "$n" -ge "$2" ] && [ "$(lower <<< "$h")" = "$(commitment)" ]
}
target=$(head_number)
until_true 600 settled_on "$F1_RPC" "$target" || fail "f1's safe block did not reach $target"
log "f1's safe block is L1's settled block past $target"

# tracks succeeds when the follower at $1 is at most one block behind the
# sequencer's head and on its chain.
tracks() {
	local s f n
	read -r s _ < <(block "$SEQUENCER" latest)
	read -r f _ < <(block "$1" latest)
	[ "$f" -ge $((s - 1)) ] || return 1
	n=$((f < s ? f : s))
	[ "$(block "$1" "$(hex "$n")")" = "$(block "$SEQUENCER" "$(hex "$n")")" ]
}
# track_samples checks the follower at $1 against the sequencer 30 times, 2 s
# apart, retrying each sample once a second later.
track_samples() {
	local missed=0
	for _ in $(seq 30); do
		tracks "$1" || { sleep 1 && tracks "$1"; } || missed=$((missed + 1))
		sleep 2
	done
	[ "$missed" = 0 ] || fail "$1 was more than one block behind the signed head in $missed of 30 samples"
}
track_samples "$F1_RPC"
[ "$(count f1 'event=eez.node.follower.head.advanced')" -gt 0 ] || fail "f1 followed no signed head"
log "T-NET-17: f1 followed the signed heads within one block over 30 samples"

log "follower f2, expecting another sequencer address"
rm -rf "$OUT/f2"
init_chain f2 "$OUT/f2"
L1ONLY=false start_node f2 "$F2_RPC" --datadir "$OUT/f2" --eez.l1.rpc "$L1" --http.port "${F2_RPC##*:}" "--http.api=eth,debug,eez" \
	"${F2_PORTS[@]}" --trustedpeers "$sequencer_enode,$follower_enode" \
	--eez.sequencer.address "0x$(openssl rand -hex 20)" --eez.p2p.listen "/ip4/127.0.0.1/tcp/$F2_OVERLAY" --eez.p2p.peers "$overlay"
F2_PID=$NODE_PID
until_true 1200 seeded f2 0 || { tail -30 "$OUT/f2.log"; fail "f2 did not seed derivation from L1 finality"; }
read -r f2_safe _ < <(block "$F2_RPC" safe)

log "builder outage: a deposit's Sync block cannot settle"
receiver=0x$(openssl rand -hex 20)
raw=$(cast mktx --rpc-url "$L1" --private-key "$user_key" --gas-limit 600000 --value 10000000000000000 \
	"$bridge" 'bridgeEther(uint64,address)' "$rollup_id" "$receiver")
kurtosis service stop "$ENCLAVE" "$builder_service" > /dev/null || fail "$builder_service not stopped"
BUILDER_STOPPED=$builder_service
outage_hash=$(rpc "http://$L1_FRONT_ADDR" eth_sendRawTransaction "[\"$raw\"]" | jq -r '.result // empty') || outage_hash=
[ -n "$outage_hash" ] || fail "the L1 front refused the deposit"
# snapshot appends "<number> <f1 hash> <sequencer hash> <f1 safe>" for each
# block above f1's safe one to outage.txt.
snapshot() {
	local fs f s n
	read -r fs _ < <(block "$F1_RPC" safe)
	read -r f _ < <(block "$F1_RPC" latest)
	read -r s _ < <(block "$SEQUENCER" latest)
	for ((n = fs + 1; n <= (f > s ? f : s); n++)); do
		echo "$n $(block "$F1_RPC" "$(hex "$n")" | cut -d' ' -f2) $(block "$SEQUENCER" "$(hex "$n")" | cut -d' ' -f2) $fs"
	done >> "$OUT/outage.txt"
}
# replaced prints the numbers at which column $1 of outage.txt holds more than
# one hash.
replaced() { awk -v c="$1" '$c != "null" { print $1, $c }' "$OUT/outage.txt" | sort -u | awk '{ n[$1]++ } END { for (k in n) if (n[k] > 1) print k }' | sort -n; }
rm -f "$OUT/outage.txt"
outage_start=$(cast block-number --rpc-url "$L1")
while [ "$(cast block-number --rpc-url "$L1")" -lt $((outage_start + 10)) ]; do
	snapshot
	[ -z "$(replaced 2)" ] || break
	sleep 2
done
snapshot
[ "$(receipt_ok "$L1" "$outage_hash" && echo landed)" != landed ] || fail "the deposit landed while the builder was stopped"
kurtosis service start "$ENCLAVE" "$builder_service" > /dev/null || fail "$builder_service not restarted"
BUILDER_STOPPED=
by_sequencer=$(replaced 3 | tr '\n' ' ')
by_f1=$(replaced 2 | tr '\n' ' ')
[ -n "$by_sequencer" ] || fail "the sequencer replaced no block during the outage: the case did not occur"
[ -n "$by_f1" ] || fail "the sequencer replaced blocks $by_sequencer, f1 adopted none of them before settlement"
for n in $by_f1; do
	[ "$(block "$F1_RPC" "$(hex "$n")")" = "$(block "$SEQUENCER" "$(hex "$n")")" ] || fail "f1's block $n is not the sequencer's replacement"
done
log "T-NET-17: the sequencer replaced blocks $by_sequencer during the outage; f1 adopted the replacements of $by_f1 above its safe block"
until_true 600 receipt_ok "$L1" "$outage_hash" || fail "the deposit $outage_hash did not land after the outage"
until_true 60 balance_is "$F1_RPC" "$receiver" 10000000000000000 || fail "f1 does not credit the deposit"
target=$(head_number)
until_true 600 settled_on "$F1_RPC" "$target" || fail "f1's safe block did not reach $target after the outage"
track_samples "$F1_RPC"
log "after the outage the deposit is credited, f1 is settled past $target and follows the signed heads"

read -r f2_safe_now _ < <(block "$F2_RPC" safe)
[ "$f2_safe_now" -gt "$f2_safe" ] || fail "f2's safe block did not advance from $f2_safe"
[ "$(count f2 'event=eez.node.follower.head.advanced')" = 0 ] || fail "f2 followed a signed head of another sequencer"
read -r f2_latest _ < <(block "$F2_RPC" latest)
[ "$f2_latest" -le "$f2_safe_now" ] || fail "f2's head $f2_latest is above its safe block $f2_safe_now"
log "T-NET-17: f2 adopted no unsafe head; its safe block advanced from $f2_safe to $f2_safe_now"
stop_node "$F2_PID"
F2_PID=

composer_rpc=$ERIGON_RPC
ERIGON_RPC=$F1_RPC
same_as_follower
ERIGON_RPC=$composer_rpc
log "f1 equals the reference follower up to $SAFE"

log "restart: f1 stopped until L1's finalized root is 1,024 blocks past its finalized block"
read -r f1_final _ < <(block "$F1_RPC" finalized)
stop_node "$F1_PID"
F1_PID=
until_true 3600 finalized_past $((f1_final + 1025)) || fail "L1's finalized root did not pass $((f1_final + 1025))"
root=$(finalized_root)
mark=$(wc -l < "$OUT/f1.log")
start_f1
until_true 1200 seeded f1 "$mark" || { tail -30 "$OUT/f1.log"; fail "f1 did not seed again after its restart"; }
read -r f1_l1 f1_l2 < <(seeded_after f1 "$mark")
rewound=$(tail -n +$((mark + 1)) "$OUT/f1.log" | grep -m1 'event=eez.node.sync.rewound' | sed -E 's/.*finalized=([0-9]+).*/\1/' || true)
if [ "$ALL_IN_ONE" = 1 ] && [ -z "$rewound" ]; then
	[ "$f1_l2" -ge "$f1_final" ] || fail "f1 seeded at L2 block $f1_l2 after its restart, below its finalized block $f1_final"
	until_true 1200 safe_past "$F1_RPC" "$root" || fail "f1's safe block did not reach L1's finalized root $root"
	log "T-NET-18: restarted $((root - f1_final)) blocks behind, f1 seeded at L2 block $f1_l2 and derived past $root"
else
	[ -n "$rewound" ] || fail "f1 synced no history after its restart"
	[ "$rewound" -ge "$f1_final" ] && [ "$rewound" -lt "$root" ] || fail "f1 resynced from block $rewound, not from its finalized block $f1_final"
	[ "$f1_l2" -ge "$root" ] || fail "f1 seeded at L2 block $f1_l2 after its restart, below L1's finalized root $root"
	log "T-NET-18: restarted $((root - f1_final)) blocks behind, f1 resynced from block $rewound to $f1_l2"
fi
until_true 120 tracks "$F1_RPC" || fail "f1 did not reach the signed head after its restart"
track_samples "$F1_RPC"
log "pass: f1 resynced after its restart and follows the signed heads"
