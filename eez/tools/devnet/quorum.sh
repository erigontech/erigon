#!/usr/bin/env bash
# T-CMP-6: Erigon sequences and composes a fresh eez-rollup0 devnet chain
# whose manager requires two ECDSA proof systems, one attested by a reference
# eez-proof-signer, the other by eez attester. Pure-L2, inbound and outbound
# transactions must settle with both proofs; an outage of eez attester must
# stall settlement until it ends; eez attester must keep Erigon's session, each
# later window resuming it; the reference follower must derive Erigon's chain
# up to safe. Erigon's composer answers the sequencer in process, over
# compose.v1's direct client, for every block.
#
# T-CMP-10 with COMPOSER_SEQUENCER_SPLIT=1: two Erigon composer processes of
# their own, subscribed to the sequencer over compose.v1, build the blocks and
# compose the cross-chain ones; the pure-L2 transactions and the deposit go to
# the first, the withdrawal to the second's front, whose Sync block must be
# taken; the sequencer keeps the settlement, with a compose time that leaves
# a rich Sync ticket its time after a block ticket's whole timeout. The three
# nodes peer over devp2p: a transfer sent to the sequencer, whose pool only
# its fallback blocks draw on, must reach a composer's block by gossip. One of
# the processes, then the sequencer, restarts, and a withdrawal after each must
# be paid.
#
# T-CMP-9 with ALL_IN_ONE=1: the single process also runs the L1 it settles
# on, joining the enclave's as an execution and consensus peer, and reads it,
# takes the fronts' transactions and forwards their requests in process.
# T-ATT-7: it also attests for the second proof system itself, without eez
# attester. The outage is then the reference signer's, and lowering the
# manager's threshold to 1 ends it: the node settles under its own proof alone
# and warns of it, until the threshold is back at 2.
#
# T-SEQ-10 with REFERENCE_COMPOSER=1: the sequencer keeps its own composer and
# also serves the reference's eez-composer over compose.v1. The withdrawal, then
# one more and a deposit once the reference composer has restarted, go to its
# fronts, and the sequencer must take the Sync blocks it composes.
#
#   ROLLUP0           eez-rollup0 checkout, for its devnet args
#   ERIGON, EEZ       erigon and eez binaries under test
#   OUT               directory for the logs and the report
#   KURTOSIS_ENCLAVE  enclave name, default eez-quorum
#   KEEP_ENCLAVE      1 keeps the enclave after the run; else it is removed,
#                     reused or not
#   REUSE_ENCLAVE     1 runs against the enclave a kept run left
#   COMPOSER_SEQUENCER_SPLIT
#                     1 runs two composer processes beside the sequencer,
#                     over compose.v1
#   ALL_IN_ONE        1 runs the L1 and the second proof system's attester in
#                     the sequencer's process
#   REFERENCE_COMPOSER
#                     1 runs the reference's composer beside the sequencer
#
# Requires kurtosis, docker, cast, jq, curl and openssl, and the images
# eez-deploy:ci, eez-proof-signer:ci and eez-node:ci.
set -euo pipefail

: "${ROLLUP0:?}" "${ERIGON:?}" "${EEZ:?}" "${OUT:?}"
HERE="$(cd "$(dirname "$0")" && pwd)"
ENCLAVE="${KURTOSIS_ENCLAVE:-eez-quorum}"
DATADIR="$OUT/erigon"
ERIGON_RPC=http://127.0.0.1:18545
L1_FRONT_ADDR=127.0.0.1:18999
L2_FRONT_ADDR=127.0.0.1:18998
L1_FRONT=http://$L1_FRONT_ADDR
L2_FRONT=http://$L2_FRONT_ADDR
ATTESTER=127.0.0.1:15061
COMPOSER_SEQUENCER_SPLIT="${COMPOSER_SEQUENCER_SPLIT:-0}"
ALL_IN_ONE="${ALL_IN_ONE:-0}"
REFERENCE_COMPOSER="${REFERENCE_COMPOSER:-0}"
# The fee recipient of the reference composer's blocks, as main.star sets it.
REFERENCE_BENEFICIARY=0x000000000000000000000000000000000000c001
[ $((COMPOSER_SEQUENCER_SPLIT + ALL_IN_ONE + REFERENCE_COMPOSER)) -le 1 ] \
	|| { echo "COMPOSER_SEQUENCER_SPLIT, ALL_IN_ONE and REFERENCE_COMPOSER exclude each other" >&2; exit 2; }
# The L1 of an all-in-one node.
OWN_L1=http://127.0.0.1:18645
COMPOSER_DATADIR="$OUT/composer"
COMPOSER_RPC=http://127.0.0.1:18645
COMPOSER2_DATADIR="$OUT/composer2"
COMPOSER2_RPC=http://127.0.0.1:18745
L1_FRONT2_ADDR=127.0.0.1:18997
L2_FRONT2_ADDR=127.0.0.1:18996
COMPOSE_PORT=18570
COMPOSE_LISTEN=127.0.0.1:$COMPOSE_PORT
# The withdrawal goes to the second composer's front, a process's.
WITHDRAWAL_FRONT=$L2_FRONT
[ "$COMPOSER_SEQUENCER_SPLIT" = 1 ] && WITHDRAWAL_FRONT=http://$L2_FRONT2_ADDR
# Pure-L2 transactions go to the node that builds the blocks.
USER_RPC=$ERIGON_RPC
[ "$COMPOSER_SEQUENCER_SPLIT" = 1 ] && USER_RPC=$COMPOSER_RPC
mkdir -p "$OUT"
# shellcheck source=eez/tools/devnet/lib.sh
. "$HERE/lib.sh"

# devp2p ports, where the block-building nodes gossip pure-L2 transactions.
P2P_PORT=30399 COMPOSER_P2P_PORT=30499 COMPOSER2_P2P_PORT=30599
PORTS=(--authrpc.port 18551 --private.api.addr 127.0.0.1:19090 --port "$P2P_PORT" --torrent.port 42099
	--ws.port 18546 --mcp.port 18553 --sentinel.port 17777 --beacon.api.port 15555
	--caplin.discovery.port 14000 --caplin.discovery.tcpport 14001 --caplin.discovery.quicport 14002)
COMPOSER_PORTS=(--authrpc.port 18651 --private.api.addr 127.0.0.1:19190 --port "$COMPOSER_P2P_PORT" --torrent.port 42199
	--ws.port 18646 --mcp.port 18653 --sentinel.port 17877 --beacon.api.port 15655
	--caplin.discovery.port 14100 --caplin.discovery.tcpport 14101 --caplin.discovery.quicport 14102)
COMPOSER2_PORTS=(--authrpc.port 18751 --private.api.addr 127.0.0.1:19290 --port "$COMPOSER2_P2P_PORT" --torrent.port 42299
	--ws.port 18746 --mcp.port 18753 --sentinel.port 17977 --beacon.api.port 15755
	--caplin.discovery.port 14200 --caplin.discovery.tcpport 14201 --caplin.discovery.quicport 14202)

ERIGON_PID=
ATTESTER_PID=
COMPOSER_PID=
COMPOSER2_PID=
NODE_PID=
SIGNER_CONTAINER=
cleanup() {
	local pid
	[ -z "$SIGNER_CONTAINER" ] || docker unpause "$SIGNER_CONTAINER" > /dev/null 2>&1 || true
	for pid in $NODE_PID $COMPOSER_PID $COMPOSER2_PID $ERIGON_PID $ATTESTER_PID; do
		kill -CONT "$pid" 2> /dev/null || true
		kill "$pid" 2> /dev/null || true
		wait "$pid" 2> /dev/null || true
	done
	rm -rf "$OUT/enclave"
	kurtosis enclave dump "$ENCLAVE" "$OUT/enclave" > /dev/null 2>&1 || true
	[ "${KEEP_ENCLAVE:-0}" = 1 ] || kurtosis enclave rm -f "$ENCLAVE" > /dev/null 2>&1 || true
}
trap cleanup EXIT

# Hardhat development account 3, for private networks only.
attester_key=0x7c852118294e51e653712a81e05800f419141751be58f605c371e15141b007a6
extra="  second_proof_signer_key: \"$attester_key\""
[ "$REFERENCE_COMPOSER" = 0 ] \
	|| extra="$extra\n  composer_sequencer_address: \"$sequencer_address\"\n  composer_sequencer_port: $COMPOSE_PORT"
devnet_args "$extra"
start_enclave
rm -rf "$OUT/quorum"
kurtosis files download "$ENCLAVE" eez-quorum "$OUT/quorum" > /dev/null
manager=$(env_value "$deployments" EEZ_ROLLUP_MANAGER_ADDRESS)
ps1=$(env_value "$deployments" EEZ_PROOF_SYSTEM)
att1=$(env_value "$deployments" EEZ_ATTESTER_ADDRESS)
ps2=$(env_value "$OUT/quorum/quorum.env" EEZ_PROOF_SYSTEM)
att2=$(env_value "$OUT/quorum/quorum.env" EEZ_ATTESTER_ADDRESS)
vkey2=$(env_value "$OUT/quorum/quorum.env" EEZ_VKEY)

services=$(kurtosis enclave inspect --full-uuids "$ENCLAVE")
builder_service=$(awk '$2 ~ /^el-[0-9]+-.*builder/ {print $2}' <<< "$services" | head -1)
[ -n "$builder_service" ] || fail "no builder execution client"
BUILDER=$(url "$builder_service" rbuilder-rpc)
SIGNER=$(url eez-proof-signer grpc)

threshold=$(cast call --rpc-url "$L1" "$manager" 'threshold()(uint256)')
[ "$threshold" = 2 ] || fail "manager threshold $threshold"
for pair in "$ps1 $att1" "$ps2 $att2"; do
	read -r ps att <<< "$pair"
	signer=$(cast call --rpc-url "$L1" "$ps" 'signer()(address)')
	[ "$(lower <<< "$signer")" = "$(lower <<< "$att")" ] || fail "proof system $ps signer $signer, not $att"
done
log "manager $manager, threshold 2: $ps1 by $att1, $ps2 by $att2"

printf '%s' "${attester_key#0x}" > "$OUT/attester.key"
chmod 600 "$OUT/attester.key"
if [ "$ALL_IN_ONE" = 1 ]; then
	attester_name="erigon's own attester" attester_log=$OUT/erigon.log
	attesting=(--eez.attesters "$SIGNER=$att1=$ps1,local=$att2=$ps2" --eez.attester.keyfile "$OUT/attester.key" --eez.attester.vkey "$vkey2")
else
	attester_name="eez attester" attester_log=$OUT/attester.log
	attesting=(--eez.attesters "$SIGNER=$att1=$ps1,http://$ATTESTER=$att2=$ps2")
	"$EEZ" attester --listen "$ATTESTER" --chain "$OUT/deployments/l2-genesis.json" \
		--eez.l1.rpc "$L1" --eez.l1.chainid "$l1_chain" --eez.registry "$registry" --eez.rollupid "$rollup_id" \
		--eez.l1.blocktime "${l1_ms}ms" --eez.l2.blocktime "${l2_ms}ms" \
		--proofsystem "$ps2" --vkey "$vkey2" --keyfile "$OUT/attester.key" --attester.address "$att2" \
		> "$attester_log" 2>&1 &
	ATTESTER_PID=$!
	attester_up() {
		kill -0 "$ATTESTER_PID" 2> /dev/null || { tail -20 "$attester_log"; fail "eez attester exited"; }
		grep -q 'event=eez.proof_signer.listening' "$attester_log"
	}
	until_true 30 attester_up || fail "eez attester does not listen"
fi

# The windows each attester signed since it started.
signed_reference() {
	kurtosis service logs -a "$ENCLAVE" eez-proof-signer 2> /dev/null | grep -c 'eez.proof_signer.window_signed' || true
}
signed_erigon() { grep -c 'event=eez.proof_signer.window_signed' "$attester_log" || true; }
reference_before=$(signed_reference)

log "erigon init: registry $registry from L1 block $deploy_block, rollup $rollup_id"
# init initialises the datadir of node $1, $2, with the L1 of an all-in-one
# node.
init() {
	rm -rf "$2"
	[ "$ALL_IN_ONE" = 0 ] || "$ERIGON" init --datadir "$2" "$OUT/l1-genesis/genesis.json" > "$OUT/init-l1.log" 2>&1 \
		|| { tail -20 "$OUT/init-l1.log"; fail "$1 init of the L1"; }
	init_chain "$1" "$2"
}
# How erigon reaches the L1 and serves the EEZ chain's JSON-RPC.
l1_side=(--eez.l1.rpc "$L1" --http.port 18545 "--http.api=eth,debug,eez")
if [ "$ALL_IN_ONE" = 1 ]; then
	rm -rf "$OUT/l1-genesis"
	kurtosis files download "$ENCLAVE" el_cl_genesis_data "$OUT/l1-genesis" > /dev/null
	l1_enode=$(rpc "$L1" admin_nodeInfo '[]' | jq -r '.result.enode')
	cl_peer=$(curl -sf "$(url cl-1-lighthouse-reth http)/eth/v1/node/identity" | jq -r '.data.p2p_addresses[0]')
	[ -n "$l1_enode" ] && [ "$l1_enode" != null ] && [ -n "$cl_peer" ] && [ "$cl_peer" != null ] \
		|| fail "no L1 peers: enode '$l1_enode', beacon '$cl_peer'"
	l1_side=(--networkid "$l1_chain" --staticpeers "$l1_enode" --sentinel.staticpeers "$cl_peer" --caplin.local-discovery
		--caplin.custom-config "$OUT/l1-genesis/config.yaml" --caplin.custom-genesis "$OUT/l1-genesis/genesis.ssz"
		--http.port "${OWN_L1##*:}" --http.api=eth --eez.chain=eez-devnet --eez.http.port 18545 "--eez.http.api=eth,debug,eez" --eez.port 30499)
fi
init erigon "$DATADIR"
printf '%s' "${poster_key#0x}" > "$OUT/poster.key"
chmod 600 "$OUT/poster.key"
printf '%s' "${sequencer_key#0x}" > "$OUT/sequencer.key"
chmod 600 "$OUT/sequencer.key"
composing=(--eez.composer.l1front "$L1_FRONT_ADDR" --eez.composer.l2front "$L2_FRONT_ADDR")
# On the devnet's timing a block ticket's whole timeout would leave a rich Sync
# ticket none: serving a composer process takes a compose time.
[ "$REFERENCE_COMPOSER" = 0 ] \
	|| composing+=(--eez.sequencer.keyfile "$OUT/sequencer.key" --eez.compose.listen "0.0.0.0:$COMPOSE_PORT" --eez.compose.time=800ms)
if [ "$COMPOSER_SEQUENCER_SPLIT" = 1 ]; then
	init composer "$COMPOSER_DATADIR"
	init composer2 "$COMPOSER2_DATADIR"
	# Fixed node keys give the three nodes their enodes; each names the
	# other two as static peers.
	node_key=$(openssl rand -hex 32) composer_key=$(openssl rand -hex 32) composer2_key=$(openssl rand -hex 32)
	enode() { echo "enode://$(cast wallet public-key --private-key "0x$1" | sed 's/^0x//')@127.0.0.1:$2"; }
	node_enode=$(enode "$node_key" "$P2P_PORT")
	composer_enode=$(enode "$composer_key" "$COMPOSER_P2P_PORT")
	composer2_enode=$(enode "$composer2_key" "$COMPOSER2_P2P_PORT")
	composing=(--eez.sequencer.keyfile "$OUT/sequencer.key" --eez.compose.listen "$COMPOSE_LISTEN" --eez.compose.time=800ms
		--nodekeyhex "$node_key" --staticpeers "$composer_enode,$composer2_enode")
fi

start_erigon() {
	start_node erigon "$ERIGON_RPC" --datadir "$DATADIR" "${l1_side[@]}" "${PORTS[@]}" \
		--eez.sequencer --eez.proof.time="${proof_ms}ms" --eez.submission.slack="${slack_ms}ms" \
		--eez.composer --eez.poster.keyfile "$OUT/poster.key" --eez.l1.builder "$BUILDER" \
		"${attesting[@]}" "${composing[@]}"
	ERIGON_PID=$NODE_PID
}

# start_composer starts composer process $1 with datadir $2, JSON-RPC at
# $3 on port $4, fronts $5 (L1) and $6 (L2), node key $7 and static peers
# $8, with erigon's port arguments after them.
start_composer() {
	local name=$1 datadir=$2 url=$3 port=$4 l1_front=$5 l2_front=$6 key=$7 peers=$8
	shift 8
	start_node "$name" "$url" --datadir "$datadir" --eez.l1.rpc "$L1" --http.port "$port" "--http.api=eth,debug,eez" "$@" --nodekeyhex "$key" --staticpeers "$peers" \
		--eez.composer --eez.composer.sequencer "http://$COMPOSE_LISTEN" --eez.sequencer.address "$sequencer_address" --eez.composer.name "$name" \
		--eez.composer.l1front "$l1_front" --eez.composer.l2front "$l2_front"
}

start_composer2() {
	start_composer composer2 "$COMPOSER2_DATADIR" "$COMPOSER2_RPC" 18745 "$L1_FRONT2_ADDR" "$L2_FRONT2_ADDR" \
		"$composer2_key" "$node_enode,$composer_enode" "${COMPOSER2_PORTS[@]}"
	COMPOSER2_PID=$NODE_PID
}

log "waiting for the relay's proposer duties"
until_true 1800 relay_has_duties || fail "the relay has no proposer duties"

if [ "$ALL_IN_ONE" = 1 ]; then
	# The poster's nonces are erigon's from here on.
	cast send --rpc-url "$L1" --private-key "$poster_key" "$manager" 'transferOwnership(address)' "$(cast wallet address --private-key "$user_key")" > /dev/null \
		|| fail "the manager's ownership not transferred"
fi
start_erigon
[ "$(block "$ERIGON_RPC" 0x0)" = "$(block "$FOLLOWER" 0x0)" ] || fail "genesis differs from the reference follower's"
log "erigon up"
if [ "$ALL_IN_ONE" = 1 ]; then
	l1_synced() {
		local own head
		own=$(cast block-number --rpc-url "$OWN_L1") && head=$(cast block-number --rpc-url "$L1") && [ "$own" -ge $((head - 1)) ]
	}
	until_true 600 l1_synced 2> /dev/null || fail "erigon's L1 does not reach the enclave's head"
	log "erigon's L1 is at the enclave's head"
fi
# connected prints how often the composer named $1 subscribed.
connected() { count erigon "event=eez.sequencer.composer.connected .*name=$1( |$)"; }
connected_past() { [ "$(connected "$1")" -gt "$2" ]; }
if [ "$REFERENCE_COMPOSER" = 1 ]; then
	until_true 600 connected_past reference 0 || fail "the reference composer did not subscribe"
	REFERENCE_RPC=$(url eez-composer l2-rpc)
	WITHDRAWAL_FRONT=$(url eez-composer l2-xchain)
	log "the reference composer subscribed"
fi
if [ "$COMPOSER_SEQUENCER_SPLIT" = 1 ]; then
	grep -q 'event=eez.sequencer.timing.ticket_timeout_over_compose_time' "$OUT/erigon.log" \
		&& fail "the sequencer warns that its ticket timeout leaves a rich Sync ticket no time"
	start_composer composer "$COMPOSER_DATADIR" "$COMPOSER_RPC" 18645 "$L1_FRONT_ADDR" "$L2_FRONT_ADDR" \
		"$composer_key" "$node_enode,$composer2_enode" "${COMPOSER_PORTS[@]}"
	COMPOSER_PID=$NODE_PID
	start_composer2
	{ until_true 120 connected_past composer 0 && until_true 120 connected_past composer2 0; } || fail "the composer processes did not both subscribe"
	log "two composer processes subscribed"
fi

steady() { grep -q 'event=eez.composer.sync_slot.invoked .*mode=steady' "$OUT/erigon.log"; }

log "pure L2: three transfers"
for _ in 1 2 3; do
	cast send --rpc-url "$USER_RPC" --private-key "$user_key" "0x$(openssl rand -hex 20)" --value 1000 > /dev/null
done
if [ "$COMPOSER_SEQUENCER_SPLIT" = 1 ]; then
	log "pure L2: a transfer to the sequencer, gossiped to the composers"
	transfer_through "$ERIGON_RPC"
	! grep -qE "event=eez.sequencer.block.(fallback|built_without_ticket) .*number=$TRANSFER_BLOCK( |$)" "$OUT/erigon.log" \
		|| fail "block $TRANSFER_BLOCK carrying the transfer is the sequencer's own, not a composer's"
	log "the transfer to the sequencer landed in block $TRANSFER_BLOCK, a composer's"
fi
if [ "$REFERENCE_COMPOSER" = 1 ]; then
	log "pure L2: a transfer to the reference composer"
	transfer_through "$REFERENCE_RPC"
	[ "$(beneficiary "$TRANSFER_BLOCK")" = "$REFERENCE_BENEFICIARY" ] || fail "block $TRANSFER_BLOCK carrying the transfer is not the reference composer's"
	log "the transfer to the reference composer landed in block $TRANSFER_BLOCK, its own"
fi
# Held transactions compose only in steady slots, once the sequencer has
# produced the blocks it missed since genesis.
until_true 1800 steady || fail "the sequencer never reached a steady slot"
target=$(head_number)
until_true 600 settled_past "$target" || fail "pure-L2 blocks up to $target not settled"
log "settled past $target: $(block "$ERIGON_RPC" safe)"

log "inbound: bridge deposit through the L1 front"
deposit_through "$L1_FRONT"

log "outbound: withdrawal through the L2 front"
withdraw_through "$WITHDRAWAL_FRONT"
target=$(head_number)
until_true 300 settled_past "$target" || fail "effects up to $target not settled"
log "effects settled past $target"
starts=1
if [ "$COMPOSER_SEQUENCER_SPLIT" = 1 ]; then
	log "restarting a composer process, then the sequencer"
	before=$(connected composer2)
	stop_node "$COMPOSER2_PID"
	start_composer2
	until_true 120 connected_past composer2 "$before" || fail "the restarted composer process did not subscribe"
	withdraw_through "$WITHDRAWAL_FRONT"
	before=$(connected composer) before2=$(connected composer2)
	stop_node "$ERIGON_PID"
	start_erigon
	starts=2
	{ until_true 120 connected_past composer "$before" && until_true 120 connected_past composer2 "$before2"; } \
		|| fail "the composer processes did not both subscribe to the restarted sequencer"
	withdraw_through "$WITHDRAWAL_FRONT"
	target=$(head_number)
	until_true 300 settled_past "$target" || fail "effects up to $target not settled after the restarts"
	log "a withdrawal after each restart is paid, settled past $target"
fi
if [ "$REFERENCE_COMPOSER" = 1 ]; then
	log "restarting the reference composer"
	before=$(connected reference)
	{ kurtosis service stop "$ENCLAVE" eez-composer && kurtosis service start "$ENCLAVE" eez-composer; } > /dev/null \
		|| fail "the reference composer did not restart"
	until_true 600 connected_past reference "$before" || fail "the reference composer did not subscribe again"
	answering() { rpc "$(url eez-composer l2-xchain)" eth_chainId '[]' > /dev/null 2>&1; }
	until_true 300 answering || fail "the reference composer's front does not answer after its restart"
	withdraw_through "$(url eez-composer l2-xchain)"
	log "a withdrawal through the restarted reference composer is paid"
	deposit_through "$(url eez-composer l1-xchain)"
	log "a deposit through its L1 front is credited"
fi

# Stopped, an attester keeps its port without answering. A batch proven
# before the stop may still settle, up to the head at the stop; none past it
# can.
set_threshold() { cast send --rpc-url "$L1" --private-key "$user_key" "$manager" 'setThreshold(uint256)' "$1" > /dev/null || fail "manager threshold not set to $1"; }
mark=$(wc -l < "$OUT/erigon.log")
if [ "$ALL_IN_ONE" = 1 ]; then
	log "attester outage: stopping eez-proof-signer"
	SIGNER_CONTAINER=eez-proof-signer--$(awk '$2 == "eez-proof-signer" {print $1}' <<< "$services")
	docker pause "$SIGNER_CONTAINER" > /dev/null || fail "$SIGNER_CONTAINER not paused"
	down=$ps1
else
	log "attester outage: stopping eez attester"
	kill -STOP "$ATTESTER_PID"
	down=$ps2
fi
stopped_at=$(head_number)
for _ in $(seq $((2 * l1_s))); do
	settled=$(settled_number) || fail "L1's commitment is no block Erigon knows"
	[ "$settled" -le "$stopped_at" ] || fail "L1 settled block $settled, past $stopped_at, with one attester of a threshold-2 manager"
	sleep 2
done
grep -q "quorum of 2 not reached: .*$(lower <<< "${down#0x}"):" < <(tail -n +$((mark + 1)) "$OUT/erigon.log") \
	|| fail "no quorum failure naming $down logged during the outage"
if [ "$ALL_IN_ONE" = 1 ]; then
	own_quorum() { grep -c 'event=eez.composer.attestation.own_quorum' "$OUT/erigon.log" || true; }
	grep -q 'event=eez.composer.attestation.own_member' "$OUT/erigon.log" || fail "erigon does not warn that it attests its own batches"
	[ "$(own_quorum)" = 0 ] || fail "erigon's own attester met a threshold of 2 alone"
	set_threshold 1
	target=$(head_number)
	until_true 300 settled_past "$target" || fail "settlement did not resume under erigon's own proof"
	[ "$(own_quorum)" = 1 ] || fail "erigon warned $(own_quorum) times, not once, that its own attester settles alone"
	log "settled past $target under a threshold of 1, by erigon's own attester alone"
	set_threshold 2
	docker unpause "$SIGNER_CONTAINER" > /dev/null || fail "$SIGNER_CONTAINER not resumed"
	SIGNER_CONTAINER=
else
	kill -CONT "$ATTESTER_PID"
fi
target=$(head_number)
until_true 300 settled_past "$target" || fail "settlement did not resume after the outage"
log "settlement resumed past $target"

log "reference follower"
same_as_follower

reference=$(($(signed_reference) - reference_before))
erigon=$(signed_erigon)
[ "$reference" -gt 0 ] && [ "$erigon" -gt 0 ] || fail "eez-proof-signer signed $reference windows, $attester_name $erigon"
log "eez-proof-signer signed $reference windows, $attester_name $erigon"
# The composer's session events, at debug, are in the node's log file.
sessions() { grep -i "attester=$att2" "$DATADIR/logs/erigon.log" | grep -c "event=eez.prover_client.session.$1" || true; }
begun=$(sessions begun) resumed=$(sessions resumed) fallbacks=$(sessions fallback)
[ "$begun" = "$starts" ] && [ "$resumed" -gt 0 ] && [ "$fallbacks" = 0 ] \
	|| fail "$attester_name's sessions: $begun begun, $resumed resumed, $fallbacks fallbacks"
log "$attester_name's sessions: $begun begun, $resumed resumed, no fallback"
# built_by checks the blocks the composer named $2 built, logged to $1.log,
# and the rich Sync blocks the sequencer took from it.
built_by() {
	local built rich taken
	built=$(count "$1" 'event=eez.composer.block.built')
	rich=$(count "$1" 'event=eez.composer.block.built .*kind=sync ')
	taken=$(count erigon "event=eez.sequencer.ticket.answered .*kind=sync composer=$2 number=")
	[ "$built" -gt "$rich" ] && [ "$rich" -gt 0 ] && [ "$taken" -gt 0 ] || fail "composer $2: $built blocks built, $rich rich Sync, $taken taken"
	log "composer $2: $built blocks built, $rich rich Sync, $taken taken"
}
if [ "$COMPOSER_SEQUENCER_SPLIT" = 1 ]; then
	# The deposit's Sync block is the first process's, the withdrawal's the
	# second's.
	built_by composer composer
	built_by composer2 composer2
else
	if [ "$REFERENCE_COMPOSER" = 1 ]; then
		blocks=$(count erigon 'event=eez.sequencer.ticket.answered .*composer=reference number=')
		rich=$(count erigon 'event=eez.sequencer.ticket.answered .*kind=sync composer=reference number=')
		[ "$blocks" -gt "$rich" ] && [ "$rich" -ge 2 ] || fail "the sequencer took $blocks blocks of the reference composer, $rich of them rich Sync"
		log "the sequencer took $blocks blocks of the reference composer, $rich of them rich Sync"
	fi
	built_by erigon in-process
	own=$(count erigon 'event=eez.sequencer.block.fallback')
	[ "$own" = 0 ] || fail "$own blocks built without the composer"
fi
failed=$(grep -cE 'event=eez.composer.bundle.observed .*verdict=(failed|dropped)' "$OUT/erigon.log" || true)
posted=$(grep -c 'event=eez.composer.bundle.observed' "$OUT/erigon.log" || true)
log "pass: blocks 0..$SAFE settled under a threshold-2 manager and equal the reference follower's; $failed of $posted bundles failed"
