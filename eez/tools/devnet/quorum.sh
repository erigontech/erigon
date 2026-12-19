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
# its fallback blocks draw on, must reach a composer's block by gossip.
#
# T-CMP-9 with ALL_IN_ONE=1: the single process also runs the L1 it settles
# on, joining the enclave's as an execution and consensus peer, and reads it,
# takes the fronts' transactions and forwards their requests in process.
# T-ATT-7: it also attests for the second proof system itself, without eez
# attester. The outage is then the reference signer's, and lowering the
# manager's threshold to 1 ends it: the node settles under its own proof alone
# and warns of it, until the threshold is back at 2.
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
# The L1 of an all-in-one node.
OWN_L1=http://127.0.0.1:18645
COMPOSER_DATADIR="$OUT/composer"
COMPOSER_RPC=http://127.0.0.1:18645
COMPOSER2_DATADIR="$OUT/composer2"
COMPOSER2_RPC=http://127.0.0.1:18745
L1_FRONT2_ADDR=127.0.0.1:18997
L2_FRONT2_ADDR=127.0.0.1:18996
COMPOSE_LISTEN=127.0.0.1:18570
# The withdrawal goes to the second composer process's front.
WITHDRAWAL_FRONT=$L2_FRONT
[ "$COMPOSER_SEQUENCER_SPLIT" = 1 ] && WITHDRAWAL_FRONT=http://$L2_FRONT2_ADDR
# Pure-L2 transactions go to the node that builds the blocks.
USER_RPC=$ERIGON_RPC
[ "$COMPOSER_SEQUENCER_SPLIT" = 1 ] && USER_RPC=$COMPOSER_RPC
[ "$ALL_IN_ONE" = 1 ] && [ "$COMPOSER_SEQUENCER_SPLIT" = 1 ] && { echo "ALL_IN_ONE and COMPOSER_SEQUENCER_SPLIT exclude each other" >&2; exit 2; }
mkdir -p "$OUT"

log() { echo "==> $(date -u +%T) $*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
lower() { tr '[:upper:]' '[:lower:]'; }

rpc() {
	curl -sf --max-time 10 -X POST -H 'content-type: application/json' \
		--data "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$2\",\"params\":$3}" "$1"
}

# block prints "<number> <hash>" of a block tag or hex number, "0 null" when
# there is none or the node does not answer.
block() {
	local r
	r=$(rpc "$1" eth_getBlockByNumber "[\"$2\",false]" \
		| jq -r 'if .result == null then "0x0 null" else "\(.result.number) \(.result.hash)" end') || r="0x0 null"
	printf '%d %s\n' "${r%% *}" "${r##* }"
}

# url prints an endpoint kurtosis reports as an http URL.
url() {
	local v
	v=$(kurtosis port print "$ENCLAVE" "$1" "$2") || fail "no port $2 of $1"
	case $v in http://* | https://*) echo "$v" ;; *) echo "http://$v" ;; esac
}

# until_true runs its arguments every 2 s until they succeed, for at most
# $1 seconds; each try must return.
until_true() {
	local deadline=$((SECONDS + $1))
	shift
	until "$@"; do
		[ $SECONDS -lt $deadline ] || return 1
		sleep 2
	done
}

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
awk -v key="$attester_key" '{ sub(/enable_explorers:[[:space:]]*true/, "enable_explorers: false"); print }
	/^eez:[[:space:]]*$/ { print "  second_proof_signer_key: \"" key "\"" }' "$ROLLUP0/testing/kurtosis/ci-args.yaml" > "$OUT/args.yaml"
grep -q second_proof_signer_key "$OUT/args.yaml" || fail "args.yaml has no eez section"
arg() { sed -nE "s/^[[:space:]]*$1:[[:space:]]*\"?([0-9a-fA-Fx]+)\"?.*/\1/p" "$OUT/args.yaml" | head -1; }
l1_ms=$(arg l1_block_time_ms)
l2_ms=$(arg l2_block_time_ms)
proof_ms=$(arg proof_time_ms)
slack_ms=$(arg submission_slack_ms)
l1_chain=$(arg network_id)
poster_key=$(arg poster_key)
[ -n "$l1_ms" ] && [ -n "$l2_ms" ] && [ -n "$proof_ms" ] && [ -n "$slack_ms" ] && [ -n "$l1_chain" ] && [ -n "$poster_key" ] \
	|| fail "args.yaml lacks the block times, proof time, slack, network id or poster key"
l1_s=$((l1_ms / 1000))
# Hardhat development account 2, funded on both chains.
user_key=0x5de4111afa1a4b94908f83103eb1f1706367c2e68ca870fc3fb9a804cdab365a

if [ "${REUSE_ENCLAVE:-0}" = 1 ]; then
	log "reusing the enclave"
else
	log "starting the enclave"
	kurtosis enclave rm -f "$ENCLAVE" > /dev/null 2>&1 || true
	kurtosis run --enclave "$ENCLAVE" "$HERE/quorum" --args-file "$OUT/args.yaml" > "$OUT/start.log" 2>&1 \
		|| { tail -50 "$OUT/start.log"; fail "kurtosis run"; }
fi
rm -rf "$OUT/deployments" "$OUT/quorum"
kurtosis files download "$ENCLAVE" eez-deployments "$OUT/deployments" > /dev/null
kurtosis files download "$ENCLAVE" eez-quorum "$OUT/quorum" > /dev/null
env_value() {
	local v
	v=$(grep -E "^$2=" "$1" | head -1 | cut -d= -f2- | tr -d '"') || true
	[ -n "$v" ] || fail "$1 lacks $2"
	echo "$v"
}
deployments=$OUT/deployments/deployments.env
registry=$(env_value "$deployments" EEZ_REGISTRY_ADDRESS)
deploy_block=$(env_value "$deployments" EEZ_REGISTRY_DEPLOY_BLOCK)
rollup_id=$(env_value "$deployments" EEZ_ROLLUP_ID)
manager=$(env_value "$deployments" EEZ_ROLLUP_MANAGER_ADDRESS)
bridge=$(env_value "$deployments" EEZ_L1_BRIDGE_ADDRESS)
eezl2=$(env_value "$deployments" EEZL2_ADDRESS)
ps1=$(env_value "$deployments" EEZ_PROOF_SYSTEM)
att1=$(env_value "$deployments" EEZ_ATTESTER_ADDRESS)
ps2=$(env_value "$OUT/quorum/quorum.env" EEZ_PROOF_SYSTEM)
att2=$(env_value "$OUT/quorum/quorum.env" EEZ_ATTESTER_ADDRESS)
vkey2=$(env_value "$OUT/quorum/quorum.env" EEZ_VKEY)

L1=$(url el-1-reth-lighthouse rpc)
services=$(kurtosis enclave inspect --full-uuids "$ENCLAVE")
builder_service=$(awk '$2 ~ /^el-[0-9]+-.*builder/ {print $2}' <<< "$services" | head -1)
[ -n "$builder_service" ] || fail "no builder execution client"
BUILDER=$(url "$builder_service" rbuilder-rpc)
RELAY=$(url mev-relay-api http)
SIGNER=$(url eez-proof-signer grpc)
FOLLOWER=$(url eez-follower l2-rpc)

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
# init initialises the datadir of node $1, $2, logging to init-$1.log, with
# the L1 of an all-in-one node.
init() {
	rm -rf "$2"
	[ "$ALL_IN_ONE" = 0 ] || "$ERIGON" init --datadir "$2" "$OUT/l1-genesis/genesis.json" > "$OUT/init-l1.log" 2>&1 \
		|| { tail -20 "$OUT/init-l1.log"; fail "$1 init of the L1"; }
	"$ERIGON" init --eez.enabled --datadir "$2" --eez.l1.chainid="$l1_chain" \
		--eez.registry="$registry" --eez.registry.deployblock="$deploy_block" --eez.rollupid="$rollup_id" \
		--eez.l1.blocktime="${l1_ms}ms" --eez.l2.blocktime="${l2_ms}ms" \
		"$OUT/deployments/l2-genesis.json" > "$OUT/init-$1.log" 2>&1 || { tail -20 "$OUT/init-$1.log"; fail "$1 init"; }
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
composing=(--eez.composer.l1front "$L1_FRONT_ADDR" --eez.composer.l2front "$L2_FRONT_ADDR")
if [ "$COMPOSER_SEQUENCER_SPLIT" = 1 ]; then
	init composer "$COMPOSER_DATADIR"
	init composer2 "$COMPOSER2_DATADIR"
	# Hardhat development account 4 signs the heads the composer follows.
	sequencer_key=0x47e179ec197488593b187f80a00eb0da91f1b9d0b13f8733639f19c30a34926a
	sequencer_address=$(cast wallet address --private-key "$sequencer_key")
	printf '%s' "${sequencer_key#0x}" > "$OUT/sequencer.key"
	chmod 600 "$OUT/sequencer.key"
	# Fixed node keys give the three nodes their enodes; each names the
	# other two as static peers.
	node_key=$(openssl rand -hex 32) composer_key=$(openssl rand -hex 32) composer2_key=$(openssl rand -hex 32)
	enode() { echo "enode://$(cast wallet public-key --private-key "0x$1" | sed 's/^0x//')@127.0.0.1:$2"; }
	node_enode=$(enode "$node_key" "$P2P_PORT")
	composer_enode=$(enode "$composer_key" "$COMPOSER_P2P_PORT")
	composer2_enode=$(enode "$composer2_key" "$COMPOSER2_P2P_PORT")
	# On the devnet's timing a block ticket's whole timeout would leave a rich
	# Sync ticket none.
	composing=(--eez.sequencer.keyfile "$OUT/sequencer.key" --eez.compose.listen "$COMPOSE_LISTEN" --eez.compose.time=800ms
		--nodekeyhex "$node_key" --staticpeers "$composer_enode,$composer2_enode")
fi

# start_node starts node $1, which serves JSON-RPC at $2, with erigon's
# arguments after them, logging to $1.log, waits for its RPC and leaves its
# PID in NODE_PID.
start_node() {
	local name=$1 url=$2
	shift 2
	! rpc "$url" eth_blockNumber '[]' > /dev/null 2>&1 || fail "another node answers on $url"
	"$ERIGON" "$@" --eez.enabled --eez.l1.poll=1s --eez.sync.l1only=true --nodiscover \
		--log.console.verbosity=info > "$OUT/$name.log" 2>&1 &
	NODE_PID=$!
	for _ in $(seq 120); do
		kill -0 "$NODE_PID" 2> /dev/null || { tail -30 "$OUT/$name.log"; fail "$name exited"; }
		rpc "$url" eth_blockNumber '[]' > /dev/null 2>&1 && return
		sleep 2
	done
	fail "$name did not start"
}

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

# The builder discards its blocks until the relay has proposer duties, some
# epochs after genesis: a bundle posted before that fails.
relay_has_duties() { curl -sf --max-time 10 "$RELAY/relay/v1/builder/validators" | jq -e 'length > 0' > /dev/null; }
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
if [ "$COMPOSER_SEQUENCER_SPLIT" = 1 ]; then
	grep -q 'event=eez.sequencer.timing.ticket_timeout_over_compose_time' "$OUT/erigon.log" \
		&& fail "the sequencer warns that its ticket timeout leaves a rich Sync ticket no time"
	start_composer composer "$COMPOSER_DATADIR" "$COMPOSER_RPC" 18645 "$L1_FRONT_ADDR" "$L2_FRONT_ADDR" \
		"$composer_key" "$node_enode,$composer2_enode" "${COMPOSER_PORTS[@]}"
	COMPOSER_PID=$NODE_PID
	start_composer composer2 "$COMPOSER2_DATADIR" "$COMPOSER2_RPC" 18745 "$L1_FRONT2_ADDR" "$L2_FRONT2_ADDR" \
		"$composer2_key" "$node_enode,$composer_enode" "${COMPOSER2_PORTS[@]}"
	COMPOSER2_PID=$NODE_PID
	joined() {
		grep -qE 'event=eez.sequencer.composer.connected .*name=composer( |$)' "$OUT/erigon.log" &&
			grep -qE 'event=eez.sequencer.composer.connected .*name=composer2( |$)' "$OUT/erigon.log"
	}
	until_true 120 joined || fail "the composer processes did not both subscribe"
	log "two composer processes subscribed"
fi

# commitment prints the L2 block hash L1 settled the rollup at.
commitment() { cast call --rpc-url "$L1" "$registry" 'rollups(uint64)(address,bytes32,uint256)' "$rollup_id" | sed -n 2p | lower; }
# settled_number prints the number of the L2 block L1 settled the rollup at,
# failing when Erigon does not know that block.
settled_number() {
	local h n
	h=$(commitment) || return 1
	n=$(rpc "$ERIGON_RPC" eth_getBlockByHash "[\"$h\",false]" | jq -re '.result.number') || return 1
	printf '%d\n' "$n"
}
# settled_past succeeds once Erigon's safe block is at least $1 and is the
# block L1 settled the rollup at.
settled_past() {
	local n h
	read -r n h < <(block "$ERIGON_RPC" safe)
	[ "$n" -ge "$1" ] && [ "$(lower <<< "$h")" = "$(commitment)" ]
}
head_number() { block "$ERIGON_RPC" latest | cut -d' ' -f1; }
balance() { cast balance --rpc-url "$1" "$2"; }
receipt_ok() { [ "$(rpc "$1" eth_getTransactionReceipt "[\"$2\"]" | jq -r '.result.status // empty')" = 0x1 ]; }
balance_is() { [ "$(balance "$1" "$2" 2> /dev/null)" = "$3" ]; }
reached() { [ "$(block "$1" latest | cut -d' ' -f1)" -ge "$2" ]; }
steady() { grep -q 'event=eez.composer.sync_slot.invoked .*mode=steady' "$OUT/erigon.log"; }

log "pure L2: three transfers"
for _ in 1 2 3; do
	cast send --rpc-url "$USER_RPC" --private-key "$user_key" "0x$(openssl rand -hex 20)" --value 1000 > /dev/null
done
if [ "$COMPOSER_SEQUENCER_SPLIT" = 1 ]; then
	log "pure L2: a transfer to the sequencer, gossiped to the composers"
	raw=$(cast mktx --rpc-url "$ERIGON_RPC" --private-key "$user_key" "0x$(openssl rand -hex 20)" --value 1000)
	gossiped=$(rpc "$ERIGON_RPC" eth_sendRawTransaction "[\"$raw\"]" | jq -r '.result // empty') || gossiped=
	[ -n "$gossiped" ] || fail "the sequencer's pool refused the transfer"
	until_true 120 receipt_ok "$ERIGON_RPC" "$gossiped" || fail "transfer $gossiped sent to the sequencer never landed"
	n=$(($(rpc "$ERIGON_RPC" eth_getTransactionReceipt "[\"$gossiped\"]" | jq -r '.result.blockNumber')))
	! grep -qE "event=eez.sequencer.block.(fallback|built_without_ticket) .*number=$n( |$)" "$OUT/erigon.log" \
		|| fail "block $n carrying $gossiped is the sequencer's own, not a composer's"
	log "the transfer to the sequencer landed in block $n, a composer's"
fi
# Held transactions compose only in steady slots, once the sequencer has
# produced the blocks it missed since genesis.
until_true 1800 steady || fail "the sequencer never reached a steady slot"
target=$(head_number)
until_true 600 settled_past "$target" || fail "pure-L2 blocks up to $target not settled"
log "settled past $target: $(block "$ERIGON_RPC" safe)"

log "inbound: bridge deposit through the L1 front"
deposit=10000000000000000
receiver=0x$(openssl rand -hex 20)
raw=$(cast mktx --rpc-url "$L1" --private-key "$user_key" --gas-limit 600000 --value "$deposit" \
	"$bridge" 'bridgeEther(uint64,address)' "$rollup_id" "$receiver")
in_hash=$(rpc "$L1_FRONT" eth_sendRawTransaction "[\"$raw\"]" | jq -r '.result // empty') || in_hash=
[ -n "$in_hash" ] || fail "L1 front refused the deposit"
until_true 300 receipt_ok "$L1" "$in_hash" || fail "deposit $in_hash not executed on L1"
after=$(balance "$ERIGON_RPC" "$receiver")
[ "$after" = "$deposit" ] || fail "receiver balance $after, expected $deposit"

log "outbound: withdrawal through the L2 front"
recipient=0x$(openssl rand -hex 20)
proxy=$(cast call --rpc-url "$ERIGON_RPC" "$eezl2" 'computeCrossChainProxyAddress(address,uint64)(address)' "$recipient" 0)
cast send --rpc-url "$USER_RPC" --private-key "$user_key" --gas-limit 1500000 \
	"$eezl2" 'createCrossChainProxy(address,uint64)' "$recipient" 0 > /dev/null
withdrawal=1000000000000000
raw=$(cast mktx --rpc-url "$USER_RPC" --private-key "$user_key" --gas-limit 600000 --value "$withdrawal" "$proxy")
out_hash=$(rpc "$WITHDRAWAL_FRONT" eth_sendRawTransaction "[\"$raw\"]" | jq -r '.result // empty') || out_hash=
[ -n "$out_hash" ] || fail "L2 front refused the withdrawal"
until_true 300 balance_is "$L1" "$recipient" "$withdrawal" || fail "withdrawal $out_hash not paid on L1"
receipt_ok "$ERIGON_RPC" "$out_hash" || fail "withdrawal $out_hash failed on L2"
target=$(head_number)
until_true 300 settled_past "$target" || fail "effects up to $target not settled"
log "effects settled past $target"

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
read -r safe _ < <(block "$ERIGON_RPC" safe)
until_true 300 reached "$FOLLOWER" "$safe" || fail "reference follower behind $safe"
"$EEZ" diff --a "$FOLLOWER" --b "$ERIGON_RPC" --from 0 --to "$safe" > "$OUT/diff.txt" 2>&1 || true
grep -qx "no difference" "$OUT/diff.txt" || { cat "$OUT/diff.txt"; fail "blocks 0..$safe differ from the reference follower's"; }

reference=$(($(signed_reference) - reference_before))
erigon=$(signed_erigon)
[ "$reference" -gt 0 ] && [ "$erigon" -gt 0 ] || fail "eez-proof-signer signed $reference windows, $attester_name $erigon"
log "eez-proof-signer signed $reference windows, $attester_name $erigon"
# The composer's session events, at debug, are in the node's log file.
sessions() { grep -i "attester=$att2" "$DATADIR/logs/erigon.log" | grep -c "event=eez.prover_client.session.$1" || true; }
begun=$(sessions begun) resumed=$(sessions resumed) fallbacks=$(sessions fallback)
[ "$begun" = 1 ] && [ "$resumed" -gt 0 ] && [ "$fallbacks" = 0 ] \
	|| fail "$attester_name's sessions: $begun begun, $resumed resumed, $fallbacks fallbacks"
log "$attester_name's sessions: 1 begun, $resumed resumed, no fallback"
# count prints the lines of log $1.log matching $2.
count() { grep -cE "$2" "$OUT/$1.log" || true; }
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
	built_by erigon in-process
	own=$(count erigon 'event=eez.sequencer.block.fallback')
	[ "$own" = 0 ] || fail "$own blocks built without the composer"
fi
failed=$(grep -cE 'event=eez.composer.bundle.observed .*verdict=(failed|dropped)' "$OUT/erigon.log" || true)
posted=$(grep -c 'event=eez.composer.bundle.observed' "$OUT/erigon.log" || true)
log "pass: blocks 0..$safe settled under a threshold-2 manager and equal the reference follower's; $failed of $posted bundles failed"
