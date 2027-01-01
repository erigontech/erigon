#!/usr/bin/env bash
# Follow eez-chiado (eez.dev) from its genesis with Erigon for FOLLOW minutes
# of derivation; require its safe block to advance meanwhile and the blocks it
# derived to be the reference L2's.
#
#   ERIGON     erigon binary under test
#   OUT        directory for the datadir and the logs
#   MODE       remote (default): the follower reads L1 over L1_RPC; all-in-one:
#              Erigon syncs Chiado itself, archive, with the EEZ chain beside
#              it, which needs about an hour and 40 GB before deriving
#   L1_RPC     Chiado JSON-RPC, remote mode; unset starts an archive Chiado
#              Erigon beside the follower, about 40 GB, and reads it on
#              localhost: a cold start reads L1 from the registry's deploy
#              block, which public endpoints prune or rate-limit
#   L1_SYNC    minutes for that node to reach the Chiado tip; default 180
#   L1_BEACON  beacon API serving Chiado blobs; default https://rpc-gbc.chiadochain.net
#   L2_RPC     reference L2 JSON-RPC; default https://eez.dev/rpc/l2
#   FOLLOW     minutes of derivation; default 20
#   START      minutes until the first derived block: the boot scans the L1
#              history from the registry's deploy block first, and an
#              all-in-one node syncs its L1 before; default 90, all-in-one 240
#
# Requires jq and curl.
set -euo pipefail

: "${ERIGON:?}" "${OUT:?}"
MODE="${MODE:-remote}"
L1_RPC="${L1_RPC:-}"
L1_SYNC="${L1_SYNC:-180}"
L1_BEACON="${L1_BEACON:-https://rpc-gbc.chiadochain.net}"
L2_RPC="${L2_RPC:-https://eez.dev/rpc/l2}"
FOLLOW="${FOLLOW:-20}"
DATADIR="$OUT/erigon"
ERIGON_RPC=http://127.0.0.1:28545
# Ports apart from the defaults, so the run does not clash with a node on
# the same host.
PORTS=(--authrpc.port 28551 --private.api.addr 127.0.0.1:29090 --port 30398 --torrent.port 42098
	--ws.port 28546 --mcp.port 28553 --sentinel.port 27777 --beacon.api.port 25555
	--caplin.discovery.port 24000 --caplin.discovery.tcpport 24001 --caplin.discovery.quicport 24002)
L1_NODE=http://127.0.0.1:28645
L1_PORTS=(--authrpc.port 28751 --private.api.addr 127.0.0.1:29290 --port 30598 --torrent.port 42298
	--ws.port 28746 --mcp.port 28753 --sentinel.port 27977 --beacon.api.port 25755
	--caplin.discovery.port 24200 --caplin.discovery.tcpport 24201 --caplin.discovery.quicport 24202)
mkdir -p "$OUT"

log() { echo "==> $(date -u +%T) $*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }

rpc() {
	curl -sf -X POST -H 'content-type: application/json' \
		--data "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$2\",\"params\":$3}" "$1"
}

# block prints "<number> <hash>" of a block tag or hex number, "0 null" when
# there is none or the endpoint does not answer.
block() {
	local r
	r=$(rpc "$1" eth_getBlockByNumber "[\"$2\",false]" \
		| jq -r 'if .result == null then "0x0 null" else "\(.result.number) \(.result.hash)" end') || true
	[ -n "$r" ] || r="0x0 null"
	printf '%d %s\n' "${r%% *}" "${r##* }"
}

# check requires Erigon's block n to be the reference's, asking the public
# reference up to three times; a block either side does not serve fails it.
check() {
	local ours ref
	ours=$(block "$ERIGON_RPC" "$(hex "$1")")
	[ "$ours" != "0 null" ] || fail "block $1: erigon does not serve it"
	for _ in 1 2 3; do
		ref=$(block "$L2_RPC" "$(hex "$1")")
		[ "$ref" != "0 null" ] && break
		sleep 10
	done
	[ "$ours" = "$ref" ] || fail "block $1: erigon $ours, $L2_RPC $ref"
}

hex() { printf '0x%x' "$1"; }

# synced reports whether the node at $1 finished syncing and serves a
# finalized block and a head at most five minutes old.
synced() {
	local syncing finalized head
	syncing=$(rpc "$1" eth_syncing '[]' | jq -r .result) || return 1
	[ "$syncing" = false ] || return 1
	read -r finalized _ < <(block "$1" finalized)
	[ "$finalized" -gt 0 ] || return 1
	head=$(rpc "$1" eth_getBlockByNumber '["latest",false]' | jq -r .result.timestamp) || return 1
	[[ $head == 0x* ]] && [ "$(($(date +%s) - head))" -lt 300 ]
}

pid='' l1pid=''
stop() {
	for p in $pid $l1pid; do kill "$p" 2> /dev/null || true; done
	for p in $pid $l1pid; do wait "$p" 2> /dev/null || true; done
}
trap stop EXIT

# alive fails the run when a node it started exited.
alive() {
	[ -z "$pid" ] || kill -0 "$pid" 2> /dev/null || { tail -30 "$OUT/erigon.log"; fail "erigon exited"; }
	[ -z "$l1pid" ] || kill -0 "$l1pid" 2> /dev/null || { tail -30 "$OUT/l1.log"; fail "the Chiado node exited"; }
}

case $MODE in
remote)
	if [ -z "$L1_RPC" ]; then
		log "starting the Chiado node"
		"$ERIGON" --datadir "$OUT/l1" --chain=chiado --prune.mode=archive --http.port 28645 "${L1_PORTS[@]}" \
			--log.console.verbosity=info >> "$OUT/l1.log" 2>&1 &
		l1pid=$!
		# The follower's boot scans L1 up to L1's head.
		deadline=$((SECONDS + L1_SYNC * 60))
		until synced "$L1_NODE"; do
			alive
			[ "$SECONDS" -lt "$deadline" ] || fail "the Chiado node is not at the tip after $L1_SYNC minutes"
			sleep 30
		done
		log "Chiado node at the tip after $((SECONDS / 60)) minutes"
		L1_RPC=$L1_NODE
	fi
	args=(--chain=eez-chiado --eez.enabled --eez.l1.rpc "$L1_RPC" "--http.api=eth,eez" --http.port 28545)
	START="${START:-90}"
	;;
all-in-one)
	args=(--chain=chiado --prune.mode=archive --caplin.blobs-immediate-backfill
		--http.port 28645 --eez.enabled --eez.chain=eez-chiado --eez.http.port 28545 --eez.port 30498)
	START="${START:-240}"
	;;
*) fail "MODE $MODE: remote or all-in-one" ;;
esac

log "starting erigon ($MODE)"
"$ERIGON" --datadir "$DATADIR" "${args[@]}" "${PORTS[@]}" --eez.l1.beacon "$L1_BEACON" \
	--log.console.verbosity=info >> "$OUT/erigon.log" 2>&1 &
pid=$!

# The follower derives once it has booted; an all-in-one node boots it after
# its L1 reaches the tip.
deadline=$((SECONDS + START * 60))
until read -r safe _ < <(block "$ERIGON_RPC" safe 2> /dev/null) && [ "$safe" -gt 0 ]; do
	alive
	[ "$SECONDS" -lt "$deadline" ] || fail "no derived block after $START minutes"
	sleep 30
done
log "deriving: safe block $safe after $((SECONDS / 60)) minutes"
first=$safe
sleep $((FOLLOW * 60))
alive
! grep -q '\[CRIT\]' "$OUT/erigon.log" || { grep '\[CRIT\]' "$OUT/erigon.log" | tail -5; fail "critical log line"; }

read -r safe hash < <(block "$ERIGON_RPC" safe)
[ "$safe" -gt "$first" ] || fail "safe block $first did not advance in $FOLLOW minutes (now $safe)"
for n in 1 $((safe / 2)) "$safe"; do
	check "$n"
done
log "pass: safe block $safe $hash equals the reference"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
	echo "Erigon ($MODE) derived eez-chiado to safe block $safe, equal to $L2_RPC." >> "$GITHUB_STEP_SUMMARY"
fi
