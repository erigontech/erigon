# shellcheck shell=bash
# Shared by diff.sh, quorum.sh and reference-sequencer.sh, which set OUT,
# ROLLUP0, ENCLAVE, ERIGON, EEZ and ERIGON_RPC; the last two also HERE and
# USER_RPC. Some of what it sets is for them alone.
# shellcheck disable=SC2034

# Hardhat development accounts 2, funded on both chains, and 4, which signs the
# heads composer processes follow.
user_key=0x5de4111afa1a4b94908f83103eb1f1706367c2e68ca870fc3fb9a804cdab365a
sequencer_key=0x47e179ec197488593b187f80a00eb0da91f1b9d0b13f8733639f19c30a34926a
sequencer_address=$(cast wallet address --private-key "$sequencer_key")

log() { echo "==> $(date -u +%T) $*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
lower() { tr '[:upper:]' '[:lower:]'; }
hex() { printf '0x%x' "$1"; }

# node_ports prints erigon's port arguments, $1 above those of a run's first
# node, which are apart from the defaults: a run does not clash with a node on
# the same host.
node_ports() {
	echo --authrpc.port $((18551 + $1)) --private.api.addr 127.0.0.1:$((19090 + $1)) --port $((30399 + $1)) --torrent.port $((42099 + $1)) \
		--ws.port $((18546 + $1)) --mcp.port $((18553 + $1)) --sentinel.port $((17777 + $1)) --beacon.api.port $((15555 + $1)) \
		--caplin.discovery.port $((14000 + $1)) --caplin.discovery.tcpport $((14001 + $1)) --caplin.discovery.quicport $((14002 + $1))
}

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

# devnet_args writes $OUT/args.yaml, the reference devnet's arguments with the
# lines of $1, if any, in their eez section, and reads the chains' parameters
# from it.
devnet_args() {
	awk -v extra="${1:-}" '{ sub(/enable_explorers:[[:space:]]*true/, "enable_explorers: false"); print }
		/^eez:[[:space:]]*$/ && extra != "" { print extra }' "$ROLLUP0/testing/kurtosis/ci-args.yaml" > "$OUT/args.yaml"
	[ -z "${1:-}" ] || grep -qF "${1%%:*}:" "$OUT/args.yaml" || fail "args.yaml has no eez section"
	l1_ms=$(arg l1_block_time_ms)
	l2_ms=$(arg l2_block_time_ms)
	proof_ms=$(arg proof_time_ms)
	slack_ms=$(arg submission_slack_ms)
	l1_chain=$(arg network_id)
	poster_key=$(arg poster_key)
	[ -n "$l1_ms" ] && [ -n "$l2_ms" ] && [ -n "$proof_ms" ] && [ -n "$slack_ms" ] && [ -n "$l1_chain" ] && [ -n "$poster_key" ] \
		|| fail "args.yaml lacks the block times, proof time, slack, network id or poster key"
	l1_s=$((l1_ms / 1000))
}

# arg prints field $1 of the devnet arguments.
arg() { sed -nE "s/^[[:space:]]*$1:[[:space:]]*\"?([0-9a-fA-Fx]+)\"?.*/\1/p" "$OUT/args.yaml" | head -1; }

# start_enclave starts the quorum package with $OUT/args.yaml, unless the run
# reuses the enclave, and reads its deployment and endpoints.
start_enclave() {
	if [ "${REUSE_ENCLAVE:-0}" = 1 ]; then
		log "reusing the enclave"
	else
		log "starting the enclave"
		kurtosis enclave rm -f "$ENCLAVE" > /dev/null 2>&1 || true
		kurtosis run --enclave "$ENCLAVE" "$HERE/quorum" --args-file "$OUT/args.yaml" > "$OUT/start.log" 2>&1 \
			|| { tail -50 "$OUT/start.log"; fail "kurtosis run"; }
	fi
	read_deployment
	L1=$(url el-1-reth-lighthouse rpc)
	RELAY=$(url mev-relay-api http)
	FOLLOWER=$(url eez-follower l2-rpc)
}

# read_deployment downloads the enclave's deployment and reads its addresses.
read_deployment() {
	rm -rf "$OUT/deployments"
	kurtosis files download "$ENCLAVE" eez-deployments "$OUT/deployments" > /dev/null
	deployments=$OUT/deployments/deployments.env
	registry=$(env_value "$deployments" EEZ_REGISTRY_ADDRESS)
	deploy_block=$(env_value "$deployments" EEZ_REGISTRY_DEPLOY_BLOCK)
	rollup_id=$(env_value "$deployments" EEZ_ROLLUP_ID)
	bridge=$(env_value "$deployments" EEZ_L1_BRIDGE_ADDRESS)
	eezl2=$(env_value "$deployments" EEZL2_ADDRESS)
}

# env_value prints variable $2 of env file $1.
env_value() {
	local v
	v=$(grep -E "^$2=" "$1" | head -1 | cut -d= -f2- | tr -d '"') || true
	[ -n "$v" ] || fail "$1 lacks $2"
	echo "$v"
}

# join_l1 downloads the genesis of the enclave's L1 and leaves in L1_SIDE the
# arguments of a node that runs it beside the EEZ chain, peering with the
# enclave's execution and consensus clients, which are on a private network. It
# serves the L1's JSON-RPC on 18645 and the EEZ chain's on 18545.
join_l1() {
	local enode peer
	rm -rf "$OUT/l1-genesis"
	kurtosis files download "$ENCLAVE" el_cl_genesis_data "$OUT/l1-genesis" > /dev/null
	enode=$(rpc "$L1" admin_nodeInfo '[]' | jq -r '.result.enode')
	peer=$(curl -sf "$(url cl-1-lighthouse-reth http)/eth/v1/node/identity" | jq -r '.data.p2p_addresses[0]')
	[ -n "$enode" ] && [ "$enode" != null ] && [ -n "$peer" ] && [ "$peer" != null ] \
		|| fail "no L1 peers: enode '$enode', beacon '$peer'"
	L1_SIDE=(--networkid "$l1_chain" --staticpeers "$enode" --sentinel.staticpeers "$peer" --caplin.local-discovery
		--caplin.custom-config "$OUT/l1-genesis/config.yaml" --caplin.custom-genesis "$OUT/l1-genesis/genesis.ssz"
		--http.port 18645 --http.api=eth --eez.chain=eez-devnet --eez.http.port 18545 "--eez.http.api=eth,debug,eez" --eez.port 30499)
}

# l1_synced reports whether the L1 join_l1 configures has reached the
# enclave's head.
l1_synced() {
	local own head
	own=$(cast block-number --rpc-url http://127.0.0.1:18645) && head=$(cast block-number --rpc-url "$L1") && [ "$own" -ge $((head - 1)) ]
}

# init_l1 initialises the L1 join_l1 downloaded in datadir $1.
init_l1() {
	"$ERIGON" init --datadir "$1" "$OUT/l1-genesis/genesis.json" > "$OUT/init-l1.log" 2>&1 \
		|| { tail -20 "$OUT/init-l1.log"; fail "init of the L1"; }
}

# init_chain initialises the EEZ chain of node $1 in datadir $2, logging to
# init-$1.log, and removes the log of the node's last run.
init_chain() {
	rm -f "$OUT/$1.log"
	"$ERIGON" init --eez.enabled --datadir "$2" --eez.l1.chainid="$l1_chain" \
		--eez.registry="$registry" --eez.registry.deployblock="$deploy_block" --eez.rollupid="$rollup_id" \
		--eez.l1.blocktime="${l1_ms}ms" --eez.l2.blocktime="${l2_ms}ms" \
		"$OUT/deployments/l2-genesis.json" > "$OUT/init-$1.log" 2>&1 || { tail -20 "$OUT/init-$1.log"; fail "$1 init"; }
}

# start_node starts node $1, which serves JSON-RPC at $2, with erigon's
# arguments after them, adding to $1.log, waits for its RPC and leaves its PID
# in NODE_PID. L1ONLY=false starts it in peers mode.
start_node() {
	local name=$1 url=$2
	shift 2
	! rpc "$url" eth_blockNumber '[]' > /dev/null 2>&1 || fail "another node answers on $url"
	"$ERIGON" "$@" --eez.enabled --eez.l1.poll=1s --eez.sync.l1only="${L1ONLY:-true}" --nodiscover \
		--log.console.verbosity=info >> "$OUT/$name.log" 2>&1 &
	NODE_PID=$!
	for _ in $(seq 120); do
		kill -0 "$NODE_PID" 2> /dev/null || { tail -30 "$OUT/$name.log"; fail "$name exited"; }
		rpc "$url" eth_blockNumber '[]' > /dev/null 2>&1 && return
		sleep 2
	done
	fail "$name did not start"
}

# stop_node ends the node with PID $1.
stop_node() {
	kill "$1" 2> /dev/null || true
	wait "$1" 2> /dev/null || true
}

# The builder discards its blocks until the relay has proposer duties, some
# epochs after genesis: a bundle posted before that fails.
relay_has_duties() { curl -sf --max-time 10 "$RELAY/relay/v1/builder/validators" | jq -e 'length > 0' > /dev/null; }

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

# beneficiary prints the fee recipient of block $1.
beneficiary() { rpc "$ERIGON_RPC" eth_getBlockByNumber "[\"$(hex "$1")\",false]" | jq -r '.result.miner' | lower; }

# count prints the lines of log $1.log matching $2.
count() { grep -cE "$2" "$OUT/$1.log" || true; }

# same_as_follower checks that the blocks of the reference node at FOLLOWER up
# to Erigon's safe one, whose number it leaves in SAFE, are Erigon's.
same_as_follower() {
	read -r SAFE _ < <(block "$ERIGON_RPC" safe)
	until_true 300 reached "$FOLLOWER" "$SAFE" || fail "the reference node is behind $SAFE"
	"$EEZ" diff --a "$FOLLOWER" --b "$ERIGON_RPC" --from 0 --to "$SAFE" > "$OUT/diff.txt" 2>&1 || true
	grep -qx "no difference" "$OUT/diff.txt" || { cat "$OUT/diff.txt"; fail "blocks 0..$SAFE differ from the reference node's"; }
}

# transfer_through sends a transfer to the node at $1 and waits for its block,
# whose number it leaves in TRANSFER_BLOCK.
transfer_through() {
	local raw hash
	raw=$(cast mktx --rpc-url "$ERIGON_RPC" --private-key "$user_key" "0x$(openssl rand -hex 20)" --value 1000)
	hash=$(rpc "$1" eth_sendRawTransaction "[\"$raw\"]" | jq -r '.result // empty') || hash=
	[ -n "$hash" ] || fail "the node at $1 refused the transfer"
	until_true 120 receipt_ok "$ERIGON_RPC" "$hash" || fail "transfer $hash sent to $1 never landed"
	TRANSFER_BLOCK=$(($(rpc "$ERIGON_RPC" eth_getTransactionReceipt "[\"$hash\"]" | jq -r '.result.blockNumber')))
}

# deposit_through bridges ether into the chain through L1 front $1.
deposit_through() {
	local deposit=10000000000000000 receiver raw hash
	receiver=0x$(openssl rand -hex 20)
	raw=$(cast mktx --rpc-url "$L1" --private-key "$user_key" --gas-limit 600000 --value "$deposit" \
		"$bridge" 'bridgeEther(uint64,address)' "$rollup_id" "$receiver")
	hash=$(rpc "$1" eth_sendRawTransaction "[\"$raw\"]" | jq -r '.result // empty') || hash=
	[ -n "$hash" ] || fail "L1 front $1 refused the deposit"
	until_true 300 receipt_ok "$L1" "$hash" || fail "deposit $hash not executed on L1"
	until_true 30 balance_is "$ERIGON_RPC" "$receiver" "$deposit" || fail "receiver balance $(balance "$ERIGON_RPC" "$receiver"), expected $deposit"
}

# withdraw_through pays an L1 account from the chain through L2 front $1, after
# its proxy's deployment sent to USER_RPC.
withdraw_through() {
	local withdrawal=1000000000000000 recipient proxy raw hash
	recipient=0x$(openssl rand -hex 20)
	proxy=$(cast call --rpc-url "$ERIGON_RPC" "$eezl2" 'computeCrossChainProxyAddress(address,uint64)(address)' "$recipient" 0)
	cast send --rpc-url "$USER_RPC" --private-key "$user_key" --gas-limit 1500000 \
		"$eezl2" 'createCrossChainProxy(address,uint64)' "$recipient" 0 > /dev/null
	raw=$(cast mktx --rpc-url "$USER_RPC" --private-key "$user_key" --gas-limit 600000 --value "$withdrawal" "$proxy")
	hash=$(rpc "$1" eth_sendRawTransaction "[\"$raw\"]" | jq -r '.result // empty') || hash=
	[ -n "$hash" ] || fail "L2 front $1 refused the withdrawal"
	until_true 300 balance_is "$L1" "$recipient" "$withdrawal" || fail "withdrawal $hash not paid on L1"
	receipt_ok "$ERIGON_RPC" "$hash" || fail "withdrawal $hash failed on L2"
}
