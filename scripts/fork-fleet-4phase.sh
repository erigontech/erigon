#!/usr/bin/env bash
# fork-fleet-4phase.sh — the four-phase fork scenario.
#
#   1. hoodi -> fork1 with two genesis validators; node 0 signs for both.
#   2. node 1 joins fork1 as a follower and catches up.
#   3. the validator set splits: node 0 keeps validator 0, node 1 takes
#      validator 1, node 2 joins as a follower.
#   4. node 1 forks fork1 -> fork2 (a fork of a fork) and node 3 follows it,
#      leaving fork1 on one of its two validators.
#
# What it is actually testing: a fork's genesis validators are its own, so its
# fork digest differs and its gossip network is separate. Phase 4 is where that
# matters — fork2 must advance without fork1's validators, and fork1 must keep
# going on the one it has left.
#
# Needs a live parent with history. It does not create one: PARENT_DATADIR and
# PARENT_RPC name an existing hoodi node.
#
# Usage:
#   PARENT_DATADIR=/path/to/hoodi PARENT_RPC=http://127.0.0.1:8545 \
#       scripts/fork-fleet-4phase.sh
#
# Env:
#   PHASES          how far to go, 1..4 (default 4)
#   CUT_BLOCK       where to cut; default is the parent head minus CUT_BACK
#   CUT_BACK        default 2000
#   ADVANCE_TIMEOUT seconds to wait for a head to move (default 900)
#   KEEP            set to keep the datadirs and nodes on exit

set -uo pipefail

PARENT_DATADIR="${PARENT_DATADIR:?PARENT_DATADIR is required}"
PARENT_RPC="${PARENT_RPC:?PARENT_RPC is required}"
PARENT_CHAIN="${PARENT_CHAIN:-hoodi}"
PHASES="${PHASES:-4}"
CUT_BACK="${CUT_BACK:-2000}"
ADVANCE_TIMEOUT="${ADVANCE_TIMEOUT:-900}"
FLEET_DIR="${FLEET_DIR:-/erigon/tmp/fork-fleet}"
BIN="${BIN:-./build/bin/erigon}"
INTEGRATION_BIN="${INTEGRATION_BIN:-./build/bin/integration}"
SNAPSHOTS_BIN="${SNAPSHOTS_BIN:-./build/bin/snapshots}"
export BIN INTEGRATION_BIN

FORK1="${FORK1:-hoodi-fleet-fork1}"
FORK2="${FORK2:-hoodi-fleet-fork2}"

declare -a PIDS=()

cleanup() {
    [[ -n "${KEEP:-}" ]] && { echo "[fleet] KEEP set — leaving nodes running"; return; }
    for pid in "${PIDS[@]:-}"; do
        [[ -n "$pid" ]] && kill "$pid" 2>/dev/null
    done
    wait 2>/dev/null
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }
say()  { echo "[fleet] $*" >&2; }

rpc() { # rpc <port> <method> [params-json]
    curl -s --max-time 10 -X POST -H 'Content-Type: application/json' \
        --data "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$2\",\"params\":${3:-[]}}" \
        "http://127.0.0.1:$1"
}

head_of() { # head_of <port> -> decimal head, or empty
    local out
    out=$(rpc "$1" eth_blockNumber | sed -n 's/.*"result":"\(0x[0-9a-f]*\)".*/\1/p')
    [[ -n "$out" ]] && printf '%d' "$out"
}

node_port() { echo $((21545 + $1 * 100)); }

start_node() { # start_node <index> <chain> [offset] [count]
    local idx="$1" chain="$2" offset="${3:-}" count="${4:-}"
    NODE="$idx" CHAIN="$chain" DATADIR="$FLEET_DIR/node$idx" \
        VALIDATOR_OFFSET="$offset" VALIDATOR_COUNT="$count" \
        scripts/fork-node-launch.sh &
    PIDS[idx]=$!
    say "node $idx starting on $chain (pid ${PIDS[idx]})"
}

stop_node() { # stop_node <index>
    local idx="$1"
    [[ -n "${PIDS[idx]:-}" ]] || return 0
    kill "${PIDS[idx]}" 2>/dev/null
    # Wait for the port to free, or a restart races the old process's sockets.
    local port; port=$(node_port "$idx")
    for _ in $(seq 60); do
        rpc "$port" eth_blockNumber >/dev/null 2>&1 || return 0
        sleep 1
    done
    fail "node $idx did not release port $port"
}

wait_rpc() { # wait_rpc <index>
    local port; port=$(node_port "$1")
    for _ in $(seq 180); do
        [[ -n "$(head_of "$port")" ]] && { say "node $1 rpc up"; return 0; }
        sleep 2
    done
    fail "node $1 rpc never came up (see /tmp/fork-fleet-node$1.log)"
}

wait_advance() { # wait_advance <index> <what>
    local port from now waited=0
    port=$(node_port "$1")
    from=$(head_of "$port") || fail "node $1 has no head"
    say "node $1 head=$from, waiting for it to advance ($2)"
    while (( waited < ADVANCE_TIMEOUT )); do
        sleep 15; waited=$((waited + 15))
        now=$(head_of "$port")
        [[ -n "$now" ]] || continue
        if (( now > from )); then
            say "node $1 advanced $from -> $now after ${waited}s ($2)"
            return 0
        fi
    done
    fail "node $1 head stuck at $from for ${ADVANCE_TIMEOUT}s ($2)"
}

wait_catch_up() { # wait_catch_up <follower> <leader>
    local fport lport fhead lhead waited=0
    fport=$(node_port "$1"); lport=$(node_port "$2")
    while (( waited < ADVANCE_TIMEOUT )); do
        fhead=$(head_of "$fport"); lhead=$(head_of "$lport")
        if [[ -n "$fhead" && -n "$lhead" ]] && (( fhead + 32 >= lhead )) && (( fhead > 0 )); then
            say "node $1 caught up: $fhead vs leader $lhead"
            return 0
        fi
        sleep 15; waited=$((waited + 15))
    done
    fail "node $1 never caught up to node $2 (follower=$fhead leader=$lhead)"
}

cut_for() { # cut_for <rpc-port> -> a cut block below that node's head
    local head cut
    head=$(head_of "$1") || fail "no head from rpc port $1"
    cut=$((head - CUT_BACK))
    (( cut > 0 )) || fail "head $head is below CUT_BACK $CUT_BACK"
    echo "$cut"
}

make_fork() { # make_fork <name> <parent-chain> <parent-datadir> <parent-rpc> <validators> <cut> <into>
    local name="$1" pchain="$2" pdatadir="$3" prpc="$4" validators="$5" cut="$6" into="$7"
    say "forking $pchain -> $name at block $cut with $validators validators into $into"
    "$SNAPSHOTS_BIN" fork-from \
        --parent-chain="$pchain" \
        --parent-datadir="$pdatadir" \
        --parent-rpc="$prpc" \
        --cut-block="$cut" \
        --new-chain-name="$name" \
        --new-datadir="$into" \
        --cl-validators="$validators" \
        || fail "fork-from $name into $into"
}

enode_of() { # enode_of <index>
    local port; port=$(node_port "$1")
    rpc "$port" admin_nodeInfo | sed -n 's/.*"enode":"\([^"]*\)".*/\1/p'
}

# join_fork gives a node the fork's spec and nothing else. It must derive the
# same beacon genesis from the spec's validator seed and count as the node that
# minted the fork, and then sync over the wire — which is the thing phase 2
# exists to test. Copying a populated datadir would prove neither.
join_fork() { # join_fork <index> <name> <spec-source-datadir> <peer-index>
    local idx="$1" name="$2" src="$3" peer="$4"
    local datadir="$FLEET_DIR/node$idx"
    rm -rf "$datadir"; mkdir -p "$datadir/forks"
    [[ -f "$src/chain.json" ]] || fail "no chain.json in $src to join $name with"
    cp "$src/chain.json" "$datadir/chain.json"
    cp "$src/chain.json" "$datadir/forks/$name.json"

    local peer_enode; peer_enode=$(enode_of "$peer")
    [[ -n "$peer_enode" ]] || fail "could not read node $peer's enode"
    say "node $idx joining $name via node $peer"
    NODE="$idx" CHAIN="$name" DATADIR="$datadir" \
        STATIC_PEERS="$peer_enode" \
        TORRENT_STATIC_PEERS="127.0.0.1:$((44000 + peer * 100))" \
        scripts/fork-node-launch.sh &
    PIDS[idx]=$!
}

for b in "$BIN" "$INTEGRATION_BIN" "$SNAPSHOTS_BIN"; do
    [[ -x "$b" ]] || fail "missing binary: $b (make erigon integration, and the snapshots cmd)"
done
mkdir -p "$FLEET_DIR"

# ---- phase 1: one host, the whole validator set -------------------------
say "=== phase 1: $PARENT_CHAIN -> $FORK1, node 0 signs for both validators ==="
PARENT_PORT="${PARENT_RPC##*:}"
CUT1=$(cut_for "$PARENT_PORT")
rm -rf "$FLEET_DIR/node0"
make_fork "$FORK1" "$PARENT_CHAIN" "$PARENT_DATADIR" "$PARENT_RPC" 2 "$CUT1" "$FLEET_DIR/node0"
start_node 0 "$FORK1" 0 2
wait_rpc 0
wait_advance 0 "fork1 producing with its own validators"
(( PHASES >= 2 )) || exit 0

# ---- phase 2: a follower joins ------------------------------------------
say "=== phase 2: node 1 joins $FORK1 as a follower ==="
join_fork 1 "$FORK1" "$FLEET_DIR/node0" 0
wait_rpc 1
wait_catch_up 1 0
(( PHASES >= 3 )) || exit 0

# ---- phase 3: split the set across two hosts ----------------------------
say "=== phase 3: validator 0 stays on node 0, validator 1 moves to node 1 ==="
NODE0_ENODE=$(enode_of 0)
[[ -n "$NODE0_ENODE" ]] || fail "could not read node 0's enode before the split"
stop_node 0
stop_node 1
start_node 0 "$FORK1" 0 1
STATIC_PEERS="$NODE0_ENODE" start_node 1 "$FORK1" 1 1
wait_rpc 0; wait_rpc 1
wait_advance 0 "fork1 producing with its set split across two hosts"
join_fork 2 "$FORK1" "$FLEET_DIR/node0" 0
wait_rpc 2
wait_catch_up 2 0
(( PHASES >= 4 )) || exit 0

# ---- phase 4: fork the fork --------------------------------------------
say "=== phase 4: node 1 forks $FORK1 -> $FORK2, node 3 follows it ==="
# A fork of a fork: fork2's parent is itself a fork, which only resolves
# because the datadir carries the parent's spec alongside its own.
# Captured while node 1 is still up: live-capture mode needs its RPC, and
# fork-from only reads chain.json and the snap dir, whose files are immutable.
CUT2=$(cut_for "$(node_port 1)")
make_fork "$FORK2" "$FORK1" "$FLEET_DIR/node1" "http://127.0.0.1:$(node_port 1)" 2 "$CUT2" "$FLEET_DIR/node1b"
stop_node 1
NODE=1 CHAIN="$FORK2" DATADIR="$FLEET_DIR/node1b" VALIDATOR_OFFSET=0 VALIDATOR_COUNT=2 \
    scripts/fork-node-launch.sh & PIDS[1]=$!
wait_rpc 1
wait_advance 1 "fork2 producing with its own validator set"

join_fork 3 "$FORK2" "$FLEET_DIR/node1b" 1
wait_rpc 3
wait_catch_up 3 1

# The question the scenario exists to answer: fork1 lost one of its two
# validators to fork2, so it must keep going on the one it has left.
say "=== checking $FORK1 survives losing a validator to $FORK2 ==="
wait_advance 0 "fork1 on one of its two validators"
wait_advance 2 "fork1 follower still following"

say "ALL PHASES PASSED"
