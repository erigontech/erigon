#!/usr/bin/env bash
# fork-node-launch.sh — launch one node of a fork fleet.
#
# Every port is derived from NODE so N nodes coexist on one host. The base
# range is deliberately clear of the soak launcher (19xxx/43669/31803) and the
# single-fork launchers (19745/43569/31703), so a fleet can run beside them.
#
# Usage:
#   NODE=0 CHAIN=hoodi-fork1 scripts/fork-node-launch.sh
#   NODE=1 CHAIN=hoodi-fork1 VALIDATOR_OFFSET=1 VALIDATOR_COUNT=1 \
#       scripts/fork-node-launch.sh
#
# Env:
#   NODE              node index, 0..9 (required)
#   CHAIN             chain name (required); a fork name resolves through the
#                     fork datadir's chain.json
#   DATADIR           default /erigon/tmp/fork-fleet/node<NODE>
#   VALIDATOR_OFFSET  first genesis validator this host signs for
#   VALIDATOR_COUNT   how many it signs for; unset means follower only
#   STATIC_PEERS      enode(s) of the fork's other nodes. A fork is a separate
#                     gossip network, so a joiner needs them: discovery on the
#                     parent's network will not find it.
#   TORRENT_STATIC_PEERS  ip:port of a torrent peer for the fork's snapshots
#   WITH_TRACKER      set to also serve a tracker on 44500+NODE*100
#   WITH_SWARM_AUTH   set to close the swarm: peers reach this node only over
#                     an authenticated QUIC socket and only with a /swarm/join
#                     grant. Every member of the fork needs it, and it is
#                     incompatible with the DHT.
#   BIN, INTEGRATION_BIN, LOG

set -u

NODE="${NODE:?NODE is required}"
CHAIN="${CHAIN:?CHAIN is required}"
[[ "$NODE" =~ ^[0-9]$ ]] || { echo "FAIL: NODE must be 0..9, got $NODE" >&2; exit 2; }

OFF=$((NODE * 100))
DATADIR="${DATADIR:-/erigon/tmp/fork-fleet/node${NODE}}"
LOG="${LOG:-/tmp/fork-fleet-node${NODE}.log}"
BIN="${BIN:-./build/bin/erigon}"
INTEGRATION_BIN="${INTEGRATION_BIN:-./build/bin/integration}"

mkdir -p "$DATADIR"

# Each node roots at its own key plus "dev": transitions are minted under the
# key, manifests published under dev. One root cannot serve both.
TRUST_ROOT_KEY="${TRUST_ROOT_KEY:-$DATADIR/fork-trust-root.hex}"
TRUST_ROOT_PUB=$("$INTEGRATION_BIN" trust_root_pubkey --key "$TRUST_ROOT_KEY" --generate-if-missing 2>/dev/null)
[[ -n "$TRUST_ROOT_PUB" ]] || { echo "FAIL: node $NODE could not derive a trust-root pubkey" >&2; exit 1; }

VALIDATOR_FLAGS=()
if [[ -n "${VALIDATOR_COUNT:-}" ]]; then
    VALIDATOR_FLAGS+=(--dev-validator-offset="${VALIDATOR_OFFSET:-0}" --dev-validator-count="$VALIDATOR_COUNT")
fi

DELEGATION_FLAG=()
if [[ -n "${SNAPSHOT_DELEGATION:-}" ]]; then
    DELEGATION_FLAG=(--snapshot.delegation="$SNAPSHOT_DELEGATION")
fi

# A joiner has the fork's spec but no peers for it: the fork is a separate
# gossip network, so discovery on the parent's network will not find it.
# Opt-in: a fork run should not be blocked by the tracker, but setting this
# makes the fleet exercise tracker discovery between forks as a side effect.
TRACKER_FLAGS=()
if [[ -n "${WITH_TRACKER:-}" ]]; then
    TRACKER_FLAGS+=(--torrent.tracker.port=$((44500 + OFF)))
fi

# A fork's snapshots are its chain's state, and the info-hash naming them is
# in every manifest and ENR. Closing the swarm is what makes knowing one not
# enough.
SWARM_AUTH_FLAGS=()
if [[ -n "${WITH_SWARM_AUTH:-}" ]]; then
    SWARM_AUTH_FLAGS+=(--snapshot.swarm-auth)
fi

PEER_FLAGS=()
if [[ -n "${STATIC_PEERS:-}" ]]; then
    PEER_FLAGS+=(--staticpeers="$STATIC_PEERS" --bootnodes="$STATIC_PEERS")
fi
if [[ -n "${TORRENT_STATIC_PEERS:-}" ]]; then
    PEER_FLAGS+=(--torrent.staticpeers="$TORRENT_STATIC_PEERS")
fi

P2P_PORT=$((32000 + OFF))
ALLOWED_PORTS="$P2P_PORT,$((P2P_PORT + 1)),$((P2P_PORT + 2)),$((P2P_PORT + 3)),$((P2P_PORT + 4))"

echo "[node $NODE] chain=$CHAIN http=$((21545 + OFF)) p2p=$P2P_PORT validators=${VALIDATOR_COUNT:-none}" >&2

export USE_STATE_CACHE=false
export ERIGON_MERGE_MIN_AGE_STEPS="${ERIGON_MERGE_MIN_AGE_STEPS:-6}"

exec "$BIN" \
  --datadir="$DATADIR" \
  --chain="$CHAIN" \
  --prune.mode=minimal \
  --snap.p2p-manifest \
  --snap.lifecycle-driven-by-storage \
  --snapshot.trust-roots="${SNAPSHOT_TRUST_ROOTS:-$TRUST_ROOT_PUB,dev}" \
  --snapshot.quorum="${SNAPSHOT_QUORUM:-1}" \
  "${DELEGATION_FLAG[@]}" \
  "${VALIDATOR_FLAGS[@]}" \
  "${PEER_FLAGS[@]}" \
  "${TRACKER_FLAGS[@]}" \
  "${SWARM_AUTH_FLAGS[@]}" \
  --http.api=eth,erigon,engine,debug,net,web3,trace,txpool,admin \
  --http.port=$((21545 + OFF)) \
  --authrpc.port=$((21551 + OFF)) \
  --ws.port=$((21546 + OFF)) \
  --private.api.addr=127.0.0.1:$((12790 + OFF)) \
  --torrent.port=$((44000 + OFF)) \
  --port="$P2P_PORT" \
  --p2p.allowed-ports="$ALLOWED_PORTS" \
  --caplin.discovery.port=$((5100 + OFF)) \
  --caplin.discovery.tcpport=$((5101 + OFF)) \
  --sentinel.port=$((8800 + OFF)) \
  --beacon.api.port=$((6600 + OFF)) \
  --mcp.port=$((9600 + OFF)) \
  --log.console.verbosity=3 >"$LOG" 2>&1
