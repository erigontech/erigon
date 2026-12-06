#!/usr/bin/env bash
# erigon-launch-hoodi-archive-publisher.sh — long-lived hoodi ARCHIVE
# publisher for the LOCAL test infrastructure. Sibling to the master
# (minimal) publisher; together they let the consumer test aggregation
# across two publisher classes:
#
#   master   (minimal): recent tip only, small footprint, small chain.toml
#   archive  (archive): full state history, serves deep-unwind history
#
# Consumer's chain.toml aggregation should union both peers' entries,
# so ensureHistoryForUnwindWalk finds the older .v/.ef files via the
# archive class even when the minimal peer never advertised them.
#
# Ports use +400 offset from the standard soak launcher (master is +300).
# Table:
#   soak:             19545 / 19551 / 11590 / 43369 / 31503 / 4750 / 4751 / 8490 / 6260 / 9260
#   fork-parent:      19645 / 19651 / 11690 / 43469 / 31603 / 4850 / 4851 / 8590 / 6360 / 9360
#   master-publisher: 19845 / 19851 / 11890 / 43669 / 31803 / 5050 / 5051 / 8790 / 6560 / 9560
#   archive-publisher:19945 / 19951 / 11990 / 43769 / 31903 / 5150 / 5151 / 8890 / 6660 / 9660
#
# Long-lived by convention — launch via nohup. Datadir persists across
# restarts; trust-root key persists so consumers pin the same pubkey
# between publisher restarts.

set -u

# debug_setHead on a deep unwind runs for tens of minutes and the server
# write deadline covers the whole handler, so the 30m default expired
# mid-unwind and the reply never reached the caller. Keep this above the
# harness's own allowance, max(SETHEAD_CALL_TIMEOUT_SEC, depth/15) in
# scripts/unwind-soak.sh.
HTTP_WRITE_TIMEOUT="${HTTP_WRITE_TIMEOUT:-4h}"

DATADIR="${DATADIR:-/erigon/tmp/erigon-hoodi-archive-publisher}"
LOG="${LOG:-/tmp/erigon-hoodi-archive-publisher.log}"
BIN="${BIN:-./build/bin/erigon}"
INTEGRATION_BIN="${INTEGRATION_BIN:-./build/bin/integration}"
CHECKPOINT_URL="${CHECKPOINT_URL:-https://checkpoint-sync.hoodi.ethpandaops.io}"

mkdir -p "$DATADIR"
echo "[archive-publisher] consumers pin via: --snapshot.trust-roots=${SNAPSHOT_TRUST_ROOTS:-dev}" >&2

export USE_STATE_CACHE=false
export ERIGON_MERGE_MIN_AGE_STEPS="${ERIGON_MERGE_MIN_AGE_STEPS:-6}"

PUB_ADVERTISE_IP="${PUB_ADVERTISE_IP:-127.0.0.1}"

PIN_ARGS=()
# Set SOAK_COMMITMENT_V3 to pin the commitment trie; unset takes the chain
# default. Every node in the swarm must agree.
if [[ -n "${SOAK_COMMITMENT_V3:-}" ]]; then
  PIN_ARGS+=(--experimental.commitment-v3="$SOAK_COMMITMENT_V3")
fi

# Set SOAK_NO_PUBLIC_TRACKERS to run the swarm on its own trackers alone.
if [[ -n "${SOAK_NO_PUBLIC_TRACKERS:-}" ]]; then
  PIN_ARGS+=(--torrent.trackers.public=off)
else
  PIN_ARGS+=(--torrent.trackers.public=trust)
fi

exec "$BIN" \
  --datadir="$DATADIR" \
  --chain=hoodi --prune.mode=archive \
  --caplin.checkpoint-sync-url="$CHECKPOINT_URL" \
  --snap.bootstrap-from-preverified \
  --snap.p2p-manifest \
  --snapshot.trust-roots="${SNAPSHOT_TRUST_ROOTS:-dev}" \
  --snapshot.quorum="${SNAPSHOT_QUORUM:-1}" \
  "${PIN_ARGS[@]}" \
  --nat="extip:$PUB_ADVERTISE_IP" \
  --http.api=eth,erigon,engine,debug,net,web3,trace,txpool,admin \
  --http.timeouts.write="$HTTP_WRITE_TIMEOUT" \
  --http.port=19945 --authrpc.port=19951 --private.api.addr=127.0.0.1:11990 \
  --torrent.port=43769 --port=31903 \
  --caplin.discovery.port=5150 --caplin.discovery.tcpport=5151 \
  --caplin.discovery.quicport=5152 \
  --sentinel.port=8890 --beacon.api.port=6660 --mcp.port=9660 \
  --log.console.verbosity=3 >"$LOG" 2>&1
