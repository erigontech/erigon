#!/usr/bin/env bash
# erigon-launch-hoodi-fork-child.sh — launches a fork erigon on a
# fork datadir produced by `snapshots fork-from`. Ports +200 offset
# from the standard soak launcher (+100 from the fork-parent
# launcher) so all three can run concurrently.
#
# Boot path: --chain=<fork-name> reads chain.json from the fork
# datadir via chainspec.ChainSpecByNameOrForkDatadir. The fork
# inherits genesis from the parent chain's built-in registry entry
# (chain.Config.Parent). A fork with clValidatorCount > 0 runs its own
# validators and advances past CutBlock; one without stays pinned there.

set -u

# debug_setHead on a deep unwind runs for tens of minutes and the server
# write deadline covers the whole handler, so the 30m default expired
# mid-unwind and the reply never reached the caller. Keep this above the
# harness's own allowance, max(SETHEAD_CALL_TIMEOUT_SEC, depth/15) in
# scripts/unwind-soak.sh.
HTTP_WRITE_TIMEOUT="${HTTP_WRITE_TIMEOUT:-4h}"

DATADIR="${DATADIR:-/erigon/tmp/erigon-hoodi-fork-child}"
CHAIN="${CHAIN:?fork chain name is required — set CHAIN=<name-from-chain.json>}"
LOG="${LOG:-/tmp/erigon-hoodi-fork-child.log}"
BIN="${BIN:-./build/bin/erigon}"
INTEGRATION_BIN="${INTEGRATION_BIN:-./build/bin/integration}"

# The node roots at BOTH the fork operator's root and "dev": transitions are
# minted under the operator root, and manifests are published under dev. The
# operator root is an identity minted once per datadir; see fork-root.sh.
mkdir -p "$DATADIR"
FORK_ROOT=$(INTEGRATION_BIN="$INTEGRATION_BIN" "$(dirname "$0")/fork-root.sh" "$DATADIR") ||
  { echo "FAIL: could not provision the fork operator root" >&2; exit 1; }
echo "[launcher] fork operator root: $FORK_ROOT" >&2

# SNAPSHOT_DELEGATION points at a proof bundle, written by
# `integration grant_snapshot_authority` — the delegations joining a trust
# root to this node's identity plus the issuer logs they are checked against.
# A pre-bundle Authority UCAN file will be refused at publish time. Setting it
# marks this node as a permissioned publisher and lets backend.go's
# fork-initiator gate-skip branch fire (see the ce2c1719b2 tightening)
# so the ENR carries its manifest at boot instead of waiting on the
# InitialValidationComplete signal that a pre-populated fork datadir
# never emits. Without SNAPSHOT_DELEGATION the launcher runs
# unpermissioned — the V2-publish gate stays ON and this node does
# not advertise its manifest over the wire (safe default: any random
# fork-chain node is not automatically a canonical-view publisher).
SNAPSHOT_DELEGATION="${SNAPSHOT_DELEGATION:-}"

export USE_STATE_CACHE=false
export ERIGON_MERGE_MIN_AGE_STEPS="${ERIGON_MERGE_MIN_AGE_STEPS:-6}"

DELEGATION_FLAG=()
if [[ -n "$SNAPSHOT_DELEGATION" ]]; then
    DELEGATION_FLAG=(--snapshot.delegation="$SNAPSHOT_DELEGATION")
fi

exec "$BIN" \
  --datadir="$DATADIR" \
  --chain="$CHAIN" \
  --prune.mode=minimal \
  --snap.p2p-manifest \
  --snap.lifecycle-driven-by-storage \
  --snapshot.trust-roots="${SNAPSHOT_TRUST_ROOTS:-$FORK_ROOT,dev}" \
  --snapshot.identity-logs="$DATADIR/identity-logs" \
  --snapshot.quorum="${SNAPSHOT_QUORUM:-1}" \
  "${DELEGATION_FLAG[@]}" \
  --http.api=eth,erigon,engine,debug,net,web3,trace,txpool,admin \
  --http.timeouts.write="$HTTP_WRITE_TIMEOUT" \
  --http.port=19745 --authrpc.port=19751 --private.api.addr=127.0.0.1:11790 \
  --torrent.port=43569 --port=31703 \
  --caplin.discovery.port=4950 --caplin.discovery.tcpport=4951 \
  --caplin.discovery.quicport=4952 \
  --sentinel.port=8690 --beacon.api.port=6460 --mcp.port=9460 \
  --log.console.verbosity=3 >"$LOG" 2>&1
