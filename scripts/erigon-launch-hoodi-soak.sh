#!/usr/bin/env bash
# erigon-launch-hoodi-soak.sh — wrapper that launches the soak erigon with
# the standard set of CLI flags. Used by both the manual restart path and
# the kill-mid / fresh-sync test harnesses so a single source of truth
# owns the flag set. Pass DATADIR / LOG via env to override.
#
# Two modes, gated by env:
#   leg P (default): --snap.p2p-manifest with no publisher wired.
#   --snap.bootstrap-from-preverified defaults to true so the consumer
#   seeds a synthetic manifest from preverified.toml at startup and
#   proceeds without waiting for a chain-toml peer.
#
#   leg M (PUBLISHER_ENR set): staticpeer the local master publisher.
#   Sets --snap.bootstrap-from-preverified=false so the manifest MUST
#   come from the publisher — preverified is disabled, no silent
#   degradation possible.
#
#   Optional second publisher (ARCHIVE_ENR set): also staticpeer a
#   full-history publisher so mode-B unwinds deeper than the minimal
#   publisher's retention can pull the needed .v/.ef files on-demand
#   via chain.toml aggregation.
#
#   Both publishers and this consumer root at the same identity, set by
#   SNAPSHOT_TRUST_ROOTS (default "dev"), so no per-publisher pinning
#   is wired here.
#
#   BOOTSTRAP_FROM_PREVERIFIED (true|false) overrides the per-leg default
#   above, independently of which publishers are wired.

set -u

# debug_setHead on a deep unwind runs for tens of minutes and the server
# write deadline covers the whole handler, so the 30m default expired
# mid-unwind and the reply never reached the caller. Keep this above the
# harness's own allowance, max(SETHEAD_CALL_TIMEOUT_SEC, depth/15) in
# scripts/unwind-soak.sh.
HTTP_WRITE_TIMEOUT="${HTTP_WRITE_TIMEOUT:-4h}"

DATADIR="${DATADIR:-/erigon/tmp/erigon-hoodi-soak.bkzAnZ}"
LOG="${LOG:-/tmp/erigon-hoodi.log}"
BIN="${BIN:-./build/bin/erigon}"
CHECKPOINT_URL="${CHECKPOINT_URL:-https://checkpoint-sync.hoodi.ethpandaops.io}"

export USE_STATE_CACHE="${USE_STATE_CACHE:-true}"

# The soak ran with assertions off, so a broken invariant travelled until it
# surfaced as a wedge or as file residue hours later, by which point the state
# that caused it is gone. On converts that into a crash at the point of the
# break, which is the whole difference between a cause and a symptom.
# Only the consumer: the publisher launchers are left alone so one leg changes
# one thing.
export ERIGON_ASSERT="${ERIGON_ASSERT:-true}"

# ERIGON_MERGE_MIN_AGE_STEPS delays merges of newly-built files until
# they're N steps behind the current frontier. This is the same knob
# chain.toml publishers use to give peers time to download per-step
# files before those files get consolidated into wider merged files.
# For the soak: N=6 keeps a per-step file alive >30 min on hoodi once
# this node builds one. It says nothing about a bootstrap whose files
# all arrive merged — that is the producer's merge policy, and Phase
# 3.5 rebuilds a per-step file itself in that case.
# See docs/plans/20260504-v2-operational-guide.md § Delayed merge for
# peer propagation.
export ERIGON_MERGE_MIN_AGE_STEPS="${ERIGON_MERGE_MIN_AGE_STEPS:-6}"

# leg-M extras: bind the consumer to the local publisher(s) and pin
# trust root(s). Empty in leg P. When both master and archive
# publishers are running the consumer needs BOTH: master for tip
# freshness, archive for deep-history .v/.ef files.
STATICPEERS=""
if [[ -n "${PUBLISHER_ENR:-}" ]]; then
  STATICPEERS="$PUBLISHER_ENR"
fi
if [[ -n "${ARCHIVE_ENR:-}" ]]; then
  if [[ -n "$STATICPEERS" ]]; then
    STATICPEERS="$STATICPEERS,$ARCHIVE_ENR"
  else
    STATICPEERS="$ARCHIVE_ENR"
  fi
fi
EXTRA_ARGS=()
# ENABLE_PPROF exposes the pprof HTTP server for profiling a run in place.
# Off by default so the standard soak flag set is unchanged.
if [[ "${ENABLE_PPROF:-0}" == "1" ]]; then
  EXTRA_ARGS+=(--pprof --pprof.addr=127.0.0.1 --pprof.port="${PPROF_PORT:-6060}")
fi
if [[ -n "$STATICPEERS" ]]; then
  EXTRA_ARGS+=(--staticpeers="$STATICPEERS")
fi
# A root is an identity, and nothing grants authority under the frozen
# identity a bare publisher pubkey amounts to. The whole swarm therefore
# roots at the shared development identity: every check in the gate still
# runs, and the publisher grants itself authority under the same root.
# Leg P has no publisher peer at all, so nothing is granted and nothing
# votes — the root is still required because a node without one would
# stall at its pinned genesis with no error in it.
EXTRA_ARGS+=(--snapshot.trust-roots="${SNAPSHOT_TRUST_ROOTS:-dev}")
# One operator runs every publisher in this swarm, so the per-chain floor of
# three authorities can never be reached and nothing above genesis would ever
# become canonical. SNAPSHOT_QUORUM=0 restores the chain default.
EXTRA_ARGS+=(--snapshot.quorum="${SNAPSHOT_QUORUM:-1}")
# Leg M: manifest MUST come from the publisher; preverified is disabled
# so any failure to reach the publisher surfaces as a hang, not silent
# degradation to preverified. BOOTSTRAP_FROM_PREVERIFIED overrides that
# for either leg, which is how a restart is made to start from the
# manifest the node already holds rather than from preverified again.
BOOTSTRAP_SOURCE="${BOOTSTRAP_FROM_PREVERIFIED:-}"
if [[ -z "$BOOTSTRAP_SOURCE" && -n "${PUBLISHER_ENR:-}" ]]; then
  BOOTSTRAP_SOURCE=false
fi
if [[ -n "$BOOTSTRAP_SOURCE" ]]; then
  EXTRA_ARGS+=(--snap.bootstrap-from-preverified="$BOOTSTRAP_SOURCE")
fi

# Unset, every node in the swarm takes the chain default, which is what ships.
# Set it to pin both publishers and this consumer to one trie.
if [[ -n "${SOAK_COMMITMENT_V3:-}" ]]; then
  EXTRA_ARGS+=(--experimental.commitment-v3="$SOAK_COMMITMENT_V3")
fi

# Set SOAK_NO_PUBLIC_TRACKERS to run the swarm on its own trackers alone, so a
# round answers whether discovery still completes without the public ones.
# Every node in the swarm must agree, or the ones that kept them hide the
# answer.
if [[ -n "${SOAK_NO_PUBLIC_TRACKERS:-}" ]]; then
  EXTRA_ARGS+=(--torrent.trackers.public=off)
else
  EXTRA_ARGS+=(--torrent.trackers.public=trust)
fi

# PORT_BASE shifts every listening port by a fixed amount so a second
# consumer can run beside the soak's. 0 keeps the soak's own ports.
PORT_BASE="${PORT_BASE:-0}"
port() { echo $(( $1 + PORT_BASE )); }

exec "$BIN" \
  --datadir="$DATADIR" \
  --chain=hoodi --prune.mode=minimal \
  --caplin.checkpoint-sync-url="$CHECKPOINT_URL" \
  --snap.p2p-manifest \
  --http.api=eth,erigon,engine,debug,net,web3,trace,txpool \
  --http.timeouts.write="$HTTP_WRITE_TIMEOUT" \
  --http.port="$(port 19545)" --authrpc.port="$(port 19551)" \
  --private.api.addr=127.0.0.1:"$(port 11590)" \
  --torrent.port="$(port 43369)" --port="$(port 31503)" \
  --caplin.discovery.port="$(port 4750)" --caplin.discovery.tcpport="$(port 4751)" \
  --caplin.discovery.quicport="$(port 4752)" \
  --sentinel.port="$(port 8490)" --beacon.api.port="$(port 6260)" \
  --mcp.port="$(port 9260)" \
  "${EXTRA_ARGS[@]}" \
  --log.console.verbosity=3 >"$LOG" 2>&1
