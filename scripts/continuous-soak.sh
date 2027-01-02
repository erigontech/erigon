#!/usr/bin/env bash
# continuous-soak.sh — outer loop that alternates leg P (preverified
# fallback) and leg M (manifest bootstrap via local master publisher)
# unwind-fresh-sync-then-soak cycles indefinitely (or CYCLES times).
#
# Per [[soak-two-mode-bootstrap-2026-08-03]]: mode-B/C unwind changes
# require BOTH bootstrap modes to be soaked. A defect that surfaces
# under only one is still a defect. Alternating within one wrapper is
# the ratchet — every code change gets both legs before the next lands.
#
# Between leg-M cycles the publisher is wiped and re-synced so every
# leg exercises the publisher's fresh-sync-plus-publish path. Between
# leg-P cycles the publisher is left alone (leg P doesn't touch it).
#
# On leg M, post-run scan of the consumer log for the preverified-
# fallback line MUST NOT match — that indicates the manifest path
# failed silently and the cycle would then be running against the
# same source as leg P, defeating the point. Such cycles fail hard.
#
# Env:
#   CYCLES               how many cycles to run (default: 0 = forever)
#   START_LEG            first leg to run: "P" or "M" (default: P)
#   REFRESH_BEFORE_LEG_M refresh publisher before each leg-M cycle (default: 1)
#   PUB_HTTP_PORT        publisher HTTP RPC port (default: 19845)
#   ITER                 sub-iters per cycle (forwarded to unwind-fresh-sync-then-soak; default: 5)
#   RANDOMIZE_DEPTHS     forwarded to unwind-fresh-sync-then-soak (default: true)
#   RESULTS_DIR          per-cycle result dirs live here (default: /erigon/tmp/continuous-soak-results)
#   RUN_ID               names this campaign's evidence dir (default: UTC timestamp)
#   EXTERNAL_RETRY_LIMIT retries for a leg an upstream outage ended (default: 2)

set -eu

CYCLES="${CYCLES:-0}"
START_LEG="${START_LEG:-P}"
REFRESH_BEFORE_LEG_M="${REFRESH_BEFORE_LEG_M:-1}"
PUB_HTTP_PORT="${PUB_HTTP_PORT:-19845}"
ITER="${ITER:-5}"
RANDOMIZE_DEPTHS="${RANDOMIZE_DEPTHS:-true}"
# Slots per unwind regime per leg (see lib/regime-plan.sh). Each regime draws
# its own count in [1, REGIME_REPEATS_MAX]; ITER follows from it, so legs run
# longer and vary in length. REGIME_REPEATS pins a flat count instead.
REGIME_REPEATS_MAX="${REGIME_REPEATS_MAX:-5}"
REGIME_REPEATS="${REGIME_REPEATS:-}"
REGIME_REMEASURE="${REGIME_REMEASURE:-1}"
# UNSTABLE_PROCESS=1 lets each leg interrupt its own node — see
# scripts/lib/unstable-process.sh. Off by default so a campaign hunting a
# baseline defect can rule the harness out. Each leg draws from
# UNSTABLE_SEED_BASE + cycle, recorded per cycle so a plan is replayable.
UNSTABLE_PROCESS="${UNSTABLE_PROCESS:-0}"
UNSTABLE_BUDGET="${UNSTABLE_BUDGET:-2}"
UNSTABLE_SEED_BASE="${UNSTABLE_SEED_BASE:-$RANDOM}"
RESULTS_DIR="${RESULTS_DIR:-/erigon/tmp/continuous-soak-results}"
# Cycle dirs used to be keyed on number and leg alone, so the next campaign
# overwrote the evidence of the one that failed. A campaign that cannot say
# why it stopped cannot be fixed: three of the thirteen runs in the week to
# 2026-12-28 lost their cause that way, including the longest.
EXTERNAL_RETRY_LIMIT="${EXTERNAL_RETRY_LIMIT:-2}"
RUN_ID="${RUN_ID:-$(date -u +%Y%m%dT%H%M%SZ)}"
RUN_DIR="$RESULTS_DIR/run-$RUN_ID"
MASTER_PUBLISHER_DATADIR="${MASTER_PUBLISHER_DATADIR:-/erigon/tmp/erigon-hoodi-master-publisher}"

mkdir -p "$RUN_DIR"
echo "[continuous-soak] evidence for this run → $RUN_DIR"

next_leg() {
  # $1 = current leg letter
  if [[ "$1" == "P" ]]; then echo "M"; else echo "P"; fi
}

# A head that stops because execution keeps rejecting the next block is wedged,
# not slow: the node will repeat that verdict until something changes on disk.
# Waiting out the bootstrap cap on it costs most of the cap for a run that was
# already lost.
publisher_rejects_its_own_chain() {
  local log="$MASTER_PUBLISHER_DATADIR/logs/erigon.log"
  [[ -r "$log" ]] || return 1
  local hits
  hits=$(tail -n 2000 "$log" 2>/dev/null | grep -c "invalid block, block=" || true)
  (( hits >= 3 ))
}

# A publisher that has exited reads exactly like one still bootstrapping: no
# RPC, no head. A wait that only watches progress therefore spends its whole
# cap on a process that is gone, and reports the cap instead of the cause.
#
# Liveness is taken from who holds the datadir's MDBX lock, never from a
# command line: a pattern broad enough to match the node also matches any
# other process that merely mentions the datadir, which reads as alive
# forever. Anything we cannot determine counts as alive — the progress
# checks still cover that case.
publisher_alive() {
  local lck="$MASTER_PUBLISHER_DATADIR/chaindata/mdbx.lck"
  command -v fuser >/dev/null 2>&1 || return 0
  [[ -e "$lck" ]] || return 0
  fuser "$lck" >/dev/null 2>&1
}

report_publisher_gone() {
  echo "[continuous-soak] FAIL: publisher process is gone ($1)" >&2
  local log="$MASTER_PUBLISHER_DATADIR/logs/erigon.log"
  if [[ -r "$log" ]]; then
    echo "[continuous-soak] last errors from $log:" >&2
    grep -E '\[(EROR|CRIT)\]' "$log" | tail -n 5 >&2 || true
  else
    echo "[continuous-soak] no readable publisher log at $log" >&2
  fi
}

wait_publisher_tip() {
  # Wait until the publisher genuinely reaches hoodi tip: head must be
  # (a) > MIN_TIP_BLOCK — past bootstrap, far past 0, and (b) advancing
  # at chain cadence, i.e. by at least MIN_TIP_DELTA and less than
  # TIP_DELTA blocks between polls, for TIP_STABLE_POLLS in a row.
  #
  # A head that has never moved past 0 is publisher-still-bootstrapping.
  # A head that does not move at all is stalled, NOT at-tip: snapshot
  # bootstrap sets the head long before the node starts following the
  # chain, and accepting that reading hands leg M a publisher tens of
  # thousands of blocks behind, advertising files it does not have.
  local prev="" cur="" prev_dec=0 cur_dec=0 stable=0 still=0
  local MIN_TIP_BLOCK="${MIN_TIP_BLOCK:-3000000}"
  local TIP_DELTA="${TIP_DELTA:-10}"
  local MIN_TIP_DELTA="${MIN_TIP_DELTA:-1}"
  local TIP_STABLE_POLLS="${TIP_STABLE_POLLS:-2}"
  local MAX_WAIT_MIN="${MAX_WAIT_MIN:-120}"
  local STILL_POLLS_BEFORE_WEDGE_CHECK="${STILL_POLLS_BEFORE_WEDGE_CHECK:-3}"
  local POLL_INTERVAL="${POLL_INTERVAL:-60}"
  echo "[continuous-soak] waiting for publisher to reach hoodi tip (min>${MIN_TIP_BLOCK}, ${MIN_TIP_DELTA}<=delta<${TIP_DELTA} x${TIP_STABLE_POLLS}, ${MAX_WAIT_MIN}m cap)..."
  for i in $(seq 1 "$MAX_WAIT_MIN"); do
    cur=$(curl -sS -m 5 -X POST -H "Content-Type: application/json" \
      --data '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}' \
      "http://127.0.0.1:${PUB_HTTP_PORT}" 2>/dev/null | jq -r '.result // empty' || true)
    if [[ -z "$cur" || "$cur" == "0x0" || "$cur" == "0x" ]]; then
      if ! publisher_alive; then
        report_publisher_gone "head unreadable at attempt $i / $MAX_WAIT_MIN"
        return 1
      fi
      echo "[continuous-soak] publisher head=0 still bootstrapping (attempt $i / $MAX_WAIT_MIN)"
      prev=""
      sleep "$POLL_INTERVAL"
      continue
    fi
    cur_dec=$(printf '%d' "$cur")
    if (( cur_dec < MIN_TIP_BLOCK )); then
      echo "[continuous-soak] publisher head=$cur_dec < $MIN_TIP_BLOCK, still catching up (attempt $i)"
      prev="$cur"
      prev_dec="$cur_dec"
      sleep "$POLL_INTERVAL"
      continue
    fi
    if [[ -n "$prev" ]]; then
      local delta=$(( cur_dec - prev_dec ))
      if (( delta >= MIN_TIP_DELTA && delta < TIP_DELTA )); then
        stable=$(( stable + 1 ))
        if (( stable >= TIP_STABLE_POLLS )); then
          echo "[continuous-soak] publisher at hoodi tip: head=$cur_dec delta=$delta (chain cadence x$stable)"
          return 0
        fi
        echo "[continuous-soak] publisher head=$cur_dec delta=$delta at chain cadence ($stable/$TIP_STABLE_POLLS)"
      elif (( delta < MIN_TIP_DELTA )); then
        stable=0
        still=$(( still + 1 ))
        echo "[continuous-soak] publisher head=$cur_dec not advancing (delta=$delta), still bootstrapping"
        if (( still >= STILL_POLLS_BEFORE_WEDGE_CHECK )) && publisher_rejects_its_own_chain; then
          echo "[continuous-soak] FAIL: publisher is rejecting block $(( cur_dec + 1 )) as invalid, not bootstrapping" >&2
          return 1
        fi
      else
        stable=0
        still=0
        echo "[continuous-soak] publisher head=$cur_dec (delta=$delta), still catching up"
      fi
    else
      echo "[continuous-soak] publisher head=$cur_dec, baseline for next poll"
    fi
    prev="$cur"
    prev_dec="$cur_dec"
    sleep "$POLL_INTERVAL"
  done
  echo "[continuous-soak] FAIL: publisher didn't reach a stable tip within ${MAX_WAIT_MIN}m" >&2
  return 1
}

wait_publisher_manifest() {
  # Being at tip is not the same as being able to serve. Leg M bootstraps from
  # the publisher's manifest, which it advertises as a "manifest" ENR entry —
  # and that entry only appears once the torrent client can serve the set. A
  # publisher at tip with no entry is invisible to every consumer, which cost a
  # cycle to a 4h sync deadline with no entry throughout.
  local MANIFEST_WAIT_MIN="${MANIFEST_WAIT_MIN:-60}"
  echo "[continuous-soak] waiting for publisher to advertise a manifest ENR entry (${MANIFEST_WAIT_MIN}m cap)..."
  for i in $(seq 1 "$MANIFEST_WAIT_MIN"); do
    local enr
    enr=$(curl -sS -m 5 -X POST -H "Content-Type: application/json" \
      --data '{"jsonrpc":"2.0","method":"admin_nodeInfo","params":[],"id":1}' \
      "http://127.0.0.1:${PUB_HTTP_PORT}" 2>/dev/null | jq -r '.result.enr // empty' || true)
    if [[ -n "$enr" ]] && python3 -c '
import sys, base64
e = sys.argv[1]
b = e[4:] if e.startswith("enr:") else e
b = b.replace("-", "+").replace("_", "/")
b += "=" * (-len(b) % 4)
sys.exit(0 if b"manifest" in base64.b64decode(b) else 1)
' "$enr" 2>/dev/null; then
      echo "[continuous-soak] publisher advertising its manifest after ${i}m"
      return 0
    fi
    if ! publisher_alive; then
      report_publisher_gone "no manifest at attempt $i / $MANIFEST_WAIT_MIN"
      return 1
    fi
    echo "[continuous-soak] publisher at tip but not advertising a manifest yet (attempt $i / $MANIFEST_WAIT_MIN)"
    sleep 60
  done
  echo "[continuous-soak] FAIL: publisher never advertised a manifest ENR entry within ${MANIFEST_WAIT_MIN}m" >&2
  return 1
}

CONSUMER_DATADIR="${CONSUMER_DATADIR:-/erigon/tmp/erigon-hoodi-soak.continuous}"
CONSUMER_STDERR_LOG="${CONSUMER_STDERR_LOG:-/tmp/erigon-hoodi.log}"

# The consumer's logs live in its datadir and in the launcher's stdout file,
# both of which the next cycle wipes. Keeping a copy beside the cycle's result
# is what makes a passed cycle auditable afterwards — which route it
# bootstrapped over, where its bytes came from, what it seeded back.
# Erigon rotates logs/erigon.log mid-cycle, so the live file can hold only
# the last minutes of a multi-hour run. Every reader of the consumer log
# must take the rotated files too: reading one file turns a rotation into
# an absence of evidence.
consumer_log_files() {
  local dir="$CONSUMER_DATADIR/logs" f
  for f in "$dir"/erigon-*.log.gz "$dir"/erigon-*.log "$dir/erigon.log"; do
    [[ -e "$f" ]] && echo "$f"
  done
  return 0
}

consumer_log_cat() {
  local f
  while read -r f; do
    case "$f" in
      *.gz) gzip -cd "$f" ;;
      *) cat "$f" ;;
    esac
  done < <(consumer_log_files)
  return 0
}

# The leg records every iteration in a CSV and its own poll log, both under
# /tmp with no tie to the cycle that produced them. They are the only record of
# what each sub-run did, so they belong in the cycle dir with everything else.
# The leg names both on its last line.
preserve_leg_artifacts() {
  local out="$1" line csv drv
  line=$(grep -m1 -oE '^soak rc=[0-9]+ csv=\S+ driver=\S+' "$out/soak.log" 2>/dev/null || true)
  [[ -n "$line" ]] || return 0
  csv=${line#*csv=}; csv=${csv%% driver=*}
  drv=${line##*driver=}
  [[ -f "$csv" ]] && cp -a "$csv" "$out/iterations.csv"
  [[ -f "$drv" ]] && gzip -c "$drv" >"$out/leg-poll.log.gz"
  return 0
}

preserve_consumer_logs() {
  local out="$1" f
  while read -r f; do
    case "$f" in
      */erigon.log) gzip -c "$f" >"$out/consumer-erigon.log.gz" || true ;;
      *.gz) cp -a "$f" "$out/consumer-$(basename "$f")" || true ;;
      *) gzip -c "$f" >"$out/consumer-$(basename "$f").gz" || true ;;
    esac
  done < <(consumer_log_files)
  if [[ -f "$CONSUMER_STDERR_LOG" ]]; then
    gzip -c "$CONSUMER_STDERR_LOG" >"$out/consumer-stderr.log.gz" || true
  fi
  # The restart phases move each start's capture aside, so the first
  # start's is no longer the live one.
  for f in "$CONSUMER_STDERR_LOG".*; do
    [[ -e "$f" ]] || continue
    gzip -c "$f" >"$out/consumer-$(basename "$f").gz" || true
  done
  preserve_consumer_file_listing "$out"
}

# A view that stops below the files names the list that stopped it and not the
# file that is missing, so the logs alone cannot say which name was absent,
# unindexed or already scheduled for deletion. The next cycle wipes the datadir,
# so the listing has to be taken while it is still there.
preserve_consumer_file_listing() {
  local out="$1" snap="$CONSUMER_DATADIR/snapshots"
  [[ -d "$snap" ]] || return 0
  (cd "$snap" && ls -la . domain history idx accessor 2>&1) >"$out/consumer-files.txt" || true
}

# Leg M exists to exercise the publisher→consumer route. The consumer also has
# the public webseeds configured, so it can satisfy every file from the CDN and
# still pass — leaving the route untested while the cycle reports OK. Require
# positive evidence of both halves: a peer manifest reached the orchestrator,
# and bytes arrived from a peer.
assert_publisher_route_used() {
  local out="$1" dir="$CONSUMER_DATADIR/logs"
  if [[ -z "$(consumer_log_files)" ]]; then
    echo "[continuous-soak] FAIL leg M: no consumer log under $dir to verify the publisher route" | tee -a "$out/verdict.txt"
    return 2
  fi
  local manifests peer_bytes
  manifests=$(consumer_log_cat | grep -c "onPeerManifestReceived" || true)
  peer_bytes=$(consumer_log_cat | grep -oE "peer-download=[0-9.]+[KMG]?B/s" | grep -cv "=0B/s" || true)
  echo "[continuous-soak] leg M route: peer manifests=$manifests peer-download samples=$peer_bytes" \
    | tee -a "$out/verdict.txt"
  if [[ "$manifests" -eq 0 || "$peer_bytes" -eq 0 ]]; then
    echo "[continuous-soak] FAIL leg M: publisher route unused (manifests=$manifests peer-download=$peer_bytes)" \
      | tee -a "$out/verdict.txt"
    return 2
  fi
  return 0
}

# GenerateChainToml builds the manifest by scanning .torrent sidecars, so a
# data file without one is in no manifest at all, and set atomicity withholds
# the rest of its set with it. The consumer cannot fill that step and a deep
# unwind is refused. Sidecars are minted asynchronously after a file lands, so
# only a name that survives two measurements counts as stuck.
assert_publisher_fully_seeded() {
  local out="$1"
  local snap="$MASTER_PUBLISHER_DATADIR/snapshots"
  if [[ ! -d "$snap" ]]; then
    echo "[continuous-soak] FAIL leg M: no publisher snapshots dir at $snap" | tee -a "$out/verdict.txt"
    return 2
  fi
  local first second stuck
  first=$(unseeded_publisher_files "$snap")
  if [[ -z "$first" ]]; then
    echo "[continuous-soak] leg M publisher: every data file has its metainfo" | tee -a "$out/verdict.txt"
    return 0
  fi
  sleep "${PUBLISHER_SEED_SETTLE_SEC:-30}"
  second=$(unseeded_publisher_files "$snap")
  stuck=$(comm -12 <(echo "$first") <(echo "$second"))
  if [[ -z "$stuck" ]]; then
    echo "[continuous-soak] leg M publisher: metainfo settled after a re-measure" | tee -a "$out/verdict.txt"
    return 0
  fi
  {
    echo "[continuous-soak] FAIL leg M: publisher data files with no metainfo (unadvertisable):"
    echo "$stuck" | sed 's/^/    /'
  } | tee -a "$out/verdict.txt"
  return 2
}

# unseeded_publisher_files prints the snap-dir-relative name of every seedable
# data file under snap that has no .torrent beside it. The merged directory
# holds superseded bytes kept fetchable by info-hash, which carry no sidecar.
unseeded_publisher_files() {
  local snap="$1"
  find "$snap" -type f \
      \( -name '*.kv' -o -name '*.bt' -o -name '*.kvei' -o -name '*.kvi' \
         -o -name '*.v' -o -name '*.vi' -o -name '*.ef' -o -name '*.efi' \
         -o -name '*.seg' -o -name '*.idx' \) \
      -not -path '*/merged/*' \
    | while read -r f; do
        [[ -e "$f.torrent" ]] || echo "${f#"$snap"/}"
      done | sort
}

# A cycle dir is reused by cycle number and leg, so the previous run's exit
# code, verdict and consumer logs sit there until this run happens to
# overwrite them — and verdict.txt is appended, not replaced. A reader then
# cannot tell which run the dir describes. Start it empty.
fresh_cycle_dir() {
  local dir="$1"
  case "$dir" in
    "$RUN_DIR"/cycle-*) ;;
    *) echo "[continuous-soak] refusing to clear $dir — not a cycle dir" >&2; exit 1 ;;
  esac
  rm -rf "$dir"
  mkdir -p "$dir"
}

# What ended a leg decides whether the campaign has learned anything. A node
# defect is the verdict; a third party answering 500 is not. At the ~180 legs a
# two-week run needs, an outage upstream will end the campaign on its own
# unless it is named and retried.
#
# Deliberately narrow: only the remote checkpoint-sync dependency qualifies.
# A publisher that dies on its own salt or halts its initial sync is this
# code's defect and must stay the verdict.
leg_failure_is_external() {
  local out="$1"
  if grep -qE "checkpoint sync failed, bad status code 5[0-9][0-9]" "$out/soak.log" 2>/dev/null; then
    return 0
  fi
  local f
  for f in "$out"/consumer-*.log.gz; do
    [[ -e "$f" ]] || continue
    if gzip -cd "$f" 2>/dev/null \
         | grep -qE "checkpoint sync failed, bad status code 5[0-9][0-9]"; then
      return 0
    fi
  done
  return 1
}

# Every cycle dir says what class its outcome was, so a later reader does not
# have to re-derive it from the logs.
record_leg_class() {
  local out="$1" rc="$2" class="$3"
  echo "[continuous-soak] class=$class rc=$rc" | tee -a "$out/verdict.txt"
}

run_leg_p() {
  local cycle="$1"
  local out="$RUN_DIR/cycle-$(printf '%03d' "$cycle")-legP"
  fresh_cycle_dir "$out"
  echo "[continuous-soak] cycle $cycle leg P → $out"
  if [[ "$UNSTABLE_PROCESS" == "1" ]]; then
    echo "seed=$((UNSTABLE_SEED_BASE + cycle)) budget=$UNSTABLE_BUDGET iter=$ITER" \
      >"$out/unstable-seed.txt"
  fi
  local rc=0
  env -u PUBLISHER_ENR \
    ITER="$ITER" RANDOMIZE_DEPTHS="$RANDOMIZE_DEPTHS" \
    REGIME_REPEATS="$REGIME_REPEATS" REGIME_REPEATS_MAX="$REGIME_REPEATS_MAX" REGIME_REMEASURE="$REGIME_REMEASURE" \
    UNSTABLE_PROCESS="$UNSTABLE_PROCESS" UNSTABLE_BUDGET="$UNSTABLE_BUDGET" \
    UNSTABLE_SEED="$((UNSTABLE_SEED_BASE + cycle))" \
    LAUNCH_CMD=scripts/erigon-launch-hoodi-soak.sh \
    DATADIR=/erigon/tmp/erigon-hoodi-soak.continuous \
    scripts/unwind-fresh-sync-then-soak.sh \
    >"$out/soak.log" 2>&1 || rc=$?
  echo "$rc" >"$out/exit-code"
  preserve_consumer_logs "$out"
  preserve_leg_artifacts "$out"
  return "$rc"
}

run_leg_m() {
  local cycle="$1"
  local out="$RUN_DIR/cycle-$(printf '%03d' "$cycle")-legM"
  fresh_cycle_dir "$out"
  echo "[continuous-soak] cycle $cycle leg M → $out"
  if [[ "$UNSTABLE_PROCESS" == "1" ]]; then
    echo "seed=$((UNSTABLE_SEED_BASE + cycle)) budget=$UNSTABLE_BUDGET iter=$ITER" \
      >"$out/unstable-seed.txt"
  fi

  if [[ "$REFRESH_BEFORE_LEG_M" == "1" ]]; then
    echo "[continuous-soak] refreshing master publisher before leg M..."
    scripts/refresh-publisher.sh master || return 1
    # Archive publisher only refreshed if it was running. Persistent
    # publisher state hides latent bugs (a consumer's on-demand history
    # download may appear to work only because the publisher happens
    # to still hold files a previous consumer left in its torrent
    # client) — wiping is what surfaces them.
    if curl -sSf -m 2 -X POST -H "Content-Type: application/json" \
        --data '{"jsonrpc":"2.0","method":"admin_nodeInfo","params":[],"id":1}' \
        "http://127.0.0.1:19945" >/dev/null 2>&1; then
      echo "[continuous-soak] refreshing archive publisher before leg M..."
      scripts/refresh-publisher.sh archive || return 1
      # Archive resync includes downloading full history — bounded but
      # not fast (~30 min on hoodi). Bake into the tip-wait cap.
      MAX_WAIT_MIN=90
    fi
  fi
  wait_publisher_tip || return 1
  if ! wait_publisher_manifest; then
    # A publisher that never advertises is usually holding a file it cannot
    # advertise: the set-atomicity rule withholds a whole set whose metainfo
    # is incomplete, and the first manifest publish waits on that set. Name
    # the files instead of leaving a bare 60m timeout.
    assert_publisher_fully_seeded "$out" || true
    return 1
  fi

  eval "$(scripts/publisher-info.sh master)"
  echo "[continuous-soak] master ENR=$ENR" >"$out/publisher-info.txt"

  # Archive publisher (optional): serves deep-history .v/.ef so mode-B
  # unwinds past the master's retention can pull the needed files via
  # chain.toml aggregation. Skip silently when the archive publisher
  # isn't running — leg-M then tests the minimal-only class alone.
  ARCHIVE_ENV=""
  if archive_info=$(scripts/publisher-info.sh archive 2>/dev/null); then
    eval "$archive_info"
    echo "[continuous-soak] archive ENR=$ARCHIVE_ENR" >>"$out/publisher-info.txt"
    ARCHIVE_ENV="ARCHIVE_ENR=$ARCHIVE_ENR"
  else
    echo "[continuous-soak] archive publisher not running; leg-M with master only" >>"$out/publisher-info.txt"
  fi

  local rc=0
  env PUBLISHER_ENR="$ENR" \
    ${ARCHIVE_ENV:+ARCHIVE_ENR="$ARCHIVE_ENR"} \
    ITER="$ITER" RANDOMIZE_DEPTHS="$RANDOMIZE_DEPTHS" \
    REGIME_REPEATS="$REGIME_REPEATS" REGIME_REPEATS_MAX="$REGIME_REPEATS_MAX" REGIME_REMEASURE="$REGIME_REMEASURE" \
    UNSTABLE_PROCESS="$UNSTABLE_PROCESS" UNSTABLE_BUDGET="$UNSTABLE_BUDGET" \
    UNSTABLE_SEED="$((UNSTABLE_SEED_BASE + cycle))" \
    LAUNCH_CMD=scripts/erigon-launch-hoodi-soak.sh \
    DATADIR=/erigon/tmp/erigon-hoodi-soak.continuous \
    scripts/unwind-fresh-sync-then-soak.sh \
    >"$out/soak.log" 2>&1 || rc=$?
  echo "$rc" >"$out/exit-code"
  preserve_consumer_logs "$out"
  preserve_leg_artifacts "$out"

  if [[ "$rc" == "0" ]]; then
    assert_publisher_route_used "$out" || return 2
    assert_publisher_fully_seeded "$out" || return 2
  else
    # Diagnosis for the failing leg: record the publisher's side without
    # changing the leg's own verdict.
    assert_publisher_fully_seeded "$out" || true
  fi

  # Post-check: manifest path MUST have been the actual bootstrap route.
  # Leg M passes --snap.bootstrap-from-preverified=false so the synthetic-
  # preverified seed cannot fire; if the seeding log line appears anyway,
  # the flag wiring is broken and this leg silently degraded to leg P.
  if grep -q "bootstrap-from-preverified: seeding synthetic manifest" "$out/soak.log"; then
    echo "[continuous-soak] FAIL leg M cycle $cycle: preverified bootstrap fired despite --snap.bootstrap-from-preverified=false" | tee -a "$out/verdict.txt"
    return 2
  fi
  return "$rc"
}

leg="$START_LEG"
cycle=1
external_retries=0
while [[ "$CYCLES" == "0" || "$cycle" -le "$CYCLES" ]]; do
  rc=0
  case "$leg" in
    P) run_leg_p "$cycle" || rc=$? ;;
    M) run_leg_m "$cycle" || rc=$? ;;
    *) echo "unknown leg $leg" >&2; exit 1 ;;
  esac
  out="$RUN_DIR/cycle-$(printf '%03d' "$cycle")-leg$leg"
  if [[ "$rc" != "0" ]] && leg_failure_is_external "$out"; then
    record_leg_class "$out" "$rc" external
    if [[ "$external_retries" -lt "$EXTERNAL_RETRY_LIMIT" ]]; then
      external_retries=$((external_retries + 1))
      # The retry re-enters fresh_cycle_dir, which empties the dir, so the
      # attempt that failed has to be moved aside to survive its own retry.
      mv "$out" "$out.external-attempt-$external_retries"
      echo "[continuous-soak] cycle $cycle leg $leg failed on an external dependency — retrying ($external_retries/$EXTERNAL_RETRY_LIMIT), attempt kept at $out.external-attempt-$external_retries" >&2
      continue
    fi
    echo "[continuous-soak] cycle $cycle leg $leg failed on an external dependency $external_retries time(s) — stopping" >&2
    exit "$rc"
  fi
  if [[ "$rc" != "0" ]]; then
    record_leg_class "$out" "$rc" node
    echo "[continuous-soak] cycle $cycle leg $leg FAILED with rc=$rc — stopping" >&2
    exit "$rc"
  fi
  record_leg_class "$out" 0 ok
  external_retries=0
  echo "[continuous-soak] cycle $cycle leg $leg OK"
  leg=$(next_leg "$leg")
  cycle=$((cycle + 1))
done

echo "[continuous-soak] completed $((cycle - 1)) cycles"
