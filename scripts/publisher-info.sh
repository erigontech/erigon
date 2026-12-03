#!/usr/bin/env bash
# publisher-info.sh — print the local publisher's ENR in a form the
# consumer launcher (leg M) can eval. Supports both publisher classes
# (master = minimal, archive = full history):
#
#   eval "$(scripts/publisher-info.sh master)"    # → ENR
#   eval "$(scripts/publisher-info.sh archive)"   # → ARCHIVE_ENR
#
# Trust roots are not a publisher property: consumers pin root identities
# with --snapshot.trust-roots (default "dev").

set -eu

class="${1:-master}"
case "$class" in
  master)
    PUB_HTTP_PORT="${PUB_HTTP_PORT:-19845}"
    PUB_DATADIR="${PUB_DATADIR:-/erigon/tmp/erigon-hoodi-master-publisher}"
    enr_var="ENR"
    ;;
  archive)
    PUB_HTTP_PORT="${PUB_HTTP_PORT:-19945}"
    PUB_DATADIR="${PUB_DATADIR:-/erigon/tmp/erigon-hoodi-archive-publisher}"
    enr_var="ARCHIVE_ENR"
    ;;
  *)
    echo "publisher-info: unknown class $class (expected: master|archive)" >&2
    exit 1
    ;;
esac

resp=$(curl -sS -m 5 -X POST -H "Content-Type: application/json" \
  --data '{"jsonrpc":"2.0","method":"admin_nodeInfo","params":[],"id":1}' \
  "http://127.0.0.1:${PUB_HTTP_PORT}") || {
    echo "publisher-info($class): RPC unreachable on 127.0.0.1:${PUB_HTTP_PORT}" >&2
    exit 1
  }

enr=$(echo "$resp" | jq -r '.result.enr // empty')
[[ -n "$enr" ]] || { echo "publisher-info($class): admin_nodeInfo returned no ENR (response: $resp)" >&2; exit 1; }

printf '%s=%q\n' "$enr_var" "$enr"
