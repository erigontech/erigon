#!/usr/bin/env bash
# fork-root.sh DIR — make sure the fork test's operator root exists under DIR
# and print the anchor a node pins it by (did:scid:vh:1:<scid>@1:<version>).
#
# The root is an identity: DIR/fork-root.seed is its secret, DIR/fork-root.json
# its log. The log is also copied to DIR/identity-logs/<scid>.json so a node
# given --snapshot.identity-logs=DIR/identity-logs resolves the root offline.
# Mint transitions with: mint_fork_transition --root-seed DIR/fork-root.seed
# --root-log DIR/fork-root.json.
set -euo pipefail

DIR="${1:?usage: fork-root.sh DIR}"
INTEGRATION_BIN="${INTEGRATION_BIN:-./build/bin/integration}"
ROOT_CHAIN="${ROOT_CHAIN:-hoodi}"
ROOT_GENESIS_HASH="${ROOT_GENESIS_HASH:-0xbbe312868b376a3001692a646dd2d7d1e4406380dfd86b98aa8a34d1557c971b}"

seed="$DIR/fork-root.seed"
log="$DIR/fork-root.json"
anchor_file="$DIR/fork-root.anchor"
mkdir -p "$DIR/identity-logs"

if [[ ! -s "$anchor_file" ]]; then
  "$INTEGRATION_BIN" mint_snapshot_root --chain="$ROOT_CHAIN" --genesis-hash="$ROOT_GENESIS_HASH" \
    --seed="$seed" --out="$log" >"$anchor_file.tmp"
  mv "$anchor_file.tmp" "$anchor_file"
fi
anchor=$(<"$anchor_file")
id="${anchor#did:scid:vh:1:}"
id="${id%%@*}"
[[ -n "$id" && "$id" != "$anchor" ]] || { echo "fork-root: $anchor_file holds no did:scid anchor" >&2; exit 1; }
cp "$log" "$DIR/identity-logs/$id.json"
echo "$anchor"
