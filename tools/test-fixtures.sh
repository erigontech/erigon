#!/usr/bin/env bash
# test-fixtures: download, verify, and extract pinned test fixture tarballs.
#
# For each entry KEY in the manifest, ensures:
#   CACHE_DIR/KEY.tar.gz   downloaded & sha256-verified against the manifest
#   CACHE_DIR/KEY/         extracted contents
#   CACHE_DIR/KEY/.sha256  sentinel file recording the verified sha256
#
# Re-running is a no-op when the sentinel already matches. Tarballs are kept
# alongside the extracted dirs so re-extraction (after `make clean` or a
# manual rm of CACHE_DIR/KEY/) doesn't re-download. The trade-off is roughly
# 2x local disk usage vs. extracted-only; CI caches only *.tar.gz to stay
# under cache budget and re-extracts on each run.
#
# Usage: tools/test-fixtures.sh [--download-only] [MANIFEST [CACHE_DIR [KEY...]]]
#   --download-only   download & sha256-verify the tarballs, skip extraction
#   MANIFEST defaults to test-fixtures.json
#   CACHE_DIR defaults to test-fixtures-cache
#   KEY...    optional manifest keys; default excludes opt-in entries
set -euo pipefail

download_only=false
if [[ "${1:-}" == "--download-only" ]]; then
	download_only=true
	shift
fi

manifest="${1:-test-fixtures.json}"
cache="${2:-test-fixtures-cache}"
keys=("${@:3}")

for tool in jq curl tar; do
	command -v "$tool" >/dev/null 2>&1 || { echo "test-fixtures: $tool not found in PATH" >&2; exit 1; }
done
if ! command -v sha256sum >/dev/null 2>&1 && ! command -v shasum >/dev/null 2>&1; then
	echo "test-fixtures: neither sha256sum nor shasum found in PATH" >&2
	exit 1
fi

sha256() {
	if command -v sha256sum >/dev/null 2>&1; then
		sha256sum "$1" | awk '{print $1}'
	else
		shasum -a 256 "$1" | awk '{print $1}'
	fi
}

mkdir -p "$cache"

# Read & parse the manifest up-front so jq errors abort the script (process
# substitution would mask them under `set -e`).
if (( ${#keys[@]} == 0 )); then
	keys_json='[]'
else
	keys_json=$(printf '%s\n' "${keys[@]}" | jq -R . | jq -s .)
fi
if ! manifest_entries=$(jq -r --argjson keys "$keys_json" '
	to_entries
	| sort_by(.key)
	| .[]
	| select(if ($keys | length) == 0 then .value.opt_in != true else .key as $k | $keys | index($k) end)
	| "\(.key)\t\(.value.url)\t\(.value.sha256)"
' "$manifest" | tr -d '\r'); then
	echo "test-fixtures: failed to parse manifest $manifest" >&2
	exit 1
fi
if [[ -z "$manifest_entries" ]]; then
	(( ${#keys[@]} > 0 )) || exit 0
	echo "test-fixtures: no manifest entries matched keys: ${keys[*]}" >&2
	exit 1
fi

# Clean up the in-progress iteration's tmp paths and lock on any exit (including
# Ctrl-C / SIGTERM) so a leftover .tmp doesn't accumulate across runs.
tar_path=""
out_dir=""
tmp=""
lock_dir=""
cleanup() {
	[[ -z "$tmp" ]] || rm -rf "$tmp" 2>/dev/null || true
	rm -f "${tar_path}.tmp.$$" 2>/dev/null || true
	[[ -z "$lock_dir" ]] || release_lock
}
trap cleanup EXIT

# ensure_tarball NAME URL WANT: download & verify $tar_path unless it already
# matches WANT.
ensure_tarball() {
	if [[ -f "$tar_path" ]] && [[ "$(sha256 "$tar_path")" == "$3" ]]; then
		echo "$1: tarball cached (sha256 ${3:0:12})"
		return 0
	fi
	echo "$1: downloading from $2"
	# Ride out transient upstream 5xx (release CDN) with exponential backoff over a 5-min window.
	local curl_args=(-fsSL --retry 10 --retry-all-errors --retry-delay 0
		--retry-max-time 300 --connect-timeout 30 -o "$tar_path.tmp.$$" "$2")
	if [[ "$2" == https://api.github.com/* ]]; then
		(
			set +x
			: "${GITHUB_TOKEN:?test-fixtures: $1: set GITHUB_TOKEN to download from api.github.com}"
			if [[ "$GITHUB_TOKEN" == *[[:cntrl:]\"\\]* ]]; then
				echo "test-fixtures: $1: invalid GITHUB_TOKEN" >&2
				exit 1
			fi
			printf 'header = "Authorization: Bearer %s"\n' "$GITHUB_TOKEN" | curl -q --config - "${curl_args[@]}"
		)
	else
		curl "${curl_args[@]}"
	fi
	local got
	got=$(sha256 "$tar_path.tmp.$$")
	if [[ "$got" != "$3" ]]; then
		rm -f "$tar_path.tmp.$$"
		echo "test-fixtures: $1: sha256 mismatch — want $3 got $got" >&2
		exit 1
	fi
	mv "$tar_path.tmp.$$" "$tar_path"
}

# acquire_lock NAME DIR: take the lock DIR that runs hold while they extract one key. The owner
# registers as DIR/<pid>, so a waiter can tell that the owner died (even by SIGKILL) and clear the
# lock. Only the waiter that removes the dead owner's entry clears the lock, so a waiter with an
# old view cannot remove the lock of a newer owner. An empty lock is never removed, because its
# owner may not have registered yet; a waiter that sees it for too long fails and names the lock.
# Liveness is checked with kill -0: the cache must not be shared between users or containers, and
# a reused pid makes a waiter wait for up to an hour.
acquire_lock() {
	local name=$1 dir=$2 owner live=0 idle=0
	until mkdir "$dir" 2>/dev/null && mkdir "$dir/$$" 2>/dev/null; do
		owner=$(ls -A "$dir" 2>/dev/null || true)
		if [[ -n "$owner" && "$owner" != "$$" ]] && kill -0 "$owner" 2>/dev/null; then
			idle=0
			(( live > 0 )) || echo "$name: waiting for pid $owner, which holds $dir"
			live=$((live + 1))
		else
			idle=$((idle + 1))
			if [[ -n "$owner" ]]; then
				rmdir "$dir/$owner" 2>/dev/null && rmdir "$dir" 2>/dev/null || true
			fi
		fi
		if (( live > 7200 || idle > 40 )); then
			echo "test-fixtures: $name: cannot take the lock $dir; if no other test-fixtures.sh is running, remove it and run again" >&2
			exit 1
		fi
		sleep 0.5
	done
	lock_dir=$dir
}

release_lock() {
	rmdir "$lock_dir/$$" "$lock_dir" 2>/dev/null || true
	lock_dir=""
	tmp=""
}

while IFS=$'\t' read -r name url want; do
	tar_path="$cache/${name}.tar.gz"
	out_dir="$cache/${name}"
	sentinel="$out_dir/.sha256"

	if [[ "$download_only" == true ]]; then
		ensure_tarball "$name" "$url" "$want"
		continue
	fi

	if [[ -f "$sentinel" ]] && [[ "$(cat "$sentinel")" == "$want" ]]; then
		echo "$name: cached (sha256 ${want:0:12})"
		continue
	fi

	ensure_tarball "$name" "$url" "$want"

	acquire_lock "$name" "$out_dir.lock"
	# Another process may have finished extracting while this one waited.
	if [[ -f "$sentinel" ]] && [[ "$(cat "$sentinel")" == "$want" ]]; then
		release_lock
		echo "$name: cached (sha256 ${want:0:12})"
		continue
	fi
	tmp="$out_dir.tmp.$$"
	echo "$name: extracting"
	# Only the lock owner creates staging directories, so any other one is left by a dead run.
	rm -rf "$out_dir".tmp* 2>/dev/null || true
	rm -rf "$out_dir"
	mkdir -p "$tmp"
	tar --no-same-owner --no-same-permissions -xzf "$tar_path" -C "$tmp"
	echo "$want" > "$tmp/.sha256"
	mv "$tmp" "$out_dir"
	release_lock
	echo "$name: ok"
done <<< "$manifest_entries"
