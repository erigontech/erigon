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
#   KEY...    optional manifest keys; default = all keys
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
	| map(select(($keys | length) == 0 or (.key as $k | $keys | index($k))))
	| .[]
	| "\(.key)\t\(.value.url)\t\(.value.sha256)"
' "$manifest" | tr -d '\r'); then
	echo "test-fixtures: failed to parse manifest $manifest" >&2
	exit 1
fi
if [[ -z "$manifest_entries" ]] && (( ${#keys[@]} > 0 )); then
	echo "test-fixtures: no manifest entries matched keys: ${keys[*]}" >&2
	exit 1
fi

# Clean up the in-progress iteration's tmp paths on any exit (including
# Ctrl-C / SIGTERM) so a leftover .tmp doesn't accumulate across runs.
tar_path=""
out_dir=""
# Concurrent runs use isolated .tmp.$$ staging directories, so the trap
# can only clean up paths the shell has assigned. Each iteration's $tmp is
# removed via the mv or by the next iteration's rm -rf $tmp.
trap 'rm -f "${tar_path}.tmp" 2>/dev/null' EXIT

# ensure_tarball NAME URL WANT: download & verify $tar_path unless it already
# matches WANT.
ensure_tarball() {
	if [[ -f "$tar_path" ]] && [[ "$(sha256 "$tar_path")" == "$3" ]]; then
		echo "$1: tarball cached (sha256 ${3:0:12})"
		return 0
	fi
	echo "$1: downloading from $2"
	# Ride out transient upstream 5xx (release CDN) with exponential backoff over a 5-min window.
	curl -fsSL --retry 10 --retry-all-errors --retry-delay 0 \
		--retry-max-time 300 --connect-timeout 30 \
		-o "$tar_path.tmp" "$2"
	local got
	got=$(sha256 "$tar_path.tmp")
	if [[ "$got" != "$3" ]]; then
		rm -f "$tar_path.tmp"
		echo "test-fixtures: $1: sha256 mismatch — want $3 got $got" >&2
		exit 1
	fi
	mv "$tar_path.tmp" "$tar_path"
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

	# Check sentinel again (another process may have extracted while we downloaded)
	if [[ -f "$sentinel" ]] && [[ "$(cat "$sentinel")" == "$want" ]]; then
		echo "$name: cached (sha256 ${want:0:12})"
		continue
	fi

	# Acquire lock with mkdir (atomic operation)
	lock_dir="$out_dir.lock"
	if mkdir "$lock_dir" 2>/dev/null; then
		# We hold the lock, extract
		tmp="$out_dir.tmp.$$"
		trap "rm -rf '$lock_dir' '$tmp' 2>/dev/null" EXIT
		echo "$name: extracting"
		rm -rf "$tmp" "$out_dir"
		mkdir -p "$tmp"
		tar --no-same-owner --no-same-permissions -xzf "$tar_path" -C "$tmp"
		echo "$want" > "$tmp/.sha256"
		mv "$tmp" "$out_dir"
		rmdir "$lock_dir"
		trap 'rm -f "${tar_path}.tmp" 2>/dev/null' EXIT
		echo "$name: ok"
	else
		# Another process holds the lock, wait for it
		echo "$name: waiting for concurrent extraction"
		for i in {1..120}; do
			[[ -d "$lock_dir" ]] || break
			sleep 0.5
		done
		if [[ -f "$sentinel" ]] && [[ "$(cat "$sentinel")" == "$want" ]]; then
			echo "$name: ok (extracted by another process)"
		else
			echo "$name: extraction failed or timed out" >&2
			exit 1
		fi
	fi
done <<< "$manifest_entries"
