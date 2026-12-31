#!/usr/bin/env bash
# Tests for consumer-restart.sh against a stand-in node. Run directly; exits
# non-zero on failure. The stand-in answers eth_blockNumber from a file, so the
# stop / relaunch / recover path is exercised without erigon.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")" || exit 1
# shellcheck source=scripts/lib/consumer-restart.sh
source ./consumer-restart.sh

PORT="${PORT:-18777}"
CONSUMER_POLL_SEC="${CONSUMER_POLL_SEC:-2}"
TMP=$(mktemp -d /tmp/consumer-restart-test-XXXXXX)
trap 'consumer_stop hard >/dev/null 2>&1; rm -rf "$TMP"' EXIT

RPC="http://127.0.0.1:$PORT"
LOG="$TMP/node.log"
DATADIR="$TMP/datadir"
CONSUMER_PID_FILE="$TMP/node.pid"
LAUNCH_CMD="$TMP/launch.sh"
HEAD_FILE="$TMP/head"
mkdir -p "$DATADIR/chaindata"
echo 100 >"$HEAD_FILE"

cat >"$TMP/node.py" <<'PYEOF'
import os, sys
from http.server import BaseHTTPRequestHandler, HTTPServer

head_file = os.environ["HEAD_FILE"]

class H(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        with open(head_file) as f:
            head = int(f.read().strip())
        body = b'{"jsonrpc":"2.0","id":1,"result":"%s"}' % hex(head).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *a):
        pass

HTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
PYEOF

cat >"$LAUNCH_CMD" <<LAUNCHEOF
#!/usr/bin/env bash
export HEAD_FILE="$HEAD_FILE"
exec python3 "$TMP/node.py" "$PORT" >>"$TMP/node-stdout.log" 2>&1
LAUNCHEOF
chmod +x "$LAUNCH_CMD"

fails=0
check() {
    local want="$1" got="$2" what="$3"
    if [[ "$want" != "$got" ]]; then
        echo "FAIL: $what — want [$want], got [$got]"
        fails=$((fails + 1))
    fi
}
wait_rpc_up() {
    local end=$(($(date +%s) + 30)) r
    while [[ $(date +%s) -lt $end ]]; do
        r=$(consumer_rpc_head)
        [[ -n "$r" && "$r" != "null" ]] && return 0
        sleep 1
    done
    return 1
}

# A relaunch has to publish the pid it started, or the driver's exit trap stops
# protecting the datadir.
consumer_relaunch >/dev/null
check 0 "$?" "relaunch returns 0"
pid=$(consumer_pid_read)
check 1 "$(kill -0 "$pid" 2>/dev/null && echo 1 || echo 0)" "relaunched pid is alive"
check 1 "$(wait_rpc_up && echo 1 || echo 0)" "stand-in answers RPC"
check "0x64" "$(consumer_rpc_head)" "head reads back"

# Already at the floor: the poll must not wait for a tick it will never see.
consumer_wait_head_above 100 30 "at-floor" >/dev/null
check 0 "$?" "head already at floor recovers at once"

# A graceful stop releases the port, which is what the next start needs.
consumer_stop graceful >/dev/null
check 0 "$?" "graceful stop returns 0"
check 0 "$(kill -0 "$pid" 2>/dev/null && echo 1 || echo 0)" "graceful stop ended the process"
consumer_wait_rpc_down 30 >/dev/null
check 0 "$?" "RPC is down after a graceful stop"

# SIGKILL is the point of the hard mode — it is what a crash mid-unwind is.
consumer_relaunch >/dev/null
wait_rpc_up || { echo "FAIL: stand-in did not come back"; fails=$((fails + 1)); }
pid=$(consumer_pid_read)
consumer_stop hard >/dev/null
check 0 "$?" "hard stop returns 0"
check 0 "$(kill -0 "$pid" 2>/dev/null && echo 1 || echo 0)" "hard stop ended the process"

# Stopping what is already stopped is how a leg recovers from a crash it did
# not cause, so it is not an error.
consumer_stop graceful >/dev/null
check 0 "$?" "stopping an absent node is not an error"

# A node that is gone is a verdict, not a stall: the wait returns rather than
# burning the deadline.
start=$(date +%s)
consumer_wait_head_above 999999 300 "dead-node" >/dev/null
check 1 "$?" "wait fails when the node is gone"
elapsed=$(($(date +%s) - start))
if [[ $elapsed -ge 60 ]]; then
    echo "FAIL: wait on a dead node took ${elapsed}s — it burned the deadline"
    fails=$((fails + 1))
fi

# Recovery that arrives late still counts.
echo 100 >"$HEAD_FILE"
consumer_relaunch >/dev/null
wait_rpc_up || { echo "FAIL: stand-in did not come back"; fails=$((fails + 1)); }
( sleep 4; echo 500 >"$HEAD_FILE" ) &
bumper=$!
consumer_wait_head_above 500 120 "late-recovery" >/dev/null
check 0 "$?" "a head that climbs to the floor recovers"
wait "$bumper" 2>/dev/null || true
consumer_stop hard >/dev/null

if [[ $fails -ne 0 ]]; then
    echo "$fails check(s) failed"
    exit 1
fi
echo "all consumer-restart checks passed"
