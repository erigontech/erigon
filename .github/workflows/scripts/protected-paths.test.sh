#!/usr/bin/env bash
# Test harness for protected-paths.sh and its workflow: runs the script against
# a fake gh and asserts whether the pull request is closed, which workflow runs
# are removed and how the job exits.
# Run: bash .github/workflows/scripts/protected-paths.test.sh
set -uo pipefail

here=$(cd -- "$(dirname -- "$0")" && pwd)
script="$here/protected-paths.sh"
workflow="$here/../protected-paths.yml"
pass=0
fail=0
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# Runs at commit "head" unless noted, on two pages. The fork (id 42) is the head
# repository of its pull_request and pull_request_target runs; review-event runs
# have the base repository (id 1) whichever pull request they belong to. 106 is at
# another commit, 107 is this job's own run and 301 belongs to another fork.
cat >"$work/runs-page1.json" <<'EOF'
{"workflow_runs":[
 {"id":101,"head_sha":"head","event":"pull_request","status":"completed","conclusion":"action_required","head_repository":{"id":42,"full_name":"renamed/erigon"}},
 {"id":102,"head_sha":"head","event":"pull_request","status":"in_progress","conclusion":null,"head_repository":{"id":42,"full_name":"renamed/erigon"}},
 {"id":103,"head_sha":"head","event":"pull_request","status":"completed","conclusion":"success","head_repository":{"id":42,"full_name":"renamed/erigon"}}
]}
EOF
cat >"$work/runs-page2.json" <<'EOF'
{"workflow_runs":[
 {"id":105,"head_sha":"head","event":"pull_request_review_comment","status":"completed","conclusion":"action_required","head_repository":{"id":1,"full_name":"erigontech/erigon"}},
 {"id":106,"head_sha":"old","event":"pull_request","status":"completed","conclusion":"action_required","head_repository":{"id":42,"full_name":"renamed/erigon"}},
 {"id":107,"head_sha":"head","event":"pull_request_target","status":"in_progress","conclusion":null,"head_repository":{"id":42,"full_name":"renamed/erigon"}},
 {"id":108,"head_sha":"head","event":"pull_request_review","status":"action_required","conclusion":null,"head_repository":{"id":1,"full_name":"erigontech/erigon"}},
 {"id":109,"head_sha":"head","event":"pull_request_review","status":"in_progress","conclusion":null,"head_repository":{"id":1,"full_name":"erigontech/erigon"}},
 {"id":104,"head_sha":"head","event":"pull_request","status":"queued","conclusion":null,"head_repository":{"id":42,"full_name":"renamed/erigon"}},
 {"id":301,"head_sha":"head","event":"pull_request","status":"completed","conclusion":"action_required","head_repository":{"id":7,"full_name":"other/erigon"}}
]}
EOF

# Each FAKE_*_FAIL variable makes one kind of call fail. Later pages are returned
# only with --paginate.
mkdir -p "$work/bin"
cat >"$work/bin/gh" <<'EOF'
#!/usr/bin/env bash
echo "gh $*" >>"$GH_LOG"
case "$*" in
  *collaborators/*/permission*) echo "$FAKE_PERM" ;;
  *compare/*)
    [ -n "${FAKE_COMPARE_FAIL:-}" ] && exit 1
    printf '%b' "$FAKE_FILES" | jq -R -s '{files: [split("\n")[] | select(. != "")
      | split("\t") | {filename: .[0]} + (if .[1] then {previous_filename: .[1]} else {} end)]}' ;;
  *"actions/runs?"*)
    [ -n "${FAKE_RUNS_FAIL:-}" ] && exit 1
    # Cleanup must not start while pages are still read, so the list must not
    # be streamed into the loop.
    [ -p /dev/stdout ] && echo "RUNS-PIPED" >>"$GH_LOG"
    # Apply the query's head_sha and event filters, as the API does.
    sha=$(sed -nE 's/.*[?&]head_sha=([^&]*).*/\1/p' <<<"$*")
    event=$(sed -nE 's/.*[?&]event=([^&]*).*/\1/p' <<<"$*")
    pages="$WORK/runs-page1.json"
    [[ " $* " == *" --paginate "* ]] && pages="$pages $WORK/runs-page2.json"
    for page in $pages; do
      jq -c --arg sha "$sha" --arg event "$event" '.workflow_runs |= map(select(
        ($sha == "" or .head_sha == $sha) and ($event == "" or .event == $event)))' "$page"
    done ;;
  *"pr comment"*) [ -n "${FAKE_COMMENT_FAIL:-}" ] && exit 1; true ;;
  *"-X PATCH"*) [ -n "${FAKE_CLOSE_FAIL:-}" ] && exit 1; true ;;
  *"-X DELETE"*) [ -n "${FAKE_DELETE_FAIL:-}" ] && exit 1; true ;;
  *"/force-cancel"*) [ -n "${FAKE_CANCEL_FAIL:-}" ] && exit 1; true ;;
  *"/lock"*) [ -n "${FAKE_LOCK_FAIL:-}" ] && exit 1; true ;;
  *pulls/*) [ -n "${FAKE_STATE_FAIL:-}" ] && exit 1; echo "$FAKE_STATE ${FAKE_LOCKED:-false}" ;;
esac
EOF
cat >"$work/bin/sleep" <<'EOF'
#!/usr/bin/env bash
echo "sleep $*" >>"$GH_LOG"
EOF
cat >"$work/bin/jq" <<'EOF'
#!/usr/bin/env bash
[[ -n "${FAKE_SUMMARY_FAIL:-}" && "$*" == *@html* ]] && exit 5
exec "$REAL_JQ" "$@"
EOF
REAL_JQ=$(command -v jq)
export REAL_JQ
chmod +x "$work/bin/gh" "$work/bin/sleep" "$work/bin/jq"

logfile() { printf '%s/%s.log' "$work" "$(printf '%s' "$1" | tr -c 'A-Za-z0-9._-' '_')"; }
ok() { printf 'ok   - %s\n' "$1"; pass=$((pass + 1)); }
not_ok() { printf 'FAIL - %s\n' "$1"; fail=$((fail + 1)); }

# run_case <name> <want_exit> <want_close_calls> <want_runs> <files> [VAR=value ...]
# <files>: one path per line; a renamed file is "new<TAB>old".
# <want_runs>: "<id>:delete" or "<id>:<POST action>" for each run handled.
run_case() {
  local name="$1" want_exit="$2" want_closed="$3" want_runs="$4" files="$5"
  shift 5
  local log out rc closed runs
  log=$(logfile "$name")
  : >"$log"
  out=$(env PATH="$work/bin:$PATH" WORK="$work" GH_LOG="$log" RUNNER_TEMP="$(mktemp -d "$work/tmp.XXXX")" \
    REPO=erigontech/erigon PR=7 AUTHOR=someone BASE_SHA=base HEAD_SHA=head HEAD_REPO_ID=42 \
    GITHUB_STEP_SUMMARY="$log.summary" GITHUB_OUTPUT="$log" FAKE_PERM=read FAKE_STATE=open FAKE_FILES="$files" \
    "$@" bash "$script" 2>&1)
  rc=$?
  printf '%s\n' "$out" >"$log.stdout"
  closed=$(grep -c -- '-X PATCH repos/erigontech/erigon/pulls/7 -f state=closed' "$log")
  runs=$(grep -oE -- '-X (DELETE|POST) repos/[^ ]*runs/[0-9]+(/[a-z-]+)?' "$log" \
    | sed -E 's#^-X DELETE .*runs/([0-9]+)$#\1:delete#; s#^-X POST .*runs/([0-9]+)/#\1:#' | tr '\n' ' ' | sed 's/ $//')
  if [ "$rc" -eq "$want_exit" ] && [ "$closed" -eq "$want_closed" ] && [ "$runs" = "$want_runs" ]; then
    ok "$name"
  else
    not_ok "$name: want exit=$want_exit closed=$want_closed runs=[$want_runs], got exit=$rc closed=$closed runs=[$runs]"
    printf '%s\n' "$out" | sed 's/^/       | /'
  fi
}

# expect <name> <grep -E pattern>: the gh log of case <name> matches.
expect() {
  if grep -qE -- "$2" "$(logfile "$1")"; then ok "$1: log has $2"; else not_ok "$1: log lacks $2"; fi
}

# expect_not <name> <grep -E pattern>: the gh log of case <name> does not match.
expect_not() {
  if grep -qE -- "$2" "$(logfile "$1")"; then not_ok "$1: log has $2"; else ok "$1: log lacks $2"; fi
}

closes="101:delete 102:force-cancel 105:delete 108:delete 104:force-cancel"

run_case "author with write access" 0 0 "" '.github/workflows/x.yml\n' FAKE_PERM=write
expect_not "author with write access" '/lock'
run_case "no protected path" 0 0 "" 'cl/foo.go\nREADME.md\n'
expect_not "no protected path" '/lock'

run_case "workflow change" 0 1 "$closes" '.github/workflows/probe.yml\ncl/a.go\n'
expect "workflow change" 'compare/base\.\.\.head'
expect "workflow change" '^notify=true$'
expect "workflow change" 'pr comment .*without changes to protected files'
expect_not "author with write access" '^notify='
expect_not "no protected path" '^notify='
expect "workflow change" '^gh api -X PUT repos/erigontech/erigon/issues/7/lock -f lock_reason=resolved$'
order=$(grep -oE -- '/lock|-X PATCH|^sleep [0-9]+$|actions/runs\?' "$(logfile "workflow change")" | tr '\n' ' ')
if [ "$order" = "/lock -X PATCH sleep 30 actions/runs? " ]; then
  ok "workflow change: lock, close, wait, list the runs"
else
  not_ok "workflow change: order is $order"
fi
expect_not "workflow change" 'RUNS-PIPED'

# Every protected name, in a sub-directory, so that removing a pattern or making
# it root-only fails a case.
for path in \
  sub/.github/x.yml sub/.agents/skills/s/SKILL.md sub/.claude/settings.json sub/.codex/config.toml \
  sub/.cursor/rules/r.mdc sub/.gemini/settings.json sub/.vscode/tasks.json sub/.devcontainer/devcontainer.json \
  sub/.devcontainer.json sub/agents.md sub/AGENTS.override.md sub/CLAUDE.md sub/CLAUDE.local.md \
  sub/GEMINI.md sub/.cursorrules sub/.mcp.json sub/CODEOWNERS SECURITY.md .gitmodules; do
  run_case "protected: $path" 0 1 "$closes" "$path\n"
done
run_case "rename out of a protected path" 0 1 "$closes" 'tools/x.yml\t.github/workflows/x.yml\n'
run_case "symlink named like a protected directory" 0 1 "$closes" '.vscode\neditor/settings.json\n'
run_case "look-alike paths" 0 0 "" 'docs/github/x.md\nmy.github/x\nagents.md.bak\nfoo/CODEOWNERS.txt\ndocs/SECURITY.md\nsub/.gitmodules\n.githubx/y\n.vscode-old/a\n'
run_case "300 files, the compare limit" 0 1 "$closes" "$(for i in $(seq 1 300); do printf 'cl/f%d.go\\n' "$i"; done)"
expect "300 files, the compare limit" 'pr comment .*split it into smaller pull requests'
expect_not "300 files, the compare limit" 'without changes to protected files'

run_case "compare API failure" 1 0 "" '' FAKE_COMPARE_FAIL=1
run_case "state API failure" 1 1 "$closes" '.github/workflows/probe.yml\n' FAKE_STATE_FAIL=1
run_case "close failure" 1 1 "$closes" '.github/workflows/probe.yml\n' FAKE_CLOSE_FAIL=1
expect "state API failure" '/issues/7/lock'
run_case "comment failure" 0 1 "$closes" '.github/workflows/probe.yml\n' FAKE_COMMENT_FAIL=1
expect "comment failure" 'pr comment'
expect "comment failure" '^notify=true$'
for failure in "GITHUB_STEP_SUMMARY=$work/missing/summary" FAKE_SUMMARY_FAIL=1; do
  name="summary failure: ${failure%%=*}"
  run_case "$name" 0 1 "$closes" '.github/workflows/probe.yml\n' "$failure"
  expect "$name" '^notify=true$'
  if grep -q '^::warning::Could not write protected paths summary$' "$(logfile "$name").stdout"; then
    ok "$name: warns"
  else
    not_ok "$name: no warning"
  fi
done
run_case "runs listing failure" 1 1 "" '.github/workflows/probe.yml\n' FAKE_RUNS_FAIL=1
run_case "delete failure fails the job, other runs still handled" 1 1 "$closes" '.github/workflows/probe.yml\n' FAKE_DELETE_FAIL=1
run_case "cancel failure fails the job, other runs still handled" 1 1 "$closes" '.github/workflows/probe.yml\n' FAKE_CANCEL_FAIL=1
run_case "lock failure fails the job, runs still handled" 1 1 "$closes" '.github/workflows/probe.yml\n' FAKE_LOCK_FAIL=1

run_case "already closed: only cleanup" 0 0 "$closes" '.github/workflows/probe.yml\n' FAKE_STATE=closed
expect_not "already closed: only cleanup" 'pr comment'
expect "already closed: only cleanup" '/issues/7/lock'
run_case "already closed and locked" 0 0 "$closes" '.github/workflows/probe.yml\n' FAKE_STATE=closed FAKE_LOCKED=true
expect_not "already closed and locked" '/lock'
expect_not "already closed: only cleanup" '^notify='
expect_not "already closed and locked" '^notify='
run_case "untrusted path" 0 1 "$closes" '.github/<tag>@everyone.yml\n'
log=$(logfile "untrusted path")
if grep -qF '.github/&lt;tag&gt;' "$log.summary" && ! grep -Eq '<tag>|@everyone' "$log" "$log.stdout" "$log.summary"; then
  ok "only escaped paths reach the summary"
else
  not_ok "untrusted path handling"
fi

# Run the actual workflow step against a fake sender, with no network access.
awk '/- name: Send protected paths notification/{step=1; next}
     /^      - /{step=0}
     step && /run: \|/{body=1; next}
     step && body{sub(/^          /,""); print}' "$workflow" >"$work/notify.sh"
# Like curl, the sender reports an HTTP error (exit 22) only when -f is set.
cat >"$work/bin/curl" <<'EOF'
#!/usr/bin/env bash
fail_flag=
while [ "$#" -gt 0 ]; do
  case "$1" in
    --fail|--fail-with-body|-f*|-[!-]*f*) fail_flag=1 ;;
    -d) printf '%s' "$2" >"$WORK/payload"; shift ;;
    https://*) echo "$1" >"$WORK/url" ;;
  esac
  shift
done
[ "$CURL_EXIT" = 22 ] && [ -z "$fail_flag" ] && exit 0
exit "$CURL_EXIT"
EOF
chmod +x "$work/bin/curl"
notify() {
  : >"$work/url"
  : >"$work/payload"
  PATH="$work/bin:$PATH" WORK="$work" PR_URL=https://example.invalid/pr RUN_URL=https://example.invalid/run \
    STATUS="$1" DISCORD_WEBHOOK="$2" CURL_EXIT="$3" bash -e "$work/notify.sh"
}
for status in success failure; do
  url=https://example.invalid/send
  expected="$url?wait=true"
  title="closed and locked"
  if [ "$status" = failure ]; then
    url="$url?thread_id=1&wait=false"
    expected="https://example.invalid/send?thread_id=1&wait=true"
    title="check failed"
  fi
  if notify "$status" "$url" 0 && [ "$(cat "$work/url")" = "$expected" ] &&
      jq -e --arg title "$title" '.content | contains($title) and endswith("\nPull request: https://example.invalid/pr\nRun: https://example.invalid/run")' "$work/payload" >/dev/null; then
    ok "notification: $status"
  else
    not_ok "notification: $status"
  fi
done
if notify success "" 1 >/dev/null && [ ! -s "$work/url" ]; then ok "missing webhook"; else not_ok "missing webhook"; fi
for code in 7 22; do
  if notify success https://example.invalid/send "$code" >/dev/null; then
    not_ok "send failure: curl exit $code"
  else
    ok "send failure: curl exit $code"
  fi
done
want_env='          DISCORD_WEBHOOK: ${{ secrets.DISCORD_WEBHOOK }}
          PR_URL: ${{ github.server_url }}/${{ github.repository }}/pull/${{ github.event.pull_request.number }}
          RUN_URL: ${{ github.server_url }}/${{ github.repository }}/actions/runs/${{ github.run_id }}
          STATUS: ${{ job.status }}'
got_env=$(sed -n '/- name: Send protected paths notification/,/run: |/p' "$workflow" \
  | sed -n '/^        env:$/,/^        run:/p' | sed '1d;$d')
if [ "$got_env" = "$want_env" ]; then
  ok "workflow: notification inputs"
else
  not_ok "workflow: notification inputs are"$'\n'"$got_env"
fi

# The workflow must run with a base-branch token on each pull request event type
# that can start runs of a closed pull request, and only for pull requests from forks.
want_on='on:
  pull_request_target:
    types:
      - opened
      - reopened
      - synchronize
      - edited
      - closed'
got_on=$(sed -n '/^on:/,/^[^ o]/p' "$workflow" | sed -e 's/ *#.*//' -e '/^[^ o]/d' -e '/^$/d')
if [ "$got_on" = "$want_on" ]; then ok "workflow: triggers"; else not_ok "workflow: triggers are"$'\n'"$got_on"; fi
want_if="    if: github.event.pull_request.head.repo.full_name != github.repository
        if: failure() || steps.protect.outputs.notify == 'true'"
if [ "$(grep -E '^ *(- )?if:' "$workflow")" = "$want_if" ]; then
  ok "workflow: fork check and notification gate"
else
  not_ok "workflow: unexpected conditions"
fi

# Every input of the script, except runner-provided variables, comes from the step env.
inputs=$(sed -n '/^# Inputs (env):/,/^# Test:/p' "$script" | sed -e '$d' -e 's/^# Inputs (env)://' -e 's/^#//' \
  | tr ', ' '\n' | grep -E '^[A-Z][A-Z_]*$' | grep -Ev '^(RUNNER_TEMP|GITHUB_OUTPUT|GITHUB_STEP_SUMMARY)$')
for var in $inputs; do
  if grep -qE "^ +$var: " "$workflow"; then ok "workflow: sets $var"; else not_ok "workflow: does not set $var"; fi
done

printf '\n%d passed, %d failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
