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
# repository of its pull_request and pull_request_target runs; its review-event
# runs have the base repository (id 1) and the fork's branch instead. 106 is at
# another commit, 107 is this job's own run, 108 belongs to a same-repository
# branch, and 201/202/301 to other pull requests.
cat >"$work/runs-page1.json" <<'EOF'
{"workflow_runs":[
 {"id":101,"head_sha":"head","event":"pull_request","head_branch":"feature","status":"completed","conclusion":"action_required","head_repository":{"id":42,"full_name":"renamed/erigon"}},
 {"id":102,"head_sha":"head","event":"pull_request","head_branch":"feature","status":"in_progress","conclusion":null,"head_repository":{"id":42,"full_name":"renamed/erigon"}},
 {"id":103,"head_sha":"head","event":"pull_request","head_branch":"feature","status":"completed","conclusion":"success","head_repository":{"id":42,"full_name":"renamed/erigon"}}
]}
EOF
cat >"$work/runs-page2.json" <<'EOF'
{"workflow_runs":[
 {"id":105,"head_sha":"head","event":"pull_request_review_comment","head_branch":"feature","status":"completed","conclusion":"action_required","head_repository":{"id":1,"full_name":"erigontech/erigon"}},
 {"id":106,"head_sha":"old","event":"pull_request","head_branch":"feature","status":"completed","conclusion":"action_required","head_repository":{"id":42,"full_name":"renamed/erigon"}},
 {"id":107,"head_sha":"head","event":"pull_request_target","head_branch":"feature","status":"in_progress","conclusion":null,"head_repository":{"id":42,"full_name":"renamed/erigon"}},
 {"id":108,"head_sha":"head","event":"pull_request_review","head_branch":"other","status":"in_progress","conclusion":null,"head_repository":{"id":1,"full_name":"erigontech/erigon"}},
 {"id":109,"head_sha":"head","event":"pull_request_review","head_branch":"feature","status":"in_progress","conclusion":null,"head_repository":{"id":1,"full_name":"erigontech/erigon"}},
 {"id":104,"head_sha":"head","event":"pull_request","head_branch":"feature","status":"queued","conclusion":null,"head_repository":{"id":42,"full_name":"renamed/erigon"}},
 {"id":201,"head_sha":"head","event":"pull_request","head_branch":"feature","status":"in_progress","conclusion":null,"head_repository":{"id":1,"full_name":"erigontech/erigon"}},
 {"id":202,"head_sha":"head","event":"pull_request","head_branch":"feature","status":"completed","conclusion":"action_required","head_repository":{"id":1,"full_name":"erigontech/erigon"}},
 {"id":301,"head_sha":"head","event":"pull_request","head_branch":"feature","status":"completed","conclusion":"action_required","head_repository":{"id":7,"full_name":"other/erigon"}}
]}
EOF

# Open pull requests, on two pages: this one (7), one with another branch name
# and one of another fork at another commit.
# FAKE_EXTRA_PULL adds one to the second page.
cat >"$work/pulls-page1.json" <<'EOF'
[{"number":7,"head":{"ref":"feature","sha":"head","repo":{"full_name":"renamed/erigon"}}},
 {"number":8,"head":{"ref":"other","sha":"head","repo":{"full_name":"erigontech/erigon"}}}]
EOF
cat >"$work/pulls-page2.json" <<'EOF'
[{"number":9,"head":{"ref":"feature","sha":"old","repo":{"full_name":"other/erigon"}}}]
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
  *"-X PATCH"*) [ -n "${FAKE_CLOSE_FAIL:-}" ] && exit 1; true ;;
  *"-X DELETE"*) [ -n "${FAKE_DELETE_FAIL:-}" ] && exit 1; true ;;
  *"/force-cancel"*) [ -n "${FAKE_CANCEL_FAIL:-}" ] && exit 1; true ;;
  *"pulls?"*)
    [ -n "${FAKE_PULLS_FAIL:-}" ] && exit 1
    cat "$WORK/pulls-page1.json"
    if [[ " $* " == *" --paginate "* ]]; then
      jq -c --argjson extra "${FAKE_EXTRA_PULL:-null}" '. + ([$extra] - [null])' "$WORK/pulls-page2.json"
    fi ;;
  *"/lock"*) [ -n "${FAKE_LOCK_FAIL:-}" ] && exit 1; true ;;
  *pulls/*) [ -n "${FAKE_STATE_FAIL:-}" ] && exit 1; echo "$FAKE_STATE ${FAKE_LOCKED:-false}" ;;
  "pr comment"*) [ -n "${FAKE_COMMENT_FAIL:-}" ] && exit 1; cat "${@: -1}" >>"$GH_LOG" ;;
esac
EOF
chmod +x "$work/bin/gh"

logfile() { printf '%s/%s.log' "$work" "$(printf '%s' "$1" | tr -c 'A-Za-z0-9._-' '_')"; }
ok() { printf 'ok   - %s\n' "$1"; pass=$((pass + 1)); }
not_ok() { printf 'FAIL - %s\n' "$1"; fail=$((fail + 1)); }

# run_case <name> <want_exit> <want_close_calls> <want_runs> <files> [VAR=value ...]
# <files>: one path per line; a renamed file is "new<TAB>old".
# <want_runs>: the runs a DELETE or cancel was sent for.
run_case() {
  local name="$1" want_exit="$2" want_closed="$3" want_runs="$4" files="$5"
  shift 5
  local log out rc closed runs
  log=$(logfile "$name")
  : >"$log"
  out=$(env PATH="$work/bin:$PATH" WORK="$work" GH_LOG="$log" RUNNER_TEMP="$(mktemp -d "$work/tmp.XXXX")" \
    REPO=erigontech/erigon PR=7 AUTHOR=someone BASE_SHA=base HEAD_SHA=head HEAD_REPO_ID=42 HEAD_REF=feature \
    NOTIFICATION_TEAM=erigontech/notifications FAKE_PERM=read FAKE_STATE=open FAKE_FILES="$files" \
    "$@" bash "$script" 2>&1)
  rc=$?
  closed=$(grep -c -- '-X PATCH repos/erigontech/erigon/pulls/7 -f state=closed' "$log")
  runs=$(grep -oE -- '-X (DELETE|POST) repos/[^ ]*runs/[0-9]+' "$log" | sed -E 's#.*runs/##' | tr '\n' ' ' | sed 's/ $//')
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

closes="101 102 105 109 104"

run_case "author with write access" 0 0 "" '.github/workflows/x.yml\n' FAKE_PERM=write
expect_not "author with write access" '/lock'
run_case "no protected path" 0 0 "" 'cl/foo.go\nREADME.md\n'
expect_not "no protected path" '/lock'

run_case "workflow change" 0 1 "$closes" '.github/workflows/probe.yml\ncl/a.go\n'
expect "workflow change" 'compare/base\.\.\.head'
expect "workflow change" '^gh api repos/erigontech/erigon/pulls\?state=open&per_page=100 --paginate$'
expect "workflow change" '^- `\.github/workflows/probe\.yml`$'
expect "workflow change" '^cc @erigontech/notifications$'
expect "workflow change" 'this pull request is closed and locked automatically'
expect "workflow change" '^gh api -X PUT repos/erigontech/erigon/issues/7/lock -f lock_reason=resolved$'
# Locked before the runs are listed, so that no outsider can start a run after the listing.
lock_at=$(grep -n -- '/lock' "$(logfile "workflow change")" | head -1 | cut -d: -f1)
runs_at=$(grep -n -- 'actions/runs?' "$(logfile "workflow change")" | head -1 | cut -d: -f1)
if [ -n "$lock_at" ] && [ -n "$runs_at" ] && [ "$lock_at" -lt "$runs_at" ]; then
  ok "workflow change: locked before the runs are listed"
else
  not_ok "workflow change: not locked before the runs are listed"
fi
expect "workflow change" '-X POST repos/erigontech/erigon/actions/runs/102/force-cancel$'
expect "workflow change" '-X POST repos/erigontech/erigon/actions/runs/104/force-cancel$'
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
run_case "path that sanitizing would empty" 0 1 "$closes" "$(printf '%0200d' 0 | tr 0 '`')/AGENTS.md\n"
run_case "300 files, the compare limit" 0 1 "$closes" "$(for i in $(seq 1 300); do printf 'cl/f%d.go\\n' "$i"; done)"

run_case "compare API failure" 1 0 "" '' FAKE_COMPARE_FAIL=1
run_case "state API failure" 1 0 "" '.github/workflows/probe.yml\n' FAKE_STATE_FAIL=1
run_case "close failure" 1 1 "" '.github/workflows/probe.yml\n' FAKE_CLOSE_FAIL=1
expect_not "close failure" 'pr comment'
run_case "comment failure is not fatal" 0 1 "$closes" '.github/workflows/probe.yml\n' FAKE_COMMENT_FAIL=1
run_case "runs listing failure after the comment" 1 1 "" '.github/workflows/probe.yml\n' FAKE_RUNS_FAIL=1
expect "runs listing failure after the comment" '^cc @erigontech/notifications$'
run_case "pull request listing failure after the comment" 1 1 "" '.github/workflows/probe.yml\n' FAKE_PULLS_FAIL=1
run_case "delete failure fails the job, other runs still handled" 1 1 "$closes" '.github/workflows/probe.yml\n' FAKE_DELETE_FAIL=1
run_case "cancel failure fails the job, other runs still handled" 1 1 "$closes" '.github/workflows/probe.yml\n' FAKE_CANCEL_FAIL=1
run_case "lock failure fails the job, runs still handled" 1 1 "$closes" '.github/workflows/probe.yml\n' FAKE_LOCK_FAIL=1

run_case "already closed: only cleanup" 0 0 "$closes" '.github/workflows/probe.yml\n' FAKE_STATE=closed
expect_not "already closed: only cleanup" 'pr comment'
expect "already closed: only cleanup" '/issues/7/lock'
run_case "already closed and locked" 0 0 "$closes" '.github/workflows/probe.yml\n' FAKE_STATE=closed FAKE_LOCKED=true
expect_not "already closed and locked" '/lock'
# Another open pull request with the same branch name and commit, from this
# repository or another fork: review-event runs 105 and 109 could be its runs, so
# they stay.
run_case "branch name of an open same-repository pull request" 0 1 "101 102 104" '.github/workflows/probe.yml\n' \
  FAKE_EXTRA_PULL='{"number":10,"head":{"ref":"feature","sha":"head","repo":{"full_name":"erigontech/erigon"}}}'
# A pull request of this repository may have moved on while its review run at
# this commit still runs.
run_case "branch name of a same-repository pull request at another commit" 0 1 "101 102 104" '.github/workflows/probe.yml\n' \
  FAKE_EXTRA_PULL='{"number":13,"head":{"ref":"feature","sha":"new","repo":{"full_name":"erigontech/erigon"}}}'
run_case "branch name of another fork's open pull request" 0 1 "101 102 104" '.github/workflows/probe.yml\n' \
  FAKE_EXTRA_PULL='{"number":11,"head":{"ref":"feature","sha":"head","repo":{"full_name":"other/erigon"}}}'
run_case "branch name of a pull request whose fork was deleted" 0 1 "101 102 104" '.github/workflows/probe.yml\n' \
  FAKE_EXTRA_PULL='{"number":12,"head":{"ref":"feature","sha":"head","repo":null}}'
run_case "no notification team" 0 1 "$closes" '.github/workflows/probe.yml\n' NOTIFICATION_TEAM=
expect_not "no notification team" '^cc '

long=$(for i in $(seq 1 25); do printf '.github/%0300d\\n' "$i"; done)
run_case "long paths" 0 1 "$closes" "$long"
if [ "$(grep -c '^- ' "$(logfile "long paths")")" -eq 20 ] && ! grep -qE '^- .{205,}' "$(logfile "long paths")"; then
  ok "long paths: 20 listed, each cut"
else
  not_ok "long paths: want 20 cut lines"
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
if [ "$(grep -E '^ *(- )?if:' "$workflow")" = '    if: github.event.pull_request.head.repo.full_name != github.repository' ]; then
  ok "workflow: the only condition is the job's fork check"
else
  not_ok "workflow: conditions other than the job's fork check"
fi

# Every input of the script, except the runner's own RUNNER_TEMP, comes from the step env.
inputs=$(sed -n '/^# Inputs (env):/,/^# Test:/p' "$script" | sed -e '$d' -e 's/^# Inputs (env)://' -e 's/^#//' \
  | tr ', ' '\n\n' | grep -E '^[A-Z][A-Z_]*$' | grep -vx RUNNER_TEMP)
for var in $inputs; do
  if grep -qE "^ +$var: " "$workflow"; then ok "workflow: sets $var"; else not_ok "workflow: does not set $var"; fi
done

printf '\n%d passed, %d failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
