#!/usr/bin/env bash
# Test harness for protected-paths.sh: runs it against a fake gh and asserts
# whether the pull request is closed and which workflow runs are removed.
# Run: bash .github/workflows/scripts/protected-paths.test.sh
set -uo pipefail

here=$(cd -- "$(dirname -- "$0")" && pwd)
script="$here/protected-paths.sh"
pass=0
fail=0
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# Runs at the head commit: the fork's own (id 42), the base repository's and
# another fork's. Two pages, so cleanup must wait for the whole list.
cat >"$work/runs-page1.json" <<'EOF'
{"workflow_runs":[
 {"id":101,"status":"completed","conclusion":"action_required","head_repository":{"id":42,"full_name":"renamed/erigon"}},
 {"id":102,"status":"in_progress","conclusion":null,"head_repository":{"id":42,"full_name":"renamed/erigon"}},
 {"id":103,"status":"completed","conclusion":"success","head_repository":{"id":42,"full_name":"renamed/erigon"}}
]}
EOF
cat >"$work/runs-page2.json" <<'EOF'
{"workflow_runs":[
 {"id":104,"status":"queued","conclusion":null,"head_repository":{"id":42,"full_name":"renamed/erigon"}},
 {"id":201,"status":"in_progress","conclusion":null,"head_repository":{"id":1,"full_name":"erigontech/erigon"}},
 {"id":202,"status":"completed","conclusion":"action_required","head_repository":{"id":1,"full_name":"erigontech/erigon"}},
 {"id":301,"status":"completed","conclusion":"action_required","head_repository":{"id":7,"full_name":"other/erigon"}}
]}
EOF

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
    cat "$WORK/runs-page1.json"; echo "RUNS-PAGE2" >>"$GH_LOG"; cat "$WORK/runs-page2.json" ;;
  *"-X PATCH"*) ;;
  *pulls/*) [ -n "${FAKE_STATE_FAIL:-}" ] && exit 1; echo "$FAKE_STATE" ;;
  "pr comment"*) [ -n "${FAKE_COMMENT_FAIL:-}" ] && exit 1; cat "${@: -1}" >>"$GH_LOG" ;;
esac
EOF
chmod +x "$work/bin/gh"

# run_case <name> <want_exit> <want_closed 0|1> <want_runs> <files> [VAR=value ...]
# <files>: one path per line; a renamed file is "new<TAB>old".
run_case() {
  local name="$1" want_exit="$2" want_closed="$3" want_runs="$4" files="$5"
  shift 5
  local log="$work/$name.log" out rc closed runs
  : >"$log"
  out=$(env PATH="$work/bin:$PATH" WORK="$work" GH_LOG="$log" RUNNER_TEMP="$(mktemp -d "$work/tmp.XXXX")" \
    REPO=erigontech/erigon PR=7 AUTHOR=someone BASE_SHA=base HEAD_SHA=head HEAD_REPO_ID=42 \
    NOTIFICATION_TEAM=erigontech/notifications FAKE_PERM=read FAKE_STATE=open FAKE_FILES="$files" \
    "$@" bash "$script" 2>&1)
  rc=$?
  closed=$(grep -c -- '-X PATCH repos/erigontech/erigon/pulls/7 -f state=closed' "$log")
  runs=$(grep -oE -- '-X (DELETE|POST) repos/[^ ]*runs/[0-9]+' "$log" | sed -E 's#.*runs/##' | tr '\n' ' ' | sed 's/ $//')
  if [ "$rc" -eq "$want_exit" ] && [ "$closed" -eq "$want_closed" ] && [ "$runs" = "$want_runs" ]; then
    printf 'ok   - %s\n' "$name"
    pass=$((pass + 1))
  else
    printf 'FAIL - %s: want exit=%s closed=%s runs=[%s], got exit=%s closed=%s runs=[%s]\n' \
      "$name" "$want_exit" "$want_closed" "$want_runs" "$rc" "$closed" "$runs"
    printf '%s\n' "$out" | sed 's/^/       | /'
    fail=$((fail + 1))
  fi
}

# expect <name> <grep -E pattern>: the gh log of case <name> matches.
expect() {
  if grep -qE -- "$2" "$work/$1.log"; then
    printf 'ok   - %s: log has %s\n' "$1" "$2"
    pass=$((pass + 1))
  else
    printf 'FAIL - %s: log lacks %s\n' "$1" "$2"
    fail=$((fail + 1))
  fi
}

# expect_not <name> <grep -E pattern>: the gh log of case <name> does not match.
expect_not() {
  if grep -qE -- "$2" "$work/$1.log"; then
    printf 'FAIL - %s: log has %s\n' "$1" "$2"
    fail=$((fail + 1))
  else
    printf 'ok   - %s: log lacks %s\n' "$1" "$2"
    pass=$((pass + 1))
  fi
}

closes="101 102 104"

run_case "author with write access" 0 0 "" '.github/workflows/x.yml\n' FAKE_PERM=write
run_case "no protected path" 0 0 "" 'cl/foo.go\nREADME.md\n'
run_case "workflow change" 0 1 "$closes" '.github/workflows/probe.yml\ncl/a.go\n'
expect "workflow change" '^- `\.github/workflows/probe\.yml`$'
expect "workflow change" '^cc @erigontech/notifications$'
expect_not "workflow change" 'runs/(201|202|301)'
run_case "agents.md below the root" 0 1 "$closes" 'cl/agents.md\n'
run_case "AGENTS.override.md" 0 1 "$closes" 'db/AGENTS.override.md\n'
run_case "CLAUDE.md" 0 1 "$closes" 'CLAUDE.md\n'
run_case "CLAUDE.local.md" 0 1 "$closes" 'CLAUDE.local.md\n'
run_case "agent skills" 0 1 "$closes" '.agents/skills/new/SKILL.md\n'
run_case "agent directory below the root" 0 1 "$closes" 'tools/x/.agents/skills/s/SKILL.md\n'
run_case "claude settings" 0 1 "$closes" '.claude/settings.json\n'
run_case "editor and tool config" 0 1 "$closes" '.vscode/tasks.json\n.mcp.json\n.cursorrules\n'
run_case "security files" 0 1 "$closes" 'docs/CODEOWNERS\nSECURITY.md\n.gitmodules\n'
run_case "rename out of a protected path" 0 1 "$closes" 'tools/x.yml\t.github/workflows/x.yml\n'
run_case "symlink named like a protected directory" 0 1 "$closes" '.vscode\neditor/settings.json\n'
run_case "look-alike paths" 0 0 "" 'docs/github/x.md\nmy.github/x\nagents.md.bak\nfoo/CODEOWNERS.txt\ndocs/SECURITY.md\n.githubx/y\n.vscode-old/a\n'
run_case "path that sanitizing would empty" 0 1 "$closes" "$(printf '%0200d' 0 | tr 0 '`')/AGENTS.md\n"
run_case "300 files, the compare limit" 0 1 "$closes" "$(for i in $(seq 1 300); do printf 'cl/f%d.go\\n' "$i"; done)"
run_case "compare API failure" 1 0 "" '' FAKE_COMPARE_FAIL=1
run_case "pull request state API failure" 1 0 "" '.github/workflows/probe.yml\n' FAKE_STATE_FAIL=1
run_case "already closed: only cleanup" 0 0 "$closes" '.github/workflows/probe.yml\n' FAKE_STATE=closed
expect_not "already closed: only cleanup" 'pr comment'
run_case "comment failure is not fatal" 0 1 "$closes" '.github/workflows/probe.yml\n' FAKE_COMMENT_FAIL=1
run_case "no notification team" 0 1 "$closes" '.github/workflows/probe.yml\n' NOTIFICATION_TEAM=
expect_not "no notification team" '^cc '
run_case "decides on the event commit" 0 1 "$closes" '.github/workflows/probe.yml\n'
expect "decides on the event commit" 'compare/base\.\.\.head'
long=$(for i in $(seq 1 25); do printf '.github/%0300d\\n' "$i"; done)
run_case "long paths" 0 1 "$closes" "$long"
if [ "$(grep -c '^- ' "$work/long paths.log")" -eq 20 ] && ! grep -qE '^- .{205,}' "$work/long paths.log"; then
  printf 'ok   - long paths: 20 listed, each cut\n'; pass=$((pass + 1))
else
  printf 'FAIL - long paths: want 20 cut lines\n'; fail=$((fail + 1))
fi
if awk '/RUNS-PAGE2/{p=NR} /-X (DELETE|POST) .*runs/{if(!f)f=NR} END{exit !(p && f > p)}' "$work/workflow change.log"; then
  printf 'ok   - cleanup starts after the whole run list is read\n'; pass=$((pass + 1))
else
  printf 'FAIL - cleanup started before the whole run list was read\n'; fail=$((fail + 1))
fi

printf '\n%d passed, %d failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
