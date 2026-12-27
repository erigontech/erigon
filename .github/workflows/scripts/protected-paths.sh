#!/usr/bin/env bash
# Close and lock a fork pull request whose author has no write access when it
# changes CI, agent instructions or security files, and remove its workflow runs
# that wait for approval. Reads the pull request only through the API.
#
# Inputs (env): REPO, PR, AUTHOR, BASE_SHA, HEAD_SHA, HEAD_REPO_ID, RUNNER_TEMP, GITHUB_OUTPUT, GITHUB_STEP_SUMMARY
# Test: bash .github/workflows/scripts/protected-paths.test.sh
set -euo pipefail

# One extended regular expression per line, matched case-insensitively against
# every changed path. Agent tools read these files in any directory, and a
# directory matches its own path too, so a symlink with that name counts.
PROTECTED='
(^|/)\.github(/|$)
(^|/)\.agents(/|$)
(^|/)\.claude(/|$)
(^|/)\.codex(/|$)
(^|/)\.cursor(/|$)
(^|/)\.gemini(/|$)
(^|/)\.vscode(/|$)
(^|/)\.devcontainer(/|$)
(^|/)\.devcontainer\.json$
(^|/)agents(\.override)?\.md$
(^|/)claude(\.local)?\.md$
(^|/)gemini\.md$
(^|/)\.cursorrules$
(^|/)\.mcp\.json$
(^|/)CODEOWNERS$
^SECURITY\.md$
^\.gitmodules$
'
# The compare API lists at most this many files.
COMPARE_FILE_LIMIT=300

tmp="$RUNNER_TEMP"
grep -v '^[[:space:]]*$' <<<"$PROTECTED" >"$tmp/protected.txt"

permission=$(gh api "repos/$REPO/collaborators/$AUTHOR/permission" --jq .permission)
case "$permission" in
  admin|write) echo "$AUTHOR has $permission access"; exit 0 ;;
esac

# Check the commit of this event, not the live head: its runs use its workflow
# files, and a later push must not hide what it changed.
gh api "repos/$REPO/compare/$BASE_SHA...$HEAD_SHA" >"$tmp/compare.json"
file_count=$(jq '.files | length' "$tmp/compare.json")
if [ "$file_count" -ge "$COMPARE_FILE_LIMIT" ]; then
  echo "($COMPARE_FILE_LIMIT or more changed files, too many to check)" >"$tmp/hits.txt"
else
  jq -r '.files[] | .filename, (.previous_filename // empty)' "$tmp/compare.json" >"$tmp/files.txt"
  # grep exits with 1 when nothing matches and with 2 on an error.
  { grep -iE -f "$tmp/protected.txt" "$tmp/files.txt" || [ $? -eq 1 ]; } | sort -u >"$tmp/hits.txt"
fi
if [ ! -s "$tmp/hits.txt" ]; then
  echo "No protected paths changed"
  exit 0
fi

# A failed state lookup or close must not leave workflow runs waiting for approval.
failed=0
state=unknown
locked=unknown
if pr_state=$(gh api "repos/$REPO/pulls/$PR" --jq '"\(.state) \(.locked)"'); then
  read -r state locked <<<"$pr_state"
else
  echo "::error::could not read pull request $PR"
  failed=1
fi
# Both operations are safe to attempt even when the state is unknown.
if [ "$locked" != true ]; then
  gh api -X PUT "repos/$REPO/issues/$PR/lock" -f lock_reason=resolved \
    || { echo "::error::could not lock pull request $PR"; failed=1; }
fi
if [ "$state" != closed ]; then
  gh api -X PATCH "repos/$REPO/pulls/$PR" -f state=closed >/dev/null \
    || { echo "::error::could not close pull request $PR"; failed=1; }
fi
if [ "$state" = open ]; then
  if [ "$file_count" -ge "$COMPARE_FILE_LIMIT" ]; then
    comment="This pull request changes $COMPARE_FILE_LIMIT or more files, too many to check against the protected paths policy. Please split it into smaller pull requests, or ask a maintainer to review the change first."
  else
    comment="This pull request triggered the protected paths policy. Please submit a new pull request without changes to protected files, or ask a maintainer to review the change first."
  fi
  gh pr comment "$PR" --repo "$REPO" --body "$comment" >/dev/null \
    || echo "::warning::Could not explain the protected paths policy on pull request $PR"
fi

# Filenames are untrusted. Keep them out of workflow commands and notifications.
if ! paths=$(jq -Rr '.[0:256] | @html | gsub("@"; "&#64;")' "$tmp/hits.txt") ||
  ! printf '### Protected paths\n<pre>\n%s\n</pre>\n' "$paths" >>"$GITHUB_STEP_SUMMARY"; then
  echo "::warning::Could not write protected paths summary"
fi

# GitHub creates runs asynchronously, so runs of earlier events, such as this one
# or a comment just before the lock, can appear a little later.
sleep 30

# Remove runs that wait for approval, so nobody approves them later, and cancel
# runs that already started. A plain cancel lets jobs with `if: always()` run on,
# and the fork controls its workflows, so runs are force-cancelled. All pages are
# read first: deleting runs shifts the later pages.
# Runs of a fork pull request are not linked to it. pull_request runs are matched
# by head repository id (a fork can be renamed). Review-event runs have this
# repository as head repository whichever pull request they belong to, so only
# those at this commit that wait for approval are removed: team runs never wait.
# Running ones may be a team pull request's, so they are left alone. This relies on
# the repository setting that requires approval for all external contributors:
# with a weaker one, review-event runs of some forks start at once and run on.
# pull_request_target runs, this job included, use the base branch's workflows and
# are left alone.
gh api "repos/$REPO/actions/runs?head_sha=$HEAD_SHA&per_page=100" --paginate \
  >"$tmp/runs.json"
jq -r --arg repo_id "$HEAD_REPO_ID" '.workflow_runs[]
  | select((.event == "pull_request" and (.head_repository.id | tostring) == $repo_id)
      or ((.event == "pull_request_review" or .event == "pull_request_review_comment")
        and (.status == "action_required" or .conclusion == "action_required")))
  | "\(.id) \(.status) \(.conclusion)"' "$tmp/runs.json" >"$tmp/runs.txt"
while read -r id status conclusion <&3; do
  if [ "$status" = action_required ] || [ "$conclusion" = action_required ]; then
    gh api -X DELETE "repos/$REPO/actions/runs/$id" || { echo "::error::could not delete run $id"; failed=1; }
  elif [ "$status" != completed ]; then
    gh api -X POST "repos/$REPO/actions/runs/$id/force-cancel" || { echo "::error::could not cancel run $id"; failed=1; }
  fi
done 3<"$tmp/runs.txt"
if [ "$state" = open ]; then
  echo "notify=true" >>"$GITHUB_OUTPUT"
fi
exit "$failed"
