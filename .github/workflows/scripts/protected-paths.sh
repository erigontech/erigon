#!/usr/bin/env bash
# Close and lock a fork pull request whose author has no write access when it
# changes CI, agent instructions or security files, and remove its workflow runs
# that wait for approval. Reads the pull request only through the API.
#
# Inputs (env): REPO, PR, AUTHOR, BASE_SHA, HEAD_SHA, HEAD_REPO_ID, RUNNER_TEMP,
# NOTIFICATION_TEAM (optional, e.g. "erigontech/<team>").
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

# A separate assignment, so that a failed request stops the script.
pr_state=$(gh api "repos/$REPO/pulls/$PR" --jq '"\(.state) \(.locked)"')
read -r state locked <<<"$pr_state"

# A comment on the pull request starts review-event runs of the fork's workflows,
# also after the cleanup below. A locked conversation accepts comments only from
# users with write access.
failed=0
if [ "$locked" != true ]; then
  if gh api -X PUT "repos/$REPO/issues/$PR/lock" -f lock_reason=resolved; then
    locked=true
  else
    echo "::error::could not lock pull request $PR"
    failed=1
  fi
fi

if [ "$state" = open ]; then
  gh api -X PATCH "repos/$REPO/pulls/$PR" -f state=closed >/dev/null
  result=closed
  [ "$locked" = true ] && result="closed and locked"
  {
    echo "This pull request changes files that only team members may change:"
    echo
    head -n 20 "$tmp/hits.txt" | cut -c 1-200 | tr '`' "'" \
      | while IFS= read -r f; do echo "- \`$f\`"; done
    echo
    echo "Such changes require an issue first and can be done only by team members, so this pull request is $result automatically."
    echo
    echo "Workflow runs of this pull request use its changed workflows and must not be approved."
    if [ -n "${NOTIFICATION_TEAM:-}" ]; then
      echo
      echo "cc @${NOTIFICATION_TEAM#@}"
    fi
  } >"$tmp/comment.md"
  # The notification must not block the cleanup below.
  gh pr comment "$PR" --repo "$REPO" --body-file "$tmp/comment.md" \
    || echo "::warning::could not comment on pull request $PR"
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
# repository as head repository whichever pull request they belong to, so they are
# matched by commit only: any of them runs the changes of this commit. Team runs
# never wait for approval, but when a pull request of this repository has been at
# this commit, the running review-event runs may be its runs, so they are left
# alone. pull_request_target runs, this job included, use the base branch's
# workflows and are left alone.
gh api "repos/$REPO/actions/runs?head_sha=$HEAD_SHA&per_page=100" --paginate \
  >"$tmp/runs.json"
team_commit=$(jq -s --arg repo "$REPO" \
  'any(.[].workflow_runs[]; .event == "pull_request" and .head_repository.full_name == $repo)' "$tmp/runs.json")
if [ "$team_commit" = true ]; then
  echo "::warning::a pull request of $REPO has been at this commit, so running review-event runs are left alone"
fi
jq -r --arg repo_id "$HEAD_REPO_ID" --argjson team_commit "$team_commit" '.workflow_runs[]
  | select((.event == "pull_request" and (.head_repository.id | tostring) == $repo_id)
      or ((.event == "pull_request_review" or .event == "pull_request_review_comment")
        and (($team_commit | not) or .status == "action_required" or .conclusion == "action_required")))
  | "\(.id) \(.status) \(.conclusion)"' "$tmp/runs.json" >"$tmp/runs.txt"
while read -r id status conclusion <&3; do
  if [ "$status" = action_required ] || [ "$conclusion" = action_required ]; then
    gh api -X DELETE "repos/$REPO/actions/runs/$id" || { echo "::error::could not delete run $id"; failed=1; }
  elif [ "$status" != completed ]; then
    gh api -X POST "repos/$REPO/actions/runs/$id/force-cancel" || { echo "::error::could not cancel run $id"; failed=1; }
  fi
done 3<"$tmp/runs.txt"
exit "$failed"
