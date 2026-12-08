#!/usr/bin/env bash
# Close and lock a fork pull request whose author has no write access when it
# changes CI, agent instructions or security files, and remove its workflow runs
# that wait for approval. Reads the pull request only through the API.
#
# Inputs (env): REPO, PR, AUTHOR, BASE_SHA, HEAD_SHA, HEAD_REPO_ID, HEAD_REF, RUNNER_TEMP,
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
if [ "$state" = open ]; then
  gh api -X PATCH "repos/$REPO/pulls/$PR" -f state=closed >/dev/null
  {
    echo "This pull request changes files that only team members may change:"
    echo
    head -n 20 "$tmp/hits.txt" | cut -c 1-200 | tr '`' "'" \
      | while IFS= read -r f; do echo "- \`$f\`"; done
    echo
    echo "Such changes require an issue first and can be done only by team members, so this pull request is closed and locked automatically."
    if [ -n "${NOTIFICATION_TEAM:-}" ]; then
      echo
      echo "cc @${NOTIFICATION_TEAM#@}"
    fi
  } >"$tmp/comment.md"
  # The notification must not block the cleanup below.
  gh pr comment "$PR" --repo "$REPO" --body-file "$tmp/comment.md" \
    || echo "::warning::could not comment on pull request $PR"
fi

# A new comment on the pull request starts review-event runs of the fork's
# workflows, also after the cleanup below. A locked conversation accepts comments
# only from users with write access, so it is locked before the runs are listed.
failed=0
if [ "$locked" != true ]; then
  gh api -X PUT "repos/$REPO/issues/$PR/lock" -f lock_reason=resolved \
    || { echo "::error::could not lock pull request $PR"; failed=1; }
fi

# Remove runs that wait for approval, so nobody approves them later, and cancel
# runs that already started. A plain cancel lets jobs with `if: always()` run on,
# and the fork controls its workflows, so runs are force-cancelled. All pages are
# read first: deleting runs shifts the later pages.
# Runs of a fork pull request are not linked to it, so they are matched by commit
# and by event: pull_request runs by head repository id (a fork can be renamed);
# review-event runs, which also use the fork's workflows, have this repository as
# head repository, so by the fork's branch name. Review-event runs of another open
# pull request with the same branch name look the same, so they are left alone:
# for a pull request of this repository at any commit, as it may have moved on
# while its run here still runs; for another fork only at this commit, so that a
# common branch name such as main does not block the cleanup. pull_request_target
# runs, this job included, use the base branch's workflows and are left alone.
gh api "repos/$REPO/pulls?state=open&per_page=100" --paginate >"$tmp/pulls.json"
same_branch_prs=$(jq -n --arg repo "$REPO" --arg ref "$HEAD_REF" --arg sha "$HEAD_SHA" --argjson pr "$PR" \
  '[inputs[] | select(.head.ref == $ref and .number != $pr
    and (.head.repo.full_name == $repo or .head.sha == $sha))] | length' "$tmp/pulls.json")
review_runs=true
if [ "$same_branch_prs" -ne 0 ]; then
  review_runs=false
  echo "::warning::another open pull request has the branch name $HEAD_REF, so review-event runs are left alone"
fi
gh api "repos/$REPO/actions/runs?head_sha=$HEAD_SHA&per_page=100" --paginate \
  >"$tmp/runs.json"
jq -r --arg repo_id "$HEAD_REPO_ID" --arg ref "$HEAD_REF" --argjson review_runs "$review_runs" '.workflow_runs[]
  | select((.event == "pull_request" and (.head_repository.id | tostring) == $repo_id)
      or ($review_runs and (.event == "pull_request_review" or .event == "pull_request_review_comment")
        and .head_branch == $ref))
  | "\(.id) \(.status) \(.conclusion)"' "$tmp/runs.json" >"$tmp/runs.txt"
while read -r id status conclusion <&3; do
  if [ "$status" = action_required ] || [ "$conclusion" = action_required ]; then
    gh api -X DELETE "repos/$REPO/actions/runs/$id" || { echo "::error::could not delete run $id"; failed=1; }
  elif [ "$status" != completed ]; then
    gh api -X POST "repos/$REPO/actions/runs/$id/force-cancel" || { echo "::error::could not cancel run $id"; failed=1; }
  fi
done 3<"$tmp/runs.txt"
exit "$failed"
