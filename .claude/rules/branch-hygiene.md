# Branch Hygiene for a Long-Running Stream

A stream of work that spans weeks has exactly one shared label: its feature
branch, `feat/<stream>`, based on `main`. Everything else is either a
short-lived topic branch or a dead label.

## Rules

1. **The feature branch is the trunk of the stream.** Commit to it directly, or
   on a topic branch that merges back and is then deleted. A topic branch that
   outlives its merge-back is a dead label: delete it.

2. **Merge back continually, not at the end.** A topic branch's lifetime is
   measured in days. Work that never returns to the feature branch leaves the
   branch stale and turns the eventual reconciliation into archaeology.

3. **Top up from `main` on a schedule, not on a label.** Merge `origin/main`
   into the feature branch while the diff is small. Never create a
   `merge/main-into-<branch>-<date>` branch for it — a merge is a commit, not a
   label, and the dated label is the artefact that hides how far behind the
   branch is.

4. **Never fork a new label to continue the same work.** When the current name
   stops describing the work, rename the branch; do not start another one from
   it. A chain of labels each containing the last is one line of development
   wearing several names, and only the newest means anything.

5. **A label is deletable when it holds nothing unique.** Check before deleting:

   ```bash
   git rev-list --count <label> ^<feature-branch>   # must be 0
   ```

   Zero means every commit is reachable from the feature branch and the label is
   only a name. Non-zero names commits that exist nowhere else — fold them in
   first.

   The count is of SHAs, not of content: a commit that reached the feature
   branch by cherry-pick or by being rewritten stays "unique" for ever. Before
   folding a non-zero label, try the fold and see whether it is empty:

   ```bash
   git cherry-pick --no-commit <sha>   # "nothing to commit" means already there
   ```

6. **Re-point a worktree whose branch was folded in.** A worktree still sitting
   on a collapsed label is how the next fork starts. Git refuses to delete a
   branch a worktree has checked out, so a label pinned this way survives every
   collapse until the worktree moves:

   ```bash
   git -C <worktree> checkout --detach <feature-branch>
   git branch -d <label>
   ```

## Checking the state of a stream

```bash
git for-each-ref --format='%(refname:short)' refs/remotes/origin \
  | sed 's|origin/||' \
  | while read b; do
      printf '%-55s unique=%s\n' "$b" "$(git rev-list --count origin/$b ^<feature-branch>)"
    done
```

`unique=0` rows are labels to delete. Non-zero rows are real branches, and each
one owes a merge back.
