# Branch Naming Conventions

## Release branches

- `release/3.7` — Stable 3.7.x (previous stable line)
- `release/3.8` — Stable 3.8.x (current stable line — v3.8.3 is the Latest release)
- `release/3.9` — Upcoming 3.9.x (freshly forked from `main`, no tagged release yet; becomes the current stable line when v3.9.0 ships)
- `main` — Next feature release (3.10)

The "current" marker goes stale: before choosing a backport base, verify against `gh release list --repo erigontech/erigon --limit 5` (the Latest tag) and the recent `[rX.Y]`-prefixed PR stream, and update this file if it disagrees.

## Developer branches

The repo-wide convention is `<github-username>/<short-desc>`. Case style of the description varies by individual — kebab-case (`alice-bob/fix-foo-bar`) and snake_case (`alice_bob/fix_foo_bar`) are both in use. Pick one and stay consistent within your own branches.

Examples seen on `origin`:

- `yperbasis/overlay-flush-append`
- `mh/parallel-exec-heuristic-removal`
- `lupin012/fix_vrs_null_mainnet`
- `awskii/eest-witness-newmain`

When creating a branch for someone else, sample their recent branches first (`git for-each-ref refs/remotes/origin --sort=-committerdate | grep <username>/`) and match their style — do not impose a different one.

### Optional variants

Some contributors append a release-number suffix to mark which release the branch targets — Alex's convention is `alex/<short_desc>_<release_num>[_suffix]` (e.g. `alex/seg_header_meta2_34`, `alex/all7_34_dbg`). Release number is the version without the dot: `37` = release/3.7, `38` = release/3.8, `39` = release/3.9, `310` = main. Suffixes: `_dbg` (debug), `_auto` (automated), `_<n>` (revision). This is one contributor's personal scheme — do not apply it to others.

Non-personal prefixes that show up for cross-cutting work:

- `feature/<username>/<desc>` — feature-branch namespace
- `cp/<pr-number>-to-<target>` — cherry-pick branches (e.g. `cp/21328-to-main`)
- `ci-fix/<desc>`, `wip/<desc>` — purpose-prefixed when ownership is shared or unclear

## Long-running streams

A stream of work that spans weeks keeps one shared label — its `feat/<stream>`
branch — and merges back to it continually. See
[branch-hygiene.md](branch-hygiene.md) for the rules and the containment check
that says when a label is safe to delete.

## Choosing a base branch

- Bug for current stable release → base on `release/3.8`
- Fix for the upcoming release → base on `release/3.9`
- New feature → base on `main`
- Backport / cherry-pick → branch off the target release branch, prefix the PR title with `[rX.Y]` (e.g. `[r3.8]`)
- A bug present on several maintained release lines may need a backport per line — check each `release/X.Y` for the affected code before assuming one backport covers it
