#!/usr/bin/env python3
"""Fail when a job that may run on a self-hosted runner lacks the fork guard.

Code from a fork pull request must never reach a self-hosted runner, even
after a maintainer approves the run. Such a job must start its `if:` with
GUARD, joined to any other condition as `GUARD && (<condition>)`.
A runner counts as GitHub-hosted only when every label it can resolve to is a
known GitHub-hosted image label; anything else needs the guard.

Run: python3 .github/workflows/scripts/check_self_hosted_fork_guard.py [workflow ...]
"""
import glob
import os
import re
import sys

import yaml

GUARD = "(github.event.pull_request.head.repo.full_name == github.repository || !github.event.pull_request)"
# Standard GitHub-hosted runner labels. A self-hosted runner can carry any other
# label, so a new hosted label must be added here before a job uses it.
HOSTED_LABELS = {
    "ubuntu-latest", "ubuntu-slim", "ubuntu-24.04", "ubuntu-22.04", "ubuntu-24.04-arm", "ubuntu-22.04-arm",
    "windows-latest", "windows-2025", "windows-2022", "windows-11-arm",
    "macos-latest", "macos-15", "macos-14", "macos-15-intel",
}
MATRIX_REF = re.compile(r"\$\{\{\s*matrix\.([\w-]+)\s*\}\}")
# Events that only maintainers can start, or that carry the pull request the guard
# checks. Outsiders can start other events, and the guard cannot see a fork in them.
GUARDABLE_TRIGGERS = {
    "push", "pull_request", "pull_request_target", "pull_request_review",
    "pull_request_review_comment", "merge_group", "schedule", "workflow_dispatch",
    "workflow_call", "repository_dispatch", "release",
}


def triggers(workflow):
    on = workflow.get("on", workflow.get(True))  # YAML 1.1 reads a bare `on` key as True
    if isinstance(on, str):
        return {on}
    return set(on or ())


def matrix_values(job, key):
    strategy = job.get("strategy")
    matrix = strategy.get("matrix") if isinstance(strategy, dict) else None
    if not isinstance(matrix, dict):
        return None
    include = matrix.get("include", [])
    if not isinstance(include, list):
        return None
    values = matrix.get(key, [])
    if not isinstance(values, list):
        return None
    values = values + [entry[key] for entry in include if isinstance(entry, dict) and key in entry]
    return values or None


def labels(value, job):
    """Every label the runs-on value can resolve to, or None when unknown."""
    if isinstance(value, list):
        out = []
        for item in value:
            resolved = labels(item, job)
            if resolved is None:
                return None
            out += resolved
        return out
    if not isinstance(value, str):
        return None
    if "${{" not in value:
        return [value]
    ref = MATRIX_REF.fullmatch(value.strip())
    if not ref:
        return None
    values = matrix_values(job, ref.group(1))
    return None if values is None else labels(values, job)


def github_hosted(job):
    resolved = labels(job.get("runs-on"), job)
    return bool(resolved) and all(l in HOSTED_LABELS for l in resolved)


def single_group(expr):
    """True when expr is one parenthesised group, ignoring parentheses in string literals."""
    if not expr.startswith("("):
        return False
    depth = 0
    in_string = False
    for i, ch in enumerate(expr):
        if ch == "'":
            in_string = not in_string
        elif in_string:
            continue
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i == len(expr) - 1
    return False


def guarded(cond):
    if not isinstance(cond, str):
        return False
    expr = " ".join(cond.split())
    if expr.startswith("${{") and expr.endswith("}}"):
        expr = expr[3:-2].strip()
    if "${{" in expr:
        return False
    if expr == GUARD:
        return True
    prefix = GUARD + " && "
    return expr.startswith(prefix) and single_group(expr[len(prefix):])


def local_call(job):
    uses = job.get("uses")
    return isinstance(uses, str) and uses.startswith("./")


def needs_guard(job):
    if "uses" in job:
        return not local_call(job)
    return not github_hosted(job)


def check_file(path):
    with open(path, encoding="utf-8") as fh:
        workflow = yaml.safe_load(fh) or {}
    name = os.path.basename(path)
    unguardable = sorted(triggers(workflow) - GUARDABLE_TRIGGERS)
    errors = []
    for job_id, job in (workflow.get("jobs") or {}).items():
        if not isinstance(job, dict):
            continue
        if unguardable and (needs_guard(job) or local_call(job)):
            errors.append(f"{name}: job {job_id!r} may run on a self-hosted runner, "
                          f"which is not allowed with the {', '.join(unguardable)} trigger")
        elif needs_guard(job) and not guarded(job.get("if")):
            errors.append(f"{name}: job {job_id!r} may run on a self-hosted runner without the fork guard; "
                          f"start its `if:` with {GUARD}")
    return errors


def main():
    workflows_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    paths = sys.argv[1:] or sorted(glob.glob(os.path.join(workflows_dir, "*.y*ml")))
    errors = [err for path in paths for err in check_file(path)]
    for err in errors:
        print(err)
    print(f"{len(paths)} workflows checked, {len(errors)} problems")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
