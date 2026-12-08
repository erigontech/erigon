#!/usr/bin/env python3
"""Fixture tests for check_self_hosted_fork_guard.py.

Run: python3 .github/workflows/scripts/check_self_hosted_fork_guard.test.py
"""
import importlib.util
import os
import sys
import tempfile
import textwrap

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(HERE, "check_self_hosted_fork_guard.py")
spec = importlib.util.spec_from_file_location("check_self_hosted_fork_guard", SCRIPT)
assert spec is not None and spec.loader is not None
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

GUARD = "(github.event.pull_request.head.repo.full_name == github.repository || !github.event.pull_request)"

passed = 0
failed = 0


def check(name, cond, detail=""):
    global passed, failed
    if cond:
        passed += 1
        print(f"PASS {name}")
    else:
        failed += 1
        print(f"FAIL {name} {detail}")


def errors_for(workflow):
    with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False, encoding="utf-8") as fh:
        fh.write(textwrap.dedent(workflow))
    try:
        return mod.check_file(fh.name)
    finally:
        os.unlink(fh.name)


def job(runs_on, cond=None, on="pull_request", extra=""):
    lines = [f"on: {on}", "jobs:", "  j:"]
    if cond is not None:
        lines.append(f"    if: {cond}")
    lines.append(f"    runs-on: {runs_on}")
    lines.append(extra or "    steps:\n      - run: true")
    return "\n".join(lines) + "\n"


def ok(name, workflow):
    errs = errors_for(workflow)
    check(name, errs == [], errs)


def bad(name, workflow):
    errs = errors_for(workflow)
    check(name, len(errs) == 1, errs)


ok("hosted job needs no guard", job("ubuntu-latest"))
ok("hosted labels with versions need no guard", job("[ubuntu-24.04-arm]"))
bad("unknown label shaped like a hosted one", job("ubuntu-0"))
bad("unknown size of a hosted label", job("[ubuntu-24.04-xlarge]"))
bad("self-hosted job without a guard", job("[self-hosted, qa]"))
bad("custom label without a guard", job("[devops-01-self-hosted]"))
bad("runner group without a guard", job("{group: hive}"))
ok("self-hosted job with the guard", job("[self-hosted, qa]", GUARD))
ok("guard inside an expression wrapper", job("[self-hosted, qa]", "${{ " + GUARD + " }}"))
ok("guard joined to another condition",
   job("[self-hosted, qa]", GUARD + " && (needs.changes.outputs.code != 'false')"))
ok("guard joined to a condition with a status function",
   job("[self-hosted, qa]", GUARD + " && (always() && needs.a.result == 'success')"))
ok("parentheses inside string literals are ignored",
   job("[self-hosted, qa]", GUARD + " && (contains(github.ref, 'a)b'))"))
bad("guard that a later OR can bypass",
    job("[self-hosted, qa]", GUARD + " && (a) || (b)"))
bad("guard joined with OR", job("[self-hosted, qa]", GUARD + " || (a)"))
bad("guard that is not the first condition", job("[self-hosted, qa]", "(a) && " + GUARD))
bad("guard with a different repository check",
    job("[self-hosted, qa]", "(github.event.pull_request.head.repo.fork == false)"))

ok("matrix of hosted labels needs no guard", """\
    on: pull_request
    jobs:
      j:
        strategy:
          matrix:
            os: [ubuntu-24.04, macos-15, windows-2025]
            include:
              - os: windows-2025
                timeout: 30
        runs-on: ${{ matrix.os }}
        steps:
          - run: true
    """)
bad("matrix include that adds a self-hosted runner", """\
    on: pull_request
    jobs:
      j:
        strategy:
          matrix:
            os: [ubuntu-24.04]
            include:
              - os: [self-hosted, qa]
        runs-on: ${{ matrix.os }}
        steps:
          - run: true
    """)
bad("matrix loaded at run time", """\
    on: pull_request
    jobs:
      j:
        strategy:
          matrix:
            include: ${{ fromJSON(needs.m.outputs.matrix) }}
        runs-on: ${{ matrix.runner }}
        steps:
          - run: true
    """)
bad("runner chosen by an expression", job("${{ github.event_name == 'push' && 'ubuntu-latest' || 'big' }}"))

ok("local reusable workflow is checked in its own file", """\
    on: pull_request
    jobs:
      j:
        uses: ./.github/workflows/test-hive.yml
    """)
bad("remote reusable workflow without a guard", """\
    on: pull_request
    jobs:
      j:
        uses: other/repo/.github/workflows/x.yml@main
    """)

bad("self-hosted job in a workflow_run workflow, even with the guard",
    job("[self-hosted, qa]", GUARD, on="[workflow_run]"))
bad("self-hosted job in an issue_comment workflow, even with the guard",
    job("[self-hosted, qa]", GUARD, on="{issue_comment: {types: [created]}}"))
bad("self-hosted job in an issues workflow, even with the guard",
    job("[self-hosted, qa]", GUARD, on="[issues]"))
ok("hosted job in an issue_comment workflow", job("ubuntu-latest", on="issue_comment"))
bad("local reusable workflow called from a workflow_run workflow", """\
    on: workflow_run
    jobs:
      j:
        uses: ./.github/workflows/test-hive.yml
    """)
bad("expression wrapper inside the joined condition",
    job("[self-hosted, qa]", GUARD + " && (${{ always() }})"))
bad("matrix from a strategy expression", """\
    on: pull_request
    jobs:
      j:
        strategy: ${{ fromJSON(needs.m.outputs.strategy) }}
        runs-on: ${{ matrix.os }}
        steps:
          - run: true
    """)

print(f"\n{passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
