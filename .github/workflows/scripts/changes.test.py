import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest

import yaml


workflows = Path(__file__).resolve().parents[1]
changes = yaml.load((workflows / "changes.yml").read_text(encoding="utf-8"), Loader=yaml.BaseLoader)
steps = changes["jobs"]["check"]["steps"]
check = next(step for step in steps if step.get("id") == "check")
full = dict(code="true", docs_site="true", pq="true", lint="true")
docs = dict(code="false", docs_site="true", pq="false", lint="false")


class Changes(unittest.TestCase):
    def git(self, *args, data=None):
        return subprocess.check_output(
            ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com", *args],
            cwd=self.root, text=True, input=data).strip()

    def commit(self, paths, parent=None):
        self.git("read-tree", parent or "--empty")
        blob = self.git("hash-object", "-w", "--stdin", data="changed" if parent else "base")
        for path, mode in paths.items():
            if mode:
                self.git("update-index", "--add", "--cacheinfo", f"{mode},{blob},{path}")
            else:
                self.git("update-index", "--force-remove", "--", path)
        parents = ["-p", parent] if parent else []
        return self.git("commit-tree", self.git("write-tree"), *parents, "-m", "test")

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.git("init", "-q")
        self.base = self.commit(dict.fromkeys([
            "ChangeLog.md", "README.md", "docs/site/docs/a.mdx", "docs/site/package.json",
            "llms.txt", "llms-full.txt", "main.go", "Makefile", ".claude/rules/branch-naming.md",
        ], "100644"))

    def run_check(self, *paths, event="merge_group", strategy="ALLGREEN", base=None, head=None,
                  parent=None, modes=None):
        sha = self.commit(modes or dict.fromkeys(paths, "100644"), parent or self.base)
        output = self.root / "output"
        output.write_text("")
        env = dict(os.environ, GITHUB_EVENT_NAME=event, GITHUB_SHA=sha,
                   GROUP_HEAD=head or sha, GROUP_BASE=base or self.base,
                   GITHUB_OUTPUT=str(output), QUEUE_STRATEGY=strategy)
        subprocess.run([sys.executable, "-c", check["run"]], cwd=self.root, env=env, check=True)
        return dict(line.split("=") for line in output.read_text().splitlines())

    def test_docs(self):
        for path in ["ChangeLog.md", "README.md", "docs/site/docs/a.mdx", "docs/site/docs/new.md",
                     "docs/site/static/llms-full.txt", "llms.txt", "llms-full.txt",
                     ".claude/rules/branch-naming.md"]:
            with self.subTest(path=path):
                self.assertEqual(self.run_check(path), docs)

    def test_pr(self):
        for path in ["llms.txt", "llms-full.txt", "docs/site/docs/new.md", "docs/site/static/llms-full.txt"]:
            with self.subTest(path=path):
                self.assertEqual(self.run_check(path, event="pull_request"), docs)
        self.assertEqual(self.run_check("README.md", event="pull_request"),
                         dict(docs, docs_site="false"))
        self.assertEqual(self.run_check("Makefile", event="pull_request"),
                         dict(full, docs_site="false"))

    def test_site_changes(self):
        lock = "docs/site/package-lock.json"
        for event in ["pull_request", "merge_group"]:
            with self.subTest(event=event):
                self.assertEqual(self.run_check(lock, event=event), dict(docs, lint="true"))
                self.assertEqual(self.run_check(lock, "docs/site/package.json", event=event), dict(docs, lint="true"))
                self.assertEqual(self.run_check("docs/site/package.json", "docs/site/scripts/build.js",
                                                "docs/site/src/data/disk-sizes.json", "docs/site/docs/_category_.json",
                                                event=event), docs)
                self.assertEqual(self.run_check("docs/assets/image.png", event=event),
                                 docs if event == "merge_group" else dict(docs, docs_site="false"))
                self.assertEqual(self.run_check(lock, "main.go", event=event)["code"], "true")

    def test_lint_input(self):
        def output_name(expression):
            return re.search(r"\.outputs\.(\w+)", expression)[1]

        gate = yaml.safe_load((workflows / "ci-gate.yml").read_text(encoding="utf-8"))
        workflow_key = output_name(gate["jobs"]["lint"]["if"])
        job_key = output_name(changes["on"]["workflow_call"]["outputs"][workflow_key]["value"])
        step_key = output_name(changes["jobs"]["check"]["outputs"][job_key])
        for path, expected in [("docs/site/package-lock.json", "true"), ("ChangeLog.md", "false"), ("main.go", "true")]:
            with self.subTest(path=path):
                self.assertEqual(self.run_check(path)[step_key], expected)

    def test_deletions_and_renames(self):
        for event in ["pull_request", "merge_group"]:
            with self.subTest(event=event):
                page = {"docs/site/docs/a.mdx": None}
                self.assertEqual(self.run_check(event=event, modes=page), docs)
                self.assertEqual(self.run_check(event=event, modes={**page, "docs/site/docs/new.md": "100644"}), docs)
                moved_code = {"main.go": None, "docs/site/docs/new.md": "100644"}
                self.assertEqual(self.run_check(event=event, modes=moved_code)["code"], "true")
        self.assertEqual(self.run_check(modes={"ChangeLog.md": None}), docs)
        self.assertEqual(self.run_check(modes={"ChangeLog.md": None, "docs/site/docs/new.md": "100644"}), docs)

    def test_mixed_group(self):
        self.assertEqual(self.run_check("main.go", "ChangeLog.md"), full)
        previous = self.commit({"main.go": "100644"}, self.base)
        self.assertEqual(self.run_check("ChangeLog.md", parent=previous, base=previous), docs)
        for strategy in ["HEADGREEN", ""]:
            with self.subTest(strategy=strategy):
                self.assertEqual(self.run_check("ChangeLog.md", parent=previous, base=previous, strategy=strategy), full)
        previous = self.commit({"llms.txt": "100644"}, self.base)
        self.assertEqual(self.run_check("ChangeLog.md", parent=previous), full)

    def test_fallback(self):
        self.assertEqual(self.run_check(), full)
        for args in [dict(event="workflow_dispatch"), dict(head="0" * 40)]:
            with self.subTest(args=args):
                self.assertEqual(self.run_check("ChangeLog.md", **args), full)

    def test_unsafe_paths(self):
        for path in ["docs/example/main_test.go", "docs/a.md/evil.go", "docs/site/run.sh",
                     "docs/site/a\nb.md", "ChangeLog.md\nmain.go"]:
            with self.subTest(path=path):
                self.assertEqual(self.run_check(path), full)
                self.assertEqual(self.run_check(path, event="pull_request")["code"], "true")
        for mode in ["100755", "120000"]:
            with self.subTest(mode=mode):
                self.assertEqual(self.run_check(modes={"ChangeLog.md": mode}), full)

    def test_queue_branch(self):
        queue = next(step for step in steps if step.get("id") == "queue")
        output = self.root / "output"
        stub = """
gh() {
    case " $* " in
        *" branch=main "*) echo ALLGREEN ;;
        *" branch=release/3.9 "*) echo HEADGREEN ;;
        *) return 1 ;;
    esac
}
"""
        for branch, expected in [("main", "strategy=ALLGREEN"), ("release/3.9", "strategy=HEADGREEN"),
                                 ("no-queue", ""), ("", "")]:
            with self.subTest(branch=branch):
                output.write_text("")
                env = dict(os.environ, BASE_REF=f"refs/heads/{branch}", GITHUB_OUTPUT=str(output))
                subprocess.run(["bash", "-ec", stub + queue["run"]], env=env, check=True)
                self.assertEqual(output.read_text().strip(), expected)


if __name__ == "__main__":
    unittest.main()
