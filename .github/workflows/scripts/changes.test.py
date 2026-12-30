import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import yaml


workflows = Path(__file__).resolve().parents[1]
steps = yaml.safe_load((workflows / "changes.yml").read_text())["jobs"]["check"]["steps"]
check = next(step for step in steps if step.get("id") == "check")
gate = yaml.safe_load((workflows / "ci-gate.yml").read_text())["jobs"]
full = dict(code="true", docs_site="true", pq="true")
docs = dict(code="false", docs_site="true", pq="false")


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

    def run_check(self, *paths, event="merge_group", target=None, base=None, head=None,
                  parent=None, modes=None):
        sha = self.commit(modes or dict.fromkeys(paths, "100644"), parent or self.base)
        payload = self.root / "event.json"
        payload.write_text(json.dumps({"merge_group": {"base_sha": base or self.base,
                                                       "head_sha": head or sha}}))
        output = self.root / "output"
        output.write_text("")
        env = dict(os.environ, GITHUB_EVENT_NAME=event, GITHUB_SHA=sha,
                   GITHUB_EVENT_PATH=str(payload), GITHUB_OUTPUT=str(output),
                   TARGET_SHA=target or self.base)
        subprocess.run([sys.executable, "-c", check["run"]], cwd=self.root, env=env, check=True)
        return dict(line.split("=") for line in output.read_text().splitlines())

    def test_docs(self):
        for path in ["ChangeLog.md", "docs/site/docs/a.mdx", "llms.txt", "llms-full.txt",
                     ".claude/rules/branch-naming.md"]:
            with self.subTest(path=path):
                self.assertEqual(self.run_check(path), docs)

    def test_pr(self):
        for path in ["llms.txt", "llms-full.txt", "docs/site/docs/new.md", "docs/site/package.json"]:
            with self.subTest(path=path):
                self.assertEqual(self.run_check(path, event="pull_request"), docs)
        self.assertEqual(self.run_check("README.md", event="pull_request"),
                         dict(code="false", docs_site="false", pq="false"))
        self.assertEqual(self.run_check("Makefile", event="pull_request"),
                         dict(code="true", docs_site="false", pq="true"))
        self.assertEqual(self.run_check(event="pull_request", modes={"main.go": None, "docs/a.md": "100644"})["code"], "true")

    def test_mixed_group(self):
        self.assertEqual(self.run_check("main.go", "ChangeLog.md"), full)
        previous = self.commit({"main.go": "100644"}, self.base)
        self.assertEqual(self.run_check("ChangeLog.md", parent=previous, base=previous), full)
        previous = self.commit({"llms.txt": "100644"}, self.base)
        self.assertEqual(self.run_check("ChangeLog.md", parent=previous), full)

    def test_fallback(self):
        self.assertEqual(self.run_check(), full)
        for args in [dict(event="workflow_dispatch"), dict(head="0" * 40),
                     dict(base="0" * 40), dict(target="unavailable")]:
            with self.subTest(args=args):
                self.assertEqual(self.run_check("ChangeLog.md", **args), full)

    def test_unsafe_paths(self):
        for path in ["README.md", "docs/site/package.json", "ChangeLog.md\nmain.go", "docs/site/docs/new.md"]:
            with self.subTest(path=path):
                self.assertEqual(self.run_check(path), full)
        for mode in ["100755", "120000", None]:
            with self.subTest(mode=mode):
                self.assertEqual(self.run_check(modes={"ChangeLog.md": mode}), full)
        self.assertEqual(self.run_check(modes={"ChangeLog.md": None, "docs/site/docs/new.md": "100644"}), full)

    def test_gate(self):
        self.assertEqual(check["env"]["TARGET_SHA"], "${{ steps.target.outputs.sha }}")
        self.assertIn("changes", gate["hive-eest"]["needs"])
        self.assertEqual(gate["hive-eest"]["if"],
                         "github.event_name != 'pull_request' && needs.changes.outputs.code != 'false'")
        self.assertEqual(gate["ci-gate"]["if"], "always()")
        self.assertIn("docs-site", gate["ci-gate"]["needs"])


if __name__ == "__main__":
    unittest.main()
