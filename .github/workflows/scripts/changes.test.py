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


class Changes(unittest.TestCase):
    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, text=True).strip()

    def commit(self):
        self.git("add", "-A")
        self.git("-c", "user.name=Test", "-c", "user.email=test@example.com",
                 "commit", "--allow-empty", "-qm", "test")
        return self.git("rev-parse", "HEAD")

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.git("init", "-q")
        for name in ["ChangeLog.md", "docs/site/docs/a.mdx", "docs/site/package.json",
                     "llms-full.txt", "main.go", "Makefile", ".claude/rules/branch-naming.md"]:
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("base")
        self.base = self.commit()

    def run_check(self, event="merge_group", target=None, base=None, head=None):
        sha = self.commit()
        self.git("reset", "--soft", "HEAD^")
        data = {"merge_group": {"base_ref": "refs/heads/main", "base_sha": base or self.base,
                                "head_sha": head or sha},
                "pull_request": {"base": {"sha": base or self.base}}}
        with tempfile.TemporaryDirectory() as tmp:
            payload = Path(tmp) / "event.json"
            payload.write_text(json.dumps(data))
            output = Path(tmp) / "output"
            env = dict(os.environ, GITHUB_EVENT_NAME=event, GITHUB_SHA=sha,
                       GITHUB_EVENT_PATH=str(payload), GITHUB_OUTPUT=str(output),
                       TARGET_SHA=target or self.base)
            subprocess.run([sys.executable, "-c", check["run"]], cwd=self.root, env=env, check=True)
            return dict(line.split("=") for line in output.read_text().splitlines())

    def test_changelog(self):
        (self.root / "ChangeLog.md").write_text("update")
        self.assertEqual(self.run_check(), dict(code="false", docs_site="true", pq="false"))

    def test_site_and_generated_files(self):
        for name in ["docs/site/docs/a.mdx", "llms-full.txt", ".claude/rules/branch-naming.md"]:
            (self.root / name).write_text("update")
        self.assertEqual(self.run_check("pull_request"), dict(code="false", docs_site="true", pq="false"))

    def test_mixed_group(self):
        (self.root / "main.go").write_text("code")
        (self.root / "ChangeLog.md").write_text("update")
        self.assertEqual(self.run_check()["code"], "true")

    def test_speculative_parent(self):
        (self.root / "main.go").write_text("earlier code")
        previous = self.commit()
        (self.root / "ChangeLog.md").write_text("update")
        self.assertEqual(self.run_check(base=previous)["code"], "true")

    def test_pq(self):
        (self.root / "Makefile").write_text("build")
        self.assertEqual(self.run_check("pull_request"), dict(code="true", docs_site="false", pq="true"))

    def test_fallback(self):
        for args in [dict(), dict(event="workflow_dispatch"), dict(head="0" * 40),
                     dict(base="0" * 40), dict(target="unavailable")]:
            with self.subTest(args=args):
                if args:
                    (self.root / "ChangeLog.md").write_text(str(args))
                self.assertEqual(self.run_check(**args), dict(code="true", docs_site="true", pq="true"))

    def test_unsafe_paths(self):
        for name in ["docs/site/package.json", "ChangeLog.md\nmain.go", "docs/site/docs/new.md"]:
            with self.subTest(name=name):
                (self.root / name).write_text("change")
                self.assertEqual(self.run_check()["code"], "true")
        page = self.root / "ChangeLog.md"
        page.chmod(0o755)
        self.assertEqual(self.run_check()["code"], "true")
        page.unlink()
        page.symlink_to("main.go")
        self.assertEqual(self.run_check()["code"], "true")
        page.unlink()
        self.assertEqual(self.run_check()["code"], "true")
        (self.root / "main.go").rename(page)
        self.assertEqual(self.run_check()["code"], "true")

    def test_gate(self):
        self.assertIn("changes", gate["hive-eest"]["needs"])
        self.assertIn("needs.changes.outputs.code != 'false'", gate["hive-eest"]["if"])
        self.assertIn("github.event_name != 'pull_request'", gate["hive-eest"]["if"])
        self.assertEqual(gate["ci-gate"]["if"], "always()")
        self.assertIn("docs-site", gate["ci-gate"]["needs"])


if __name__ == "__main__":
    unittest.main()
