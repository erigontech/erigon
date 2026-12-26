"""Exercise the workflow's notification step without contacting the service."""

import json
import os
from pathlib import Path
import subprocess
import unittest

import yaml


class ScanNotification(unittest.TestCase):
    def test_run_link(self):
        workflow = Path(__file__).resolve().parents[1] / "release-branch-sec-scan.yml"
        steps = yaml.safe_load(workflow.read_text(encoding="utf-8"))["jobs"]["report"]["steps"]
        step = next(s for s in steps if "GRAND" in s.get("env", {}))
        run_url = "https://github.com/example/project/actions/runs/123"
        stub = r"""curl() { printf '%s\0' "$@"; }"""
        for discover, scan, grand in [
            ("success", "success", "17"),
            ("failure", "skipped", "0"),
            ("success", "failure", "1"),
            ("success", "success", ""),
        ]:
            with self.subTest(discover=discover, scan=scan, grand=grand):
                env = dict(PATH=os.environ["PATH"], NOTIFICATION_WEBHOOK="https://example.invalid",
                           GRAND=grand, RUN_URL=run_url, SCAN_RESULT=scan, DISCOVER_RESULT=discover)
                result = subprocess.run(["bash", "-eo", "pipefail", "-c", stub + "\n" + step["run"]],
                                        env=env, check=True, stdout=subprocess.PIPE, text=True)
                args = result.stdout.split("\0")
                content = json.loads(args[args.index("-d") + 1])["content"]
                lines = content.splitlines()
                self.assertIn(f"Run: {run_url}", lines)
                self.assertNotIn(r"\n", content)
                if scan == "success" and grand:
                    self.assertIn(f"HIGH/CRITICAL findings across maintained branches: {grand}", lines)
                    self.assertIn("trivy-scan", content)
                else:
                    self.assertIn("failed", content)


if __name__ == "__main__":
    unittest.main()
