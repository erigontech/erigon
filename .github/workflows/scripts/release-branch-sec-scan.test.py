"""Exercise the workflow's notification step without contacting the service."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import yaml


class ScanNotification(unittest.TestCase):
    def test_run_link(self):
        workflow = Path(__file__).resolve().parents[1] / "release-branch-sec-scan.yml"
        steps = yaml.safe_load(workflow.read_text(encoding="utf-8"))["jobs"]["report"]["steps"]
        step = next(s for s in steps if "GRAND" in s.get("env", {}))
        run_url = "https://github.com/example/project/actions/runs/123"
        for discover, scan in [("success", "success"), ("failure", "skipped"), ("success", "failure")]:
            with self.subTest(discover=discover, scan=scan), tempfile.TemporaryDirectory() as tmp:
                env = dict(PATH=os.environ["PATH"], GRAND="1", RUN_URL=run_url,
                           SCAN_RESULT=scan, DISCOVER_RESULT=discover)
                for key in step["env"]:
                    if key.endswith("_WEBHOOK"):
                        env[key] = "https://example.invalid"
                stub = """
curl() {
    while [ "$#" -gt 1 ]; do
        if [ "$1" = -d ]; then printf '%s' "$2" > payload.json; return; fi
        shift
    done
    return 1
}
"""
                subprocess.run(["bash", "-eo", "pipefail", "-c", stub + step["run"]],
                               cwd=tmp, env=env, check=True)
                content = json.loads((Path(tmp) / "payload.json").read_text())["content"]
                self.assertIn(f"Run: {run_url}", content.splitlines())
                self.assertNotIn(r"\n", content)
                if scan == "success":
                    self.assertIn("trivy-scan", content)
                else:
                    self.assertIn("failed", content)


if __name__ == "__main__":
    unittest.main()
