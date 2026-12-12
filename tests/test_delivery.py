import io
import json
import subprocess
import sys
import unittest
import zipfile
from contextlib import redirect_stdout
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

from replica.agent import PROTOCOL
from replica.bench import benchmark
from replica.cli import main
from replica.evidence import load_data
from replica.export import build
from replica.viewer import content
from replica.workflow import canonical
from studies.package import compact


def case():
    return json.loads(Path("examples/safe-retry.json").read_text())


class Delivery(unittest.TestCase):
    def test_packaged_examples_match_the_checkout(self):
        from replica import example
        from replica.bench import EXAMPLES

        for name in EXAMPLES:
            expected = json.loads(Path(f"examples/{name}.json").read_text())
            self.assertEqual(example(name), expected)
            with redirect_stdout(io.StringIO()) as out:
                self.assertEqual(main(["example", name]), 0)
            self.assertEqual(json.loads(out.getvalue()), expected)

    def test_cli_codes(self):
        for name, label, code in (
            ("safe-retry", "pass", 0),
            ("uncertain", "unsupported", 2),
            ("blind-retry", "fail", 1),
        ):
            out = io.StringIO()
            with redirect_stdout(out):
                rc = main(["check", f"examples/{name}.json"])
            self.assertEqual(rc, code)
            self.assertEqual(json.loads(out.getvalue())["verdict"], label)

    def test_agent_stdio(self):
        messages = [
            {
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": PROTOCOL,
                    "capabilities": {},
                    "clientInfo": {"name": "test", "version": "1"},
                },
            },
            {"method": "notifications/initialized"},
            {"id": 2, "method": "tools/list"},
            {
                "id": 3,
                "method": "tools/call",
                "params": {"name": "replica_check", "arguments": {"workflow": case()}},
            },
            {
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "replica_check",
                    "arguments": {"workflow": case(), "target": "changed"},
                },
            },
        ]
        lines = "\n".join(canonical({"jsonrpc": "2.0", **m}) for m in messages) + "\n"
        proc = subprocess.run(
            [sys.executable, "-m", "replica", "agent"],
            text=True,
            input=lines,
            capture_output=True,
            check=True,
            timeout=60,
        )
        replies = [json.loads(line) for line in proc.stdout.splitlines()]
        self.assertEqual([r["id"] for r in replies], [1, 2, 3, 4])
        self.assertEqual(replies[1]["result"]["tools"][0]["name"], "replica_check")
        self.assertEqual(
            [r["result"]["structuredContent"]["verdict"] for r in replies[2:]],
            ["pass", "unsupported"],
        )

    def test_closed_archive(self):
        with patch.dict("os.environ", {"PRIVATE_CANARY": "fixture-sentinel-in-environment"}):
            first = build()
        self.assertEqual(first, build())
        with zipfile.ZipFile(io.BytesIO(first)) as archive:
            manifest = json.loads(archive.read("SHA256.json"))
            self.assertEqual(sorted(archive.namelist()), sorted([*manifest, "SHA256.json"]))
            for filename, digest in manifest.items():
                data = archive.read(filename)
                self.assertEqual(sha256(data).hexdigest(), digest)
                self.assertNotIn(b"fixture-sentinel-in-environment", data)
                self.assertNotIn("work/", filename)
                self.assertNotIn("studies/", filename)
        self.assertLess(len(first), 400000)

    def test_viewer_keeps_input_as_data(self):
        job = case()
        job["steps"].append(
            {"send": ["XRANGE", "jobs", "-", "+"], "expect": "</script><script>unsafe()</script>"}
        )
        html = content(job)
        self.assertNotIn("<script>unsafe()", html)
        self.assertIn(r"\u003c/script\u003e", html)
        self.assertIn("font/woff2;base64,", html)
        self.assertNotIn("__REPLICA_DATA__", html)

    def test_compact_benchmark(self):
        self.assertEqual(compact(), load_data("bench"))
        data = benchmark()
        self.assertEqual(data["paired_replay"], data["primary"]["paired"])
        self.assertEqual(data["primary"]["passes"], 168)
