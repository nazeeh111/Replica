"""Run in a fresh empty directory with an installed wheel and no network interfaces up."""

import errno
import hashlib
import json
import os
import socket
import subprocess
import sys
import zipfile
from pathlib import Path


def run(*args, status=0):
    command = [sys.executable, "-I", "-S", "replica.pyz", *args]
    proc = subprocess.run(command, capture_output=True, text=True, timeout=60)
    assert proc.returncode == status, (proc.stdout, proc.stderr)
    return json.loads(proc.stdout)


def explain_failure(exc_type, exc, tb):
    # Expose the failing check location as an annotation even without downloadable logs.
    while tb.tb_next:
        tb = tb.tb_next
    print(
        f"::error file=scripts/isolated.py,line={tb.tb_lineno}::Isolation check failed ({exc_type.__name__})"
    )
    sys.__excepthook__(exc_type, exc, tb)


sys.excepthook = explain_failure
assert os.geteuid() != 0
# An inherited sysfs mount may describe the runner's original network namespace.
# Query the kernel from this process instead, and require even loopback to be down.
assert [name for _, name in socket.if_nameindex()] == ["lo"]
# Filtering a JSON link dump with "show up" can leave empty records. Check
# the actual interface name and flags in the unfiltered namespace instead.
links = json.loads(subprocess.check_output(["ip", "-j", "link", "show"]))
assert len(links) == 1 and links[0]["ifname"] == "lo"
assert "UP" not in links[0]["flags"] and links[0]["operstate"] == "DOWN"
# Inspect this namespace's routing tables, independent of procfs formatting.
for family in ("-4", "-6"):
    assert not subprocess.check_output(["ip", family, "route", "show", "default"]).strip()
# A UDP connect resolves a route without sending a datagram. Use TEST-NET-1.
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
    assert probe.connect_ex(("192.0.2.1", 9)) in {errno.ENETUNREACH, errno.EHOSTUNREACH}
assert set(os.environ) <= {"PATH", "HOME", "LANG", "LC_CTYPE", "PYTHONUTF8"}
assert not list(Path.home().iterdir())
assert not list(Path.cwd().iterdir())
from replica import __version__, check
from replica.export import export

print("Isolated wheel", __version__, "UID", os.geteuid(), "interfaces", socket.if_nameindex())
assert check({})["verdict"] == "unsupported"
dummy = b"replica-private-synthetic-canary"
Path("private.trace").write_bytes(dummy)
Path.home().joinpath("unused").write_bytes(dummy)
export("replica.pyz")
with zipfile.ZipFile("replica.pyz") as z:
    hashes = json.loads(z.read("SHA256.json"))
    inventory = {
        "__main__.py",
        "replica/__init__.py",
        "replica/__main__.py",
        "replica/agent.py",
        "replica/bench.py",
        "replica/cli.py",
        "replica/evidence.py",
        "replica/export.py",
        "replica/repair.py",
        "replica/server.py",
        "replica/streams.py",
        "replica/viewer.py",
        "replica/wire.py",
        "replica/workflow.py",
        "replica/viewer.html",
        "replica/data/profile.json",
        "replica/data/witness.json",
        "replica/data/bench.json",
        "replica/data/Geist.woff2",
        "replica/data/OFL.txt",
        "replica/data/NOTICE",
    }
    assert hashes.keys() == inventory
    assert sorted(z.namelist()) == sorted([*hashes, "SHA256.json"])
    for name, expected in hashes.items():
        data = z.read(name)
        assert dummy not in data and hashlib.sha256(data).hexdigest() == expected
        assert name.endswith((".py", ".json", ".html", ".woff2", "OFL.txt", "NOTICE"))
    case = json.loads(z.read("replica/data/witness.json"))["regression"]["program"]
assert run("reproduce")["false_pass"]
run("repair", "--out", "repair.json")
rerun = run("retest", "repair.json")
assert rerun["original"]["offline"]["verdict"] == "fail"
assert rerun["fresh"]["offline"]["verdict"] == "pass"
Path("case.json").write_text(json.dumps(case))
assert run("check", "case.json")["verdict"] == "pass"
assert run("check", "case.json", "--target", "other", status=2)["verdict"] == "unsupported"
assert run("benchmark")["primary"]["passes"] == 168
run("view", "viewer.html")
run("export", "second.pyz")
assert Path("replica.pyz").read_bytes() == Path("second.pyz").read_bytes()
print(
    "Credential-free export, branch repair, fresh replay, viewer, benchmark and byte comparison passed"
)
