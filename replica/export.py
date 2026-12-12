"""Reproducible Python archive from a closed file list. No environment discovery."""

from __future__ import annotations

import io
from hashlib import sha256
from importlib.resources import files
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from .evidence import PINS
from .workflow import canonical, require

MODULES = (
    "__init__",
    "__main__",
    "agent",
    "bench",
    "cli",
    "evidence",
    "export",
    "repair",
    "server",
    "streams",
    "viewer",
    "wire",
    "workflow",
)


def build():
    root = files("replica")
    members = {"__main__.py": b"from replica.cli import main\nraise SystemExit(main())\n"}
    for name in MODULES:
        members[f"replica/{name}.py"] = root.joinpath(name + ".py").read_bytes()
    members["replica/viewer.html"] = root.joinpath("viewer.html").read_bytes()
    for name, pin in PINS.items():
        data = root.joinpath("data").joinpath(name + ".json").read_bytes()
        require(sha256(data).hexdigest() == pin, "modified export evidence")
        members[f"replica/data/{name}.json"] = data
    for file in ("NOTICE", "OFL.txt", "Geist.woff2"):
        members["replica/data/" + file] = root.joinpath("data").joinpath(file).read_bytes()
    hashes = {k: sha256(v).hexdigest() for k, v in members.items()}
    members["SHA256.json"] = canonical(hashes).encode()
    out = io.BytesIO()
    with ZipFile(out, "w") as z:
        for path, contents in sorted(members.items()):
            info = ZipInfo(path, date_time=(2020, 1, 1, 0, 0, 0))
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            z.writestr(info, contents, compress_type=ZIP_DEFLATED, compresslevel=9)
    return out.getvalue()


def export(path):
    payload = build()
    with Path(path).open("xb") as f:
        f.write(payload)
    return {"archive": str(path), "sha256": sha256(payload).hexdigest(), "bytes": len(payload)}
