"""Verify the published files as data. Never import code from a downloaded zip."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from zipfile import ZipFile

DIST = Path("releases/v0.1.0")
SOURCES = {
    "replica-agent.md": "integrations/replica/SKILL.md",
    "replica-pairs.csv": "studies/results/pairs.csv",
    "replica-study.json": "studies/results/report.json",
}
WHEEL = "replica_streams-0.1.0-py3-none-any.whl"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def verify(source=False):
    allow = set(SOURCES) | {WHEEL, "replica.pyz", "replica-viewer.html"}
    require({f.name for f in DIST.iterdir()} == allow | {"SHA256SUMS"}, "unexpected files")
    lines = (DIST / "SHA256SUMS").read_text().splitlines()
    require(
        lines == [f"{digest((DIST / k).read_bytes())}  {k}" for k in sorted(allow)],
        "release checksum mismatch",
    )
    with ZipFile(DIST / "replica.pyz") as archive, ZipFile(DIST / WHEEL) as wheel:
        manifest = json.loads(archive.read("SHA256.json"))
        require(
            sorted(archive.namelist()) == sorted([*manifest, "SHA256.json"]), "archive inventory"
        )
        require(len(set(wheel.namelist())) == len(wheel.namelist()), "duplicate wheel entry")
        require(archive.testzip() is None and wheel.testzip() is None, "invalid archive")
        paths = {n for n in manifest if n.startswith("replica/")}
        info = "replica_streams-0.1.0.dist-info/"
        metadata = {
            info + n
            for n in (
                "METADATA",
                "RECORD",
                "WHEEL",
                "entry_points.txt",
                "licenses/LICENSE",
                "licenses/CAUSALOS-LICENSE",
            )
        }
        require(set(wheel.namelist()) == paths | metadata, "wheel inventory")
        for name, expected in manifest.items():
            raw = archive.read(name)
            require(digest(raw) == expected, "archive integrity")
            if name in paths:
                require(raw == wheel.read(name), "wheel and CLI disagree")
        if source:
            import io

            from replica.export import build
            from replica.viewer import content

            with ZipFile(io.BytesIO(build())) as generated:
                # Compare uncompressed bytes so zlib versions need not be identical.
                require(sorted(generated.namelist()) == sorted(archive.namelist()), "extra member")
                for name in generated.namelist():
                    require(generated.read(name) == archive.read(name), f"runtime drift in {name}")
            require(
                content().encode() == (DIST / "replica-viewer.html").read_bytes(), "viewer drift"
            )
            for name, original in SOURCES.items():
                require(
                    (DIST / name).read_bytes() == Path(original).read_bytes(), f"drift in {name}"
                )
    return {"release": "v0.1.0", "files": len(allow), "verified": True, "source_compared": source}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source", action="store_true", help="also compare with the release sources"
    )
    print(json.dumps(verify(parser.parse_args().source)))
