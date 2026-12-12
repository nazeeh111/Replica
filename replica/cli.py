"""JSON commands. The check command exits 0 pass, 1 fail or 2 unsupported."""

from __future__ import annotations

import argparse
import signal
import sys
from pathlib import Path

from . import Replica, Unsupported, __version__, check, profile
from .bench import EXAMPLES, example
from .evidence import SERVICE, unsupported
from .repair import demonstration, repair, run_lab
from .workflow import MAX_BYTES, canonical, parse, require


def read(path):
    if path == "-":
        return parse(sys.stdin.buffer.read(MAX_BYTES + 1))
    with Path(path).open("rb") as f:
        return parse(f.read(MAX_BYTES + 1))


def parser():
    p = argparse.ArgumentParser(
        prog="replica", description="Offline Valkey Streams workflow checks"
    )
    p.add_argument("--version", action="version", version=__version__)
    commands = p.add_subparsers(dest="action", required=True)
    for name, description in (
        ("check", "check a workflow, exit 0 pass, 1 fail, 2 unsupported"),
        ("serve", "listen on loopback for RESP2 clients"),
        ("evidence", "inspect pinned observations, rules and expiry"),
    ):
        cmd = commands.add_parser(name, help=description)
        cmd.add_argument("--target", default=SERVICE, help=f"exact service, default {SERVICE}")
        cmd.add_argument("--control", type=Path, help="also require matching revalidation receipt")
        if name == "check":
            cmd.add_argument("workflow", help="JSON file or - for stdin")
        if name == "serve":
            cmd.add_argument("--port", type=int, default=0, help="0 chooses a free port")
    commands.add_parser("demo", help="verify the historical repair and a fresh case")
    sample = commands.add_parser("example", help="print a bundled workflow for check or view")
    sample.add_argument("name", choices=EXAMPLES)
    commands.add_parser("agent", help="MCP tools over standard input and output")
    commands.add_parser("benchmark", help="replay the frozen primary test set offline")
    commands.add_parser("reproduce", help="reproduce the historical false pass")
    fix = commands.add_parser("repair", help="fit the repair from a separate historical probe")
    fix.add_argument("--out", required=True, type=Path)
    retest = commands.add_parser(
        "retest", help="apply the fitted patch in a clean lab and rerun both cases"
    )
    retest.add_argument("patch", type=Path)
    archive = commands.add_parser("export", help="write a self-contained Python archive")
    archive.add_argument("path", type=Path)
    report = commands.add_parser("view", help="write a self-contained HTML viewer")
    report.add_argument("path", type=Path)
    report.add_argument(
        "--workflow", help="also inspect a local workflow (its data will be embedded)"
    )
    return p


def run(args):
    action = args.action
    if action == "agent":
        from .agent import serve

        return serve()
    if action in ("serve", "check", "evidence"):
        control = read(args.control) if args.control is not None else None
        if args.control is not None:
            require(isinstance(control, dict), "invalid control receipt")
        options = {"target": args.target, "control": control}
        if action == "check":
            result = check(read(args.workflow), **options)
            print(canonical(result))
            return {"pass": 0, "fail": 1, "unsupported": 2}[result["verdict"]]
        if action == "serve":
            require(0 <= args.port <= 65535, "invalid port")
            with Replica(**options).listen(args.port) as (host, port):
                print(canonical({"host": host, "port": port, "target": args.target}), flush=True)
                try:
                    while True:
                        signal.pause()
                except KeyboardInterrupt:
                    return 0
        result = profile(**options)
    elif action == "demo":
        result = demonstration()
    elif action == "example":
        result = example(args.name)
    elif action == "benchmark":
        from .bench import benchmark

        result = benchmark()
    elif action == "reproduce":
        result = run_lab()
        require(result["false_pass"], "witness did not reproduce")
    elif action == "repair":
        result = repair()
        with args.out.open("x", encoding="utf8") as f:
            f.write(canonical(result) + "\n")
    elif action == "retest":
        patch = read(args.patch)
        require(isinstance(patch, dict), "missing patch")
        result = {
            "historical": True,
            "original": run_lab(patch=patch),
            "fresh": run_lab(patch=patch, fresh=True),
        }
        for label in ("original", "fresh"):
            row = result[label]
            require(row["offline"] == row["reference"], f"{label} reference mismatch")
    elif action == "export":
        from .export import export

        result = export(args.path)
    elif action == "view":
        from .viewer import render

        program = read(args.workflow) if args.workflow else None
        result = render(args.path, program)
    print(canonical(result))
    return 0


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        return run(args)
    except Unsupported as exc:
        result = unsupported(str(exc))
    except FileExistsError:
        result = unsupported("output exists, select a new path")
    except (OSError, ValueError, TypeError, KeyError, RecursionError, OverflowError):
        result = unsupported("input or evidence invalid, or local resource unavailable")
    print(canonical(result))
    return 2
