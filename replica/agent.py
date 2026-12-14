"""Minimal MCP stdio integration. One tool, no path, credentials or network capability."""

from __future__ import annotations

import sys

from . import __version__
from .evidence import SERVICE, check
from .workflow import MAX_BYTES, canonical, parse

PROTOCOL = "2025-11-25"
TOOL = {
    "name": "replica_check",
    "description": (
        "Check a bounded Valkey Streams workflow in fresh local state. A verdict of unsupported "
        "requires a real service check. Supply a steps array of {send: [tokens]} with optional "
        "expect or if_reply/then/else. For loss before, after or either, give on_timeout steps. "
        "If unreached_loss is present, the client skipped that request. Recovery was not tested. "
        "Use stream jobs and group team. The expect object is the exact terminal state with "
        "entries [[id,job]], pending [[id,owner,count]], cursor string. No secrets or live URLs."
    ),
    "inputSchema": {
        "type": "object",
        "properties": {
            "workflow": {
                "type": "object",
                "required": ["steps", "expect"],
                "properties": {
                    "steps": {"type": "array", "items": {"type": "object"}},
                    "expect": {"type": "object"},
                    "name": {"type": "string"},
                    "forbid": {"type": "object"},
                },
                "additionalProperties": False,
            },
            "target": {"type": "string", "default": SERVICE},
        },
        "required": ["workflow"],
        "additionalProperties": False,
    },
    "annotations": {"readOnlyHint": True, "idempotentHint": True, "openWorldHint": False},
}


class Agent:
    def __init__(self):
        self.state = "new"

    def dispatch(self, msg):
        valid = (
            isinstance(msg, dict)
            and msg.get("jsonrpc") == "2.0"
            and isinstance(msg.get("method"), str)
        )
        request = valid and "id" in msg
        envelope = {"jsonrpc": "2.0", "id": msg.get("id") if request else None}

        def error(code, text):
            return {**envelope, "error": {"code": code, "message": text}}

        if not valid or (request and type(msg["id"]) not in (int, str)):
            return error(-32600, "Invalid request")
        method = msg["method"]
        params = msg.get("params", {})
        if not request:
            if method == "notifications/initialized" and self.state == "initializing":
                self.state = "ready"
            return None
        if not isinstance(params, dict):
            return error(-32602, "Invalid params")
        if method == "initialize":
            if self.state != "new" or not isinstance(params.get("protocolVersion"), str):
                return error(-32602, "Invalid initialization")
            self.state = "initializing"
            result = {
                "protocolVersion": PROTOCOL,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "replica", "version": __version__},
            }
        elif method == "ping":
            result = {}
        elif self.state != "ready":
            return error(-32002, "Initialize first")
        elif method == "tools/list":
            result = {"tools": [TOOL]}
        elif method == "tools/call":
            args = params.get("arguments")
            if (
                params.get("name") != TOOL["name"]
                or not isinstance(args, dict)
                or "workflow" not in args
                or set(args) - {"workflow", "target"}
            ):
                return error(-32602, "Invalid tool or arguments")
            verdict = check(args["workflow"], target=args.get("target", SERVICE))
            result = {
                "structuredContent": verdict,
                "content": [{"type": "text", "text": canonical(verdict)}],
                "isError": False,
            }
        else:
            return error(-32601, "Method not found")
        return {**envelope, "result": result}


def serve():
    agent = Agent()
    while line := sys.stdin.buffer.readline(MAX_BYTES + 1):
        try:
            if len(line) > MAX_BYTES:
                while line and not line.endswith(b"\n"):
                    line = sys.stdin.buffer.readline(MAX_BYTES)
                raise ValueError
            answer = agent.dispatch(parse(line))
        except (ValueError, TypeError, RecursionError):
            answer = {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": "Parse error"},
            }
        if answer is not None:
            print(canonical(answer), flush=True)
