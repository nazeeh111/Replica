"""Use the official MCP client to exercise an exported, isolated agent."""

import asyncio
import json
import sys
from importlib.metadata import version
from pathlib import Path

from mcp import ClientSession, StdioServerParameters, stdio_client


async def verify(archive):
    params = StdioServerParameters(command=sys.executable, args=["-I", "-S", str(archive), "agent"])
    async with stdio_client(params) as (reader, writer):
        async with ClientSession(reader, writer) as session:
            hello = await session.initialize()
            assert hello.serverInfo.name == "replica"
            specs = await session.list_tools()
            assert [tool.name for tool in specs.tools] == ["replica_check"]
            for case, verdict in (
                ("safe-retry", "pass"),
                ("uncertain", "unsupported"),
                ("blind-retry", "fail"),
                ("safe-retry", "pass"),
            ):
                workflow = json.loads(Path(f"examples/{case}.json").read_text())
                answer = await session.call_tool("replica_check", {"workflow": workflow})
                assert not answer.isError
                assert answer.structuredContent == json.loads(answer.content[0].text)
                assert answer.structuredContent["verdict"] == verdict
            print("MCP", version("mcp"), hello.protocolVersion, "checked all three verdicts")


if __name__ == "__main__":
    asyncio.run(verify(Path(sys.argv[1]).resolve(strict=True)))
