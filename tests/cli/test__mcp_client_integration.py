"""HTTP integration tests for the MCP client."""

from __future__ import annotations

import asyncio
import json
import socket

import pytest
import uvicorn
from mcp.client.streamable_http import DEFAULT_MAX_SSE_EVENT_SIZE
from mcp.server.mcpserver import MCPServer
from mcp.types import TextContent

from deephaven_mcp.cli._mcp_client import McpClient


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.timeout(30)
async def test_large_tool_result_over_http() -> None:
    payload = "x" * (DEFAULT_MAX_SSE_EVENT_SIZE + 1)
    app = MCPServer("large-response-test")

    @app.tool()
    async def large() -> dict[str, str]:
        return {"data": payload}

    server = uvicorn.Server(
        uvicorn.Config(app.streamable_http_app(), log_level="error")
    )
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen()
        port = sock.getsockname()[1]
        task = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            while not server.started:
                if task.done():
                    await task
                    raise RuntimeError("HTTP server stopped before starting")
                await asyncio.sleep(0.01)
            async with McpClient(f"http://127.0.0.1:{port}/mcp") as client:
                result = await client.call_tool("large")
            assert result.structured_content == {"data": payload}
            assert isinstance(result.content[0], TextContent)
            assert json.loads(result.content[0].text) == {"data": payload}
        finally:
            server.should_exit = True
            await task
