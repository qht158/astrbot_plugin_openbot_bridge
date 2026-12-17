"""Smoke tests for Shared/astrbot_mcp_server.py and astrbot_push.ps1."""

from __future__ import annotations

import hashlib
import os
import importlib.util
import subprocess
from pathlib import Path
from typing import Any

import pytest
from aiohttp import web

PLUGIN_DIR = Path(__file__).resolve().parent.parent
MCP_DIR = PLUGIN_DIR / "mcp"
MCP_SERVER_PATH = MCP_DIR / "astrbot_mcp_server.py"
DEV_PUSH_PS1 = PLUGIN_DIR / "astrbot_push.ps1"
SHARED_PUSH_PS1 = Path(os.environ["OPENBOT_SHARED_DIR"]) / "astrbot_push.ps1" if os.environ.get("OPENBOT_SHARED_DIR") else None


def _load_mcp_server_module() -> Any:
    spec = importlib.util.spec_from_file_location("astrbot_mcp_server_testmod", MCP_SERVER_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.asyncio
async def test_mcp_server_top_level_umo_and_send_im(
    isolate_bridge_dirs: dict[str, Path],
    tmp_path: Path,
) -> None:
    mod = _load_mcp_server_module()
    cb_dir = isolate_bridge_dirs["callback"]

    captured: list[tuple[str, dict[str, Any]]] = []

    async def handle_tool_call(request: web.Request) -> web.Response:
        assert request.headers.get("Authorization") == "Bearer cb-tok-123"
        body = await request.json()
        captured.append((request.path, body))
        return web.json_response({"status": "ok", "tool": request.match_info["name"], "result": "tool-ok"})

    async def handle_mcp_call(request: web.Request) -> web.Response:
        assert request.headers.get("Authorization") == "Bearer cb-tok-123"
        body = await request.json()
        captured.append((request.path, body))
        return web.json_response({"status": "ok", "result": "mcp-ok"})

    async def handle_im_send(request: web.Request) -> web.Response:
        assert request.headers.get("Authorization") == "Bearer cb-tok-123"
        body = await request.json()
        captured.append((request.path, body))
        return web.json_response(
            {
                "status": "ok",
                "umo": body["umo"],
                "sent_chunks": 1,
                "sent_media": len(body.get("images") or []),
                "failed_chunks": 0,
            }
        )

    app = web.Application()
    app.router.add_post("/v1/tools/{name}/call", handle_tool_call)
    app.router.add_post("/v1/mcp/servers/{server}/tools/{tool}/call", handle_mcp_call)
    app.router.add_post("/v1/im/send", handle_im_send)

    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
    (cb_dir / "url").write_text(f"http://127.0.0.1:{port}", encoding="utf-8")
    (cb_dir / "token").write_text("cb-tok-123", encoding="utf-8")

    try:
        # 1) astrbot_call_tool puts umo at top-level JSON, NOT inside arguments
        r1 = await mod.astrbot_call_tool(
            tool_name="demo_tool",
            arguments_json='{"query": "hello"}',
            umo="aiocqhttp:FriendMessage:100001",
        )
        assert r1 == "tool-ok"
        path1, body1 = captured[0]
        assert path1 == "/v1/tools/demo_tool/call"
        assert body1["umo"] == "aiocqhttp:FriendMessage:100001"
        assert body1["arguments"] == {"query": "hello"}
        assert "umo" not in body1["arguments"]

        # 2) astrbot_call_mcp_tool puts umo at top-level JSON, NOT inside arguments
        r2 = await mod.astrbot_call_mcp_tool(
            server_name="demo_mcp",
            tool_name="search_memory",
            arguments_json='{"q": "coffee"}',
            umo="aiocqhttp:FriendMessage:100001",
        )
        assert r2 == "mcp-ok"
        path2, body2 = captured[1]
        assert path2 == "/v1/mcp/servers/demo_mcp/tools/search_memory/call"
        assert body2["umo"] == "aiocqhttp:FriendMessage:100001"
        assert body2["arguments"] == {"q": "coffee"}
        assert "umo" not in body2["arguments"]

        # 3) astrbot_send_im sends text + local image via /v1/im/send
        img = tmp_path / "pic.png"
        img.write_bytes(b"\x89PNG\r\n\x1a\n")
        r3 = await mod.astrbot_send_im(
            umo="aiocqhttp:FriendMessage:100001",
            text="测试图文推送",
            image_path=str(img),
        )
        assert "本地回调" in r3
        assert "媒体：1" in r3
        path3, body3 = captured[2]
        assert path3 == "/v1/im/send"
        assert body3["images"] == [str(img)]
    finally:
        await runner.cleanup()


def test_astrbot_push_ps1_syntax_and_shared_sync() -> None:
    assert DEV_PUSH_PS1.is_file()
    if SHARED_PUSH_PS1 is not None and SHARED_PUSH_PS1.is_file():
        # Exact byte equality between plugin copy and Shared copy when OPENBOT_SHARED_DIR is configured
        h_dev = hashlib.sha256(DEV_PUSH_PS1.read_bytes()).hexdigest()
        h_shared = hashlib.sha256(SHARED_PUSH_PS1.read_bytes()).hexdigest()
        assert h_dev == h_shared, f"astrbot_push.ps1 mismatch: dev={h_dev[:12]} shared={h_shared[:12]}"

    # Windows PowerShell 5.1 parser check (zero syntax errors)
    ps_cmd = (
        "$errs = $null; $toks = $null; "
        f"[System.Management.Automation.Language.Parser]::ParseFile('{DEV_PUSH_PS1}', [ref]$toks, [ref]$errs) | Out-Null; "
        "if ($errs.Count -gt 0) { $errs | ForEach-Object { $_.Message }; exit 1 } else { Write-Output 'PS_SYNTAX_OK' }"
    )
    proc = subprocess.run(
        ["powershell.exe", "-NoProfile", "-Command", ps_cmd],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert proc.returncode == 0, f"PowerShell syntax errors:\n{proc.stdout}\n{proc.stderr}"
    assert "PS_SYNTAX_OK" in proc.stdout
