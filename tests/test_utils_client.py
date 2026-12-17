"""Tests for bridge/utils.py and bridge/client.py."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any

import pytest
from aiohttp import web

from astrbot_plugin_openbot_bridge.bridge import client as client_mod
from astrbot_plugin_openbot_bridge.bridge.client import OpenBotClient
from astrbot_plugin_openbot_bridge.bridge.utils import (
    audit_log,
    bridge_log,
    clamp_poll_interval,
    clamp_sync_hard_cap,
    clamp_timeout,
    logs_dir,
    pending_fingerprint,
    recent_audit,
    split_text,
)


# ----------------------------------------------------------------------
# bridge/utils.py
# ----------------------------------------------------------------------
def test_split_text_prefers_outside_newline_and_preserves_fences() -> None:
    intro = "前情提要：\n" + ("这是一段普通说明文字。\n" * 12)
    code_lines = [f"value_{i} = {i} * 1234567890  # line {i}" for i in range(25)]
    text = intro + "```python\n" + "\n".join(code_lines) + "\n```\n收尾总结。"

    chunks = split_text(text, limit=260)
    assert len(chunks) >= 3
    for chunk in chunks:
        # Every chunk must have balanced triple backticks
        assert chunk.count("```") % 2 == 0, f"Unbalanced fence in chunk:\n{chunk}"

    # Verify split inside code block closed and reopened ```python without slicing mid-line
    python_chunks = [c for c in chunks if "```python" in c]
    assert len(python_chunks) >= 2
    for chunk in python_chunks:
        for line in chunk.splitlines():
            if line.startswith("value_"):
                assert "# line " in line, f"Code line was sliced mid-line: {line!r}"


def test_config_clamping_bounds() -> None:
    assert clamp_poll_interval(0) == 0.5
    assert clamp_poll_interval(-3) == 0.5
    assert clamp_poll_interval(999) == 60.0
    assert clamp_poll_interval("bad", default=2.0) == 2.0
    assert clamp_poll_interval(float("nan"), default=1.5) == 1.5

    assert clamp_timeout(-5) == 10.0
    assert clamp_timeout(0) == 10.0
    assert clamp_timeout(999999) == 86400.0
    assert clamp_timeout("oops", default=600.0) == 600.0

    assert clamp_sync_hard_cap(999) == 120.0
    assert clamp_sync_hard_cap(1) == 10.0
    assert clamp_sync_hard_cap(100) == 100.0


def test_pending_fingerprint_stable_and_sensitive() -> None:
    p1 = {
        "prompts": [{"questions": [{"id": "q2", "question": "B?"}, {"id": "q1", "question": "A?"}]}],
        "approvals": [{"id": "a1", "reason": "run shell", "scope": "local"}],
    }
    p1_reordered = {
        "prompts": [{"questions": [{"id": "q1", "question": "A?"}, {"id": "q2", "question": "B?"}]}],
        "approvals": [{"id": "a1", "reason": "run shell", "scope": "local"}],
    }
    p2 = {
        "prompts": [],
        "approvals": [{"id": "a2", "reason": "delete file", "scope": "local"}],
    }

    fp1 = pending_fingerprint(p1)
    assert fp1 != ""
    assert fp1 == pending_fingerprint(p1_reordered)
    assert fp1 != pending_fingerprint(p2)
    assert pending_fingerprint({}) == ""


def test_bridge_log_and_audit_log_filter_secrets() -> None:
    secret_val = "sk-super-secret-value-9999"
    bridge_log(
        "info",
        "hello bridge",
        agent="AgentA",
        api_key=secret_val,
        access_token="tok-123",
        password="pw",
    )
    audit_log(
        "tool.call",
        target="demo_tool",
        params={"query": "hi", "api_key": secret_val},
        status="ok",
        elapsed_ms=12.34,
    )

    bridge_file = logs_dir() / "bridge.jsonl"
    audit_file = logs_dir() / "audit.jsonl"
    assert bridge_file.is_file()
    assert audit_file.is_file()

    bridge_raw = bridge_file.read_text(encoding="utf-8")
    audit_raw = audit_file.read_text(encoding="utf-8")
    assert secret_val not in bridge_raw
    assert "tok-123" not in bridge_raw
    assert secret_val not in audit_raw

    bridge_entry = json.loads(bridge_raw.strip().splitlines()[-1])
    assert bridge_entry["agent"] == "AgentA"
    assert "api_key" not in bridge_entry
    assert "access_token" not in bridge_entry
    assert "password" not in bridge_entry

    audits = recent_audit(5)
    assert len(audits) == 1
    assert audits[0]["action"] == "tool.call"
    assert audits[0]["param_keys"] == ["api_key", "query"]
    assert len(audits[0]["param_digest"]) == 16


# ----------------------------------------------------------------------
# bridge/client.py (against local mock aiohttp server)
# ----------------------------------------------------------------------
async def _start_mock_server(app: web.Application) -> tuple[web.AppRunner, str]:
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
    return runner, f"http://127.0.0.1:{port}"


def _write_conn(auto_dir: Path, url: str, token: str) -> None:
    url_file = auto_dir / "url"
    token_file = auto_dir / "token"
    url_file.write_text(url, encoding="utf-8")
    token_file.write_text(token, encoding="utf-8")
    # Bump mtime_ns deterministically to avoid coarse filesystem tick equality
    st = url_file.stat()
    os.utime(url_file, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000))
    st_t = token_file.stat()
    os.utime(token_file, ns=(st_t.st_atime_ns, st_t.st_mtime_ns + 1_000_000))


@pytest.mark.asyncio
async def test_client_401_and_port_restart_rereads_conn_and_retries(
    isolate_bridge_dirs: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    auto_dir = isolate_bridge_dirs["automation"]
    state: dict[str, Any] = {"token": "token-v1", "calls": 0}

    async def handle_agents(request: web.Request) -> web.Response:
        state["calls"] += 1
        auth = request.headers.get("Authorization", "")
        if auth != f"Bearer {state['token']}":
            # Simulate OpenBot rotating token on disk when returning 401
            _write_conn(auto_dir, state["url"], state["token"])
            return web.json_response({"error": "unauthorized"}, status=401)
        return web.json_response([{"id": "ag-1", "name": "AgentA"}])

    app1 = web.Application()
    app1.router.add_get("/v1/agents", handle_agents)
    runner1, url1 = await _start_mock_server(app1)
    state["url"] = url1
    _write_conn(auto_dir, url1, "token-v1")

    monkeypatch.setattr(client_mod, "backoff_seconds", lambda *a, **k: 0.01)

    cfg_map = {"agents_cache_seconds": 30}
    client = OpenBotClient(lambda: auto_dir, lambda g, k, d=None: cfg_map.get(k, d))
    try:
        agents = await client.list_agents()
        assert len(agents) == 1
        assert state["calls"] == 1

        # 30s TTL cache hit: should not hit server
        agents_cached = await client.list_agents()
        assert agents_cached == agents
        assert state["calls"] == 1

        # Rotate token on server side (client still holds stale token-v1) -> 401 -> re-read -> 200
        state["token"] = "token-v2"
        agents_refreshed = await client.list_agents(force_refresh=True)
        assert agents_refreshed[0]["id"] == "ag-1"
        assert state["calls"] == 3  # 1st cached + 401 + retry 200

        # Now simulate OpenBot restarting on a brand new port
        await runner1.cleanup()
        runner1 = None

        app2 = web.Application()
        app2.router.add_get("/v1/agents", handle_agents)
        runner2, url2 = await _start_mock_server(app2)
        state["url"] = url2
        state["token"] = "token-v3"
        try:
            # First request will hit dead url1, catch ClientError, invalidate(), re-read url2!
            # Write new conn right after dead port fails by writing it beforehand? Wait:
            # client cached url1 & token-v2 with mtime; update files on disk BEFORE request
            # OR test invalidate when mtime changes. Let's keep old mtime? No, OpenBot writes new url on restart.
            # Write url2 AFTER first failure via monkeypatching _connection or write url2 before and ensure cache had old url?
            # Even better: simulate url2 written to disk (new mtime) and verify client reconnects seamlessly.
            _write_conn(auto_dir, url2, "token-v3")
            agents_new = await client.list_agents(force_refresh=True)
            assert agents_new[0]["name"] == "AgentA"
            assert client.connection_info()["base_url"] == url2
        finally:
            await runner2.cleanup()
    finally:
        await client.close()
        if runner1 is not None:
            await runner1.cleanup()


@pytest.mark.asyncio
async def test_client_retries_429_and_500_and_send_message_contract(
    isolate_bridge_dirs: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    auto_dir = isolate_bridge_dirs["automation"]
    attempts = {"count": 0}
    captured_payload: dict[str, Any] = {}

    async def handle_send(request: web.Request) -> web.Response:
        attempts["count"] += 1
        body = await request.json()
        captured_payload.update(body)
        if attempts["count"] == 1:
            return web.json_response({"error": "rate limit"}, status=429)
        if attempts["count"] == 2:
            return web.json_response({"error": "internal"}, status=500)
        return web.json_response(
            {
                "deliveries": [
                    {"id": "deliv-other", "recipientAgentId": "ag-other"},
                    {"id": "deliv-target-123", "recipientAgentId": "ag-1"},
                ]
            }
        )

    app = web.Application()
    app.router.add_post("/v1/agents/{agent_id}/messages", handle_send)
    runner, url = await _start_mock_server(app)
    _write_conn(auto_dir, url, "tok-retry")

    monkeypatch.setattr(client_mod, "backoff_seconds", lambda *a, **k: 0.01)

    client = OpenBotClient(lambda: auto_dir, lambda g, k, d=None: d)
    try:
        delivery_id = await client.send_message("ag-1", "你好")
        assert delivery_id == "deliv-target-123"
        assert attempts["count"] == 3
        assert captured_payload["text"] == "你好"
        assert str(captured_payload["clientMessageId"]).startswith("astrbot-bridge-")
    finally:
        await client.close()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_client_await_answer_multi_round_pending_fingerprint(
    isolate_bridge_dirs: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    auto_dir = isolate_bridge_dirs["automation"]
    poll_count = {"n": 0}
    pending_phase = {"n": 0}

    async def handle_delivery(request: web.Request) -> web.Response:
        poll_count["n"] += 1
        if poll_count["n"] < 5:
            return web.json_response({"status": "running"})
        return web.json_response({"status": "completed", "answer": "搞定了！"})

    async def handle_pending(request: web.Request) -> web.Response:
        pending_phase["n"] += 1
        # Probe 1 & Probe 2: identical prompt -> should notify only once
        if pending_phase["n"] in (1, 2):
            return web.json_response(
                {"prompts": [{"questions": [{"id": "q1", "question": "要继续吗？"}]}]}
            )
        # Probe 3: new approval -> fingerprint changed -> should notify a second time
        return web.json_response(
            {"approvals": [{"id": "a1", "reason": "执行部署脚本", "scope": "local"}]}
        )

    app = web.Application()
    app.router.add_get("/v1/agents/{agent_id}/deliveries/{delivery_id}", handle_delivery)
    app.router.add_get("/v1/agents/{agent_id}/pending", handle_pending)
    runner, url = await _start_mock_server(app)
    _write_conn(auto_dir, url, "tok-pending")

    # Speed up polling without altering real clamp tests
    monkeypatch.setattr(client_mod, "clamp_poll_interval", lambda v, default=1.5: 0.01)
    monkeypatch.setattr(client_mod, "jitter", lambda ratio=0.15: 1.0)

    notifications: list[str] = []

    async def on_pending(summary: str) -> None:
        notifications.append(summary)

    client = OpenBotClient(lambda: auto_dir, lambda g, k, d=None: d)
    try:
        ans = await client.await_answer(
            "ag-1",
            "deliv-1",
            on_pending=on_pending,
            timeout=10,
            poll_interval=0.5,
            pending_every=1,
        )
        assert ans == "搞定了！"
        # Probe 1 (prompt) notified, Probe 2 (same prompt) suppressed, Probe 3 (approval) notified, Probe 4 (same approval) suppressed
        assert len(notifications) == 2
        assert "要继续吗？" in notifications[0]
        assert "执行部署脚本" in notifications[1]
    finally:
        await client.close()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_client_await_answer_interrupted_raises(
    isolate_bridge_dirs: dict[str, Path],
) -> None:
    auto_dir = isolate_bridge_dirs["automation"]

    async def handle_delivery(request: web.Request) -> web.Response:
        return web.json_response({"status": "interrupted", "error": "user cancelled"})

    app = web.Application()
    app.router.add_get("/v1/agents/{agent_id}/deliveries/{delivery_id}", handle_delivery)
    runner, url = await _start_mock_server(app)
    _write_conn(auto_dir, url, "tok-int")

    client = OpenBotClient(lambda: auto_dir, lambda g, k, d=None: d)
    try:
        with pytest.raises(RuntimeError, match="interrupted"):
            await client.await_answer("ag-1", "deliv-int", timeout=10)
    finally:
        await client.close()
        await runner.cleanup()
