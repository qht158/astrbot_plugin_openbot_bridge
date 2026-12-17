"""Tests for bridge/tasks.py and main.py commands, subagent tools & inbound handling."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from astrbot_plugin_openbot_bridge.bridge import tasks as tasks_mod
from astrbot_plugin_openbot_bridge.bridge.tasks import TaskManager
from astrbot_plugin_openbot_bridge.bridge.utils import VERSION
from bridge_test_helpers import At, FakeEvent, File, Image, make_plugin


class StubClient:
    """In-memory OpenBotClient double for fast deterministic TaskManager & plugin tests."""

    def __init__(self, agents: list[dict[str, Any]] | None = None) -> None:
        self.agents = agents or [
            {"id": "ag-1", "name": "AgentA"},
            {"id": "ag-2", "name": "AgentB"},
            {"id": "ag-3", "name": "AgentBFlash"},
            {"id": "ag-4", "name": "AgentD"},
        ]
        self.sent: list[tuple[str, str]] = []
        self.interrupted: list[tuple[str, str]] = []
        self.await_calls: list[dict[str, Any]] = []
        self.last_error = ""
        self._counter = 0
        self.await_behavior: Any = None  # callable(agent_id, delivery_id, kwargs) -> str

    def connection_info(self) -> dict[str, Any]:
        return {"base_url": "http://127.0.0.1:4321", "token_loaded": True, "automation_dir": "/tmp"}

    async def list_agents(self, force_refresh: bool = False) -> list[dict[str, Any]]:
        return list(self.agents)

    async def send_message(self, agent_id: str, text: str) -> str:
        self._counter += 1
        self.sent.append((agent_id, text))
        return f"deliv-{self._counter:04d}"

    async def interrupt_delivery(self, agent_id: str, delivery_id: str) -> bool:
        self.interrupted.append((agent_id, delivery_id))
        return True

    async def await_answer(self, agent_id: str, delivery_id: str, **kwargs: Any) -> str:
        self.await_calls.append({"agent_id": agent_id, "delivery_id": delivery_id, **kwargs})
        if callable(self.await_behavior):
            return await self.await_behavior(agent_id, delivery_id, kwargs)
        return f"来自 {agent_id} 的回答"

    async def close(self) -> None:
        pass


def _plain_texts(sent_pairs: list[tuple[str, Any]]) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for umo, chain in sent_pairs:
        if hasattr(chain, "get_plain_text"):
            out.append((umo, chain.get_plain_text()))
        else:
            out.append((umo, str(chain)))
    return out


# ----------------------------------------------------------------------
# TaskManager: persistence, shutdown -> restore, timeout -> grace
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_task_persist_shutdown_and_restore_resumes(
    isolate_bridge_dirs: dict[str, Path],
) -> None:
    data_dir = isolate_bridge_dirs["data"]
    pushed: list[tuple[str, Any]] = []

    async def send_chain(umo: str, chain: Any) -> None:
        pushed.append((umo, chain))

    block_forever = asyncio.Event()
    client1 = StubClient()

    async def hang_first(agent_id: str, delivery_id: str, kwargs: dict[str, Any]) -> str:
        await block_forever.wait()
        return "unreachable"

    client1.await_behavior = hang_first
    tm1 = TaskManager(client1, lambda g, k, d=None: d, send_chain, data_dir=data_dir)
    rec, reused = await tm1.submit({"id": "ag-1", "name": "AgentA"}, "帮我写脚本", "umo:1", sender_id="u1")
    assert not reused
    tm1.spawn_watch(rec)
    await asyncio.sleep(0.05)

    # Simulate plugin reload / AstrBot shutdown
    await tm1.shutdown()
    persisted = json.loads((data_dir / "tasks.json").read_text(encoding="utf-8"))
    assert persisted["records"][0]["status"] == "waiting"
    assert persisted["records"][0]["delivery_id"] == rec.delivery_id

    # New TaskManager instance after reload restores and completes
    client2 = StubClient()

    async def quick_reply(agent_id: str, delivery_id: str, kwargs: dict[str, Any]) -> str:
        assert delivery_id == rec.delivery_id
        return "重启后续等拿到的结果"

    client2.await_behavior = quick_reply
    tm2 = TaskManager(client2, lambda g, k, d=None: d, send_chain, data_dir=data_dir)
    restored = await tm2.restore()
    assert restored == 1
    await asyncio.sleep(0.1)

    texts = [t for _, t in _plain_texts(pushed)]
    assert any("重启后续等拿到的结果" in t for t in texts)
    assert tm2.last_for("umo:1").status == "completed"  # type: ignore[union-attr]


@pytest.mark.asyncio
async def test_task_primary_timeout_grace_success_and_grace_timeout(
    isolate_bridge_dirs: dict[str, Path],
) -> None:
    data_dir = isolate_bridge_dirs["data"]
    pushed: list[tuple[str, Any]] = []

    async def send_chain(umo: str, chain: Any) -> None:
        pushed.append((umo, chain))

    cfg_map = {"timeout_seconds": 10, "timeout_grace_seconds": 20}
    client = StubClient()
    call_idx = {"n": 0}

    async def timeout_then_succeed(agent_id: str, delivery_id: str, kwargs: dict[str, Any]) -> str:
        call_idx["n"] += 1
        if call_idx["n"] == 1:
            raise TimeoutError("primary timeout")
        # Verify grace polling uses low-frequency interval (15~30s)
        assert kwargs.get("poll_interval") == 15.0
        assert kwargs.get("poll_interval_max") == 30.0
        return "宽限期内拿到的回答"

    client.await_behavior = timeout_then_succeed
    tm = TaskManager(client, lambda g, k, d=None: cfg_map.get(k, d), send_chain, data_dir=data_dir)
    rec, _ = await tm.submit({"id": "ag-1", "name": "AgentA"}, "长任务1", "umo:grace1")
    await tm.watch_and_push(rec)

    texts = [t for _, t in _plain_texts(pushed)]
    assert any("改为低频继续等待" in t for t in texts)
    assert any("宽限期内拿到的回答" in t for t in texts)
    assert rec.status == "completed"

    # Now test grace period also timing out -> user notified & status failed
    pushed.clear()

    async def always_timeout(agent_id: str, delivery_id: str, kwargs: dict[str, Any]) -> str:
        raise TimeoutError("still running")

    client.await_behavior = always_timeout
    rec2, _ = await tm.submit({"id": "ag-1", "name": "AgentA"}, "长任务2", "umo:grace2")
    await tm.watch_and_push(rec2)

    texts2 = [t for _, t in _plain_texts(pushed)]
    assert any("已停止自动轮询" in t for t in texts2)
    assert rec2.status == "failed"


@pytest.mark.asyncio
async def test_task_dedup_concurrency_cooldown(isolate_bridge_dirs: dict[str, Path]) -> None:
    data_dir = isolate_bridge_dirs["data"]
    client = StubClient()
    cfg_map = {
        "dedup_window_seconds": 45,
        "max_concurrent_per_umo": 2,
        "user_cooldown_seconds": 0,
    }
    tm = TaskManager(
        client,
        lambda g, k, d=None: cfg_map.get(k, d),
        lambda u, c: asyncio.sleep(0),
        data_dir=data_dir,
    )
    ag = {"id": "ag-1", "name": "AgentA"}

    r1, reused1 = await tm.submit(ag, "同一问题", "umo:d", sender_id="u1")
    assert not reused1
    r1_dup, reused_dup = await tm.submit(ag, "同一问题", "umo:d", sender_id="u1")
    assert reused_dup is True
    assert r1_dup.short_id == r1.short_id

    # Second distinct active task allowed (limit=2)
    await tm.submit(ag, "问题二", "umo:d", sender_id="u1")
    # Third active task rejected by max_concurrent_per_umo
    with pytest.raises(RuntimeError, match="已有 2 个任务在跑"):
        await tm.submit(ag, "问题三", "umo:d", sender_id="u1")

    # Cooldown check on another UMO
    cfg_map["user_cooldown_seconds"] = 30
    await tm.submit(ag, "冷却测试1", "umo:c1", sender_id="u-cool")
    with pytest.raises(RuntimeError, match="操作太频繁"):
        await tm.submit(ag, "冷却测试2", "umo:c2", sender_id="u-cool")


@pytest.mark.asyncio
async def test_push_text_retry_and_push_media(
    isolate_bridge_dirs: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Remove inter-chunk sleep delay in tests
    orig_sleep = asyncio.sleep
    monkeypatch.setattr(tasks_mod.asyncio, "sleep", lambda _s: orig_sleep(0))

    attempts: list[str] = []
    flaky_state = {"n": 0}

    async def flaky_send(umo: str, chain: Any) -> None:
        text = chain.get_plain_text() if hasattr(chain, "get_plain_text") else ""
        attempts.append(text)
        flaky_state["n"] += 1
        if flaky_state["n"] == 1:
            raise RuntimeError("transient platform error")

    tm = TaskManager(StubClient(), lambda g, k, d=None: d, flaky_send, data_dir=isolate_bridge_dirs["data"])
    failed = await tm.push_text("umo:p", "你好世界")
    assert failed == 0
    assert len(attempts) == 2

    # Permanent failure should append notice
    sent_notices: list[str] = []
    call_count = {"n": 0}

    async def fail_first_two(umo: str, chain: Any) -> None:
        call_count["n"] += 1
        text = chain.get_plain_text() if hasattr(chain, "get_plain_text") else ""
        if call_count["n"] <= 2:
            raise RuntimeError("blocked")
        sent_notices.append(text)

    tm_fail = TaskManager(StubClient(), lambda g, k, d=None: d, fail_first_two, data_dir=isolate_bridge_dirs["data"])
    failed_count = await tm_fail.push_text("umo:p2", "必败消息")
    assert failed_count == 1
    assert any("因平台限制没发出去" in m for m in sent_notices)

    # push_media: text + local image + local file
    img = tmp_path / "shot.png"
    doc = tmp_path / "report.txt"
    img.write_bytes(b"\x89PNG\r\n\x1a\n")
    doc.write_text("hello", encoding="utf-8")

    media_sent: list[Any] = []

    async def ok_send(umo: str, chain: Any) -> None:
        media_sent.append(chain)

    tm_media = TaskManager(StubClient(), lambda g, k, d=None: d, ok_send, data_dir=isolate_bridge_dirs["data"])
    res = await tm_media.push_media("umo:m", text="请查收", images=[str(img)], files=[str(doc)])
    assert res["sent_chunks"] == 1
    assert res["sent_media"] == 2
    assert res["failed_chunks"] == 0
    assert len(media_sent) == 3


# ----------------------------------------------------------------------
# OpenBotBridgePlugin: _pick_agents, /ask commands, multimodal, group @, sync relay
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_pick_agents_ambiguity_and_default_selection() -> None:
    plugin, _ = make_plugin({"bridge_general": {"target_agent": ""}})
    agents = [
        {"id": "a1", "name": "AgentBeta"},
        {"id": "a2", "name": "AgentBetaFlash"},
    ]
    picked, err = plugin._pick_agents(agents, "AgentBe")
    assert picked == []
    assert "匹配到多个助手" in err

    # Empty target_agent with >1 agents asks user to specify
    picked2, err2 = plugin._pick_agents(agents, "")
    assert picked2 == []
    assert "有多个智能体可用" in err2

    # Empty target_agent with exactly 1 agent auto-selects it
    picked3, err3 = plugin._pick_agents([agents[0]], "")
    assert len(picked3) == 1 and picked3[0]["id"] == "a1"
    assert err3 == ""

    await plugin.terminate()


@pytest.mark.asyncio
async def test_ask_subcommands_and_all_limits() -> None:
    plugin, _ = make_plugin({"bridge_general": {"only_admin": False, "max_all_targets": 2}})
    stub = StubClient()
    plugin.client = stub
    plugin.tasks.client = stub

    # /ask umo & status & diag
    ev = FakeEvent(admin=True, umo="aiocqhttp:FriendMessage:888")
    await plugin.cmd_ask(ev, "umo")
    assert "aiocqhttp:FriendMessage:888" in ev.sent_results[-1]

    await plugin.cmd_ask(ev, "status")
    assert "OpenBot 已连通" in ev.sent_results[-1]

    await plugin.cmd_ask(ev, "diag")
    assert f"OpenBot Bridge {VERSION} 诊断" in ev.sent_results[-1]

    # /ask all denied for non-admin
    non_admin = FakeEvent(admin=False, umo="aiocqhttp:FriendMessage:777")
    await plugin.cmd_ask(non_admin, "all 报个到")
    assert "只有管理员" in non_admin.sent_results[-1]

    # /ask all for admin truncates to max_all_targets=2
    block = asyncio.Event()

    async def slow_reply(agent_id: str, delivery_id: str, kwargs: dict[str, Any]) -> str:
        await block.wait()
        return "ok"

    stub.await_behavior = slow_reply
    await plugin.cmd_ask(ev, "all 群发测试")
    reply = ev.sent_results[-1]
    assert "只发了前 2 个助手" in reply
    assert len(stub.sent) == 2

    # /ask tasks & /ask last
    await plugin.cmd_ask(ev, "tasks")
    assert "本会话任务" in ev.sent_results[-1]

    await plugin.cmd_ask(ev, "last")
    assert "最近一次任务" in ev.sent_results[-1]

    # /ask cancel interrupts deliveries
    await plugin.cmd_ask(ev, "cancel")
    assert "已停止 2 个任务" in ev.sent_results[-1]
    assert len(stub.interrupted) == 2

    # openbot_delegate_async(agent="all") also obeys max_all_targets=2
    stub.sent.clear()
    ev_async = FakeEvent(admin=True, umo="aiocqhttp:FriendMessage:999")
    res = await plugin.tool_openbot_delegate_async(ev_async, "并行检查", agent="all")
    assert "只派发了前 2 个" in res
    assert len(stub.sent) == 2

    await plugin.terminate()


@pytest.mark.asyncio
async def test_inbound_pure_media_and_group_at_and_decoration(tmp_path: Path) -> None:
    umo_group = "aiocqhttp:GroupMessage:55555"
    plugin, _ = make_plugin(
        {
            "bridge_general": {
                "only_admin": False,
                "target_agent": "AgentA",
                "forward_all": True,
                "forward_umos": [umo_group],
                "forward_group_require_at": True,
            }
        }
    )
    stub = StubClient()
    plugin.client = stub
    plugin.tasks.client = stub

    img_path = str(tmp_path / "pic.png")
    file_path = str(tmp_path / "doc.pdf")

    # 1) Pure image in cmd_ask with @AgentA and empty text must NOT be dropped
    ev_cmd = FakeEvent(
        admin=True,
        private=True,
        umo="aiocqhttp:FriendMessage:123",
        components=[Image(img_path)],
    )
    await plugin.cmd_ask(ev_cmd, "@AgentA")
    assert len(stub.sent) == 1
    assert f"[图片] {img_path}" in stub.sent[0][1]

    # 2) Group message without @ should be ignored when forward_group_require_at=True
    stub.sent.clear()
    ev_group_no_at = FakeEvent(
        admin=True,
        private=False,
        umo=umo_group,
        sender_id="10086",
        sender_name="小明",
        text="普通聊天",
        components=[],
        wake_up=False,
    )
    await plugin.on_any_message(ev_group_no_at)
    await asyncio.sleep(0.05)
    assert not ev_group_no_at.stopped
    assert len(stub.sent) == 0

    # 3) Group pure file message WITH @bot must forward and carry [群聊 昵称(id)] + [文件]
    ev_group_at = FakeEvent(
        admin=True,
        private=False,
        umo=umo_group,
        sender_id="10086",
        sender_name="小明",
        text="",
        components=[At("999999"), File("doc.pdf", file_path)],
        wake_up=False,
        self_id="999999",
    )
    await plugin.on_any_message(ev_group_at)
    await asyncio.sleep(0.1)
    assert ev_group_at.stopped
    assert len(stub.sent) == 1
    forwarded = stub.sent[0][1]
    assert "[群聊 小明(10086)]" in forwarded
    assert f"[文件] doc.pdf {file_path}" in forwarded

    await plugin.terminate()


@pytest.mark.asyncio
async def test_openbot_delegate_sync_timeout_hands_off_to_background() -> None:
    plugin, ctx = make_plugin(
        {
            "bridge_general": {"target_agent": "AgentA"},
            "subagent": {"sync_timeout_seconds": 10, "sync_hard_cap_seconds": 100},
        }
    )
    stub = StubClient()
    calls = {"n": 0}

    async def timeout_first_then_answer(agent_id: str, delivery_id: str, kwargs: dict[str, Any]) -> str:
        calls["n"] += 1
        if calls["n"] == 1:
            raise TimeoutError("sync cap reached")
        return "后台接力完成的结果"

    stub.await_behavior = timeout_first_then_answer
    plugin.client = stub
    plugin.tasks.client = stub

    ev = FakeEvent(admin=True, umo="aiocqhttp:FriendMessage:444")
    reply = await plugin.tool_openbot_delegate(ev, "跑个大任务", agent="AgentA")
    assert "自动转入后台继续等待" in reply

    await asyncio.sleep(0.1)
    texts = [t for _, t in _plain_texts(ctx.sent)]
    assert any("后台接力完成的结果" in t for t in texts)

    await plugin.terminate()
