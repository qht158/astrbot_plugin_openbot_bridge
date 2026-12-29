"""审计高危项回归（v1.7.2）：批次串台、submit TOCTOU、回调 test 门禁、relay 失败/超时语义。

四个高危对应的可执行证据：

1. 批次按 (umo, batch_id) 隔离：同一 batch_id 出现在两个会话时，状态 / 计时器 / 汇总内容
   互不共享。
2. TaskManager.submit 的限流 / 去重 / 并发上限在同一个临界区里完成，并发提交无法绕过。
3. 回调 action=test 与其它管理动作一样受 allow_management_ops 约束，被拒绝时零副作用
   （不启动 stdio 进程、不外连、不保存配置、不启用服务）。
4. relay 如实反映投递结果：主代理回话但一个字节都没发出 = 失败；等锁超时与会话忙严格区分；
   总预算覆盖等锁 + 构建 + runner + 保存历史。
"""

from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from astrbot_plugin_openbot_bridge.bridge import relay as relay_mod
from astrbot_plugin_openbot_bridge.bridge.batcher import BatchManager
from astrbot_plugin_openbot_bridge.bridge.relay import (
    RelayBusy,
    RelayOutcome,
    RelayTimeout,
)
from astrbot_plugin_openbot_bridge.bridge.tasks import TaskManager, TaskRecord
from bridge_test_helpers import make_plugin

UMO_A = "aiocqhttp:FriendMessage:10001"
UMO_B = "aiocqhttp:GroupMessage:20002"
UMO_C = "aiocqhttp:FriendMessage:30003"


# ----------------------------------------------------------------------
# 替身
# ----------------------------------------------------------------------
class FakeReq:
    """够 _handle_* 用的最小请求对象。"""

    def __init__(
        self,
        body: dict[str, Any] | None = None,
        *,
        token: str = "",
        match: dict[str, str] | None = None,
        query: dict[str, str] | None = None,
    ) -> None:
        self.headers = {"Authorization": f"Bearer {token}"}
        self.match_info = dict(match or {})
        self.query = dict(query or {})
        self._body = body if body is not None else {}

    async def json(self) -> dict[str, Any]:
        return self._body


class SlowClient:
    """send_message 里 await 一下，制造真正的并发交错点。"""

    def __init__(self, delay: float = 0.02) -> None:
        self.delay = delay
        self.calls: list[tuple[str, str]] = []
        self.interrupts: list[tuple[str, str]] = []
        self._n = 0

    async def send_message(self, agent_id: str, text: str) -> str:
        self._n += 1
        self.calls.append((agent_id, text))
        await asyncio.sleep(self.delay)
        return f"delivery-{self._n}"

    async def interrupt_delivery(self, agent_id: str, delivery_id: str) -> bool:
        self.interrupts.append((agent_id, delivery_id))
        return True


def make_manager(
    tmp_path: Path,
    client: Any,
    overrides: dict[tuple[str, str], Any] | None = None,
) -> TaskManager:
    async def _send_chain(_umo: str, _chain: Any) -> None:
        return None

    table = dict(overrides or {})

    def cfg(group: str, key: str, default: Any = None) -> Any:
        return table.get((group, key), default)

    return TaskManager(client, cfg, _send_chain, data_dir=tmp_path / "data")


def make_record(**overrides: Any) -> TaskRecord:
    base: dict[str, Any] = {
        "short_id": "r001",
        "delivery_id": "del-1",
        "agent_id": "ag-1",
        "agent_name": "伙伴甲",
        "umo": UMO_A,
        "status": "completed",
        "delivery_mode": "relay",
        "batch_id": "batch-1",
    }
    base.update(overrides)
    return TaskRecord(**base)


# ----------------------------------------------------------------------
# 高危 1：批次按 (umo, batch_id) 隔离
# ----------------------------------------------------------------------
def make_batcher(
    *,
    window: float = 0.05,
    relay_fallback: bool = True,
) -> tuple[BatchManager, list[tuple[str, str]], list[tuple[str, str]], list[tuple[str, str]]]:
    relayed: list[tuple[str, str]] = []
    direct: list[tuple[str, str]] = []
    silent: list[tuple[str, str]] = []

    async def relay_handler(
        *,
        umo: str,
        text: str,
        sender_name: str = "",
        hint: str = "",
        deliver_direct: Any = None,
    ) -> RelayOutcome:
        relayed.append((umo, text))
        return RelayOutcome(ok=True, sent=True)

    async def direct_sender(umo: str, text: str) -> bool:
        direct.append((umo, text))
        return True

    async def silent_writer(umo: str, note: str, **_kw: Any) -> None:
        silent.append((umo, note))

    def cfg(group: str, key: str, default: Any = None) -> Any:
        if (group, key) == ("batcher", "batch_window_seconds"):
            return window
        if (group, key) == ("subagent", "relay_fallback_to_direct"):
            return relay_fallback
        return default

    manager = BatchManager(
        cfg,
        relay_handler=relay_handler,
        silent_writer=silent_writer,
        direct_sender=direct_sender,
    )
    # 窗口钳制下限是 3 秒，测试里直接换成毫秒级
    manager.window_seconds = lambda: window  # type: ignore[method-assign]
    return manager, relayed, direct, silent


@pytest.mark.asyncio
async def test_same_batch_id_in_two_sessions_never_shares_state() -> None:
    manager, relayed, _direct, _silent = make_batcher()
    assert manager.start_batch("batch-1", UMO_A, 2) is True
    assert manager.start_batch("batch-1", UMO_B, 2) is True
    assert set(manager._batches) == {(UMO_A, "batch-1"), (UMO_B, "batch-1")}

    a1 = make_record(short_id="a1", umo=UMO_A, agent_name="甲")
    b1 = make_record(short_id="b1", umo=UMO_B, agent_name="乙")
    c1 = make_record(short_id="c1", umo=UMO_C, agent_name="丙")

    # 别的会话用了同一个 batch_id：不得进入任何批次
    assert manager.should_buffer(c1) is False
    assert await manager.add_result(c1, answer="丙的结果") is False

    assert await manager.add_result(a1, answer="甲的结果") is True
    assert await manager.add_result(b1, answer="乙的结果") is True

    batch_a = manager._batches[(UMO_A, "batch-1")]
    batch_b = manager._batches[(UMO_B, "batch-1")]
    assert set(batch_a.results) == {"a1"}
    assert set(batch_b.results) == {"b1"}
    assert batch_a.umo == UMO_A and batch_b.umo == UMO_B

    # A 批到齐：只 flush A，B 不得被顺带带走
    a2 = make_record(short_id="a2", umo=UMO_A, agent_name="甲2")
    assert await manager.add_result(a2, answer="甲的结果2") is True
    assert batch_a.flushed is True
    assert batch_b.flushed is False
    assert len(relayed) == 1
    assert relayed[0][0] == UMO_A
    assert "a1" in relayed[0][1] and "a2" in relayed[0][1]
    assert "b1" not in relayed[0][1]

    # B 批到齐：独立 flush，内容只有自己的
    b2 = make_record(short_id="b2", umo=UMO_B, agent_name="乙2")
    assert await manager.add_result(b2, answer="乙的结果2") is True
    assert batch_b.flushed is True
    assert len(relayed) == 2
    assert relayed[1][0] == UMO_B
    assert "b1" in relayed[1][1] and "b2" in relayed[1][1]
    assert "a1" not in relayed[1][1]


@pytest.mark.asyncio
async def test_batch_window_timer_is_per_session() -> None:
    manager, relayed, _direct, _silent = make_batcher(window=0.05)
    manager.start_batch("batch-1", UMO_A, 2)
    manager.start_batch("batch-1", UMO_B, 2)

    await manager.add_result(make_record(short_id="a1", umo=UMO_A), answer="甲")
    await asyncio.sleep(0.2)

    batch_a = manager._batches[(UMO_A, "batch-1")]
    batch_b = manager._batches[(UMO_B, "batch-1")]
    assert batch_a.flushed is True
    assert batch_b.flushed is False
    assert batch_b.timer is None  # B 从未起表
    assert [umo for umo, _ in relayed] == [UMO_A]

    # A 已 flush 后的迟到结果不得再进批次（照常单发）
    late = make_record(short_id="a9", umo=UMO_A)
    assert await manager.add_result(late, answer="迟到") is False
    # B 仍然可以正常汇聚
    assert await manager.add_result(make_record(short_id="b1", umo=UMO_B), answer="乙") is True


@pytest.mark.asyncio
async def test_shutdown_archives_each_session_separately() -> None:
    manager, relayed, _direct, silent = make_batcher()
    manager.start_batch("batch-1", UMO_A, 2)
    manager.start_batch("batch-1", UMO_B, 2)
    await manager.add_result(make_record(short_id="a1", umo=UMO_A), answer="甲的结果")
    await manager.add_result(make_record(short_id="b1", umo=UMO_B), answer="乙的结果")

    await manager.shutdown()

    assert relayed == []
    assert len(silent) == 2
    umos = {umo for umo, _ in silent}
    assert umos == {UMO_A, UMO_B}
    note_a = next(note for umo, note in silent if umo == UMO_A)
    note_b = next(note for umo, note in silent if umo == UMO_B)
    assert "a1" in note_a and "b1" not in note_a
    assert "b1" in note_b and "a1" not in note_b


# ----------------------------------------------------------------------
# 高危 2：submit 原子临界区（限流 / 去重 / 并发上限）
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_submit_dedup_cannot_be_bypassed_by_concurrency(tmp_path: Path) -> None:
    client = SlowClient(delay=0.03)
    manager = make_manager(
        tmp_path,
        client,
        {("bridge_general", "dedup_window_seconds"): 45},
    )
    agent = {"id": "ag-1", "name": "伙伴甲"}

    results = await asyncio.gather(
        *[
            manager.submit(agent, "同一句话", UMO_A, sender_id="u1")
            for _ in range(5)
        ],
        return_exceptions=True,
    )

    assert len(client.calls) == 1, "并发去重被绕过：send_message 被调用了多次"
    ok = [r for r in results if not isinstance(r, BaseException)]
    assert len(ok) == 5
    assert sum(1 for _record, reused in ok if reused) == 4
    assert len({record.short_id for record, _ in ok}) == 1
    assert manager._active_count(UMO_A) == 1


@pytest.mark.asyncio
async def test_submit_cooldown_cannot_be_bypassed_by_concurrency(tmp_path: Path) -> None:
    client = SlowClient(delay=0.03)
    manager = make_manager(
        tmp_path,
        client,
        {
            ("bridge_general", "user_cooldown_seconds"): 30,
            ("bridge_general", "dedup_window_seconds"): 0,
        },
    )
    agent = {"id": "ag-1", "name": "伙伴甲"}

    results = await asyncio.gather(
        *[
            manager.submit(agent, f"第 {i} 句", UMO_A, sender_id="u1")
            for i in range(5)
        ],
        return_exceptions=True,
    )

    assert len(client.calls) == 1, "并发限流被绕过：同一发送者投递了多次"
    rejected = [r for r in results if isinstance(r, RuntimeError)]
    assert len(rejected) == 4
    assert all("太频繁" in str(r) for r in rejected)


@pytest.mark.asyncio
async def test_submit_concurrency_limit_cannot_be_bypassed(tmp_path: Path) -> None:
    client = SlowClient(delay=0.03)
    manager = make_manager(
        tmp_path,
        client,
        {
            ("bridge_general", "max_concurrent_per_umo"): 2,
            ("bridge_general", "dedup_window_seconds"): 0,
            ("bridge_general", "user_cooldown_seconds"): 0,
        },
    )
    agent = {"id": "ag-1", "name": "伙伴甲"}

    results = await asyncio.gather(
        *[
            manager.submit(agent, f"任务 {i}", UMO_A, sender_id="")
            for i in range(5)
        ],
        return_exceptions=True,
    )

    assert len(client.calls) == 2, "并发上限被绕过：投递数超过 max_concurrent_per_umo"
    rejected = [r for r in results if isinstance(r, RuntimeError)]
    assert len(rejected) == 3
    assert all("已有" in str(r) for r in rejected)
    assert manager._active_count(UMO_A) == 2


@pytest.mark.asyncio
async def test_submit_limit_is_per_session_and_other_umo_unaffected(tmp_path: Path) -> None:
    client = SlowClient(delay=0.02)
    manager = make_manager(
        tmp_path,
        client,
        {
            ("bridge_general", "max_concurrent_per_umo"): 1,
            ("bridge_general", "dedup_window_seconds"): 0,
        },
    )
    agent = {"id": "ag-1", "name": "伙伴甲"}

    results = await asyncio.gather(
        manager.submit(agent, "A 的任务", UMO_A),
        manager.submit(agent, "B 的任务", UMO_B),
        return_exceptions=True,
    )
    assert all(not isinstance(r, BaseException) for r in results)
    assert len(client.calls) == 2


# ----------------------------------------------------------------------
# 高危 3：回调 action=test 必须过管理门禁，且零副作用
# ----------------------------------------------------------------------
class RecordingMCPManager:
    def __init__(self) -> None:
        self.cfg: dict[str, Any] = {"mcpServers": {"srv": {"command": "python", "args": ["x.py"]}}}
        self.saved = 0
        self.test_calls: list[dict[str, Any]] = []
        self.enable_calls: list[str] = []
        self.disable_calls: list[str] = []
        self.reload_calls: list[str] = []

    def load_mcp_config(self) -> dict[str, Any]:
        return self.cfg

    def save_mcp_config(self, doc: dict[str, Any]) -> None:
        self.cfg = doc
        self.saved += 1

    async def test_mcp_server_connection(self, cfg: dict[str, Any]) -> list[str]:
        self.test_calls.append(dict(cfg))
        return ["tool"]

    async def enable_mcp_server(self, name: str, cfg: dict[str, Any]) -> None:
        self.enable_calls.append(name)

    async def disable_mcp_server(self, name: str) -> None:
        self.disable_calls.append(name)

    async def reload_mcp_server(self, name: str) -> None:
        self.reload_calls.append(name)


@pytest.mark.asyncio
async def test_callback_test_action_blocked_without_any_side_effect() -> None:
    mgr = RecordingMCPManager()
    plugin, _ctx = make_plugin(
        {"callback": {"enable_tool_callback": False, "allow_management_ops": False}},
        tool_manager=mgr,
    )
    plugin.callback.token = "unit-test-token"
    try:
        for cfg in (
            {"command": "python", "args": ["srv.py"]},  # stdio：会真的起进程
            {"url": "http://127.0.0.1:9/mcp"},  # HTTP：会真的外连
        ):
            resp = await plugin.callback._handle_manage_mcp_server(
                FakeReq(
                    {"action": "test", "config": cfg},
                    token=plugin.callback.token,
                    match={"server": "srv"},
                )
            )
            assert resp.status == 403

        assert mgr.test_calls == [], "被拒绝的 test 不得启动 stdio 进程或发起外连"
        assert mgr.saved == 0, "被拒绝的 test 不得保存 MCP 配置"
        assert mgr.enable_calls == []
        assert mgr.disable_calls == []
        assert mgr.reload_calls == []

        # 其它管理动作同样被拦，且同样零副作用
        for action in ("save", "delete", "enable", "disable", "reload"):
            resp = await plugin.callback._handle_manage_mcp_server(
                FakeReq(
                    {"action": action, "config": {"url": "http://127.0.0.1:9"}},
                    token=plugin.callback.token,
                    match={"server": "srv"},
                )
            )
            assert resp.status == 403, action
        assert mgr.test_calls == [] and mgr.saved == 0
        assert mgr.enable_calls == [] and mgr.disable_calls == [] and mgr.reload_calls == []
    finally:
        await plugin.terminate()


@pytest.mark.asyncio
async def test_callback_test_action_requires_auth_before_anything() -> None:
    mgr = RecordingMCPManager()
    plugin, _ctx = make_plugin(
        {"callback": {"enable_tool_callback": False, "allow_management_ops": True}},
        tool_manager=mgr,
    )
    plugin.callback.token = "unit-test-token"
    try:
        resp = await plugin.callback._handle_manage_mcp_server(
            FakeReq({"action": "test"}, token="wrong-token", match={"server": "srv"})
        )
        assert resp.status == 401
        assert mgr.test_calls == []
    finally:
        await plugin.terminate()


# ----------------------------------------------------------------------
# 高危 4：relay 失败 / 超时语义
# ----------------------------------------------------------------------
class FakeConvMgr:
    def __init__(self, cid: str = "cid-1") -> None:
        self.cid = cid
        self.conversation = SimpleNamespace(history=[])

    async def get_curr_conversation_id(self, _umo: str) -> str:
        return self.cid

    async def get_conversation(
        self, _umo: str, _cid: str, create_if_not_exists: bool = False
    ) -> Any:
        return self.conversation

    async def update_conversation(self, *_a: Any, **_kw: Any) -> None:
        return None


class FakePlatform:
    def meta(self) -> Any:
        return SimpleNamespace(id="aiocqhttp", name="aiocqhttp", support_proactive_message=True)


def prepare_relay_plugin(**subagent: Any) -> tuple[Any, Any]:
    plugin, ctx = make_plugin({"subagent": subagent})
    ctx.conversation_manager = FakeConvMgr()
    ctx.get_platform_inst = lambda _pid: FakePlatform()
    return plugin, ctx


class HangingRunner:
    """step_until_done 永远不结束，用来触发超时。"""

    def __init__(self) -> None:
        self.run_context = SimpleNamespace(messages=[])
        self.stats = None

    async def step_until_done(self, _max_steps: int):
        await asyncio.sleep(3600)
        if False:  # pragma: no cover - 仅为生成器语义
            yield None

    def get_final_llm_resp(self) -> Any:  # pragma: no cover - 走不到
        return SimpleNamespace(completion_text="")


class ReplyRunner:
    def __init__(self, reply: str, *, send_oper: bool = False) -> None:
        self.reply = reply
        self._send_oper = send_oper
        self.run_context = SimpleNamespace(messages=[])
        self.stats = None
        self.event: Any = None

    async def step_until_done(self, _max_steps: int):
        if self.event is not None:
            self.event._has_send_oper = self._send_oper
        if False:
            yield None

    def get_final_llm_resp(self) -> Any:
        return SimpleNamespace(completion_text=self.reply, role="assistant")


def install_build(monkeypatch: pytest.MonkeyPatch, runner_factory: Any) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    async def fake_build_main_agent(**kwargs: Any) -> Any:
        calls.append(kwargs)
        runner = runner_factory()
        runner.event = kwargs.get("event")
        return SimpleNamespace(
            agent_runner=runner,
            provider_request=kwargs["req"],
            conversation_events=None,
        )

    async def fake_save_agent_history(**_kwargs: Any) -> bool:
        return True

    monkeypatch.setattr(relay_mod, "build_main_agent", fake_build_main_agent)
    monkeypatch.setattr(relay_mod, "save_agent_history", fake_save_agent_history)
    monkeypatch.setattr(relay_mod, "_session_locks", None)
    monkeypatch.setattr(relay_mod, "active_event_registry", None)
    return calls


@pytest.mark.asyncio
async def test_relay_reply_without_any_send_is_reported_as_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """主代理回话了，但插件一个字节都没发出去：必须如实报失败。"""
    plugin, ctx = prepare_relay_plugin()
    install_build(monkeypatch, lambda: ReplyRunner("指标涨了 12%！"))

    async def failing_push(_umo: str, _text: str) -> int:
        return 1  # push_text 返回失败条数

    monkeypatch.setattr(plugin.tasks, "push_text", failing_push)

    outcome = await plugin.relay.relay(UMO_A, "汇报内容")
    assert outcome.ok is False
    assert outcome.sent is False
    assert outcome.fallback is False
    assert outcome.characters == len("指标涨了 12%！")
    assert "没有发出去" in outcome.error
    assert ctx.sent == []
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_explicit_no_reply_stays_silent_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugin, _ctx = prepare_relay_plugin()
    install_build(monkeypatch, lambda: ReplyRunner("[NO_REPLY]"))
    outcome = await plugin.relay.relay(UMO_A, "汇报内容")
    assert outcome.ok is True
    assert outcome.sent is False
    assert outcome.silent is True
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_runner_timeout_is_timeout_not_busy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugin, _ctx = prepare_relay_plugin()
    install_build(monkeypatch, HangingRunner)

    with pytest.raises(RelayTimeout) as excinfo:
        await plugin.relay._relay_turn(
            UMO_A, "汇报", "", "", [], deadline=time.monotonic() + 0.15
        )
    assert "没有回完" in str(excinfo.value)
    assert "会话被占用" not in str(excinfo.value)
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_build_timeout_is_timeout_not_busy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugin, _ctx = prepare_relay_plugin()

    async def hanging_build(**_kwargs: Any) -> Any:
        await asyncio.sleep(3600)

    monkeypatch.setattr(relay_mod, "build_main_agent", hanging_build)
    monkeypatch.setattr(relay_mod, "_session_locks", None)
    monkeypatch.setattr(relay_mod, "active_event_registry", None)

    with pytest.raises(RelayTimeout) as excinfo:
        await plugin.relay._relay_turn(
            UMO_A, "汇报", "", "", [], deadline=time.monotonic() + 0.15
        )
    assert "构建主代理超时" in str(excinfo.value)
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_history_save_timeout_is_timeout_not_busy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugin, _ctx = prepare_relay_plugin()
    install_build(monkeypatch, lambda: ReplyRunner("已回话"))

    async def hanging_save(**_kwargs: Any) -> bool:
        await asyncio.sleep(3600)

    monkeypatch.setattr(relay_mod, "save_agent_history", hanging_save)

    with pytest.raises(RelayTimeout) as excinfo:
        await plugin.relay._relay_turn(
            UMO_A, "汇报", "", "", [], deadline=time.monotonic() + 0.15
        )
    assert "保存对话历史超时" in str(excinfo.value)
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_exhausted_budget_never_starts_turn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugin, _ctx = prepare_relay_plugin()
    calls = install_build(monkeypatch, lambda: ReplyRunner("已回话"))

    with pytest.raises(RelayTimeout) as excinfo:
        await plugin.relay._relay_turn(
            UMO_A, "汇报", "", "", [], deadline=time.monotonic() - 1.0
        )
    assert "总超时预算已用尽" in str(excinfo.value)
    assert calls == [], "预算耗尽时不得构建主代理"
    await plugin.terminate()


class NeverLock:
    """永远拿不到会话锁。"""

    def acquire_lock(self, _umo: str) -> Any:
        @asynccontextmanager
        async def _cm() -> Any:
            await asyncio.sleep(3600)
            yield None

        return _cm()


class InstantLock:
    def acquire_lock(self, _umo: str) -> Any:
        @asynccontextmanager
        async def _cm() -> Any:
            yield None

        return _cm()


@pytest.mark.asyncio
async def test_lock_wait_timeout_is_busy_and_never_starts_turn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugin, _ctx = prepare_relay_plugin()
    calls = install_build(monkeypatch, lambda: ReplyRunner("已回话"))
    monkeypatch.setattr(relay_mod, "_session_locks", NeverLock())

    with pytest.raises(RelayBusy) as excinfo:
        await plugin.relay._run_locked(
            UMO_A, "汇报", "", "", [], deadline=time.monotonic() + 0.15
        )
    assert "会话被占用" in str(excinfo.value)
    assert calls == [], "没拿到会话锁时不得构建主代理"
    await plugin.terminate()


@pytest.mark.asyncio
async def test_turn_timeout_after_lock_is_not_busy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugin, _ctx = prepare_relay_plugin()
    install_build(monkeypatch, HangingRunner)
    monkeypatch.setattr(relay_mod, "_session_locks", InstantLock())

    with pytest.raises(RelayTimeout):
        await plugin.relay._run_locked(
            UMO_A, "汇报", "", "", [], deadline=time.monotonic() + 0.15
        )
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_entry_timeout_falls_back_and_reports_timeout_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugin, _ctx = prepare_relay_plugin(relay_fallback_to_direct=True)
    install_build(monkeypatch, HangingRunner)
    monkeypatch.setattr(plugin.relay, "timeout_seconds", lambda: 0.15)

    delivered: list[str] = []

    async def deliver_direct(text: str) -> bool:
        delivered.append(text)
        return True

    outcome = await plugin.relay.relay(UMO_A, "汇报内容", deliver_direct=deliver_direct)
    assert outcome.fallback is True
    assert outcome.sent is True
    assert "没有回完" in outcome.error
    assert "会话被占用" not in outcome.error
    assert delivered == ["汇报内容"]
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_entry_timeout_without_fallback_sends_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugin, _ctx = prepare_relay_plugin(relay_fallback_to_direct=False)
    install_build(monkeypatch, HangingRunner)
    monkeypatch.setattr(plugin.relay, "timeout_seconds", lambda: 0.15)

    delivered: list[str] = []

    async def deliver_direct(text: str) -> bool:
        delivered.append(text)
        return True

    outcome = await plugin.relay.relay(UMO_A, "汇报内容", deliver_direct=deliver_direct)
    assert outcome.ok is False
    assert outcome.fallback is False
    assert outcome.sent is False
    assert delivered == [], "关闭直发兜底时不得偷偷直发"
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_entry_lock_busy_reports_busy_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugin, _ctx = prepare_relay_plugin(relay_fallback_to_direct=True)
    calls = install_build(monkeypatch, lambda: ReplyRunner("已回话"))
    monkeypatch.setattr(relay_mod, "_session_locks", NeverLock())
    monkeypatch.setattr(plugin.relay, "timeout_seconds", lambda: 0.15)

    delivered: list[str] = []

    async def deliver_direct(text: str) -> bool:
        delivered.append(text)
        return True

    outcome = await plugin.relay.relay(UMO_A, "汇报内容", deliver_direct=deliver_direct)
    assert outcome.fallback is True
    assert outcome.sent is True
    assert delivered == ["汇报内容"]
    assert "会话被占用" in outcome.error
    assert calls == []
    await plugin.terminate()


@pytest.mark.asyncio
async def test_relay_reentry_placeholder_blocks_second_wakeup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """防重入必须在第一次 await 之前占位，否则两个并发请求都会唤醒主代理。"""
    plugin, _ctx = prepare_relay_plugin()
    started = asyncio.Event()
    release = asyncio.Event()
    calls: list[dict[str, Any]] = []

    async def fake_build_main_agent(**kwargs: Any) -> Any:
        calls.append(kwargs)
        started.set()
        await release.wait()
        runner = ReplyRunner("已回话")
        runner.event = kwargs.get("event")
        return SimpleNamespace(
            agent_runner=runner,
            provider_request=kwargs["req"],
            conversation_events=None,
        )

    monkeypatch.setattr(relay_mod, "build_main_agent", fake_build_main_agent)
    monkeypatch.setattr(relay_mod, "save_agent_history", lambda **_kw: _true())
    monkeypatch.setattr(relay_mod, "_session_locks", None)
    monkeypatch.setattr(relay_mod, "active_event_registry", None)

    first = asyncio.create_task(plugin.relay.relay(UMO_A, "第一条"))
    await asyncio.wait_for(started.wait(), timeout=2)

    second = await plugin.relay.relay(UMO_A, "第二条")
    assert second.ok is False
    assert "正在私信转述中" in second.error

    release.set()
    first_outcome = await first
    assert first_outcome.ok is True
    assert len(calls) == 1, "同一会话并发 relay 只能唤醒主代理一次"
    await plugin.terminate()


async def _true() -> bool:
    return True


@pytest.mark.asyncio
async def test_host_chat_timeout_is_not_busy(monkeypatch: pytest.MonkeyPatch) -> None:
    plugin, _ctx = prepare_relay_plugin()
    install_build(monkeypatch, HangingRunner)
    monkeypatch.setattr(relay_mod, "_session_locks", InstantLock())
    monkeypatch.setattr(plugin.relay, "timeout_seconds", lambda: 0.15)

    outcome = await plugin.relay.ask(UMO_A, "群聊消息")
    assert outcome.ok is False
    assert outcome.busy is False, "已拿到会话锁后的超时不得报成会话忙"
    assert "超时" in outcome.error or "没有回完" in outcome.error
    await plugin.terminate()


@pytest.mark.asyncio
async def test_host_chat_lock_wait_reports_busy(monkeypatch: pytest.MonkeyPatch) -> None:
    plugin, _ctx = prepare_relay_plugin()
    calls = install_build(monkeypatch, lambda: ReplyRunner("已回话"))
    monkeypatch.setattr(relay_mod, "_session_locks", NeverLock())
    monkeypatch.setattr(plugin.relay, "timeout_seconds", lambda: 0.15)

    outcome = await plugin.relay.ask(UMO_A, "群聊消息")
    assert outcome.ok is False
    assert outcome.busy is True
    assert calls == []
    await plugin.terminate()


@pytest.mark.asyncio
async def test_host_chat_turn_budget_exhausted(monkeypatch: pytest.MonkeyPatch) -> None:
    plugin, _ctx = prepare_relay_plugin()
    calls = install_build(monkeypatch, lambda: ReplyRunner("已回话"))

    with pytest.raises(RelayTimeout) as excinfo:
        await plugin.relay._host_chat_turn(
            UMO_A,
            "群聊消息",
            channel_name="",
            sender_name="",
            recent_context="",
            allow_tools=False,
            persist_history=False,
            deadline=time.monotonic() - 1.0,
        )
    assert "总超时预算已用尽" in str(excinfo.value)
    assert calls == []
    await plugin.terminate()
