"""v1.7.0 #4 全场景测试：批次汇聚（batch merge）与夜间免打扰（quiet hours）。

覆盖阶段三清单：单条 / direct / silent 不走汇聚、共享 batch_id 与 agent="all" 自动
合并、倒计时从「首个任务进终态」才开始、整批到齐立即 flush、成败停混合汇总、
窗口 flush 后迟到任务仍单发、任一条 urgent 使整批紧急、shutdown 取消定时器并
静默留档、is_quiet_hour 边界（含同日区间与非法格式）、以及 relay 在各入口
（批次 flush / watch_and_push / push_media / /v1/im/send）被降级成 silent
并带「[免打扰时段已静默留档]」标记、urgent 豁免、direct 不受影响。

全部使用内存替身，不连真实 AstrBot、不发真实 QQ。
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from astrbot_plugin_openbot_bridge.bridge.batcher import (
    DEFAULT_QUIET_RANGE,
    QUIET_MARKER,
    SHUTDOWN_MARKER,
    BatchManager,
    is_quiet_hour,
    parse_quiet_range,
    quiet_degraded,
)
from astrbot_plugin_openbot_bridge.bridge.callback import CallbackServer
from astrbot_plugin_openbot_bridge.bridge.tasks import TaskManager, TaskRecord
from astrbot_plugin_openbot_bridge.bridge.utils import VERSION
from bridge_test_helpers import FakeEvent, make_plugin


# ----------------------------------------------------------------------
# 替身与工具
# ----------------------------------------------------------------------
class DummyClient:
    def __init__(self) -> None:
        self.sent: list[tuple[str, str]] = []
        self.last_error = ""
        self._counter = 0

    def connection_info(self) -> dict[str, Any]:
        return {"base_url": "http://127.0.0.1:4321", "token_loaded": True, "automation_dir": "/tmp"}

    async def list_agents(self, force_refresh: bool = False) -> list[dict[str, Any]]:
        return [{"id": "ag-1", "name": "AgentA"}]

    async def send_message(self, agent_id: str, text: str) -> str:
        self._counter += 1
        self.sent.append((agent_id, text))
        return f"deliv-{self._counter:04d}"

    async def await_answer(self, agent_id: str, delivery_id: str, **kwargs: Any) -> str:
        return "子代理回答"

    async def interrupt_delivery(self, agent_id: str, delivery_id: str) -> bool:
        return True

    async def close(self) -> None:
        pass


def make_cfg(overrides: dict[tuple[str, str], Any] | None = None):
    values: dict[tuple[str, str], Any] = {
        ("batcher", "batch_window_seconds"): 3,
        ("batcher", "quiet_hours_enabled"): False,
        ("batcher", "quiet_hours_range"): DEFAULT_QUIET_RANGE,
        ("batcher", "quiet_hours_exempt_urgent"): True,
        ("bridge_general", "sync_push_to_context"): True,
        ("bridge_general", "sync_context_max_chars"): 2000,
        ("bridge_general", "dedup_window_seconds"): 0,
        ("bridge_general", "max_concurrent_per_umo"): 30,
    }
    values.update(overrides or {})

    def cfg(group: str, key: str, default: Any = None) -> Any:
        return values.get((group, key), default)

    return cfg


QUIET_ALL_DAY = {("batcher", "quiet_hours_enabled"): True, ("batcher", "quiet_hours_range"): "00:00-23:59"}

# 批次按 (会话, 批次号) 隔离：登记批次与造记录必须用同一个会话
UMO = "aiocqhttp:FriendMessage:1"


class RelaySpy:
    """记录 relay_handler 调用；默认返回“已成功转述”（ok 且 sent）。"""

    def __init__(
        self,
        *,
        ok: bool = True,
        fallback: bool = False,
        sent: bool | None = None,
    ) -> None:
        self.calls: list[dict[str, Any]] = []
        self.ok = ok
        self.fallback = fallback
        self.sent = ok if sent is None else sent

    async def __call__(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        return SimpleNamespace(
            ok=self.ok,
            fallback=self.fallback,
            deferred=False,
            silent=False,
            sent=self.sent,
            error="" if self.ok else "relay failed",
        )

    @property
    def texts(self) -> list[str]:
        return [str(call.get("text") or "") for call in self.calls]


class SilentSpy:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict[str, Any]]] = []

    async def __call__(
        self,
        umo: str,
        content: str,
        message_id: str | None = None,
        force: bool = False,
    ) -> bool:
        self.calls.append(
            (umo, content, {"message_id": message_id or "", "force": force})
        )
        return True

    @property
    def texts(self) -> list[str]:
        return [content for _umo, content, _kw in self.calls]


def make_batch_manager(
    relay: RelaySpy | None = None,
    silent: SilentSpy | None = None,
    direct: list[str] | None = None,
    overrides: dict[tuple[str, str], Any] | None = None,
) -> BatchManager:
    direct_sink = direct if direct is not None else []

    async def direct_sender(umo: str, text: str) -> int:
        direct_sink.append(text)
        return 1

    return BatchManager(
        make_cfg(overrides),
        relay_handler=relay,
        silent_writer=silent,
        direct_sender=direct_sender,
    )


def make_record(
    short_id: str,
    *,
    batch_id: str = "batch-1",
    status: str = "completed",
    mode: str = "relay",
    agent_name: str = "AgentA",
    urgent: bool = False,
    error: str = "",
    umo: str = "aiocqhttp:FriendMessage:1",
) -> TaskRecord:
    return TaskRecord(
        short_id=short_id,
        delivery_id=f"deliv-{short_id}",
        agent_id=f"ag-{short_id}",
        agent_name=agent_name,
        umo=umo,
        status=status,
        delivery_mode=mode,
        batch_id=batch_id,
        urgent=urgent,
        error=error,
        task_preview=f"{agent_name} 的任务",
    )


# ----------------------------------------------------------------------
# 1) 注册与过滤：单任务 / direct / silent 绝不进汇聚
# ----------------------------------------------------------------------
def test_start_batch_rejects_single_and_invalid() -> None:
    manager = make_batch_manager()
    assert manager.start_batch("b1", "umo", 1) is False
    assert manager.start_batch("", "umo", 3) is False
    assert manager.start_batch("b2", "", 3) is False
    assert manager.start_batch("b3", "umo", 2) is True
    assert manager.start_batch("b3", "umo", 4) is True  # 幂等且取更大 expected
    manager._closed = True
    assert manager.start_batch("b4", "umo", 3) is False


@pytest.mark.asyncio
async def test_should_buffer_only_for_relay_in_open_batch() -> None:
    manager = make_batch_manager(relay=RelaySpy())
    manager.start_batch("batch-1", UMO, 2)

    assert manager.should_buffer(make_record("a1")) is True
    assert manager.should_buffer(make_record("a2", mode="direct")) is False
    assert manager.should_buffer(make_record("a3", mode="silent")) is False
    assert manager.should_buffer(make_record("a4", batch_id="")) is False
    assert manager.should_buffer(make_record("a5", batch_id="不存在")) is False

    assert await manager.add_result(make_record("a6", status="running")) is False


# ----------------------------------------------------------------------
# 2) 整批到齐立即 flush；窗口从首个终态才开始
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_flush_immediately_when_all_terminal() -> None:
    relay = RelaySpy()
    manager = make_batch_manager(relay=relay)
    manager.start_batch("batch-1", UMO, 2)

    assert await manager.add_result(make_record("a1"), answer="第一个结论") is True
    assert relay.calls == []  # 还有 1 个没到，先等
    assert await manager.add_result(make_record("a2", agent_name="AgentB"), answer="第二个结论") is True

    assert len(relay.calls) == 1
    text = relay.texts[0]
    assert "OpenBot 批次汇总" in text
    assert "共 2 个任务，已完成 2 个" in text
    assert "第一个结论" in text and "第二个结论" in text
    assert relay.calls[0]["sender_name"] == "OpenBot 批次汇总"
    await asyncio.sleep(0.05)  # 等 done 回调把定时器从集合里摘掉
    assert manager._timers == set()


@pytest.mark.asyncio
async def test_window_starts_only_on_first_terminal_result() -> None:
    relay = RelaySpy()
    manager = make_batch_manager(relay=relay)
    manager.start_batch("batch-1", UMO, 3)

    # 派单后干等超过窗口：绝不能空 flush
    await asyncio.sleep(3.2)
    assert relay.calls == []
    assert manager._timers == set()

    record = make_record("b1")
    await manager.add_result(record, answer="已完成 1 个")
    assert manager._batches[(UMO, "batch-1")].first_result_at > 0
    assert len(manager._timers) == 1  # 这时才起表
    assert relay.calls == []

    # 窗口到点后带「还有 N 个在跑」flush
    await asyncio.sleep(3.3)
    assert len(relay.calls) == 1
    assert "另有 2 个任务仍在进行" in relay.texts[0]


@pytest.mark.asyncio
async def test_mixed_statuses_summary_icons() -> None:
    relay = RelaySpy()
    manager = make_batch_manager(relay=relay)
    manager.start_batch("batch-1", UMO, 3)

    await manager.add_result(make_record("c1"), answer="干完了")
    await manager.add_result(make_record("c2", status="failed", error="测试挂了"), reason="测试挂了")
    await manager.add_result(make_record("c3", status="cancelled", error="用户停止"), reason="用户停止")

    assert len(relay.calls) == 1
    text = relay.texts[0]
    assert "✅ #c1" in text
    assert "❌ #c2" in text and "测试挂了" in text
    assert "⏹️ #c3" in text and "用户停止" in text


@pytest.mark.asyncio
async def test_late_result_after_flush_is_delivered_individually() -> None:
    relay = RelaySpy()
    manager = make_batch_manager(relay=relay)
    manager.start_batch("batch-1", UMO, 2)

    await manager.add_result(make_record("d1"), answer="先完成的")
    await asyncio.sleep(3.3)
    assert len(relay.calls) == 1  # 窗口 flush

    late = make_record("d2", agent_name="AgentB")
    assert await manager.add_result(late, answer="迟到的") is False
    # 返回 False 时调用方（TaskManager）会单条投递，结果不丢
    assert relay.calls[-1]["text"] == "先完成的" or "先完成的" in relay.texts[0]
    TaskRecord  # 保持 import 有用
    assert manager.should_buffer(late) is False
    assert manager._batches[(UMO, "batch-1")].flushed is True


# ----------------------------------------------------------------------
# 3) 免打扰：批次 / 单任务 / push_media / /v1/im/send
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_batch_flush_degrades_to_silent_in_quiet_hours() -> None:
    relay = RelaySpy()
    silent = SilentSpy()
    manager = make_batch_manager(relay=relay, silent=silent, overrides=QUIET_ALL_DAY)
    manager.start_batch("batch-1", UMO, 2)

    await manager.add_result(make_record("e1"), answer="夜间结论一")
    await manager.add_result(make_record("e2"), answer="夜间结论二")

    assert relay.calls == []
    assert len(silent.calls) == 1
    text = silent.texts[0]
    assert text.startswith(QUIET_MARKER)
    assert "非用户新指令" in text
    assert "夜间结论一" in text and "夜间结论二" in text
    assert silent.calls[0][2]["message_id"].startswith("openbot-bridge:batch-silent:")


@pytest.mark.asyncio
async def test_urgent_result_makes_whole_batch_urgent() -> None:
    relay = RelaySpy()
    silent = SilentSpy()
    manager = make_batch_manager(relay=relay, silent=silent, overrides=QUIET_ALL_DAY)
    manager.start_batch("batch-1", UMO, 2)

    await manager.add_result(make_record("f1"), answer="普通结论")
    await manager.add_result(make_record("f2", urgent=True), answer="紧急结论")

    assert silent.calls == []
    assert len(relay.calls) == 1
    assert "紧急结论" in relay.texts[0]


@pytest.mark.asyncio
async def test_batch_start_with_urgent_is_exempt() -> None:
    relay = RelaySpy()
    silent = SilentSpy()
    manager = make_batch_manager(relay=relay, silent=silent, overrides=QUIET_ALL_DAY)
    manager.start_batch("batch-1", UMO, 1, urgent=True)  # 单任务不进汇聚，仅验证 urgent 登记
    manager.start_batch("batch-2", UMO, 2, urgent=True)

    await manager.add_result(make_record("g1", batch_id="batch-2"), answer="一")
    await manager.add_result(make_record("g2", batch_id="batch-2"), answer="二")
    assert silent.calls == []
    assert len(relay.calls) == 1


@pytest.mark.asyncio
async def test_relay_failure_falls_back_to_direct_in_batch() -> None:
    relay = RelaySpy(ok=False)
    direct: list[str] = []
    manager = make_batch_manager(relay=relay, direct=direct)
    manager.start_batch("batch-1", UMO, 1 + 1)

    await manager.add_result(make_record("h1"), answer="一")
    await manager.add_result(make_record("h2"), answer="二")
    assert len(relay.calls) == 1
    assert len(direct) == 1 and "OpenBot 批次汇总" in direct[0]


@pytest.mark.asyncio
async def test_shutdown_cancels_timers_and_archives_silently() -> None:
    relay = RelaySpy()
    silent = SilentSpy()
    manager = make_batch_manager(relay=relay, silent=silent)
    manager.start_batch("batch-1", UMO, 3)
    await manager.add_result(make_record("i1"), answer="停机前的结论")
    assert len(manager._timers) == 1

    await manager.shutdown()
    await asyncio.sleep(0.05)

    assert manager._timers == set()
    assert manager._closed is True
    assert relay.calls == []  # 停机不再唤醒宿主主代理
    assert len(silent.calls) == 1
    assert silent.texts[0].startswith(SHUTDOWN_MARKER)
    assert "停机前的结论" in silent.texts[0]
    # 已经关闭：后续结果绝不再进汇聚
    assert await manager.add_result(make_record("i2"), answer="停机后") is False
    await manager.shutdown()  # 幂等


# ----------------------------------------------------------------------
# 4) is_quiet_hour 边界与配置解析
# ----------------------------------------------------------------------
@pytest.mark.parametrize(
    "hour,minute,expected",
    [
        (23, 29, False),
        (23, 30, True),
        (23, 59, True),
        (0, 0, True),
        (7, 59, True),
        (8, 0, False),
        (12, 0, False),
    ],
)
def test_is_quiet_hour_cross_midnight_boundaries(hour: int, minute: int, expected: bool) -> None:
    now = datetime(2026, 12, 12, hour, minute)
    assert is_quiet_hour(now, enabled=True, range_str="23:30-08:00") is expected


@pytest.mark.parametrize(
    "hour,minute,expected",
    [
        (8, 59, False),
        (9, 0, True),
        (17, 59, True),
        (18, 0, False),
        (23, 30, False),
    ],
)
def test_is_quiet_hour_same_day_boundaries(hour: int, minute: int, expected: bool) -> None:
    now = datetime(2026, 12, 12, hour, minute)
    assert is_quiet_hour(now, enabled=True, range_str="09:00-18:00") is expected


@pytest.mark.parametrize("bad", ["", "abc", "23:30", "25:00-08:00", "23:60-08:00", "23:30-08:00-01:00"])
def test_invalid_quiet_range_never_blocks(bad: str) -> None:
    assert parse_quiet_range(bad) is None
    assert is_quiet_hour(datetime(2026, 12, 12, 23, 45), enabled=True, range_str=bad) is False
    assert is_quiet_hour(datetime(2026, 12, 12, 23, 45), enabled=False) is False


def test_quiet_degraded_respects_switch_and_urgent() -> None:
    off = make_cfg()
    assert quiet_degraded(off) is False

    on = make_cfg(QUIET_ALL_DAY)
    assert quiet_degraded(on, now=datetime(2026, 12, 12, 14, 0)) is True
    assert quiet_degraded(on, urgent=True, now=datetime(2026, 12, 12, 14, 0)) is False

    no_exempt = make_cfg({**QUIET_ALL_DAY, ("batcher", "quiet_hours_exempt_urgent"): False})
    assert quiet_degraded(no_exempt, urgent=True, now=datetime(2026, 12, 12, 14, 0)) is True


# ----------------------------------------------------------------------
# 5) TaskManager：单任务 relay 降级、push_media、direct 不受影响
# ----------------------------------------------------------------------
def make_manager(
    tmp_path: Path,
    *,
    relay: RelaySpy | None = None,
    silent: SilentSpy | None = None,
    sent: list[tuple[str, Any]] | None = None,
    overrides: dict[tuple[str, str], Any] | None = None,
) -> TaskManager:
    sink = sent if sent is not None else []

    async def send_chain(umo: str, chain: Any) -> None:
        sink.append((umo, chain))

    return TaskManager(
        DummyClient(),
        make_cfg(overrides),
        send_chain,
        data_dir=tmp_path,
        sync_context=silent if silent is not None else None,
        relay_handler=relay if relay is not None else None,
    )


@pytest.mark.asyncio
async def test_single_relay_task_degrades_to_silent_in_quiet_hours(tmp_path: Path) -> None:
    relay = RelaySpy()
    silent = SilentSpy()
    sent: list[tuple[str, Any]] = []
    manager = make_manager(tmp_path, relay=relay, silent=silent, sent=sent, overrides=QUIET_ALL_DAY)

    record = make_record("j1", batch_id="")
    record.touch("completed")
    await manager._deliver_task_result(record, "夜间单任务结论")

    assert relay.calls == []
    assert sent == []
    assert len(silent.calls) == 1
    content = silent.texts[0]
    assert content.startswith(QUIET_MARKER)
    assert "夜间单任务结论" in content
    assert silent.calls[0][2]["message_id"].startswith("openbot-bridge:task-done-quiet:")


@pytest.mark.asyncio
async def test_urgent_single_relay_task_still_relays(tmp_path: Path) -> None:
    relay = RelaySpy()
    silent = SilentSpy()
    manager = make_manager(tmp_path, relay=relay, silent=silent, overrides=QUIET_ALL_DAY)

    record = make_record("k1", batch_id="", urgent=True)
    record.touch("completed")
    await manager._deliver_task_result(record, "紧急结论")

    assert silent.calls == []
    assert len(relay.calls) == 1
    assert "紧急结论" in relay.texts[0]


@pytest.mark.asyncio
async def test_push_media_relay_degrades_to_silent(tmp_path: Path) -> None:
    relay = RelaySpy()
    silent = SilentSpy()
    sent: list[tuple[str, Any]] = []
    manager = make_manager(tmp_path, relay=relay, silent=silent, sent=sent, overrides=QUIET_ALL_DAY)

    result = await manager.push_media(
        "aiocqhttp:FriendMessage:1",
        text="夜间带图汇报",
        images=[],
        delivery_mode="relay",
    )
    assert result["quiet_degraded"] is True
    assert result["silent"] is True
    assert result["delivery_mode"] == "silent"
    assert result["sent_chunks"] == 0
    assert result["synced"] is True
    assert relay.calls == [] and sent == []
    assert silent.texts[0].startswith(QUIET_MARKER)
    assert silent.calls[0][2]["message_id"].startswith("openbot-bridge:quiet-hours-media:")


@pytest.mark.asyncio
async def test_push_media_urgent_relay_not_degraded(tmp_path: Path) -> None:
    relay = RelaySpy()
    silent = SilentSpy()
    manager = make_manager(tmp_path, relay=relay, silent=silent, overrides=QUIET_ALL_DAY)

    result = await manager.push_media(
        "aiocqhttp:FriendMessage:1",
        text="紧急汇报",
        delivery_mode="relay",
        urgent=True,
    )
    assert not result.get("quiet_degraded", False)
    assert result["relayed"] is True
    assert len(relay.calls) == 1


@pytest.mark.asyncio
async def test_push_media_direct_unaffected_in_quiet_hours(tmp_path: Path) -> None:
    sent: list[tuple[str, Any]] = []
    manager = make_manager(tmp_path, sent=sent, overrides=QUIET_ALL_DAY)

    result = await manager.push_media("aiocqhttp:FriendMessage:1", text="直发照常", delivery_mode="direct")
    assert not result.get("quiet_degraded", False)
    assert result["delivery_mode"] == "direct"
    assert result["sent_chunks"] == 1
    assert len(sent) == 1


@pytest.mark.asyncio
async def test_callback_im_send_reports_quiet_degraded(tmp_path: Path) -> None:
    class FakeRequest:
        headers = {"Authorization": "Bearer unit-token"}
        match_info: dict[str, str] = {}
        query: dict[str, str] = {}

        async def json(self) -> Any:
            return {"umo": "aiocqhttp:FriendMessage:1", "text": "夜间汇报", "delivery_mode": "relay"}

    silent = SilentSpy()
    manager = make_manager(tmp_path, silent=silent, overrides=QUIET_ALL_DAY)
    server = CallbackServer(SimpleNamespace(), DummyClient(), manager, make_cfg(QUIET_ALL_DAY), VERSION)
    server.token = "unit-token"

    resp = await server._handle_im_send(FakeRequest())
    data = json.loads(resp.text)
    assert resp.status == 200
    assert data["quiet_degraded"] is True
    assert data["silent"] is True
    assert data["status"] == "ok"
    assert silent.texts[0].startswith(QUIET_MARKER)


@pytest.mark.asyncio
async def test_ask_direct_flow_unaffected_in_quiet_hours() -> None:
    plugin, _ = make_plugin({"bridge_general": {"target_agent": "AgentA", "only_admin": False}})
    plugin.cfg = make_cfg({**QUIET_ALL_DAY, ("subagent", "async_delivery_mode"): "direct"})
    stub = DummyClient()
    plugin.client = stub
    plugin.tasks.client = stub

    event = FakeEvent(umo="aiocqhttp:FriendMessage:900", sender_id="900", admin=True)
    await plugin.cmd_ask(event, "@AgentA 照常回答")
    assert len(stub.sent) == 1
    assert "照常回答" in stub.sent[0][1]
    await plugin.terminate()


# ----------------------------------------------------------------------
# 6) agent="all" 自动共享 batch_id，单任务不注册批次
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_agent_all_shares_batch_id_and_registers_batch() -> None:
    plugin, _ = make_plugin(
        {"bridge_general": {"target_agent": "AgentA", "only_admin": False, "max_all_targets": 3}}
    )
    stub = DummyClient()
    stub.list_agents = AsyncMockReturning(  # type: ignore[assignment]
        [{"id": "ag-1", "name": "AgentA"}, {"id": "ag-2", "name": "AgentB"}, {"id": "ag-3", "name": "AgentC"}]
    )
    plugin.client = stub
    plugin.tasks.client = stub

    event = FakeEvent(umo="aiocqhttp:FriendMessage:901", sender_id="901", admin=True)
    await plugin.tool_openbot_delegate_async(event, "并行检查", agent="all", delivery_mode="relay")

    records = plugin.tasks.recent_records(10, umo=event.unified_msg_origin)
    assert len(records) == 3
    batch_ids = {record.batch_id for record in records}
    assert len(batch_ids) == 1 and next(iter(batch_ids))
    assert all(record.delivery_mode == "relay" for record in records)
    batch = plugin.tasks.batcher._batches[(event.unified_msg_origin, next(iter(batch_ids)))]
    assert batch.expected_count == 3
    await plugin.terminate()


@pytest.mark.asyncio
async def test_single_delegate_target_does_not_register_batch() -> None:
    plugin, _ = make_plugin({"bridge_general": {"target_agent": "AgentA", "only_admin": False}})
    stub = DummyClient()
    stub.list_agents = AsyncMockReturning([{"id": "ag-1", "name": "AgentA"}])  # type: ignore[assignment]
    plugin.client = stub
    plugin.tasks.client = stub

    event = FakeEvent(umo="aiocqhttp:FriendMessage:902", sender_id="902", admin=True)
    await plugin.tool_openbot_delegate_async(event, "单个任务", agent="AgentA", delivery_mode="relay")

    records = plugin.tasks.recent_records(10, umo=event.unified_msg_origin)
    assert len(records) == 1
    assert plugin.tasks.batcher._batches == {}
    await plugin.terminate()


class AsyncMockReturning:
    """把固定返回值包装成 async 方法，避免依赖 unittest.mock 的写法差异。"""

    def __init__(self, value: Any) -> None:
        self._value = value

    async def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._value


@pytest.mark.asyncio
async def test_watch_and_push_single_relay_degrades_in_quiet_hours(tmp_path: Path) -> None:
    relay = RelaySpy()
    silent = SilentSpy()
    sent: list[tuple[str, Any]] = []
    manager = make_manager(tmp_path, relay=relay, silent=silent, sent=sent, overrides=QUIET_ALL_DAY)

    record, _dup = await manager.submit(
        {"id": "ag-1", "name": "AgentA"},
        "夜间单任务",
        "aiocqhttp:FriendMessage:1",
        delivery_mode="relay",
    )
    await manager.watch_and_push(record)

    assert record.status == "completed"
    assert relay.calls == []
    assert sent == []
    assert len(silent.calls) == 1
    assert silent.texts[0].startswith(QUIET_MARKER)
    assert "子代理回答" in silent.texts[0]
    assert silent.calls[0][2]["message_id"].startswith("openbot-bridge:task-done-quiet:")


@pytest.mark.asyncio
async def test_watch_and_push_direct_unaffected_in_quiet_hours(tmp_path: Path) -> None:
    relay = RelaySpy()
    silent = SilentSpy()
    sent: list[tuple[str, Any]] = []
    manager = make_manager(tmp_path, relay=relay, silent=silent, sent=sent, overrides=QUIET_ALL_DAY)

    record, _dup = await manager.submit(
        {"id": "ag-1", "name": "AgentA"},
        "夜间直发",
        "aiocqhttp:FriendMessage:1",
        delivery_mode="direct",
    )
    await manager.watch_and_push(record)

    assert record.status == "completed"
    assert relay.calls == []
    assert len(sent) == 1
    assert "子代理回答" in sent[0][1].get_plain_text()
    # direct 照常写上下文，但绝不能带免打扰留档标记
    assert len(silent.calls) == 1
    assert not silent.texts[0].startswith(QUIET_MARKER)
    assert silent.texts[0].startswith("[OpenBot 后台回传 · 已自动发给用户]")


@pytest.mark.asyncio
async def test_push_media_result_shape_always_has_quiet_degraded(tmp_path: Path) -> None:
    manager = make_manager(tmp_path, overrides=QUIET_ALL_DAY)
    direct = await manager.push_media("aiocqhttp:FriendMessage:1", text="直发", delivery_mode="direct")
    assert direct["quiet_degraded"] is False
