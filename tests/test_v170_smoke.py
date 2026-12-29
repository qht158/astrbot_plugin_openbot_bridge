"""v1.7.0 阶段二自测：入站上下文、进度心跳、批次汇聚与夜间免打扰。

阶段三的系统化全覆盖测试由AgentF + AgentM 负责；这里只保证阶段二交付的代码真的能跑。
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from astrbot_plugin_openbot_bridge.bridge.batcher import (
    QUIET_MARKER,
    BatchManager,
    is_quiet_hour,
    quiet_degraded,
)
from astrbot_plugin_openbot_bridge.bridge.inbound import InboundBuilder
from astrbot_plugin_openbot_bridge.bridge.tasks import TaskManager, TaskRecord
from astrbot_plugin_openbot_bridge.bridge.utils import VERSION


# ----------------------------------------------------------------------
# 测试替身
# ----------------------------------------------------------------------
class Plain:
    def __init__(self, text: str) -> None:
        self.text = text


class Image:
    def __init__(self, path: str) -> None:
        self._path = path

    async def convert_to_file_path(self) -> str:
        return self._path


class File:
    def __init__(self, name: str, path: str) -> None:
        self.name = name
        self._path = path

    async def get_file(self) -> str:
        return self._path


class Reply:
    def __init__(
        self,
        chain: list[Any] | None = None,
        message_str: str = "",
        sender_nickname: str = "",
        sender_id: str = "",
    ) -> None:
        self.chain = chain
        self.message_str = message_str
        self.sender_nickname = sender_nickname
        self.sender_id = sender_id


class FakeEvent:
    def __init__(self, components: list[Any], umo: str = "aiocqhttp:FriendMessage:1") -> None:
        self.message_obj = SimpleNamespace(message=list(components))
        self.unified_msg_origin = umo


class FakeConvMgr:
    def __init__(self, cid: str | None, history: Any) -> None:
        self._cid = cid
        self._history = history

    async def get_curr_conversation_id(self, umo: str) -> str | None:
        return self._cid

    async def get_conversation(
        self, umo: str, cid: str, create_if_not_exists: bool = False
    ) -> Any:
        return SimpleNamespace(history=self._history)


class StubClient:
    def __init__(self) -> None:
        self.counter = 0

    async def send_message(self, agent_id: str, text: str) -> str:
        self.counter += 1
        return f"delivery-{self.counter}"

    async def interrupt_delivery(self, agent_id: str, delivery_id: str) -> bool:
        return True


class Outcome:
    def __init__(self, ok: bool = True, fallback: bool = False) -> None:
        self.ok = ok
        self.fallback = fallback
        self.deferred = False
        self.sent = ok
        self.silent = False
        self.error = ""


class Recorder:
    def __init__(self) -> None:
        self.relays: list[dict[str, Any]] = []
        self.synced: list[tuple[str, str, dict[str, Any]]] = []
        self.sent: list[tuple[str, str]] = []

    async def relay(self, umo: str, text: str, **kwargs: Any) -> Outcome:
        self.relays.append({"umo": umo, "text": text, **kwargs})
        return Outcome(ok=True)

    async def sync(self, umo: str, content: str, **kwargs: Any) -> bool:
        self.synced.append((umo, content, kwargs))
        return True

    async def send_chain(self, umo: str, chain: Any) -> None:
        self.sent.append((umo, str(chain)))


def make_cfg(values: dict[tuple[str, str], Any]):
    def cfg(group: str, key: str, default: Any = None) -> Any:
        return values.get((group, key), default)

    return cfg


def make_tasks(tmp_path: Path, values: dict[tuple[str, str], Any] | None = None) -> tuple[TaskManager, Recorder]:
    rec = Recorder()
    tm = TaskManager(
        StubClient(),  # type: ignore[arg-type]
        make_cfg(values or {}),
        rec.send_chain,
        data_dir=tmp_path,
        sync_context=rec.sync,
        relay_handler=rec.relay,
    )
    return tm, rec


# ----------------------------------------------------------------------
# #4 免打扰纯函数
# ----------------------------------------------------------------------
def test_quiet_hours_cross_midnight_and_invalid() -> None:
    from datetime import datetime

    assert is_quiet_hour(datetime(2026, 1, 1, 23, 45), enabled=True, range_str="23:30-08:00")
    assert is_quiet_hour(datetime(2026, 1, 1, 7, 59), enabled=True, range_str="23:30-08:00")
    assert not is_quiet_hour(datetime(2026, 1, 1, 8, 0), enabled=True, range_str="23:30-08:00")
    assert not is_quiet_hour(datetime(2026, 1, 1, 20, 0), enabled=True, range_str="09:00-18:00")
    assert is_quiet_hour(datetime(2026, 1, 1, 9, 0), enabled=True, range_str="09:00-18:00")
    assert not is_quiet_hour(datetime(2026, 1, 1, 23, 45), enabled=False)
    assert not is_quiet_hour(datetime(2026, 1, 1, 23, 45), enabled=True, range_str="乱写")


def test_quiet_degraded_urgent_exemption() -> None:
    cfg = make_cfg(
        {
            ("batcher", "quiet_hours_enabled"): True,
            ("batcher", "quiet_hours_range"): "00:00-23:59",
            ("batcher", "quiet_hours_exempt_urgent"): True,
        }
    )
    assert quiet_degraded(cfg)
    assert not quiet_degraded(cfg, urgent=True)


# ----------------------------------------------------------------------
# #4 批次汇聚
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_batch_merges_two_relay_tasks_into_one_relay(tmp_path: Path) -> None:
    tm, rec = make_tasks(tmp_path)
    a, _ = await tm.submit(
        {"id": "a1", "name": "AgentA"},
        "任务A",
        "umo-1",
        delivery_mode="relay",
        batch_id="b1",
        batch_size=2,
    )
    b, _ = await tm.submit(
        {"id": "a2", "name": "AgentC"},
        "任务B",
        "umo-1",
        delivery_mode="relay",
        batch_id="b1",
        batch_size=2,
    )
    a.touch("completed")
    assert await tm._maybe_buffer(a, answer="A 的结果")
    assert not rec.relays  # 还没到齐，不 flush
    b.touch("failed")
    b.error = "超时"
    assert await tm._maybe_buffer(b, reason="超时")
    assert len(rec.relays) == 1
    summary = rec.relays[0]["text"]
    assert "批次汇总" in summary and "A 的结果" in summary and "超时" in summary
    # flush 之后的迟到结果不再进汇聚器，照常单条投递
    assert not await tm._maybe_buffer(b, answer="迟到")
    await tm.shutdown()


@pytest.mark.asyncio
async def test_single_task_is_never_buffered(tmp_path: Path) -> None:
    tm, rec = make_tasks(tmp_path)
    record, _ = await tm.submit(
        {"id": "a1", "name": "AgentA"},
        "单任务",
        "umo-1",
        delivery_mode="relay",
    )
    record.touch("completed")
    assert not await tm._maybe_buffer(record, answer="结果")
    assert not rec.relays
    await tm.shutdown()


@pytest.mark.asyncio
async def test_relay_degrades_to_silent_in_quiet_hours(tmp_path: Path) -> None:
    tm, rec = make_tasks(
        tmp_path,
        {
            ("batcher", "quiet_hours_enabled"): True,
            ("batcher", "quiet_hours_range"): "00:00-23:59",
        },
    )
    record, _ = await tm.submit(
        {"id": "a1", "name": "AgentA"}, "任务", "umo-1", delivery_mode="relay"
    )
    record.touch("completed")
    await tm._deliver_task_result(record, "结果")
    assert not rec.relays
    assert rec.synced and QUIET_MARKER in rec.synced[0][1]

    urgent, _ = await tm.submit(
        {"id": "a2", "name": "AgentC"},
        "紧急任务",
        "umo-1",
        delivery_mode="relay",
        urgent=True,
    )
    urgent.touch("completed")
    await tm._deliver_task_result(urgent, "紧急结果")
    assert len(rec.relays) == 1
    await tm.shutdown()


@pytest.mark.asyncio
async def test_batch_window_flushes_partial_after_timeout(tmp_path: Path) -> None:
    rec = Recorder()
    batcher = BatchManager(
        make_cfg({("batcher", "batch_window_seconds"): 3}),
        relay_handler=rec.relay,
        silent_writer=rec.sync,
        direct_sender=None,
    )
    assert batcher.start_batch("b2", "umo-1", 2)
    record = TaskRecord(
        short_id="aa11",
        delivery_id="d1",
        agent_id="a1",
        agent_name="AgentA",
        umo="umo-1",
        delivery_mode="relay",
        batch_id="b2",
        status="completed",
    )
    assert await batcher.add_result(record, answer="先完成")
    assert not rec.relays
    await asyncio.sleep(3.2)
    assert len(rec.relays) == 1
    assert "另有 1 个任务仍在进行" in rec.relays[0]["text"]
    await batcher.shutdown()


# ----------------------------------------------------------------------
# #3 进度心跳
# ----------------------------------------------------------------------
def test_old_tasks_json_gets_v170_defaults() -> None:
    record = TaskRecord.from_dict(
        {
            "short_id": "ab12",
            "delivery_id": "d1",
            "agent_id": "a1",
            "agent_name": "AgentA",
            "umo": "umo-1",
            "status": "running",
        }
    )
    assert record.progress == ""
    assert record.progress_history == []
    assert record.batch_id == ""
    assert record.urgent is False


@pytest.mark.asyncio
async def test_update_progress_and_find_global(tmp_path: Path) -> None:
    tm, _ = make_tasks(tmp_path, {("progress", "progress_history_limit"): 2})
    record, _ = await tm.submit({"id": "a1", "name": "AgentA"}, "任务", "umo-1")
    await tm.update_progress(record, "定位根因", "看日志", 30)
    await tm.update_progress(record, "改代码", percent=60)
    await tm.update_progress(record, "跑测试", percent=90)
    assert "跑测试" in record.progress
    assert len(record.progress_history) == 2
    assert tm.find_global(record.short_id[:2]) is record
    assert tm.find_global("delivery-1") is record
    assert tm.find_global("不存在") is None
    with pytest.raises(ValueError):
        await tm.update_progress(record, "  ")
    with pytest.raises(ValueError):
        await tm.update_progress(record, "阶段", percent=120)
    await tm.shutdown()


@pytest.mark.asyncio
async def test_callback_progress_endpoint(tmp_path: Path) -> None:
    from astrbot_plugin_openbot_bridge.bridge.callback import CallbackServer

    tm, _ = make_tasks(tmp_path)
    record, _ = await tm.submit({"id": "a1", "name": "AgentA"}, "任务", "umo-1")
    server = CallbackServer(
        plugin=SimpleNamespace(),
        client=StubClient(),  # type: ignore[arg-type]
        tasks=tm,
        cfg=make_cfg({}),
        version=VERSION,
    )
    server.token = "tok"

    class Req:
        def __init__(self, task_id: str, body: dict[str, Any], token: str = "tok") -> None:
            self.match_info = {"task_id": task_id}
            self.headers = {"Authorization": f"Bearer {token}"}
            self._body = body

        async def json(self) -> dict[str, Any]:
            return self._body

    ok = await server._handle_task_progress(
        Req(record.short_id, {"stage": "跑测试", "percent": 50})
    )
    assert ok.status == 200
    payload = json.loads(ok.body.decode("utf-8"))
    assert payload["status"] == "ok" and payload["notified"] is False
    assert "跑测试" in record.progress

    bad = await server._handle_task_progress(Req(record.short_id, {"stage": " "}))
    assert bad.status == 400

    missing = await server._handle_task_progress(Req("zzzz", {"stage": "x"}))
    assert missing.status == 401 or missing.status == 404

    unauth = await server._handle_task_progress(
        Req(record.short_id, {"stage": "x"}, token="wrong")
    )
    assert unauth.status == 401

    record.touch("completed")
    done = await server._handle_task_progress(Req(record.short_id, {"stage": "晚到"}))
    assert done.status == 200
    assert json.loads(done.body.decode("utf-8"))["already_finished"] is True
    assert "跑测试" in record.progress  # 终态不覆盖

    server._cfg = make_cfg({("progress", "enable_progress"): False})
    off = await server._handle_task_progress(Req(record.short_id, {"stage": "x"}))
    assert off.status == 404
    await tm.shutdown()


# ----------------------------------------------------------------------
# #1 入站上下文
# ----------------------------------------------------------------------
def cfg_inbound(**overrides: Any):
    values = {
        ("inbound", "enable_reference"): True,
        ("inbound", "enable_media"): True,
        ("inbound", "enable_history"): True,
    }
    values.update({("inbound", key): value for key, value in overrides.items()})
    return make_cfg(values)


@pytest.mark.asyncio
async def test_inbound_zero_intrusion() -> None:
    builder = InboundBuilder(cfg_inbound())
    ctx = await builder.build(FakeEvent([]), "原始文本")
    assert ctx.full_text == "原始文本"

    off = InboundBuilder(
        cfg_inbound(enable_reference=False, enable_media=False, enable_history=False)
    )
    ctx2 = await off.build(FakeEvent([Plain("你好")]), "原始文本")
    assert ctx2.full_text == "原始文本"


@pytest.mark.asyncio
async def test_inbound_reference_media_and_history(tmp_path: Path) -> None:
    gif = tmp_path / "anim.gif"
    gif.write_bytes(b"GIF89a" + b"\x00" * 16)
    png = tmp_path / "pic.png"
    png.write_bytes(b"\x89PNG\r\n\x1a\n")

    history = [
        {"role": "system", "content": "人设"},
        {"role": "user", "content": "我的 token=abcdef123456 请记住"},
        {"role": "assistant", "content": "好的", "tool_calls": [{"id": "1"}]},
        {"role": "assistant", "content": "已记住"},
        {"role": "user", "content": "[OpenBot 后台回传 · 已自动发给用户] 别带上我"},
        {
            "role": "assistant",
            "content": [
                {"type": "think", "think": "内心戏"},
                {"type": "text", "text": "看图"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}},
            ],
        },
    ]
    builder = InboundBuilder(
        cfg_inbound(),
        conv_manager=lambda: FakeConvMgr("cid-1", json.dumps(history, ensure_ascii=False)),
    )
    event = FakeEvent(
        [
            Reply(
                chain=[Plain("被引用的内容"), Image(str(png))],
                message_str="",
                sender_nickname="",
                sender_id="10086",
            ),
            Image(str(gif)),
            File("doc.pdf", str(tmp_path / "doc.pdf")),
        ]
    )
    ctx = await builder.build(event, "帮我看看")

    assert ctx.full_text.startswith("[用户问题]\n帮我看看")
    assert "[引用消息]" in ctx.full_text and "10086" in ctx.full_text
    assert "被引用的内容" in ctx.full_text and "[图片]" in ctx.full_text
    assert "[GIF动图]" in ctx.full_text and str(gif) in ctx.full_text
    assert "- [文件] doc.pdf ->" in ctx.full_text
    assert "[近期对话摘要]" in ctx.full_text
    assert "宿主主代理：已记住" in ctx.full_text
    assert "看图" in ctx.full_text and "[图片]" in ctx.full_text
    assert "内心戏" not in ctx.full_text
    assert "别带上我" not in ctx.full_text
    assert "abcdef123456" not in ctx.full_text and "***" in ctx.full_text
    assert "人设" not in ctx.full_text


@pytest.mark.asyncio
async def test_inbound_history_skips_when_no_conversation() -> None:
    builder = InboundBuilder(
        cfg_inbound(), conv_manager=lambda: FakeConvMgr(None, "[]")
    )
    ctx = await builder.build(FakeEvent([]), "文本")
    assert ctx.full_text == "文本"

    empty = InboundBuilder(
        cfg_inbound(), conv_manager=lambda: FakeConvMgr("cid", "[]")
    )
    ctx2 = await empty.build(FakeEvent([]), "文本")
    assert ctx2.full_text == "文本"


@pytest.mark.asyncio
async def test_inbound_media_download_failure_degrades(tmp_path: Path) -> None:
    class Image:  # 类名必须是 Image，插件按组件类型名识别
        async def convert_to_file_path(self) -> str:
            raise FileNotFoundError("过期")

    builder = InboundBuilder(cfg_inbound(enable_history=False))
    ctx = await builder.build(FakeEvent([Image()]), "看看图")
    assert "[图片下载失败/已过期]" in ctx.full_text
    assert ctx.full_text.startswith("[用户问题]")


@pytest.mark.asyncio
async def test_inbound_reference_redacts_secrets() -> None:
    builder = InboundBuilder(cfg_inbound(enable_history=False, enable_media=False))
    event = FakeEvent(
        [
            Reply(
                message_str="请检查 Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.secret 和 api_key=sk-99999",
                sender_nickname="小橘嘰",
            )
        ]
    )
    ctx = await builder.build(event, "帮看下")
    assert "eyJhbGciOiJIUzI1NiJ9" not in ctx.reference_block
    assert "sk-99999" not in ctx.reference_block
    assert "***" in ctx.reference_block


@pytest.mark.asyncio
async def test_find_global_rejects_ambiguous_prefix(tmp_path: Path) -> None:
    tm, _ = make_tasks(tmp_path)
    r1, _ = await tm.submit({"id": "a1", "name": "AgentA"}, "任务一", "umo-1")
    r2, _ = await tm.submit({"id": "a2", "name": "AgentB"}, "任务二", "umo-1")
    # 人为构造同前缀 short_id 验证歧义拦截，精确短号仍能命中
    old1, old2 = r1.short_id, r2.short_id
    tm._records.pop(old1, None)
    tm._records.pop(old2, None)
    r1.short_id = "ab11"
    r2.short_id = "ab22"
    tm._records["ab11"] = r1
    tm._records["ab22"] = r2
    tm._order = ["ab11", "ab22"]

    assert tm.find_global("ab") is None
    assert tm.find_global("ab11") is r1
    assert tm.find_global("ab22") is r2
    await tm.shutdown()


@pytest.mark.asyncio
async def test_batcher_respects_relay_fallback_disabled() -> None:
    direct_sent: list[tuple[str, str]] = []
    silent_notes: list[str] = []

    async def failing_relay(**_kwargs: Any) -> Any:
        return SimpleNamespace(ok=False, fallback=False, error="busy")

    async def fake_direct(umo: str, text: str) -> bool:
        direct_sent.append((umo, text))
        return True

    async def fake_silent(umo: str, note: str, **_kwargs: Any) -> bool:
        silent_notes.append(note)
        return True

    manager = BatchManager(
        make_cfg({("subagent", "relay_fallback_to_direct"): False}),
        relay_handler=failing_relay,
        silent_writer=fake_silent,
        direct_sender=fake_direct,
    )
    manager.start_batch("b-nofb", "umo-1", 2)
    r1 = TaskRecord("t1", "d1", "a1", "AgentA", "umo-1", "任务1", status="completed", delivery_mode="relay", batch_id="b-nofb")
    r2 = TaskRecord("t2", "d2", "a2", "AgentB", "umo-1", "任务2", status="completed", delivery_mode="relay", batch_id="b-nofb")
    await manager.add_result(r1, answer="完成1")
    await manager.add_result(r2, answer="完成2")

    assert direct_sent == []
    assert len(silent_notes) == 1
    assert "未发出" in silent_notes[0]
    await manager.shutdown()
    assert manager._timers == set()
