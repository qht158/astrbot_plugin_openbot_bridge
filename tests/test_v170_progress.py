"""v1.7.0 #3 全场景测试：任务进度心跳、MCP 上报工具与查询入口。

覆盖阶段三清单：老 tasks.json 反序列化兜底、POST /v1/tasks/{id}/progress 的全部
状态码与校验、短号与投递号前缀匹配、历史环形上限、终态保护、并发上报安全、
notify 静默红线与节流、夜间免打扰与 urgent 豁免、openbot_task_status / /ask
tasks / /ask last 展示，以及 MCP astrbot_report_progress 与 urgent 透传
（回调挂掉绝不降级 OpenAPI）。

全部使用内存替身与 monkeypatch，不连真实 AstrBot、不发真实 QQ。
"""

from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from astrbot_plugin_openbot_bridge.bridge.callback import CallbackServer
from astrbot_plugin_openbot_bridge.bridge.tasks import TaskManager, TaskRecord
from astrbot_plugin_openbot_bridge.bridge.utils import VERSION
from bridge_test_helpers import FakeEvent, make_plugin

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "mcp"))
import astrbot_mcp_server as mcp_module  # noqa: E402


# ----------------------------------------------------------------------
# 替身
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


class FakeRequest:
    """最小 aiohttp Request 替身：够 _check_auth / _read_json / match_info 用。"""

    def __init__(
        self,
        *,
        token: str | None = None,
        task_id: str = "",
        body: Any = None,
        bad_json: bool = False,
        query: dict[str, str] | None = None,
    ) -> None:
        self.headers = {"Authorization": f"Bearer {token}"} if token is not None else {}
        self.match_info = {"task_id": task_id}
        self.query = query or {}
        self._body = body
        self._bad_json = bad_json

    async def json(self) -> Any:
        if self._bad_json:
            raise ValueError("Expecting value: line 1 column 1 (char 0)")
        return self._body


def make_cfg(overrides: dict[tuple[str, str], Any] | None = None):
    values: dict[tuple[str, str], Any] = {
        ("callback", "progress_enabled"): True,
        ("progress", "enable_progress"): True,
        ("progress", "progress_notify_enabled"): False,
        ("progress", "progress_notify_min_interval"): 60,
        ("progress", "progress_history_limit"): 10,
        ("batcher", "quiet_hours_enabled"): False,
        ("batcher", "quiet_hours_range"): "23:30-08:00",
        ("batcher", "quiet_hours_exempt_urgent"): True,
        ("bridge_general", "sync_push_to_context"): False,
        ("bridge_general", "dedup_window_seconds"): 0,
        ("bridge_general", "max_concurrent_per_umo"): 30,
    }
    values.update(overrides or {})

    def cfg(group: str, key: str, default: Any = None) -> Any:
        return values.get((group, key), default)

    return cfg


def plain_texts(sent: list[tuple[str, Any]]) -> list[str]:
    out: list[str] = []
    for _umo, chain in sent:
        out.append(chain.get_plain_text() if hasattr(chain, "get_plain_text") else str(chain))
    return out


async def _send_chain(umo: str, chain: Any) -> None:
    return None


def make_manager(
    tmp_path: Path,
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
    )


async def new_task(manager: TaskManager, *, umo: str = "aiocqhttp:FriendMessage:1", urgent: bool = False) -> TaskRecord:
    record, _dup = await manager.submit(
        {"id": "ag-1", "name": "AgentA"},
        "跑一个长任务",
        umo,
        delivery_mode="silent",
        urgent=urgent,
    )
    return record


def make_server(
    manager: TaskManager, overrides: dict[tuple[str, str], Any] | None = None
) -> CallbackServer:
    server = CallbackServer(SimpleNamespace(), DummyClient(), manager, make_cfg(overrides), VERSION)
    server.token = "unit-token"
    return server


# ----------------------------------------------------------------------
# 1) 兼容：老 tasks.json 反序列化 + 脏字段兜底
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_old_tasks_json_loads_with_v170_defaults(tmp_path: Path) -> None:
    legacy = {
        "version": "1.6.0",
        "updated_at": time.time(),
        "records": [
            {
                "short_id": "ab12",
                "delivery_id": "deliv-legacy-0001",
                "agent_id": "ag-1",
                "agent_name": "AgentA",
                "umo": "aiocqhttp:FriendMessage:1",
                "task_preview": "老任务",
                "status": "waiting",
                "created_at": time.time() - 30,
                "updated_at": time.time() - 5,
                "delivery_mode": "relay",
            }
        ],
    }
    (tmp_path / "tasks.json").write_text(json.dumps(legacy), encoding="utf-8")

    manager = make_manager(tmp_path)
    record = manager.find_global("ab12")
    assert record is not None
    assert record.progress == ""
    assert record.progress_updated_at == 0.0
    assert record.progress_history == []
    assert record.last_progress_notify_at == 0.0
    assert record.batch_id == ""
    assert record.urgent is False
    assert record.delivery_mode == "relay"  # 老字段不被覆盖
    assert record.status == "waiting"


@pytest.mark.asyncio
async def test_dirty_progress_fields_are_coerced(tmp_path: Path) -> None:
    bad = {
        "records": [
            {
                "short_id": "cd34",
                "delivery_id": "d-2",
                "agent_id": "ag-1",
                "agent_name": "AgentA",
                "umo": "umo",
                "status": "waiting",
                "progress": None,
                "progress_history": "not-a-list",
                "progress_updated_at": "昨天",
                "last_progress_notify_at": None,
                "batch_id": None,
                "urgent": "yes",
            }
        ]
    }
    (tmp_path / "tasks.json").write_text(json.dumps(bad), encoding="utf-8")
    record = make_manager(tmp_path).find_global("cd34")
    assert record is not None
    assert record.progress == ""
    assert record.progress_history == []
    assert record.progress_updated_at == 0.0
    assert record.last_progress_notify_at == 0.0
    assert record.batch_id == ""
    assert record.urgent is True


# ----------------------------------------------------------------------
# 2) POST /v1/tasks/{task_id}/progress：鉴权与开关
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_progress_endpoint_requires_auth(tmp_path: Path) -> None:
    manager = make_manager(tmp_path)
    record = await new_task(manager)
    server = make_server(manager)

    resp = await server._handle_task_progress(
        FakeRequest(task_id=record.short_id, body={"stage": "定位根因"})
    )
    assert resp.status == 401
    assert json.loads(resp.text)["error"] == "unauthorized"

    resp2 = await server._handle_task_progress(
        FakeRequest(token="wrong", task_id=record.short_id, body={"stage": "定位根因"})
    )
    assert resp2.status == 401
    assert record.progress == ""


@pytest.mark.asyncio
async def test_progress_endpoint_disabled_returns_404(tmp_path: Path) -> None:
    manager = make_manager(tmp_path)
    record = await new_task(manager)

    server = make_server(manager, {("callback", "progress_enabled"): False})
    resp = await server._handle_task_progress(
        FakeRequest(token="unit-token", task_id=record.short_id, body={"stage": "跑测试"})
    )
    assert resp.status == 404
    assert "关闭" in json.loads(resp.text)["error"]

    server2 = make_server(manager, {("progress", "enable_progress"): False})
    resp2 = await server2._handle_task_progress(
        FakeRequest(token="unit-token", task_id=record.short_id, body={"stage": "跑测试"})
    )
    assert resp2.status == 404
    assert record.progress == ""


# ----------------------------------------------------------------------
# 3) 参数校验：400 全谱
# ----------------------------------------------------------------------
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body,bad_json,expected",
    [
        ({}, False, "stage 必须是非空字符串"),
        ({"stage": "   "}, False, "stage 必须是非空字符串"),
        ({"stage": 42}, False, "stage 必须是非空字符串"),
        (None, True, "stage 必须是非空字符串"),
        ({"stage": "跑测试", "detail": 5}, False, "detail 必须是字符串"),
        ({"stage": "跑测试", "percent": "50"}, False, "percent 必须是 0~100 的整数"),
        ({"stage": "跑测试", "percent": 50.5}, False, "percent 必须是 0~100 的整数"),
        ({"stage": "跑测试", "percent": True}, False, "percent 必须是 0~100 的整数"),
        ({"stage": "跑测试", "percent": 101}, False, "percent 必须是 0~100 的整数"),
        ({"stage": "跑测试", "percent": -1}, False, "percent 必须是 0~100 的整数"),
        ({"stage": "跑测试", "notify": "yes"}, False, "notify 必须是布尔值"),
    ],
)
async def test_progress_endpoint_rejects_bad_input(
    tmp_path: Path, body: Any, bad_json: bool, expected: str
) -> None:
    manager = make_manager(tmp_path)
    record = await new_task(manager)
    server = make_server(manager)

    resp = await server._handle_task_progress(
        FakeRequest(token="unit-token", task_id=record.short_id, body=body, bad_json=bad_json)
    )
    assert resp.status == 400
    assert expected in json.loads(resp.text)["error"]
    assert record.progress == ""


# ----------------------------------------------------------------------
# 4) 查找、更新、前缀匹配
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_progress_endpoint_unknown_token_returns_404(tmp_path: Path) -> None:
    manager = make_manager(tmp_path)
    await new_task(manager)
    server = make_server(manager)
    resp = await server._handle_task_progress(
        FakeRequest(token="unit-token", task_id="zzzzzz", body={"stage": "跑测试"})
    )
    assert resp.status == 404
    assert "未找到任务" in json.loads(resp.text)["error"]


@pytest.mark.asyncio
async def test_progress_update_by_short_id_and_delivery_prefix(tmp_path: Path) -> None:
    manager = make_manager(tmp_path)
    record = await new_task(manager)
    server = make_server(manager)

    resp = await server._handle_task_progress(
        FakeRequest(
            token="unit-token",
            task_id=f"#{record.short_id[:4]}",
            body={"stage": "定位根因", "detail": "看日志", "percent": 30},
        )
    )
    data = json.loads(resp.text)
    assert data["status"] == "ok"
    assert data["short_id"] == record.short_id
    assert data["progress"] == "定位根因（30%）：看日志"
    assert data["notified"] is False

    resp2 = await server._handle_task_progress(
        FakeRequest(token="unit-token", task_id=record.delivery_id[:6], body={"stage": "收尾"})
    )
    assert json.loads(resp2.text)["short_id"] == record.short_id
    assert record.progress == "收尾"
    assert record.progress_history == ["定位根因（30%）：看日志", "收尾"]


@pytest.mark.asyncio
async def test_progress_detail_truncated_and_persisted(tmp_path: Path) -> None:
    manager = make_manager(tmp_path)
    record = await new_task(manager)
    server = make_server(manager)
    long_detail = "很长的细节" * 40

    resp = await server._handle_task_progress(
        FakeRequest(token="unit-token", task_id=record.short_id, body={"stage": "读代码", "detail": long_detail})
    )
    assert resp.status == 200
    assert record.progress.startswith("读代码：")
    assert len(record.progress) <= len("读代码：") + 82

    saved = json.loads((tmp_path / "tasks.json").read_text(encoding="utf-8"))
    saved_record = next(item for item in saved["records"] if item["short_id"] == record.short_id)
    assert saved_record["progress"] == record.progress
    assert saved_record["progress_history"] == record.progress_history


@pytest.mark.asyncio
async def test_progress_history_rolls_over(tmp_path: Path) -> None:
    manager = make_manager(tmp_path, overrides={("progress", "progress_history_limit"): 3})
    record = await new_task(manager)
    server = make_server(manager, {("progress", "progress_history_limit"): 3})
    for index in range(6):
        await server._handle_task_progress(
            FakeRequest(token="unit-token", task_id=record.short_id, body={"stage": f"第{index}步"})
        )
    assert record.progress_history == ["第3步", "第4步", "第5步"]
    assert record.progress == "第5步"


@pytest.mark.asyncio
async def test_progress_history_limit_is_clamped(tmp_path: Path) -> None:
    manager = make_manager(tmp_path)
    record = await new_task(manager)
    for index in range(60):
        await manager.update_progress(record, f"s{index}", history_limit=999)
    assert len(record.progress_history) == 50  # clamp 上限

    record2 = await new_task(manager)
    await manager.update_progress(record2, "只有一步", history_limit=0)
    assert record2.progress_history == ["只有一步"]  # clamp 下限


@pytest.mark.asyncio
async def test_progress_percent_out_of_range_rejected_by_manager(tmp_path: Path) -> None:
    """契约：percent 越界是错误而不是钳位（见阶段四报告 BUG/偏差清单）。"""
    manager = make_manager(tmp_path)
    record = await new_task(manager)
    with pytest.raises(ValueError, match="0~100"):
        await manager.update_progress(record, "跑测试", percent=150)
    with pytest.raises(ValueError, match="stage 不能为空"):
        await manager.update_progress(record, "   ")
    assert record.progress == ""


@pytest.mark.asyncio
async def test_progress_on_finished_task_is_not_overwritten(tmp_path: Path) -> None:
    manager = make_manager(tmp_path)
    record = await new_task(manager)
    await manager.update_progress(record, "最后一步", percent=100)
    record.touch("completed")
    await manager._persist()
    server = make_server(manager)

    resp = await server._handle_task_progress(
        FakeRequest(token="unit-token", task_id=record.short_id, body={"stage": "迟到的上报"})
    )
    data = json.loads(resp.text)
    assert resp.status == 200
    assert data["already_finished"] is True
    assert data["task_status"] == "completed"
    assert data["progress"] == "最后一步（100%）"
    assert record.progress == "最后一步（100%）"


@pytest.mark.asyncio
async def test_progress_concurrent_reports_are_safe(tmp_path: Path) -> None:
    manager = make_manager(tmp_path, overrides={("progress", "progress_history_limit"): 50})
    record = await new_task(manager)
    server = make_server(manager, {("progress", "progress_history_limit"): 50})

    bodies = [
        FakeRequest(token="unit-token", task_id=record.short_id, body={"stage": f"并发{index}"})
        for index in range(20)
    ]
    responses = await asyncio.gather(*(server._handle_task_progress(req) for req in bodies))
    assert [resp.status for resp in responses] == [200] * 20

    assert len(record.progress_history) == 20
    assert sorted(record.progress_history) == sorted(f"并发{index}" for index in range(20))
    saved = json.loads((tmp_path / "tasks.json").read_text(encoding="utf-8"))  # 文件必须仍是合法 JSON
    saved_record = next(item for item in saved["records"] if item["short_id"] == record.short_id)
    assert len(saved_record["progress_history"]) == 20


# ----------------------------------------------------------------------
# 5) notify：默认静默红线 / 开关 / 节流 / 免打扰 / urgent 豁免
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_notify_is_silent_by_default(tmp_path: Path) -> None:
    sent: list[tuple[str, Any]] = []
    manager = make_manager(tmp_path, sent=sent)
    record = await new_task(manager)
    server = make_server(manager)

    resp = await server._handle_task_progress(
        FakeRequest(token="unit-token", task_id=record.short_id, body={"stage": "跑测试"})
    )
    assert json.loads(resp.text)["notified"] is False
    assert sent == []
    assert record.last_progress_notify_at == 0.0


@pytest.mark.asyncio
async def test_notify_requires_progress_notify_enabled(tmp_path: Path) -> None:
    sent: list[tuple[str, Any]] = []
    manager = make_manager(tmp_path, sent=sent)
    record = await new_task(manager)
    server = make_server(manager)

    resp = await server._handle_task_progress(
        FakeRequest(token="unit-token", task_id=record.short_id, body={"stage": "跑测试", "notify": True})
    )
    assert json.loads(resp.text)["notified"] is False
    assert sent == []


@pytest.mark.asyncio
async def test_notify_sends_once_then_throttles(tmp_path: Path) -> None:
    sent: list[tuple[str, Any]] = []
    manager = make_manager(
        tmp_path,
        sent=sent,
        overrides={
            ("progress", "progress_notify_enabled"): True,
            ("progress", "progress_notify_min_interval"): 60,
        },
    )
    record = await new_task(manager)
    server = make_server(
        manager,
        overrides={
            ("progress", "progress_notify_enabled"): True,
            ("progress", "progress_notify_min_interval"): 60,
        },
    )

    first = await server._handle_task_progress(
        FakeRequest(token="unit-token", task_id=record.short_id, body={"stage": "跑测试", "notify": True})
    )
    assert json.loads(first.text)["notified"] is True
    texts = plain_texts(sent)
    assert len(texts) == 1
    assert "进度" in texts[0] and record.short_id in texts[0]
    assert record.last_progress_notify_at > 0

    second = await server._handle_task_progress(
        FakeRequest(token="unit-token", task_id=record.short_id, body={"stage": "继续跑", "notify": True})
    )
    assert json.loads(second.text)["notified"] is False
    assert len(plain_texts(sent)) == 1  # 最小间隔内不刷屏


@pytest.mark.asyncio
async def test_notify_blocked_by_quiet_hours(tmp_path: Path) -> None:
    sent: list[tuple[str, Any]] = []
    overrides = {
        ("progress", "progress_notify_enabled"): True,
        ("batcher", "quiet_hours_enabled"): True,
        ("batcher", "quiet_hours_range"): "00:00-23:59",
    }
    manager = make_manager(tmp_path, sent=sent, overrides=overrides)
    record = await new_task(manager)
    server = make_server(manager, overrides)

    resp = await server._handle_task_progress(
        FakeRequest(token="unit-token", task_id=record.short_id, body={"stage": "跑测试", "notify": True})
    )
    assert json.loads(resp.text)["notified"] is False
    assert sent == []


@pytest.mark.asyncio
async def test_urgent_task_exempts_quiet_hours(tmp_path: Path) -> None:
    sent: list[tuple[str, Any]] = []
    overrides = {
        ("progress", "progress_notify_enabled"): True,
        ("batcher", "quiet_hours_enabled"): True,
        ("batcher", "quiet_hours_range"): "00:00-23:59",
        ("batcher", "quiet_hours_exempt_urgent"): True,
    }
    manager = make_manager(tmp_path, sent=sent, overrides=overrides)
    record = await new_task(manager, urgent=True)
    server = make_server(manager, overrides)

    resp = await server._handle_task_progress(
        FakeRequest(token="unit-token", task_id=record.short_id, body={"stage": "紧急跑测试", "notify": True})
    )
    assert json.loads(resp.text)["notified"] is True
    assert len(plain_texts(sent)) == 1


# ----------------------------------------------------------------------
# 6) 查询入口：openbot_task_status / /ask tasks / /ask last
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_task_status_tool_shows_progress_and_elapsed() -> None:
    plugin, _ = make_plugin({"bridge_general": {"target_agent": "AgentA"}})
    stub = DummyClient()
    plugin.client = stub
    plugin.tasks.client = stub
    event = FakeEvent(umo="aiocqhttp:FriendMessage:777", sender_id="777", admin=True)

    record, _dup = await plugin.tasks.submit(
        {"id": "ag-1", "name": "AgentA"}, "查一下进度", event.unified_msg_origin, delivery_mode="silent"
    )
    await plugin.tasks.update_progress(record, "定位根因", "看堆栈", 40)

    text = await plugin.tool_openbot_task_status(event, record.short_id)
    assert f"任务 #{record.short_id}" in text
    assert "已耗时" in text
    assert "定位根因（40%）：看堆栈" in text
    assert "最近节点" in text

    by_prefix = await plugin.tool_openbot_task_status(event, record.short_id[:3])
    assert record.short_id in by_prefix

    latest = await plugin.tool_openbot_task_status(event, "")
    assert "当前进度" in latest

    missing = await plugin.tool_openbot_task_status(event, "zzzz")
    assert "没有找到" in missing

    no_task_event = FakeEvent(umo="aiocqhttp:FriendMessage:778", sender_id="778", admin=True)
    assert "还没有任务记录" in await plugin.tool_openbot_task_status(no_task_event, "")

    denied = await plugin.tool_openbot_task_status(
        FakeEvent(umo="aiocqhttp:FriendMessage:779", sender_id="999", admin=False), record.short_id
    )
    assert "没有查询" in denied
    await plugin.terminate()


@pytest.mark.asyncio
async def test_ask_tasks_and_last_include_progress() -> None:
    plugin, _ = make_plugin({"bridge_general": {"target_agent": "AgentA", "only_admin": False}})
    stub = DummyClient()
    plugin.client = stub
    plugin.tasks.client = stub
    event = FakeEvent(umo="aiocqhttp:FriendMessage:780", sender_id="780", admin=True)

    record, _dup = await plugin.tasks.submit(
        {"id": "ag-1", "name": "AgentA"}, "长任务", event.unified_msg_origin, delivery_mode="silent"
    )
    await plugin.tasks.update_progress(record, "读代码", "看三个文件", 20)
    await plugin.tasks.update_progress(record, "改写", percent=60)

    await plugin.cmd_ask(event, "tasks")
    tasks_text = event.sent_results[-1]
    assert "本会话任务" in tasks_text
    assert "进度：" in tasks_text

    await plugin.cmd_ask(event, "last")
    last_text = event.sent_results[-1]
    assert "最近一次任务" in last_text
    assert "已耗时" in last_text
    assert "进度：改写（60%）" in last_text
    assert "进度节点：" in last_text
    await plugin.terminate()


# ----------------------------------------------------------------------
# 7) MCP：astrbot_report_progress 与 urgent 透传（绝不降级 OpenAPI）
# ----------------------------------------------------------------------
@pytest.fixture
def mcp_callback(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    monkeypatch.setattr(mcp_module, "_read_callback_conn", lambda: ("http://127.0.0.1:16185", "token"))
    mock = AsyncMock()
    monkeypatch.setattr(mcp_module, "_callback_request", mock)
    return mock


@pytest.fixture
def mcp_openapi_post():
    with patch("astrbot_mcp_server.aiohttp.ClientSession") as mock_session_class:
        mock_session = MagicMock()
        post_cm = MagicMock()
        response = AsyncMock()
        response.status = 200
        response.text = AsyncMock(return_value='{"status": "ok"}')
        post_cm.__aenter__ = AsyncMock(return_value=response)
        post_cm.__aexit__ = AsyncMock(return_value=None)
        mock_session.post.return_value = post_cm
        mock_session_class.return_value.__aenter__.return_value = mock_session
        yield mock_session


@pytest.mark.asyncio
async def test_mcp_report_progress_success_and_notify(mcp_callback: AsyncMock) -> None:
    mcp_callback.return_value = (200, {"status": "ok", "progress": "跑测试（50%）", "notified": False})
    quiet = await mcp_module.astrbot_report_progress("ab12", "跑测试", "3 个文件", 50)
    assert "已上报进度：跑测试（50%）" in quiet
    assert "未打扰用户" in quiet
    payload = mcp_callback.call_args.kwargs["json_body"]
    assert payload == {"stage": "跑测试", "detail": "3 个文件", "percent": 50}
    assert mcp_callback.call_args.args[:2] == ("POST", "/v1/tasks/ab12/progress")

    mcp_callback.return_value = (200, {"status": "ok", "progress": "收尾", "notified": True})
    loud = await mcp_module.astrbot_report_progress("#ab12", "收尾", notify=True, umo="umo")
    assert "已按配置发出 QQ 提醒" in loud
    payload2 = mcp_callback.call_args.kwargs["json_body"]
    assert payload2["notify"] is True and payload2["umo"] == "umo"


@pytest.mark.asyncio
async def test_mcp_report_progress_already_finished(mcp_callback: AsyncMock) -> None:
    mcp_callback.return_value = (
        200,
        {"status": "ok", "already_finished": True, "short_id": "ab12", "task_status": "completed"},
    )
    text = await mcp_module.astrbot_report_progress("ab12", "迟到的上报")
    assert "已结束（completed）" in text
    assert "进度未覆盖" in text


@pytest.mark.asyncio
async def test_mcp_report_progress_404_and_500(mcp_callback: AsyncMock) -> None:
    mcp_callback.return_value = (404, {"error": "未找到任务：zzzz"})
    assert "HTTP 404" in await mcp_module.astrbot_report_progress("zzzz", "跑测试")

    mcp_callback.return_value = (500, {"error": "boom"})
    assert "HTTP 500" in await mcp_module.astrbot_report_progress("ab12", "跑测试")


@pytest.mark.asyncio
async def test_mcp_report_progress_local_validation() -> None:
    assert "task_token 不能为空" in await mcp_module.astrbot_report_progress("", "跑测试")
    assert "stage 不能为空" in await mcp_module.astrbot_report_progress("ab12", "  ")
    assert "percent 必须是" in await mcp_module.astrbot_report_progress("ab12", "跑测试", percent=101)


@pytest.mark.asyncio
async def test_mcp_report_progress_never_falls_back_to_openapi(
    mcp_callback: AsyncMock, mcp_openapi_post: Any
) -> None:
    mcp_callback.side_effect = FileNotFoundError("回调连接文件不存在")
    text = await mcp_module.astrbot_report_progress("ab12", "跑测试")
    assert "本地回调不可用" in text
    assert "绝不降级 OpenAPI" in text
    assert mcp_openapi_post.post.call_count == 0


@pytest.mark.asyncio
async def test_mcp_send_im_urgent_flag_and_no_openapi_on_relay_failure(
    mcp_callback: AsyncMock, mcp_openapi_post: Any
) -> None:
    mcp_callback.return_value = (200, {"status": "ok", "relayed": True, "silent": False})
    text = await mcp_module.astrbot_send_im(
        umo="aiocqhttp:FriendMessage:1",
        text="紧急汇报",
        delivery_mode="relay",
        urgent=True,
    )
    assert "私下转述已完成" in text
    payload = mcp_callback.call_args.kwargs["json_body"]
    assert payload["urgent"] is True
    assert payload["delivery_mode"] == "relay"

    # 非 urgent 时不写该字段，保持 v1.6.0 的请求体形状
    mcp_callback.reset_mock()
    mcp_callback.return_value = (200, {"status": "ok", "relayed": True})
    await mcp_module.astrbot_send_im(umo="aiocqhttp:FriendMessage:1", text="普通汇报", delivery_mode="relay")
    assert "urgent" not in mcp_callback.call_args.kwargs["json_body"]

    # 回调挂掉：relay 绝不走 OpenAPI
    mcp_callback.side_effect = FileNotFoundError("回调连接文件不存在")
    err = await mcp_module.astrbot_send_im(
        umo="aiocqhttp:FriendMessage:1",
        text="汇报",
        delivery_mode="relay",
        api_key_file="/fake/key.txt",
    )
    assert "禁止降级 OpenAPI" in err
    assert mcp_openapi_post.post.call_count == 0


@pytest.mark.asyncio
async def test_mcp_whisper_forwards_urgent(mcp_callback: AsyncMock, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mcp_module, "_read_openapi_key", lambda api_key_file="": "env-key")
    mcp_callback.return_value = (200, {"status": "ok", "relayed": True})
    text = await mcp_module.astrbot_whisper(
        umo="aiocqhttp:FriendMessage:1",
        text="悄悄说",
        mode="relay",
        urgent=True,
    )
    assert "私下转述已完成" in text
    assert mcp_callback.call_args.kwargs["json_body"]["urgent"] is True

    assert "仅支持 mode=relay 或 mode=silent" in await mcp_module.astrbot_whisper(
        umo="aiocqhttp:FriendMessage:1", text="x", mode="direct"
    )


@pytest.mark.asyncio
async def test_mcp_quiet_degraded_response_is_reported(mcp_callback: AsyncMock) -> None:
    mcp_callback.return_value = (
        200,
        {"status": "ok", "relayed": False, "silent": True, "quiet_degraded": True},
    )
    text = await mcp_module.astrbot_send_im(
        umo="aiocqhttp:FriendMessage:1", text="夜间汇报", delivery_mode="relay"
    )
    assert "夜间免打扰" in text and "静默留档" in text
