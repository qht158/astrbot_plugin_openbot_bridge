"""v1.8.0 独立可视化管理面板（bridge/dashboard.py + WebUI API + views/dashboard）单元测试。"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

import pytest
import yaml

from astrbot_plugin_openbot_bridge.bridge.dashboard import (
    BridgeDashboardService,
    discover_im_sessions_sync,
    parse_str_list,
    parse_umo_meta,
)
from astrbot_plugin_openbot_bridge.bridge.tasks import TaskRecord
from bridge_test_helpers import make_plugin


def test_parse_helpers() -> None:
    assert parse_str_list("a, b，c\nd;a") == ["a", "b", "c", "d"]
    assert parse_str_list(["x", " x ", ""]) == ["x"]

    m_grp = parse_umo_meta("aiocqhttp:GroupMessage:888888")
    assert m_grp["adapter"] == "aiocqhttp"
    assert m_grp["chat_type"] == "group"
    assert m_grp["chat_label"] == "群聊"
    assert m_grp["target_id"] == "888888"

    m_ch = parse_umo_meta("discord:ChannelMessage:ch_42")
    assert m_ch["chat_type"] == "channel"
    assert m_ch["chat_label"] == "频道"

    m_pri = parse_umo_meta("aiocqhttp:FriendMessage:10001")
    assert m_pri["chat_type"] == "private"
    assert m_pri["chat_label"] == "私聊"


def test_discover_im_sessions_v4_and_extra_merge(tmp_path: Path) -> None:
    db = tmp_path / "data_v4.db"
    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE conversations (conversation_id TEXT, umo TEXT, platform_id TEXT, title TEXT, updated_at REAL)"
    )
    conn.executemany(
        "INSERT INTO conversations VALUES (?, ?, ?, ?, ?)",
        [
            ("c1", "aiocqhttp:GroupMessage:9001", "aiocqhttp", "开发交流群", 1734400000),
            ("c2", "aiocqhttp:GroupMessage:9001", "aiocqhttp", "开发交流群旧窗", 1734300000),
            ("c3", "telegram:FriendMessage:5002", "telegram", "测试私聊", 1734450000),
        ],
    )
    conn.commit()
    conn.close()

    rows = discover_im_sessions_sync(
        str(db),
        extra_umos=["discord:ChannelMessage:777", "aiocqhttp:GroupMessage:9001"],
    )
    umos = [r["umo"] for r in rows]
    assert umos == [
        "telegram:FriendMessage:5002",
        "aiocqhttp:GroupMessage:9001",
        "discord:ChannelMessage:777",
    ]
    grp = next(r for r in rows if r["umo"] == "aiocqhttp:GroupMessage:9001")
    assert grp["conversation_count"] == 2
    assert grp["chat_type"] == "group"
    assert grp["title"] == "开发交流群"
    extra = next(r for r in rows if r["umo"] == "discord:ChannelMessage:777")
    assert extra["from_db"] is False
    assert extra["chat_type"] == "channel"


@pytest.mark.asyncio
async def test_dashboard_overview_selection_settings_probe_and_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plugin, _ = make_plugin()
    saved_flags: list[bool] = []

    class SaveableDict(dict):
        def save_config(self) -> None:
            saved_flags.append(True)

    plugin.config = SaveableDict(plugin.config)

    async def fake_list_agents(force_refresh: bool = False) -> list[dict[str, Any]]:
        return [
            {"id": "ag-alpha", "name": "AgentA", "routines": [{"id": "r1"}]},
            {"id": "ag-beta", "name": "AgentB", "routines": []},
        ]

    async def fake_get_pending(agent_id: str) -> dict[str, Any]:
        return {"prompts": [], "approvals": [], "browserTakeovers": []}

    async def fake_get_pending_checked(agent_id: str) -> tuple[bool, dict[str, Any]]:
        return True, {"prompts": [], "approvals": [], "browserTakeovers": []}

    monkeypatch.setattr(plugin.client, "list_agents", fake_list_agents)
    monkeypatch.setattr(plugin.client, "get_pending", fake_get_pending)
    monkeypatch.setattr(plugin.client, "get_pending_checked", fake_get_pending_checked)

    # 造一个最小 sqlite 供会话发现读取
    db = tmp_path / "data_v4.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE conversations (umo TEXT, platform_id TEXT, updated_at REAL)")
    conn.execute("INSERT INTO conversations VALUES ('aiocqhttp:GroupMessage:123', 'aiocqhttp', 1734400000)")
    conn.commit()
    conn.close()
    monkeypatch.setattr(
        "astrbot_plugin_openbot_bridge.bridge.dashboard.resolve_astrbot_db_path",
        lambda _cm: str(db),
    )

    svc = BridgeDashboardService(plugin)
    overview = await svc.build_overview(force_refresh_agents=True)
    assert overview["summary"]["openbot_connected"] is True
    assert overview["summary"]["agent_count"] == 2
    assert overview["summary"]["group_count"] == 1
    assert len(overview["agents"]) == 2
    assert overview["agents"][0]["routine_count"] == 1

    # 保存助手与群聊选择
    updated = await svc.apply_selection_update(
        {
            "target_agent": "AgentA",
            "only_admin": False,
            "forward_all": True,
            "forward_group_require_at": True,
            "allowed_umos": ["aiocqhttp:GroupMessage:123"],
            "forward_umos": ["aiocqhttp:GroupMessage:123"],
            "allowed_sender_ids": ["10001", "10002"],
            "routing_hint": "日常交给 AgentA",
            "enable_subagent_tools": True,
        }
    )
    assert len(saved_flags) == 1
    assert updated["config"]["bridge_general"]["target_agent"] == "AgentA"
    assert updated["config"]["bridge_general"]["allowed_umos"] == ["aiocqhttp:GroupMessage:123"]
    assert updated["config"]["bridge_general"]["forward_umos"] == ["aiocqhttp:GroupMessage:123"]
    assert updated["agents"][0]["is_default"] is True
    assert updated["sessions"][0]["is_allowed"] is True
    assert updated["sessions"][0]["is_forward"] is True

    # 保存回传策略
    updated2 = await svc.apply_settings_update(
        {
            "subagent": {"async_delivery_mode": "silent", "relay_fallback_to_direct": False},
            "batcher": {"batch_window_seconds": 20, "quiet_hours_enabled": True, "quiet_hours_range": "23:00-07:30"},
            "progress": {"enable_progress": True, "progress_notify_enabled": True},
            "inbound": {"enable_reference": False, "enable_media": True, "enable_history": True},
            "bridge_general": {"max_all_targets": 4, "dedup_window_seconds": 30},
        }
    )
    assert len(saved_flags) == 2
    assert updated2["config"]["subagent"]["async_delivery_mode"] == "silent"
    assert updated2["config"]["batcher"]["quiet_hours_enabled"] is True
    assert updated2["config"]["inbound"]["enable_reference"] is False
    assert updated2["config"]["bridge_general"]["max_all_targets"] == 4

    # 探测助手连通性
    probe = await svc.probe_agent("ag-alpha")
    assert probe["reachable"] is True
    assert probe["pending_count"] == 0
    assert probe["pending_summary"] == "空闲可用"

    # 有待办时走真实摘要
    async def fake_get_pending_checked_busy(agent_id: str) -> tuple[bool, dict[str, Any]]:
        return True, {"prompts": [{"id": "p1", "text": "确认？"}], "approvals": [], "browserTakeovers": []}

    monkeypatch.setattr(plugin.client, "get_pending_checked", fake_get_pending_checked_busy)
    probe_busy = await svc.probe_agent("ag-alpha")
    assert probe_busy["reachable"] is True
    assert probe_busy["pending_count"] == 1
    assert probe_busy["pending_summary"] != "空闲可用"

    # 探测失败（404 / 连不上 / 非 dict）不得当成“空闲可用”
    async def fake_get_pending_checked_down(agent_id: str) -> tuple[bool, dict[str, Any]]:
        return False, {}

    monkeypatch.setattr(plugin.client, "get_pending_checked", fake_get_pending_checked_down)
    probe_down = await svc.probe_agent("ag-beta")
    assert probe_down["reachable"] is False
    assert probe_down["pending_count"] == 0
    assert probe_down["pending_summary"] == "探测失败：连不上本机 OpenBot 或该助手不存在"

    monkeypatch.setattr(plugin.client, "get_pending_checked", fake_get_pending_checked)

    # 取消任务
    rec = TaskRecord(
        short_id="t999",
        delivery_id="del-999",
        agent_id="ag-alpha",
        agent_name="AgentA",
        umo="aiocqhttp:GroupMessage:123",
        sender_id="10001",
        task_preview="测试任务",
        status="running",
    )
    plugin.tasks._records[rec.short_id] = rec
    plugin.tasks._order.append(rec.short_id)

    async def fake_interrupt(agent_id: str, delivery_id: str) -> bool:
        return True

    monkeypatch.setattr(plugin.client, "interrupt_delivery", fake_interrupt)
    cancel_res = await svc.cancel_task("t999")
    assert cancel_res["cancelled_count"] == 1
    assert cancel_res["cancelled_ids"] == ["t999"]


def test_web_api_routes_and_view_manifest() -> None:
    plugin, _ = make_plugin()
    registered: list[tuple[str, list[str]]] = []
    plugin.context.register_web_api = lambda route, handler, methods, desc="": registered.append(
        (route, list(methods))
    )
    plugin._register_web_apis()
    routes = {r for r, _ in registered}
    assert routes == {
        "/astrbot_plugin_openbot_bridge/overview",
        "/astrbot_plugin_openbot_bridge/rescan",
        "/astrbot_plugin_openbot_bridge/save_selection",
        "/astrbot_plugin_openbot_bridge/save_settings",
        "/astrbot_plugin_openbot_bridge/probe_agent",
        "/astrbot_plugin_openbot_bridge/cancel_task",
    }

    root = Path(__file__).resolve().parent.parent
    meta = yaml.safe_load((root / "metadata.yaml").read_text(encoding="utf-8"))
    assert meta["version"] == "1.8.3"
    assert isinstance(meta.get("views"), list) and len(meta["views"]) == 1
    assert meta["views"][0]["name"] == "dashboard"
    assert meta["views"][0]["target"] == "plugin_page"
    html = (root / "views" / "dashboard" / "index.html").read_text(encoding="utf-8")
    assert "/api/plugin/page/bridge-sdk.js" in html
    assert "/astrbot_plugin_openbot_bridge/" not in html
    assert 'apiGet("overview")' in html
    assert 'apiPost("rescan"' in html
    assert 'apiPost("save_selection"' in html
    assert 'apiPost("save_settings"' in html
    assert 'apiPost("probe_agent"' in html
    assert 'apiPost("cancel_task"' in html
    assert "Local scripts" in html
    assert "guideBox" in html
    readme = (root / "README.md").read_text(encoding="utf-8")
    assert "快速安装与 OpenBot 接入教程" in readme
    assert "Local scripts" in readme
    assert "astrbot_mcp_server.py" in readme

    # AstrBot 插件市场规范防回归：运行时代码禁止使用标准库 logging 兜底
    for py_file in [root / "main.py", *(root / "bridge").glob("*.py")]:
        src = py_file.read_text(encoding="utf-8")
        assert "import logging" not in src, f"{py_file.name} 不得导入标准库 logging"
        assert "logging.getLogger" not in src, f"{py_file.name} 不得使用 logging.getLogger"
