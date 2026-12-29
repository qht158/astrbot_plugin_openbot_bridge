"""审计中高危与安全收口回归（v1.7.2）。

覆盖：
- 严格配置解析：bool("false") 误判、配置值 0 被 `or 默认值` 吞掉。
- 入站：开关字符串、敏感字段脱敏（access_token / 中文令牌 / 裸 JWT）、回传前缀。
- 任务：短号前缀歧义、终态任务不得被取消、进度边界、relay「回话但没发出」必须留痕。
- 回调技能：严格布尔、备份失败 fail closed、脚本输出 2 MB 上限、取消清理进程树、环境变量收口。
- 客户端：总预算覆盖请求与退避、探测失败不得显示空闲、close 幂等与外部 session 所有权、
  智能体精确优先、投递 ID 目标优先。
- 自注册防循环：结构化判定，不误伤描述文本，也不被改名绕过。
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from astrbot_plugin_openbot_bridge.bridge import callback as callback_mod
from astrbot_plugin_openbot_bridge.bridge import dashboard as dashboard_mod
from astrbot_plugin_openbot_bridge.bridge.client import OpenBotClient
from astrbot_plugin_openbot_bridge.bridge.inbound import (
    INJECTED_PREFIXES,
    InboundBuilder,
    redact_sensitive,
)
from astrbot_plugin_openbot_bridge.bridge.relay import RelayOutcome
from astrbot_plugin_openbot_bridge.bridge.tasks import TaskManager, TaskRecord
from astrbot_plugin_openbot_bridge.bridge.utils import as_bool, as_float, as_int
from bridge_test_helpers import make_plugin

UMO_A = "aiocqhttp:FriendMessage:10001"
UMO_B = "aiocqhttp:GroupMessage:20002"


# ----------------------------------------------------------------------
# 严格解析
# ----------------------------------------------------------------------
def test_as_bool_never_treats_false_text_as_true() -> None:
    for text in ("false", "FALSE", "0", "no", "off", "n", "f", "否", "关", "  false  "):
        assert as_bool(text) is False, text
    for text in ("true", "1", "yes", "on", "y", "t", "是", "开"):
        assert as_bool(text) is True, text
    assert as_bool(True) is True
    assert as_bool(False) is False
    assert as_bool(0) is False
    assert as_bool(1) is True
    # None / 空串 / 无法识别 → 默认值
    assert as_bool(None, True) is True
    assert as_bool("", True) is True
    assert as_bool("也许", True) is True
    assert as_bool("也许") is False


def test_as_int_and_as_float_keep_legitimate_zero() -> None:
    assert as_int(0) == 0
    assert as_int("0") == 0
    assert as_int(3) == 3
    assert as_int("3") == 3
    assert as_int("3.9") == 3
    assert as_int("bad", 7) == 7
    assert as_int(None, 5) == 5

    assert as_float(0) == 0.0
    assert as_float("0") == 0.0
    assert as_float(1.5) == 1.5
    assert as_float("1.5") == 1.5
    assert as_float("nan", 2.0) == 2.0
    assert as_float("inf", 2.0) == 2.0
    assert as_float("bad", 2.5) == 2.5
    assert as_float(None, 4.0) == 4.0


def test_inbound_switches_respect_false_text() -> None:
    def cfg(group: str, key: str, default: Any = None) -> Any:
        table = {
            ("inbound", "enable_reference"): "false",
            ("inbound", "enable_media"): "0",
            ("inbound", "enable_history"): True,
        }
        return table.get((group, key), default)

    builder = InboundBuilder(cfg)
    assert builder.reference_enabled() is False
    assert builder.media_enabled() is False
    assert builder.history_enabled() is True


def test_inbound_int_config_keeps_zero_and_rejects_garbage() -> None:
    def cfg(group: str, key: str, default: Any = None) -> Any:
        table = {("inbound", "max_history_messages"): "bad"}
        return table.get((group, key), default)

    builder = InboundBuilder(cfg)
    assert builder._int("max_history_messages", 5, 1, 20) == 5
    assert builder._int("media_max_files", 0, 1, 20) == 1  # 合法 0 不被默认值吞掉，只被下限钳制


# ----------------------------------------------------------------------
# 入站脱敏
# ----------------------------------------------------------------------
def test_redact_sensitive_covers_compound_and_chinese_keys() -> None:
    cases = [
        ("access_token=abc123", "abc123"),
        ("refresh_token: r-123", "r-123"),
        ("client_secret = s3cr3t", "s3cr3t"),
        ("bot_token=bt-1", "bt-1"),
        ("my_token = 123", "123"),
        ('{"access_token": "abc123"}', "abc123"),
        ('{"token": "abc"}', "abc"),
        ("https://x.test/cb?token=zzz", "zzz"),
        ("访问令牌：abcdef", "abcdef"),
        ("密钥=abcdef", "abcdef"),
        ("口令：abcdef", "abcdef"),
        ("密码=abcdef", "abcdef"),
    ]
    for raw, secret in cases:
        out = redact_sensitive(raw)
        assert secret not in out, f"未脱敏：{raw} -> {out}"
        assert "***" in out

    jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2lnbmF0dXJl"
    assert jwt not in redact_sensitive(f"顺带一提 {jwt} 这个")
    assert "***" in redact_sensitive(f"顺带一提 {jwt} 这个")


def test_redact_sensitive_does_not_over_redact_plain_text() -> None:
    assert redact_sensitive("这个密钥是什么？") == "这个密钥是什么？"
    assert redact_sensitive("API 文档见 token 章节") == "API 文档见 token 章节"


def test_injected_prefixes_cover_private_relay_echo() -> None:
    assert "[OpenBot 私信回传" in INJECTED_PREFIXES
    assert "[OpenBot 后台回传" in INJECTED_PREFIXES
    assert "[OpenBot 批次汇总" in INJECTED_PREFIXES


# ----------------------------------------------------------------------
# 任务：短号歧义 / 终态取消 / 进度边界 / relay 未发出
# ----------------------------------------------------------------------
class SilentClient:
    def __init__(self) -> None:
        self.interrupts: list[tuple[str, str]] = []

    async def send_message(self, agent_id: str, text: str) -> str:
        return "delivery-x"

    async def interrupt_delivery(self, agent_id: str, delivery_id: str) -> bool:
        self.interrupts.append((agent_id, delivery_id))
        return True


def make_tasks(
    tmp_path: Path,
    *,
    sync_context: Any = None,
    relay_handler: Any = None,
) -> TaskManager:
    async def _send_chain(_umo: str, _chain: Any) -> None:
        return None

    def cfg(_group: str, _key: str, default: Any = None) -> Any:
        return default

    return TaskManager(
        SilentClient(),
        cfg,
        _send_chain,
        data_dir=tmp_path / "data",
        sync_context=sync_context,
        relay_handler=relay_handler,
    )


def add_record(manager: TaskManager, **overrides: Any) -> TaskRecord:
    base: dict[str, Any] = {
        "short_id": "s001",
        "delivery_id": "d001",
        "agent_id": "ag-1",
        "agent_name": "伙伴甲",
        "umo": UMO_A,
        "status": "queued",
    }
    base.update(overrides)
    record = TaskRecord(**base)
    manager._records[record.short_id] = record
    manager._order.append(record.short_id)
    return record


def test_find_by_token_prefers_exact_and_refuses_ambiguous_prefix(tmp_path: Path) -> None:
    manager = make_tasks(tmp_path)
    add_record(manager, short_id="ab12", delivery_id="del-1")
    add_record(manager, short_id="ab34", delivery_id="del-2")

    # 精确命中优先
    assert manager.find_by_token(UMO_A, "ab12").short_id == "ab12"
    assert manager.find_by_token(UMO_A, "del-2").short_id == "ab34"
    # 前缀唯一命中
    assert manager.find_by_token(UMO_A, "ab1").short_id == "ab12"
    # 前缀多命中 = 歧义，不猜
    assert manager.find_by_token(UMO_A, "ab") is None
    # 限定会话：别的会话查不到
    assert manager.find_by_token(UMO_B, "ab12") is None


def test_umo_for_token_refuses_ambiguous_prefix(tmp_path: Path) -> None:
    manager = make_tasks(tmp_path)
    add_record(manager, short_id="ab12", delivery_id="del-1", umo=UMO_A)
    add_record(manager, short_id="ab34", delivery_id="del-2", umo=UMO_B)

    assert manager.umo_for_token("ab12") == UMO_A
    assert manager.umo_for_token("del-2") == UMO_B
    assert manager.umo_for_token("ab") == ""


def test_find_global_refuses_ambiguous_prefix(tmp_path: Path) -> None:
    manager = make_tasks(tmp_path)
    add_record(manager, short_id="ab12", delivery_id="del-1", umo=UMO_A)
    add_record(manager, short_id="ab34", delivery_id="del-2", umo=UMO_B)

    assert manager.find_global("ab12").short_id == "ab12"
    assert manager.find_global("ab") is None


@pytest.mark.asyncio
async def test_cancel_never_touches_finished_records(tmp_path: Path) -> None:
    manager = make_tasks(tmp_path)
    done = add_record(manager, short_id="fin1", delivery_id="del-fin", status="completed")
    failed = add_record(manager, short_id="fin2", delivery_id="del-fail", status="failed")
    cancelled = add_record(manager, short_id="fin3", delivery_id="del-cancel", status="cancelled")

    assert await manager.cancel(UMO_A, "all") == []
    assert await manager.cancel(UMO_A, "fin1") == []
    assert done.status == "completed"
    assert failed.status == "failed"
    assert cancelled.status == "cancelled"
    assert manager.client.interrupts == [], "终态任务不得再请求 OpenBot 中断"

    active = add_record(manager, short_id="act1", delivery_id="del-act", status="running")
    out = await manager.cancel(UMO_A, "act1")
    assert [r.short_id for r in out] == ["act1"]
    assert active.status == "cancelled"
    assert manager.client.interrupts == [("ag-1", "del-act")]


@pytest.mark.asyncio
async def test_update_progress_rejects_bad_input(tmp_path: Path) -> None:
    manager = make_tasks(tmp_path)
    record = add_record(manager)

    with pytest.raises(ValueError):
        await manager.update_progress(record, "   ")
    with pytest.raises(ValueError):
        await manager.update_progress(record, "跑", percent=101)
    with pytest.raises(ValueError):
        await manager.update_progress(record, "跑", percent=-1)
    with pytest.raises(ValueError):
        await manager.update_progress(record, "跑", percent="abc")

    out = await manager.update_progress(record, "跑", detail="细节", percent=0)
    assert out["progress"].startswith("跑（0%）")


@pytest.mark.asyncio
async def test_relay_ok_without_any_send_is_recorded_as_failure(tmp_path: Path) -> None:
    notes: list[tuple[str, str]] = []

    async def sync_context(umo: str, content: str, **_kw: Any) -> bool:
        notes.append((umo, content))
        return True

    async def handler(**_kwargs: Any) -> RelayOutcome:
        # 主代理回话了，但一个字节都没发出去
        return RelayOutcome(ok=True, sent=False, error="主代理已回话，但这条消息没有发出去")

    manager = make_tasks(tmp_path, sync_context=sync_context, relay_handler=handler)
    record = add_record(manager, delivery_mode="relay")

    handled = await manager._relay_deliver(record, "结果正文")
    assert handled is True
    assert len(notes) == 1
    assert "未完成" in notes[0][1]
    assert "没有发出去" in notes[0][1]


@pytest.mark.asyncio
async def test_relay_sent_outcome_writes_no_failure_note(tmp_path: Path) -> None:
    notes: list[tuple[str, str]] = []

    async def sync_context(umo: str, content: str, **_kw: Any) -> bool:
        notes.append((umo, content))
        return True

    async def handler(**_kwargs: Any) -> RelayOutcome:
        return RelayOutcome(ok=True, sent=True)

    manager = make_tasks(tmp_path, sync_context=sync_context, relay_handler=handler)
    record = add_record(manager, delivery_mode="relay")

    assert await manager._relay_deliver(record, "结果正文") is True
    assert notes == []


@pytest.mark.asyncio
async def test_relay_failure_without_fallback_writes_failure_note(tmp_path: Path) -> None:
    notes: list[tuple[str, str]] = []

    async def sync_context(umo: str, content: str, **_kw: Any) -> bool:
        notes.append((umo, content))
        return True

    async def handler(**_kwargs: Any) -> RelayOutcome:
        return RelayOutcome(ok=False, fallback=False, error="转述失败")

    manager = make_tasks(tmp_path, sync_context=sync_context, relay_handler=handler)
    record = add_record(manager, delivery_mode="relay")

    assert await manager._relay_deliver(record, "结果正文") is True
    assert len(notes) == 1
    assert "转述失败" in notes[0][1]


# ----------------------------------------------------------------------
# 回调技能：严格布尔 / 备份 fail closed / 脚本边界
# ----------------------------------------------------------------------
class FakeReq:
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


class FakeSkillManager:
    def __init__(self, skills_root: Path) -> None:
        self.root = skills_root
        self.active_map: dict[str, bool] = {}
        self.deleted: list[str] = []

    def list_skills(
        self,
        *,
        active_only: bool = False,
        runtime: str = "local",
        include_same_names: bool = False,
    ) -> list[Any]:
        items: list[Any] = []
        if not self.root.exists():
            return items
        for child in sorted(self.root.iterdir()):
            md = child / "SKILL.md"
            if child.is_dir() and md.is_file():
                active = self.active_map.get(child.name, True)
                if active_only and not active:
                    continue
                items.append(
                    SimpleNamespace(
                        name=child.name,
                        description=f"desc {child.name}",
                        active=active,
                        source_type="local_only",
                        source_label="local",
                        readonly=False,
                        preset=False,
                        plugin_name="",
                        path=str(md),
                    )
                )
        return items

    def set_skill_active(self, name: str, active: bool) -> None:
        self.active_map[name] = bool(active)

    def delete_skill(self, name: str) -> None:
        import shutil

        self.deleted.append(name)
        target = self.root / name
        if target.exists():
            shutil.rmtree(target)


def make_skill_plugin(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    files: dict[str, str] | None = None,
) -> tuple[Any, FakeSkillManager, Path]:
    skills_root = tmp_path / "skills"
    skill_dir = skills_root / "demo"
    (skill_dir / "scripts").mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text("---\nname: demo\n---\nORIGINAL\n", encoding="utf-8")
    for rel, content in (files or {}).items():
        target = skill_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")

    fake_sm = FakeSkillManager(skills_root)
    plugin, _ctx = make_plugin(
        {
            "callback": {
                "enable_tool_callback": False,
                "allow_management_ops": True,
                "require_delete_confirm": True,
            }
        }
    )
    plugin.callback.token = "unit-test-token"
    monkeypatch.setattr(plugin, "_get_skill_manager", lambda: fake_sm)
    monkeypatch.setattr(callback_mod, "get_astrbot_skills_path", lambda: str(skills_root))
    return plugin, fake_sm, skill_dir


@pytest.mark.asyncio
async def test_skill_strict_bool_params_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plugin, _sm, skill_dir = make_skill_plugin(tmp_path, monkeypatch)
    try:
        resp = await plugin.callback._handle_create_skill(
            FakeReq(
                {
                    "name": "demo",
                    "description": "d",
                    "instructions": "i",
                    "overwrite": "false",  # 字符串假值必须被识别为假，不能当 True
                },
                token=plugin.callback.token,
            )
        )
        assert resp.status == 409, "overwrite=false 必须走「已存在」分支，而不是覆盖"

        resp = await plugin.callback._handle_create_skill(
            FakeReq(
                {"name": "demo", "description": "d", "instructions": "i", "overwrite": "也许"},
                token=plugin.callback.token,
            )
        )
        assert resp.status == 400
        assert "overwrite" in json.loads(resp.body.decode("utf-8"))["error"]

        resp = await plugin.callback._handle_create_skill(
            FakeReq(
                {"name": "new-sk", "description": "d", "instructions": "i", "activate": "也许"},
                token=plugin.callback.token,
            )
        )
        assert resp.status == 400
        assert "activate" in json.loads(resp.body.decode("utf-8"))["error"]
        assert not (skill_dir.parent / "new-sk").exists()
    finally:
        await plugin.terminate()


@pytest.mark.asyncio
async def test_skill_overwrite_aborts_when_backup_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plugin, _sm, skill_dir = make_skill_plugin(tmp_path, monkeypatch)
    monkeypatch.setattr(plugin.callback, "_archive_skill", lambda name, d: None)
    try:
        resp = await plugin.callback._handle_create_skill(
            FakeReq(
                {
                    "name": "demo",
                    "description": "d",
                    "instructions": "NEW",
                    "overwrite": True,
                },
                token=plugin.callback.token,
            )
        )
        assert resp.status == 500
        assert "已中止覆盖" in json.loads(resp.body.decode("utf-8"))["error"]
        assert (skill_dir / "SKILL.md").read_text(encoding="utf-8").endswith("ORIGINAL\n")
    finally:
        await plugin.terminate()


@pytest.mark.asyncio
async def test_skill_delete_aborts_when_backup_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plugin, sm, skill_dir = make_skill_plugin(tmp_path, monkeypatch)
    monkeypatch.setattr(plugin.callback, "_archive_skill", lambda name, d: None)
    try:
        resp = await plugin.callback._handle_manage_skill(
            FakeReq(
                {"action": "delete", "confirm": True},
                token=plugin.callback.token,
                match={"name": "demo"},
            )
        )
        assert resp.status == 500
        assert "已中止删除" in json.loads(resp.body.decode("utf-8"))["error"]
        assert skill_dir.exists()
        assert sm.deleted == []
    finally:
        await plugin.terminate()


@pytest.mark.asyncio
async def test_skill_write_file_aborts_when_bak_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plugin, _sm, skill_dir = make_skill_plugin(tmp_path, monkeypatch)

    def boom(*_a: Any, **_kw: Any) -> None:
        raise OSError("磁盘只读")

    monkeypatch.setattr(callback_mod.shutil, "copy2", boom)
    try:
        resp = await plugin.callback._handle_manage_skill(
            FakeReq(
                {
                    "action": "write_file",
                    "relative_path": "SKILL.md",
                    "content": "UPDATED\n",
                },
                token=plugin.callback.token,
                match={"name": "demo"},
            )
        )
        assert resp.status == 500
        assert "已中止写入" in json.loads(resp.body.decode("utf-8"))["error"]
        assert (skill_dir / "SKILL.md").read_text(encoding="utf-8").endswith("ORIGINAL\n")
    finally:
        await plugin.terminate()


@pytest.mark.asyncio
async def test_skill_script_output_over_limit_returns_413(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plugin, _sm, _skill_dir = make_skill_plugin(
        tmp_path,
        monkeypatch,
        files={
            "scripts/flood.py": (
                "import sys\n"
                "block = 'x' * (64 * 1024)\n"
                "for _ in range(64):\n"
                "    sys.stdout.write(block)\n"
                "    sys.stdout.flush()\n"
            )
        },
    )
    try:
        started = time.monotonic()
        resp = await plugin.callback._handle_run_skill_script(
            FakeReq(
                {"script_path": "scripts/flood.py", "timeout_seconds": 60},
                token=plugin.callback.token,
                match={"name": "demo"},
            )
        )
        elapsed = time.monotonic() - started
        assert resp.status == 413, json.loads(resp.body.decode("utf-8"))
        assert "2 MB" in json.loads(resp.body.decode("utf-8"))["error"]
        # 超限必须立刻终止，而不是拖到 timeout 报 504
        assert elapsed < 30, f"输出超限没有及时终止（{elapsed:.1f}s）"
    finally:
        await plugin.terminate()


@pytest.mark.asyncio
async def test_skill_script_cancel_kills_process_tree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plugin, _sm, skill_dir = make_skill_plugin(
        tmp_path,
        monkeypatch,
        files={
            "scripts/slow_marker.py": (
                "import pathlib, time\n"
                "time.sleep(3)\n"
                "pathlib.Path('marker.txt').write_text('alive', encoding='utf-8')\n"
            )
        },
    )
    try:
        task = asyncio.create_task(
            plugin.callback._handle_run_skill_script(
                FakeReq(
                    {"script_path": "scripts/slow_marker.py", "timeout_seconds": 60},
                    token=plugin.callback.token,
                    match={"name": "demo"},
                )
            )
        )
        await asyncio.sleep(0.6)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(3.5)
        assert not (skill_dir / "marker.txt").exists(), "取消后子进程仍在跑，留下孤儿进程"
    finally:
        await plugin.terminate()


@pytest.mark.asyncio
async def test_skill_script_env_is_minimal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plugin, _sm, _skill_dir = make_skill_plugin(
        tmp_path,
        monkeypatch,
        files={
            "scripts/env.py": (
                "import json, os\n"
                "print(json.dumps({\n"
                "  'openai': os.environ.get('OPENAI_API_KEY'),\n"
                "  'astrbot': os.environ.get('ASTRBOT_API_KEY'),\n"
                "  'appdata': os.environ.get('APPDATA'),\n"
                "  'localappdata': os.environ.get('LOCALAPPDATA'),\n"
                "  'homedrive': os.environ.get('HOMEDRIVE'),\n"
                "  'homepath': os.environ.get('HOMEPATH'),\n"
                "  'path': bool(os.environ.get('PATH')),\n"
                "}))\n"
            )
        },
    )
    monkeypatch.setenv("OPENAI_API_KEY", "sk-leak")
    monkeypatch.setenv("ASTRBOT_API_KEY", "ak-leak")
    monkeypatch.setenv("APPDATA", str(tmp_path / "appdata"))
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "localappdata"))
    monkeypatch.setenv("HOMEDRIVE", "C:")
    monkeypatch.setenv("HOMEPATH", "\\Users\\someone")
    try:
        resp = await plugin.callback._handle_run_skill_script(
            FakeReq(
                {"script_path": "scripts/env.py", "timeout_seconds": 30},
                token=plugin.callback.token,
                match={"name": "demo"},
            )
        )
        assert resp.status == 200
        out = json.loads(resp.body.decode("utf-8"))
        data = json.loads(out["stdout"])
        assert data["openai"] is None
        assert data["astrbot"] is None
        assert data["appdata"] is None
        assert data["localappdata"] is None
        assert data["homedrive"] is None
        assert data["homepath"] is None
        assert data["path"] is True
    finally:
        await plugin.terminate()


@pytest.mark.asyncio
async def test_skill_script_path_and_args_boundaries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plugin, _sm, skill_dir = make_skill_plugin(
        tmp_path,
        monkeypatch,
        files={
            "scripts/ok.py": "print('ok')\n",
            "notes.txt": "not a script\n",
        },
    )
    try:
        # 逃出 scripts/
        resp = await plugin.callback._handle_run_skill_script(
            FakeReq(
                {"script_path": "../SKILL.md"},
                token=plugin.callback.token,
                match={"name": "demo"},
            )
        )
        assert resp.status == 403

        # 非 .py
        resp = await plugin.callback._handle_run_skill_script(
            FakeReq(
                {"script_path": "scripts/../notes.txt"},
                token=plugin.callback.token,
                match={"name": "demo"},
            )
        )
        assert resp.status in (400, 403)

        # args 必须是字符串数组，最多 32 项
        resp = await plugin.callback._handle_run_skill_script(
            FakeReq(
                {"script_path": "scripts/ok.py", "args": ["a"] * 33},
                token=plugin.callback.token,
                match={"name": "demo"},
            )
        )
        assert resp.status == 400

        resp = await plugin.callback._handle_run_skill_script(
            FakeReq(
                {"script_path": "scripts/ok.py", "args": [1, 2]},
                token=plugin.callback.token,
                match={"name": "demo"},
            )
        )
        assert resp.status == 400

        # 不存在的脚本
        resp = await plugin.callback._handle_run_skill_script(
            FakeReq(
                {"script_path": "scripts/nope.py"},
                token=plugin.callback.token,
                match={"name": "demo"},
            )
        )
        assert resp.status == 404
        assert (skill_dir / "scripts" / "ok.py").is_file()
    finally:
        await plugin.terminate()


def test_safe_subprocess_env_drops_secrets_and_host_paths() -> None:
    env = callback_mod.safe_subprocess_env()
    for name in env:
        upper = name.upper()
        assert not any(
            hint in upper
            for hint in ("KEY", "TOKEN", "SECRET", "PASSWORD", "PASSWD", "CREDENTIAL")
        ), name
    assert "APPDATA" not in env
    assert "LOCALAPPDATA" not in env
    assert "HOMEDRIVE" not in env
    assert "HOMEPATH" not in env


# ----------------------------------------------------------------------
# 客户端
# ----------------------------------------------------------------------
class FakeResponse:
    def __init__(self, status: int, text: str) -> None:
        self.status = status
        self._text = text

    async def text(self) -> str:
        return self._text

    async def __aenter__(self) -> "FakeResponse":
        return self

    async def __aexit__(self, *_exc: Any) -> bool:
        return False


class FakeSession:
    def __init__(self, script: list[Any]) -> None:
        self.script = list(script)
        self.calls: list[dict[str, Any]] = []
        self.closed = False

    def request(self, method: str, url: str, **kwargs: Any) -> Any:
        self.calls.append({"method": method, "url": url, **kwargs})
        item = self.script.pop(0) if self.script else (200, "{}")
        if isinstance(item, BaseException):
            raise item
        status, text = item
        return FakeResponse(status, text)

    async def close(self) -> None:
        self.closed = True


def make_client(
    isolate_bridge_dirs: dict[str, Path], session: FakeSession
) -> OpenBotClient:
    auto = isolate_bridge_dirs["automation"]
    (auto / "url").write_text("http://127.0.0.1:59999", encoding="utf-8")
    (auto / "token").write_text("tok-1", encoding="utf-8")

    def cfg(_group: str, _key: str, default: Any = None) -> Any:
        return default

    return OpenBotClient(lambda: auto, cfg, session=session)


@pytest.mark.asyncio
async def test_client_deadline_covers_backoff_and_single_request(
    isolate_bridge_dirs: dict[str, Path],
) -> None:
    # 全部 500：退避重试必须被总预算管住，不能一路睡完
    session = FakeSession([(500, "boom")] * 5)
    client = make_client(isolate_bridge_dirs, session)
    started = time.monotonic()
    with pytest.raises(TimeoutError) as excinfo:
        await client.request("GET", "/x", deadline=time.monotonic() + 0.3)
    elapsed = time.monotonic() - started
    assert elapsed < 2.0, f"总预算没管住退避（{elapsed:.2f}s）"
    assert "总预算" in str(excinfo.value)
    await client.close()


@pytest.mark.asyncio
async def test_client_single_request_timeout_follows_deadline(
    isolate_bridge_dirs: dict[str, Path],
) -> None:
    session = FakeSession([(200, "{}")])
    client = make_client(isolate_bridge_dirs, session)
    await client.request("GET", "/x", deadline=time.monotonic() + 5)
    timeout = session.calls[0]["timeout"]
    assert timeout is not None
    assert timeout.total <= 5.0
    await client.close()


@pytest.mark.asyncio
async def test_client_get_pending_checked_distinguishes_failure(
    isolate_bridge_dirs: dict[str, Path],
) -> None:
    session = FakeSession([(404, "not found")] * 2)
    client = make_client(isolate_bridge_dirs, session)
    reachable, data = await client.get_pending_checked("ag-1")
    assert reachable is False
    assert data == {}

    session2 = FakeSession([(200, json.dumps({"prompts": [], "approvals": []}))])
    client2 = make_client(isolate_bridge_dirs, session2)
    reachable2, data2 = await client2.get_pending_checked("ag-1")
    assert reachable2 is True
    assert data2 == {"prompts": [], "approvals": []}
    await client.close()
    await client2.close()


@pytest.mark.asyncio
async def test_client_close_is_idempotent_and_respects_external_session(
    isolate_bridge_dirs: dict[str, Path],
) -> None:
    session = FakeSession([(200, "{}")])
    client = make_client(isolate_bridge_dirs, session)
    await client.request("GET", "/x")
    await client.close()
    await client.close()
    assert session.closed is False, "外部注入的 session 归调用方所有，不得代为关闭"

    own = FakeSession([(200, "{}")])
    auto = isolate_bridge_dirs["automation"]

    def cfg(_g: str, _k: str, default: Any = None) -> Any:
        return default

    internal = OpenBotClient(lambda: auto, cfg)
    internal._session = own  # 模拟自己创建的 session
    internal._owns_session = True
    await internal.close()
    assert own.closed is True
    assert internal._session is None
    await internal.close()


@pytest.mark.asyncio
async def test_client_find_agent_prefers_exact_name(
    isolate_bridge_dirs: dict[str, Path],
) -> None:
    agents = {
        "agents": [
            {"id": "a1", "name": "小螺友二号"},
            {"id": "a2", "name": "小螺友"},
        ]
    }
    session = FakeSession([(200, json.dumps(agents))])
    client = make_client(isolate_bridge_dirs, session)
    found = await client.find_agent("小螺友")
    assert found["id"] == "a2"
    # 包含匹配只在没有精确命中时生效
    found2 = await client.find_agent("二号")
    assert found2["id"] == "a1"
    assert await client.find_agent("不存在") is None
    await client.close()


@pytest.mark.asyncio
async def test_client_send_message_prefers_target_delivery(
    isolate_bridge_dirs: dict[str, Path],
) -> None:
    body = {
        "deliveries": [
            {"id": "other", "recipientAgentId": "ag-other"},
            {"id": "mine", "recipientAgentId": "ag-1"},
        ]
    }
    session = FakeSession([(200, json.dumps(body))])
    client = make_client(isolate_bridge_dirs, session)
    assert await client.send_message("ag-1", "你好") == "mine"
    await client.close()

    session2 = FakeSession([(200, json.dumps({"deliveryId": "plain"}))])
    client2 = make_client(isolate_bridge_dirs, session2)
    assert await client2.send_message("ag-1", "你好") == "plain"
    await client2.close()

    session3 = FakeSession([(200, json.dumps({"deliveries": []}))])
    client3 = make_client(isolate_bridge_dirs, session3)
    with pytest.raises(RuntimeError) as excinfo:
        await client3.send_message("ag-1", "你好")
    assert "没有返回投递 ID" in str(excinfo.value)
    await client3.close()


# ----------------------------------------------------------------------
# 自注册防循环：结构化判定
# ----------------------------------------------------------------------
def test_self_mcp_config_ignores_description_only_mentions(tmp_path: Path) -> None:
    plugin, _ctx = make_plugin({})
    try:
        assert (
            plugin._is_self_mcp_config(
                {
                    "command": "python",
                    "args": ["other_server.py"],
                    "description": "参考 astrbot_mcp_server 的写法",
                }
            )
            is False
        )
        assert (
            plugin._is_self_mcp_config(
                {"url": "http://127.0.0.1:9000/astrbot_mcp_server"}
            )
            is True
        )
        assert (
            plugin._is_self_mcp_config(
                {"command": "python", "args": ["C:/any/astrbot-mcp-server.py"]}
            )
            is True
        )
        assert (
            plugin._is_self_mcp_config(
                {"command": "python", "args": ["x.py"], "env": {"SCRIPT": "astrbot_mcp_server.py"}}
            )
            is True
        )
    finally:
        asyncio.get_event_loop_policy()  # 保持简单：不需要 terminate 里的网络
        plugin.callback.token = ""


def test_self_mcp_config_detects_renamed_script_by_content(tmp_path: Path) -> None:
    plugin, _ctx = make_plugin({})
    fake = tmp_path / "totally_renamed.py"
    fake.write_text(
        "# renamed\n"
        "async def main():\n"
        "    await astrbot_call_mcp_tool('s', 't')\n",
        encoding="utf-8",
    )
    other = tmp_path / "unrelated.py"
    other.write_text("print('hello')\n", encoding="utf-8")
    try:
        assert plugin._is_self_mcp_config({"command": "python", "args": [str(fake)]}) is True
        assert plugin._is_self_mcp_config({"command": "python", "args": [str(other)]}) is False
        # 不是 dict 的配置一律不判为自注册
        assert plugin._is_self_mcp_config("astrbot_mcp_server") is False
        assert plugin._is_self_mcp_config(None) is False
    finally:
        plugin.callback.token = ""


# ----------------------------------------------------------------------
# 面板：保存值不得把 "false" 当成 True
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_dashboard_selection_update_uses_strict_bool() -> None:
    plugin, _ctx = make_plugin({})
    try:
        await plugin.dashboard.apply_selection_update(
            {
                "only_admin": "false",
                "forward_all": "0",
                "forward_group_require_at": "no",
                "target_agent": "  伙伴甲  ",
            }
        )
        general = plugin.config["bridge_general"]
        assert general["only_admin"] is False
        assert general["forward_all"] is False
        assert general["forward_group_require_at"] is False
        assert general["target_agent"] == "伙伴甲"

        await plugin.dashboard.apply_settings_update(
            {
                "bridge_general": {"user_cooldown_seconds": 0, "dedup_window_seconds": 0},
                "subagent": {"enable_subagent_tools": "false"},
            }
        )
        assert plugin.config["bridge_general"]["user_cooldown_seconds"] == 0
        assert plugin.config["bridge_general"]["dedup_window_seconds"] == 0
        assert plugin.config["subagent"]["enable_subagent_tools"] is False
    finally:
        plugin.callback.token = ""


def test_dashboard_module_exposes_strict_parsers() -> None:
    assert dashboard_mod.as_bool is as_bool
    assert dashboard_mod.as_int is as_int
