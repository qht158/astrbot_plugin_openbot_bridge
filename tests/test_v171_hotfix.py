"""v1.7.1 热修回归测试：/ask diag 懒加载准确文案与 <system_reminder> 标签过滤。"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from astrbot_plugin_openbot_bridge.bridge.client import OpenBotClient
from astrbot_plugin_openbot_bridge.bridge.inbound import (
    InboundBuilder,
    strip_system_tags,
)
from astrbot_plugin_openbot_bridge.bridge.utils import VERSION
from bridge_test_helpers import FakeEvent, make_plugin


class Reply:
    def __init__(self, message_str: str = "", sender_nickname: str = "用户") -> None:
        self.message_str = message_str
        self.sender_nickname = sender_nickname
        self.chain: list[Any] = []


class FakeConvMgr:
    def __init__(self, history: list[dict[str, Any]]) -> None:
        self._history = history

    async def get_curr_conversation_id(self, umo: str) -> str:
        return "cid-1"

    async def get_conversation(
        self, umo: str, cid: str, *, create_if_not_exists: bool = False
    ) -> Any:
        return SimpleNamespace(history=self._history)


def _cfg_from(data: dict[str, dict[str, Any]]):
    def _cfg(group: str, key: str, default: Any = None) -> Any:
        val = data.get(group, {}).get(key, default)
        return default if val is None else val

    return _cfg


# ----------------------------------------------------------------------
# 1) /ask diag：区分「懒加载但文件已就绪」「已加载」「确实缺失」「旧 stub 兼容」
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_diag_lazy_load_files_ready(tmp_path: Path) -> None:
    (tmp_path / "url").write_text("http://127.0.0.1:41234\n", encoding="utf-8")
    (tmp_path / "token").write_text("secret-token-value\n", encoding="utf-8")

    plugin, _ = make_plugin({"openbot": {"automation_dir": str(tmp_path)}})
    # 模拟刚热重载完毕、尚未发出过任何请求
    info = plugin.client.connection_info()
    assert info["base_url"] == ""
    assert info["token_loaded"] is False
    assert info["url_file_exists"] is True
    assert info["token_file_exists"] is True
    # 绝不泄露 token 原文
    assert "secret-token-value" not in repr(info)

    diag = await plugin._diag_text("qq:FriendMessage:1")
    assert f"OpenBot Bridge {VERSION} 诊断" in diag
    assert "· 接口地址：待首次请求加载（url 文件已就绪）" in diag
    assert "· 令牌：待首次请求加载（令牌文件已就绪）" in diag
    assert "未读到 url 文件" not in diag
    assert "secret-token-value" not in diag
    await plugin.terminate()


@pytest.mark.asyncio
async def test_diag_files_missing(tmp_path: Path) -> None:
    plugin, _ = make_plugin({"openbot": {"automation_dir": str(tmp_path)}})
    info = plugin.client.connection_info()
    assert info["url_file_exists"] is False
    assert info["token_file_exists"] is False

    diag = await plugin._diag_text("qq:FriendMessage:1")
    assert "· 接口地址：（未找到 url 文件，请确认 OpenBot 已启动）" in diag
    assert "· 令牌：未找到令牌文件" in diag
    await plugin.terminate()


@pytest.mark.asyncio
async def test_diag_after_connection_loaded(tmp_path: Path) -> None:
    (tmp_path / "url").write_text("http://127.0.0.1:45678\n", encoding="utf-8")
    (tmp_path / "token").write_text("tok-xyz\n", encoding="utf-8")

    plugin, _ = make_plugin({"openbot": {"automation_dir": str(tmp_path)}})
    # 触发一次内部连接加载
    url, tok = plugin.client._connection()
    assert url == "http://127.0.0.1:45678"
    assert tok == "tok-xyz"

    diag = await plugin._diag_text("qq:FriendMessage:1")
    assert "· 接口地址：http://127.0.0.1:45678" in diag
    assert "· 令牌：已加载" in diag
    assert "tok-xyz" not in diag
    await plugin.terminate()


@pytest.mark.asyncio
async def test_diag_backward_compat_minimal_stub() -> None:
    plugin, _ = make_plugin()

    class MinimalStub:
        last_error = ""

        def connection_info(self) -> dict[str, Any]:
            return {"base_url": "", "token_loaded": False}

    plugin.client = MinimalStub()  # type: ignore[assignment]
    diag = await plugin._diag_text("qq:FriendMessage:1")
    assert "· 接口地址：待首次请求加载" in diag
    assert "· 令牌：待首次请求加载" in diag
    await plugin.terminate()


# ----------------------------------------------------------------------
# 2) inbound.py：过滤 <system_reminder> / <system-reminder> 标签
# ----------------------------------------------------------------------
def test_strip_system_tags_variants() -> None:
    raw = (
        "可以 <system_reminder>User ID: 100001, Nickname: TestUser\n"
        "Current datetime: 2026-12-14 16:04 (CST), Weekday: Monday</system_reminder>"
    )
    assert strip_system_tags(raw) == "可以"

    multi = (
        "前半句<SYSTEM_REMINDER id='1'>内部信息</SYSTEM_REMINDER>\n\n\n"
        "后半句<system-reminder>meta</system-reminder>"
    )
    assert strip_system_tags(multi) == "前半句\n\n后半句"

    only_tag = "<system_reminder>User ID: 1</system_reminder>"
    assert strip_system_tags(only_tag) == ""


@pytest.mark.asyncio
async def test_inbound_history_and_reference_strip_system_reminder() -> None:
    history = [
        {
            "role": "user",
            "content": (
                "帮我看看这个 <system_reminder>User ID: 100001, Nickname: TestUser\n"
                "Current datetime: 2026-12-14 14:25 (CST)</system_reminder>"
            ),
        },
        {
            "role": "user",
            "content": "<system_reminder>纯系统注入，无真实发言</system_reminder>",
        },
        {
            "role": "assistant",
            "content": "收到，我来帮你看～",
        },
    ]
    builder = InboundBuilder(
        _cfg_from({"inbound": {"enable_media": False}}),
        conv_manager=lambda: FakeConvMgr(history),
    )
    reply = Reply(
        message_str="被引用的正文 <system_reminder>hidden</system_reminder>",
        sender_nickname="测试用户A",
    )
    ev = FakeEvent(umo="qq:FriendMessage:100001", components=[reply])

    ctx = await builder.build(ev, "请帮我处理")
    assert "<system_reminder>" not in ctx.full_text
    assert "100001" not in ctx.full_text
    assert "纯系统注入" not in ctx.full_text
    assert "用户：帮我看看这个" in ctx.history_block
    assert "助手：收到，我来帮你看～" in ctx.history_block
    assert "发言人「测试用户A」：被引用的正文" in ctx.reference_block
