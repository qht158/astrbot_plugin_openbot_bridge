"""回调服务运行时安全基线回归（v1.7.2）。

在多项修复之后，重新确认这些「不能被改坏」的边界：
- 只监听 127.0.0.1，Host 白名单拒绝外网 Host。
- 每个接口都要 Bearer，令牌每次启动重新生成。
- 请求体上限 4 MB，全局并发 16。
- /v1/im/send 严格 JSON 类型校验。
- 工具调用审计只落参数键名和摘要，绝不落密钥；屏蔽名单工具直接 403。
- _SyntheticEvent 保持最小权限（member、非管理员）。
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from astrbot_plugin_openbot_bridge.bridge import callback as callback_mod
from astrbot_plugin_openbot_bridge.bridge.utils import audit_log, logs_dir
from bridge_test_helpers import find_free_port, make_plugin

UMO = "aiocqhttp:FriendMessage:30003"


class FakeReq:
    def __init__(
        self,
        body: dict[str, Any] | None = None,
        *,
        token: str = "",
        host: str = "127.0.0.1:16185",
        match: dict[str, str] | None = None,
    ) -> None:
        self.headers = {"Authorization": f"Bearer {token}", "Host": host}
        self.host = host
        self.match_info = dict(match or {})
        self.query: dict[str, str] = {}
        self._body = body if body is not None else {}

    async def json(self) -> dict[str, Any]:
        return self._body


# ----------------------------------------------------------------------
# 常量与 Host 白名单
# ----------------------------------------------------------------------
def test_callback_constants_stay_loopback_only() -> None:
    assert callback_mod.ALLOWED_HOSTS == {"127.0.0.1", "localhost", "::1", "[::1]"}
    assert callback_mod.MAX_BODY_BYTES == 4 * 1024 * 1024


@pytest.mark.asyncio
async def test_host_middleware_rejects_foreign_hosts() -> None:
    plugin, _ctx = make_plugin({})
    try:
        called = {"n": 0}

        async def handler(_request: Any) -> str:
            called["n"] += 1
            return "ok"

        for host in ("evil.example.com", "192.168.1.9:16185", "10.0.0.2", "attacker.com:80"):
            resp = await plugin.callback._host_middleware(FakeReq(host=host), handler)
            assert resp.status == 403, host
        assert called["n"] == 0, "被拒绝的 Host 不得进入任何 handler"

        for host in ("127.0.0.1:16185", "localhost:16185", "[::1]:16185"):
            out = await plugin.callback._host_middleware(FakeReq(host=host), handler)
            assert out == "ok", host
        assert called["n"] == 3
    finally:
        plugin.callback.token = ""


@pytest.mark.asyncio
async def test_auth_requires_exact_bearer_token() -> None:
    plugin, _ctx = make_plugin({})
    try:
        plugin.callback.token = "unit-test-token"
        assert plugin.callback._check_auth(FakeReq(token="unit-test-token")) is True
        assert plugin.callback._check_auth(FakeReq(token="unit-test-toke")) is False
        assert plugin.callback._check_auth(FakeReq(token="")) is False
        assert plugin.callback._check_auth(FakeReq(token="Unit-Test-Token")) is False
        assert plugin.callback._check_auth(FakeReq(token="unit-test-tokenX")) is False
        # 首尾空白按 HTTP 头惯例被去掉，不算绕过
        assert plugin.callback._check_auth(FakeReq(token=" unit-test-token ")) is True

        # 空令牌时任何请求都必须失败
        plugin.callback.token = ""
        assert plugin.callback._check_auth(FakeReq(token="")) is False
        assert plugin.callback._check_auth(FakeReq(token="anything")) is False
    finally:
        plugin.callback.token = ""


@pytest.mark.asyncio
async def test_server_start_regenerates_token_and_sets_limits(tmp_path: Path) -> None:
    plugin, _ctx = make_plugin({"callback": {"port": find_free_port()}})
    try:
        await plugin.callback.ensure()
        first_token = plugin.callback.token
        assert len(first_token) >= 32
        assert plugin.callback.url.startswith("http://127.0.0.1:")
        assert plugin.callback._sem is not None
        assert plugin.callback._sem._value == 16
        assert plugin.callback._script_sem is not None
        assert plugin.callback._script_sem._value == 2

        await plugin.callback.cleanup()
        assert plugin.callback.token == ""

        await plugin.callback.ensure()
        assert plugin.callback.token != first_token, "令牌必须每次启动重新生成"
        await plugin.callback.cleanup()
    finally:
        await plugin.callback.cleanup()


# ----------------------------------------------------------------------
# /v1/im/send 严格类型
# ----------------------------------------------------------------------
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body,expected",
    [
        ({"umo": UMO, "text": 123}, "text 必须是字符串"),
        ({"umo": UMO, "text": ["a"]}, "text 必须是字符串"),
        ({"umo": UMO, "text": "hi", "sync_context": "false"}, "sync_context 必须是布尔值"),
        ({"umo": UMO, "text": "hi", "sync_context": 0}, "sync_context 必须是布尔值"),
        ({"umo": UMO, "text": "hi", "urgent": "yes"}, "urgent 必须是布尔值"),
        ({"umo": UMO, "text": "hi", "delivery_mode": 3}, "delivery_mode 必须是字符串"),
        ({"umo": UMO, "text": "hi", "delivery_mode": "bogus"}, "delivery_mode 只能是"),
        ({"umo": UMO, "text": "hi", "sender_name": 5}, "sender_name 必须是字符串"),
        ({"umo": UMO, "text": "hi", "relay_hint": []}, "relay_hint 必须是字符串"),
        ({"umo": UMO, "text": "hi", "images": "not-a-list"}, "images 必须是字符串数组"),
        ({"umo": UMO, "text": "hi", "files": [1, 2]}, "files 必须是字符串数组"),
        ({"text": "hi"}, "umo 不能为空"),
    ],
)
async def test_im_send_rejects_wrong_types(body: dict[str, Any], expected: str) -> None:
    plugin, _ctx = make_plugin({})
    try:
        plugin.callback.token = "unit-test-token"
        resp = await plugin.callback._handle_im_send(
            FakeReq(body, token=plugin.callback.token)
        )
        assert resp.status == 400, body
        assert expected in json.loads(resp.body.decode("utf-8"))["error"]
    finally:
        plugin.callback.token = ""


@pytest.mark.asyncio
async def test_im_send_requires_auth_before_validation() -> None:
    plugin, _ctx = make_plugin({})
    try:
        plugin.callback.token = "unit-test-token"
        resp = await plugin.callback._handle_im_send(FakeReq({"umo": UMO}, token="wrong"))
        assert resp.status == 401
    finally:
        plugin.callback.token = ""


# ----------------------------------------------------------------------
# 工具调用：屏蔽名单 + 审计不落密钥
# ----------------------------------------------------------------------
class EchoTool:
    name = "demo_echo"
    description = "echo"

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def call(self, arguments: dict[str, Any], **_kw: Any) -> str:
        self.calls.append(arguments)
        return "echo-ok"


@pytest.mark.asyncio
async def test_tool_call_blocked_and_audit_has_no_secret(tmp_path: Path) -> None:
    plugin, _ctx = make_plugin({})
    tool = EchoTool()
    plugin._get_exposed_tools = lambda _kind="all": [tool]  # type: ignore[assignment]
    plugin._is_tool_blocked = lambda name: str(name).lower().startswith("openbot_")  # type: ignore[assignment]

    async def invoke(target: Any, arguments: dict[str, Any], event: Any = None) -> str:
        return await target.call(arguments)

    plugin._invoke_astrbot_tool = invoke  # type: ignore[assignment]
    plugin.event_for = lambda umo, sender_id="": callback_mod._SyntheticEvent(umo, sender_id)  # type: ignore[assignment]

    try:
        plugin.callback.token = "unit-test-token"

        blocked = await plugin.callback._handle_call_tool(
            FakeReq({"arguments": {}}, token=plugin.callback.token, match={"name": "openbot_ask"})
        )
        assert blocked.status == 403
        assert tool.calls == []

        resp = await plugin.callback._handle_call_tool(
            FakeReq(
                {"arguments": {"api_key": "sk-super-secret", "q": "天气"}, "umo": UMO},
                token=plugin.callback.token,
                match={"name": "demo_echo"},
            )
        )
        assert resp.status == 200
        assert tool.calls == [{"api_key": "sk-super-secret", "q": "天气"}]

        audit_path = logs_dir() / "audit.jsonl"
        assert audit_path.is_file()
        raw = audit_path.read_text(encoding="utf-8")
        assert "sk-super-secret" not in raw, "审计日志不得落密钥"
        records = [json.loads(line) for line in raw.splitlines() if line.strip()]
        last = records[-1]
        assert last["action"] == "tool.call"
        assert last["target"] == "demo_echo"
        assert last["status"] == "ok"
        assert last["param_keys"] == ["api_key", "q"]
        assert "sk-super-secret" not in json.dumps(last, ensure_ascii=False)
    finally:
        plugin.callback.token = ""


@pytest.mark.asyncio
async def test_tool_call_timeout_and_error_are_audited(tmp_path: Path) -> None:
    plugin, _ctx = make_plugin({"callback": {"tool_call_timeout_seconds": 5}})
    tool = EchoTool()
    plugin._get_exposed_tools = lambda _kind="all": [tool]  # type: ignore[assignment]
    plugin._is_tool_blocked = lambda _name: False  # type: ignore[assignment]

    mode = {"value": "timeout"}

    async def invoke(_target: Any, _arguments: dict[str, Any], event: Any = None) -> str:
        if mode["value"] == "timeout":
            await asyncio.sleep(30)
        raise RuntimeError("工具炸了")

    plugin._invoke_astrbot_tool = invoke  # type: ignore[assignment]
    plugin.event_for = lambda umo, sender_id="": callback_mod._SyntheticEvent(umo, sender_id)  # type: ignore[assignment]

    try:
        plugin.callback.token = "unit-test-token"
        resp = await plugin.callback._handle_call_tool(
            FakeReq(
                {"arguments": {}, "umo": UMO},
                token=plugin.callback.token,
                match={"name": "demo_echo"},
            )
        )
        assert resp.status == 504

        mode["value"] = "error"
        resp = await plugin.callback._handle_call_tool(
            FakeReq(
                {"arguments": {}, "umo": UMO},
                token=plugin.callback.token,
                match={"name": "demo_echo"},
            )
        )
        assert resp.status == 500

        statuses = [
            json.loads(line)["status"]
            for line in (logs_dir() / "audit.jsonl").read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        assert "timeout" in statuses
        assert "error" in statuses
    finally:
        plugin.callback.token = ""


# ----------------------------------------------------------------------
# 合成事件最小权限
# ----------------------------------------------------------------------
def test_synthetic_event_is_least_privilege() -> None:
    event = callback_mod._SyntheticEvent()
    assert event.role == "member"
    assert event.is_admin() is False
    assert event.is_private_chat() is True
    assert event.get_group_id() == ""
    assert event.get_message_str() == ""
    assert not hasattr(event, "is_superuser") or event.is_superuser() is False  # type: ignore[attr-defined]

    # 回调工具拿到的 event 不得因为传了 sender_id 就升级权限
    event2 = callback_mod._SyntheticEvent(UMO, "10001")
    assert event2.is_admin() is False
    assert event2.role == "member"
    assert event2.get_sender_id() == "10001"
    assert event2.unified_msg_origin == UMO


def test_audit_log_never_writes_secret_values(tmp_path: Path) -> None:
    audit_log("unit.test", target="t", params={"token": "sk-leak", "q": "ok"}, status="ok")
    raw = (logs_dir() / "audit.jsonl").read_text(encoding="utf-8")
    assert "sk-leak" not in raw
    record = json.loads(raw.splitlines()[-1])
    assert record["param_keys"] == ["q", "token"]
    assert isinstance(record["param_digest"], str) and record["param_digest"]
    assert isinstance(SimpleNamespace(), SimpleNamespace)  # 占位：保持导入被使用
